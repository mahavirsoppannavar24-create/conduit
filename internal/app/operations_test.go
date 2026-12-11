package app

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/conduitsync/conduit/internal/capture"
	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/reconcile"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/store/pgstore"
	"github.com/conduitsync/conduit/internal/testkit"
)

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func openStore(t *testing.T) (*pgstore.Store, *testkit.TestDB) {
	t.Helper()
	db := testkit.NewDB(t)
	st, err := pgstore.Open(context.Background(), db.Pool, pgstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	return st, db
}

type fakeReconciler struct {
	mu    sync.Mutex
	calls []capture.ReconcileArgs
	fn    func(ctx context.Context) (*store.ReconcileRun, error)
}

func (f *fakeReconciler) Run(ctx context.Context, tenant, connection, objectType string) (*store.ReconcileRun, error) {
	f.mu.Lock()
	f.calls = append(f.calls, capture.ReconcileArgs{Tenant: tenant, Connection: connection, ObjectType: objectType})
	f.mu.Unlock()
	if f.fn != nil {
		return f.fn(ctx)
	}
	return &store.ReconcileRun{ID: uuid.New(), Scanned: 3, InSync: 2, Drifted: 1}, nil
}

func newOps(st *pgstore.Store, r reconciler) *operations {
	return &operations{ops: st, reconcile: r, owner: "node-a", ttl: time.Minute, idle: 10 * time.Millisecond,
		workers: 1, clk: clock.Real{}, log: quietLogger()}
}

func request(t *testing.T, st *pgstore.Store, kind store.OperationKind, args any) *store.Operation {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	op := &store.Operation{Kind: kind, Args: raw, RequestedBy: "tester"}
	if err := st.RequestOperation(context.Background(), op); err != nil {
		t.Fatal(err)
	}
	return op
}

func TestOperationsRunReconcileAndRecordResult(t *testing.T) {
	st, _ := openStore(t)
	rec := &fakeReconciler{}
	o := newOps(st, rec)
	op := request(t, st, store.OpReconcile, capture.ReconcileArgs{Tenant: "t1", Connection: "ops", ObjectType: "clients"})

	handled, err := o.Step(context.Background())
	if err != nil || !handled {
		t.Fatalf("Step = %v, %v", handled, err)
	}
	got, err := st.Operation(context.Background(), op.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != "done" || got.Error != "" {
		t.Fatalf("operation = %s %q", got.State, got.Error)
	}
	var res ReconcileResult
	if err := json.Unmarshal(got.Result, &res); err != nil || res.Scanned != 3 || res.Drifted != 1 {
		t.Fatalf("result = %s (%v)", got.Result, err)
	}
	if len(rec.calls) != 1 || rec.calls[0].Connection != "ops" || rec.calls[0].ObjectType != "clients" || rec.calls[0].Tenant != "t1" {
		t.Fatalf("reconciler calls = %+v", rec.calls)
	}
	if handled, _ := o.Step(context.Background()); handled {
		t.Fatal("a second Step found work although the queue is empty")
	}
}

func TestOperationsRecordFailures(t *testing.T) {
	st, _ := openStore(t)
	rec := &fakeReconciler{fn: func(context.Context) (*store.ReconcileRun, error) { return nil, errors.New("provider said no") }}
	o := newOps(st, rec)
	ctx := context.Background()

	failing := request(t, st, store.OpReconcile, capture.ReconcileArgs{Tenant: "t1", Connection: "ops", ObjectType: "clients"})
	missing := request(t, st, store.OpReconcile, map[string]string{"tenant": "t1"})
	unknownField := request(t, st, store.OpReplay, map[string]any{"tenant": "t1", "pipeline": "p", "everything": true})
	for range 3 {
		if handled, err := o.Step(ctx); err != nil || !handled {
			t.Fatalf("Step = %v, %v", handled, err)
		}
	}
	for op, want := range map[*store.Operation]string{
		failing:      "provider said no",
		missing:      "tenant, connection and object_type are required",
		unknownField: "unknown field",
	} {
		got, err := st.Operation(ctx, op.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.State != "failed" || !strings.Contains(got.Error, want) {
			t.Errorf("operation %s: state %s error %q, want failed containing %q", op.Kind, got.State, got.Error, want)
		}
	}
}

// auditRows returns the actors of the audit entries with the action.
func auditRows(t *testing.T, db *testkit.TestDB, action string) []string {
	t.Helper()
	rows, err := db.Pool.Query(context.Background(), `SELECT actor FROM conduit.audit_log WHERE action = $1 ORDER BY id`, action)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var a string
		if err := rows.Scan(&a); err != nil {
			t.Fatal(err)
		}
		out = append(out, a)
	}
	return out
}

func TestOperationsRunReplay(t *testing.T) {
	st, db := openStore(t)
	o := newOps(st, &fakeReconciler{})
	op := request(t, st, store.OpReplay, ReplayArgs{Tenant: "t1", Pipeline: "clients", BelowMappingVersion: 2})
	if handled, err := o.Step(context.Background()); err != nil || !handled {
		t.Fatalf("Step = %v, %v", handled, err)
	}
	got, _ := st.Operation(context.Background(), op.ID)
	var res ReplayResult
	if got.State != "done" || json.Unmarshal(got.Result, &res) != nil {
		t.Fatalf("operation = %s %q %s", got.State, got.Error, got.Result)
	}
	if audit := auditRows(t, db, "replay"); len(audit) != 1 || audit[0] != "tester" {
		t.Fatalf("replay audit actors = %v; the replay is attributed to the requester", audit)
	}
}

func TestOperationInterruptedByShutdownIsNotCompleted(t *testing.T) {
	st, _ := openStore(t)
	started := make(chan struct{})
	rec := &fakeReconciler{fn: func(ctx context.Context) (*store.ReconcileRun, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	o := newOps(st, rec)
	op := request(t, st, store.OpReconcile, capture.ReconcileArgs{Tenant: "t1", Connection: "ops", ObjectType: "clients"})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, err := o.Step(ctx); done <- err }()
	<-started
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	got, _ := st.Operation(context.Background(), op.ID)
	if got.State != "running" {
		t.Fatalf("an interrupted operation is %q; it must stay claimed so that its lease expiry hands it to another node, not be recorded as failed", got.State)
	}
}

func TestOperationsRunStopsOnCancel(t *testing.T) {
	st, _ := openStore(t)
	o := newOps(st, &fakeReconciler{})
	o.workers = 3
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- o.Run(ctx) }()
	op := request(t, st, store.OpReconcile, capture.ReconcileArgs{Tenant: "t1", Connection: "ops", ObjectType: "clients"})
	eventually(t, 5*time.Second, "the operation to complete", func() (bool, string) {
		got, err := st.Operation(context.Background(), op.ID)
		return err == nil && got.State == "done", ""
	})
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop")
	}
}

func testScheduler(st *pgstore.Store, db *testkit.TestDB, interval time.Duration) *scheduler {
	return &scheduler{
		ops: st, reader: NewReader(db.Pool), node: store.NodeInfo{ID: "node-a", Version: "test", Hostname: "h", StartedAt: time.Now()},
		actor: "conduitd:node-a", interval: interval,
		members: []reconcileMember{{Tenant: "t1", Connection: "ops", ObjectType: "clients"}},
		ret:     config.Retention{Events: config.Duration{D: 24 * time.Hour}, Inbox: config.Duration{D: time.Hour}, Intents: config.Duration{D: time.Hour}},
		tick:    time.Second, clk: clock.Real{}, log: quietLogger(),
	}
}

func countOps(t *testing.T, db *testkit.TestDB) int {
	t.Helper()
	var n int
	if err := db.Pool.QueryRow(context.Background(), `SELECT count(*) FROM conduit.operations WHERE kind = 'reconcile'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestSchedulerRequestsOneReconcilePerInterval(t *testing.T) {
	st, db := openStore(t)
	s := testScheduler(st, db, time.Hour)
	ctx := context.Background()

	// Many nodes ticking at once must produce one request.
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := s.RequestDueReconciles(ctx); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if n := countOps(t, db); n != 1 {
		t.Fatalf("%d reconcile operations after concurrent ticks, want 1", n)
	}

	// Still pending: not requested again even when the interval has passed.
	s.interval = time.Nanosecond
	if err := s.RequestDueReconciles(ctx); err != nil {
		t.Fatal(err)
	}
	if n := countOps(t, db); n != 1 {
		t.Fatalf("%d operations while one is pending, want 1", n)
	}

	// Done and older than the interval: requested again; done and younger: not.
	o := newOps(st, &fakeReconciler{})
	if handled, err := o.Step(ctx); err != nil || !handled {
		t.Fatalf("Step = %v, %v", handled, err)
	}
	s.interval = time.Hour
	if err := s.RequestDueReconciles(ctx); err != nil {
		t.Fatal(err)
	}
	if n := countOps(t, db); n != 1 {
		t.Fatalf("%d operations within the interval, want 1", n)
	}
	s.interval = time.Nanosecond
	if err := s.RequestDueReconciles(ctx); err != nil {
		t.Fatal(err)
	}
	if n := countOps(t, db); n != 2 {
		t.Fatalf("%d operations after the interval, want 2", n)
	}
	var by string
	if err := db.Pool.QueryRow(ctx, `SELECT requested_by FROM conduit.operations ORDER BY requested_at DESC LIMIT 1`).Scan(&by); err != nil || by != "conduitd:node-a" {
		t.Fatalf("requested_by = %q, %v", by, err)
	}
}

func TestSchedulerPrunesOncePerDayAndAudits(t *testing.T) {
	st, db := openStore(t)
	s := testScheduler(st, db, 0)
	ctx := context.Background()
	for range 3 {
		if err := s.PruneIfDue(ctx); err != nil {
			t.Fatal(err)
		}
	}
	audit := auditRows(t, db, pruneAction)
	if len(audit) != 1 {
		t.Fatalf("prune audit entries = %d; want exactly one for three ticks", len(audit))
	}
	if audit[0] != "conduitd:node-a" {
		t.Errorf("actor = %q", audit[0])
	}
	// A run older than a day is repeated.
	if _, err := db.Pool.Exec(ctx, `UPDATE conduit.audit_log SET at = now() - interval '25 hours' WHERE action = $1`, pruneAction); err != nil {
		t.Fatal(err)
	}
	if err := s.PruneIfDue(ctx); err != nil {
		t.Fatal(err)
	}
	if audit = auditRows(t, db, pruneAction); len(audit) != 2 {
		t.Fatalf("prune audit entries = %d after a day, want 2", len(audit))
	}
}

func TestSchedulerHeartbeats(t *testing.T) {
	st, db := openStore(t)
	s := testScheduler(st, db, 0)
	if err := s.Heartbeat(context.Background()); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := db.Pool.QueryRow(context.Background(), `SELECT count(*) FROM conduit.nodes WHERE id = 'node-a'`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("node rows = %d, %v", n, err)
	}
}

func TestReadinessReportsDraining(t *testing.T) {
	a, _ := miniApp(t, nil)
	if rep := a.Ready(context.Background()); !rep.Ready {
		t.Fatalf("a constructed app is not ready: %+v", rep)
	}
	a.draining.Store(true)
	rep := a.Ready(context.Background())
	if rep.Ready || rep.Checks["serving"] || rep.Errors["serving"] == "" {
		t.Fatalf("a draining app is ready: %+v", rep)
	}
}

func TestResyncWatchdogRequestsReconcileWhileCursorParked(t *testing.T) {
	st, db := openStore(t)
	s := testScheduler(st, db, 0)
	ctx := context.Background()

	if err := s.RequestResyncReconciles(ctx); err != nil {
		t.Fatal(err)
	}
	if n := countOps(t, db); n != 0 {
		t.Fatalf("%d operations without a parked cursor, want 0", n)
	}
	if _, err := db.Pool.Exec(ctx, `
INSERT INTO conduit.cursors (connection_id, stream, tenant_id, status, status_detail)
VALUES ('ops', 'clients', 't1', 'resync_required', 'position older than the source retains')`); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if err := s.RequestResyncReconciles(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if n := countOps(t, db); n != 1 {
		t.Fatalf("%d operations for a parked cursor, want 1", n)
	}
	var reason string
	if err := db.Pool.QueryRow(ctx, `SELECT args->>'reason' FROM conduit.operations`).Scan(&reason); err != nil || reason != "cursor resync_required" {
		t.Fatalf("reason = %q, %v", reason, err)
	}

	// The reconcile fails: the cursor stays parked, and the watchdog asks
	// again once ResyncRetry has passed, not before.
	o := newOps(st, &fakeReconciler{fn: func(context.Context) (*store.ReconcileRun, error) {
		return nil, errors.New("list: 503")
	}})
	if handled, err := o.Step(ctx); err != nil || !handled {
		t.Fatalf("Step = %v, %v", handled, err)
	}
	if err := s.RequestResyncReconciles(ctx); err != nil {
		t.Fatal(err)
	}
	if n := countOps(t, db); n != 1 {
		t.Fatalf("%d operations within the retry spacing, want 1", n)
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE conduit.operations SET requested_at = now() - $1::interval`,
		(ResyncRetry + time.Minute).String()); err != nil {
		t.Fatal(err)
	}
	if err := s.RequestResyncReconciles(ctx); err != nil {
		t.Fatal(err)
	}
	if n := countOps(t, db); n != 2 {
		t.Fatalf("%d operations after the retry spacing, want 2", n)
	}
}

func TestOperationStopsWhenItsClaimIsTakenOver(t *testing.T) {
	st, db := openStore(t)
	ctx := context.Background()
	op := request(t, st, store.OpReconcile, capture.ReconcileArgs{Tenant: "t1", Connection: "ops", ObjectType: "clients"})
	started := make(chan struct{})
	r := &fakeReconciler{fn: func(ctx context.Context) (*store.ReconcileRun, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	o := newOps(st, r)
	o.ttl = 600 * time.Millisecond
	done := make(chan error, 1)
	go func() {
		_, err := o.Step(ctx)
		done <- err
	}()
	<-started
	// Renewals keep the claim alive past its TTL.
	time.Sleep(900 * time.Millisecond)
	var state string
	var fence int64
	if err := db.Pool.QueryRow(ctx, `SELECT state, fence FROM conduit.operations WHERE id = $1`, op.ID).Scan(&state, &fence); err != nil || state != "running" {
		t.Fatalf("state = %q, %v", state, err)
	}
	if c, err := st.ClaimOperation(ctx, "node-b", time.Minute); err != nil || c != nil {
		t.Fatalf("renewed operation claimed by another node: %+v, %v", c, err)
	}
	// Another node takes the claim over (as after a stall past the TTL).
	if _, err := db.Pool.Exec(ctx, `UPDATE conduit.operations SET lease_owner = 'node-b', fence = nextval('conduit.fence_seq') WHERE id = $1`, op.ID); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Step: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("operation kept running after its claim was taken over")
	}
	var owner string
	if err := db.Pool.QueryRow(ctx, `SELECT state, lease_owner FROM conduit.operations WHERE id = $1`, op.ID).Scan(&state, &owner); err != nil {
		t.Fatal(err)
	}
	if state != "running" || owner != "node-b" {
		t.Fatalf("after takeover: state %q owner %q; the old holder must not complete it", state, owner)
	}
}

// A reconciliation of a connection that requires authorization is recorded
// as skipped with the reason: not a failure, not a success.
func TestOperationsRecordNotRunAsSkipped(t *testing.T) {
	st, _ := openStore(t)
	rec := &fakeReconciler{fn: func(context.Context) (*store.ReconcileRun, error) {
		return nil, &reconcile.NotRunError{Connection: "crm", Reason: "no credential stored; authorize the connection"}
	}}
	o := newOps(st, rec)
	ctx := context.Background()
	op := request(t, st, store.OpReconcile, capture.ReconcileArgs{Tenant: "t1", Connection: "crm", ObjectType: "companies"})
	if handled, err := o.Step(ctx); err != nil || !handled {
		t.Fatalf("Step = %v, %v", handled, err)
	}
	got, err := st.Operation(ctx, op.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != "skipped" || !strings.Contains(got.Error, "requires authorization") || !strings.Contains(got.Error, "no credential stored") {
		t.Fatalf("operation state %s error %q, want skipped with the reason", got.State, got.Error)
	}
}
