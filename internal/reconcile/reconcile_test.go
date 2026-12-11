package reconcile_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/conduitsync/conduit/internal/canon"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connstate"
	"github.com/conduitsync/conduit/internal/intake"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/reconcile"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/telemetry"
	"github.com/conduitsync/conduit/internal/testkit"
	"github.com/conduitsync/conduit/internal/testkit/fakesys"
	"github.com/conduitsync/conduit/internal/testkit/memstore"
)

const tenant = "example-tenant"

const testSchema = `
apiVersion: conduit/v1
kind: CanonicalSchema
version: 1
entities:
  item:
    fields:
      name: {type: string}
      code: {type: string}
      tier: {type: string}
`

const testPipeline = `
apiVersion: conduit/v1
kind: Pipeline
name: items
tenant: example-tenant
version: 1
entity: item
members:
  - connection: sys
    object: widget
    origin: true
    filter: {field: tier, op: ne, value: internal}
    match: [{key: code, field: code}]
    fields:
      - {field: name, path: name}
      - {field: code, path: code}
      - {field: tier, path: tier, direction: in}
`

// recordingStore captures reconciliation results written to the store.
type recordingStore struct {
	*memstore.Store
	mu       sync.Mutex
	drift    []store.DriftItem
	finished []store.ReconcileRun
}

func (r *recordingStore) RecordDrift(ctx context.Context, items []store.DriftItem) error {
	if err := r.Store.RecordDrift(ctx, items); err != nil {
		return err
	}
	r.mu.Lock()
	r.drift = append(r.drift, items...)
	r.mu.Unlock()
	return nil
}

func (r *recordingStore) FinishReconcileRun(ctx context.Context, run *store.ReconcileRun) error {
	if err := r.Store.FinishReconcileRun(ctx, run); err != nil {
		return err
	}
	r.mu.Lock()
	r.finished = append(r.finished, *run)
	r.mu.Unlock()
	return nil
}

// resettable adds CursorResetter to the simulated system; positions encode
// the requested time.
type resettable struct{ *fakesys.System }

func (resettable) CursorAt(stream string, t time.Time) (json.RawMessage, error) {
	return json.Marshal(fmt.Sprintf("%s@%s", stream, t.UTC().Format(time.RFC3339)))
}

// listOnly exposes listing but no Fetch.
type listOnly struct{ sys *fakesys.System }

func (l listOnly) ID() string                           { return l.sys.ID() }
func (l listOnly) Kind() string                         { return l.sys.Kind() }
func (l listOnly) Capabilities() connector.Capabilities { return connector.Capabilities{List: true} }
func (l listOnly) List(ctx context.Context, ot, token string) ([]connector.Record, string, error) {
	return l.sys.List(ctx, ot, token)
}

// memRewinder implements reconcile.CursorRewinder on memstore by taking the
// cursor lease, committing the position and marking the cursor active.
type memRewinder struct {
	st    *memstore.Store
	mu    sync.Mutex
	calls []string
}

func (m *memRewinder) RewindCursor(ctx context.Context, key store.CursorKey, pos json.RawMessage, by string) error {
	l, err := m.st.ClaimCursor(ctx, key, tenant, "operator", time.Minute)
	if err != nil {
		return err
	}
	if err := m.st.WithIntake(ctx, func(tx store.IntakeTx) error { return tx.AdvanceCursor(l, pos) }); err != nil {
		return err
	}
	if err := m.st.SetCursorStatus(ctx, l, store.CursorActive, ""); err != nil {
		return err
	}
	m.mu.Lock()
	m.calls = append(m.calls, key.Stream+"="+string(pos)+" by "+by)
	m.mu.Unlock()
	return m.st.ReleaseCursor(ctx, l)
}

type env struct {
	t   *testing.T
	clk *testkit.FakeClock
	ids *testkit.SeqIDs
	st  *recordingStore
	set *mapping.Set
	in  *intake.Intake
	m   *telemetry.Metrics
	sys *fakesys.System
}

func newEnv(t *testing.T) *env {
	t.Helper()
	schema, err := canon.ParseSchema([]byte(testSchema))
	if err != nil {
		t.Fatal(err)
	}
	p, err := mapping.CompilePipeline(schema, []byte(testPipeline))
	if err != nil {
		t.Fatal(err)
	}
	set, err := mapping.NewSet(schema, []*mapping.Pipeline{p})
	if err != nil {
		t.Fatal(err)
	}
	clk := testkit.NewFakeClock(time.Time{})
	ids := testkit.NewSeqIDs(3)
	m := telemetry.NewTestMetrics()
	sys := fakesys.New(fakesys.Options{ID: "sys", ObjectTypes: []string{"widget", "gadget"}, Clock: clk, PageSize: 2})
	e := &env{t: t, clk: clk, ids: ids, st: &recordingStore{Store: memstore.New(clk, ids)}, set: set, m: m, sys: sys}
	e.in = intake.New(intake.Options{Pipelines: set, IDs: ids, Clock: clk, Metrics: m, Connectors: connector.Set{"sys": sys}})
	return e
}

func (e *env) runner(c connector.Connector, rw reconcile.CursorRewinder) *reconcile.Runner {
	return reconcile.NewRunner(reconcile.Options{
		Store: e.st, Intake: e.in, Connectors: connector.Set{"sys": c}, Pipelines: e.set, Cursors: rw,
		Clock: e.clk, Metrics: e.m, IDs: e.ids, Owner: "node-a",
		Overlap: func(string) time.Duration { return 5 * time.Minute },
	})
}

// seed puts records into the system, observes them and folds their shadows
// as the entity worker would: afterwards they are linked and in sync.
func (e *env) seed(ids ...string) {
	e.t.Helper()
	ctx := context.Background()
	_, member, _ := e.set.ForMember("sys", "widget")
	for _, id := range ids {
		rec := e.sys.Put("widget", id, map[string]any{"name": "Name " + id, "code": "C-" + id, "tier": "gold"})
		if err := e.st.WithIntake(ctx, func(tx store.IntakeTx) error {
			_, err := e.in.Observe(tx, "sys", rec, store.OriginPoll, "seed")
			return err
		}); err != nil {
			e.t.Fatal(err)
		}
		nv, err := member.NativeValues(rec.Data)
		if err != nil {
			e.t.Fatal(err)
		}
		e.setShadow(id, nv, rec.Version)
	}
	e.clk.Advance(time.Minute) // links predate the run
}

func (e *env) setShadow(id string, nv map[string]json.RawMessage, version int64) {
	e.t.Helper()
	ctx := context.Background()
	leases, err := e.st.ClaimEntities(ctx, "worker", 100, time.Minute)
	if err != nil {
		e.t.Fatal(err)
	}
	key := store.RecordKey{Connection: "sys", ObjectType: "widget", ExternalID: id}
	for _, l := range leases {
		err := e.st.WithEntity(ctx, l, func(tx store.EntityTx) error {
			link, err := tx.LinkByRecord(key)
			if err != nil || link == nil || link.Entity != l.Entity {
				return err
			}
			sh := store.Shadow{}
			for p, v := range nv {
				c, err := mapping.CanonicalizeRaw(v)
				if err != nil {
					return err
				}
				sh[p] = store.ShadowField{Value: c}
			}
			link.Shadow, link.ShadowVersion = sh, version
			return tx.SaveLink(link)
		})
		if err != nil {
			e.t.Fatal(err)
		}
		if err := e.st.ReleaseEntity(ctx, l, time.Time{}); err != nil {
			e.t.Fatal(err)
		}
	}
}

func (e *env) driftByKey() map[string]store.DriftItem {
	e.st.mu.Lock()
	defer e.st.mu.Unlock()
	out := map[string]store.DriftItem{}
	for _, d := range e.st.drift {
		out[d.Key.ExternalID] = d
	}
	return out
}

func TestEachDriftKindIsFoundAndRepaired(t *testing.T) {
	e := newEnv(t)
	e.seed("w1", "w2", "w3", "w4", "w6")
	if _, err := e.sys.Set("widget", "w2", "name", "Renamed outside Conduit"); err != nil {
		t.Fatal(err)
	}
	e.sys.Delete("widget", "w3")
	e.sys.Put("widget", "w5", map[string]any{"name": "Never captured", "code": "C-w5", "tier": "gold"})
	e.sys.Put("widget", "w7", map[string]any{"name": "Internal", "code": "C-w7", "tier": "internal"})
	// w6 was changed and the change was captured, but the entity worker has
	// not folded it into the shadow yet: not drift.
	rec6, err := e.sys.Set("widget", "w6", "name", "Captured change")
	if err != nil {
		t.Fatal(err)
	}
	if err := e.st.WithIntake(context.Background(), func(tx store.IntakeTx) error {
		_, err := e.in.Observe(tx, "sys", rec6, store.OriginPoll, "test")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	eventsBefore := len(e.st.AllEvents())
	t0 := e.clk.Now()

	run, err := e.runner(e.sys, nil).Run(context.Background(), tenant, "sys", "widget")
	if err != nil {
		t.Fatal(err)
	}
	want := store.ReconcileRun{Scanned: 6, InSync: 3, Drifted: 1, Unlinked: 1, MissingInSource: 1, Repaired: 3}
	got := store.ReconcileRun{Scanned: run.Scanned, InSync: run.InSync, Drifted: run.Drifted, Unlinked: run.Unlinked,
		MissingInSource: run.MissingInSource, Repaired: run.Repaired}
	if got != want || run.State != "done" || run.Error != "" {
		t.Fatalf("run = %+v, want counts %+v", run, want)
	}
	if len(e.st.finished) != 1 || e.st.finished[0].State != "done" || !e.st.finished[0].StartedAt.Equal(t0) {
		t.Fatalf("finished runs = %+v", e.st.finished)
	}

	d := e.driftByKey()
	if len(d) != 3 {
		t.Fatalf("drift = %+v", d)
	}
	if it := d["w2"]; it.Kind != store.DriftField || !reflect.DeepEqual(it.Paths, []string{"name"}) || !it.Repaired || it.Entity == nil || it.RunID != run.ID {
		t.Fatalf("w2 drift = %+v", it)
	}
	if it := d["w3"]; it.Kind != store.DriftMissingInSource || !it.Repaired || it.Entity == nil {
		t.Fatalf("w3 drift = %+v", it)
	}
	if it := d["w5"]; it.Kind != store.DriftUnlinked || !it.Repaired || it.Entity == nil {
		t.Fatalf("w5 drift = %+v", it)
	}

	// Repairs went through intake with origin reconcile.
	var kinds []string
	for _, ev := range e.st.AllEvents()[eventsBefore:] {
		if ev.Origin != store.OriginReconcile || ev.Causation != "reconcile:"+run.ID.String() {
			t.Fatalf("repair event = %+v", ev)
		}
		kinds = append(kinds, ev.Key.ExternalID+":"+string(ev.Kind))
	}
	sort.Strings(kinds)
	if fmt.Sprint(kinds) != "[w2:observed w3:deleted w5:observed]" {
		t.Fatalf("repair events = %v", kinds)
	}
	for kind, n := range map[string]float64{"field_drift": 1, "unlinked": 1, "missing_in_source": 1} {
		if v := counterValue(e.m.ReconcileDrift.WithLabelValues("sys", "widget", kind)); v != n {
			t.Fatalf("drift metric %s = %v", kind, v)
		}
	}

	// A second run finds nothing new to repair: what drifted was captured.
	run2, err := e.runner(e.sys, nil).Run(context.Background(), tenant, "sys", "widget")
	if err != nil {
		t.Fatal(err)
	}
	if run2.Repaired != 0 {
		t.Fatalf("second run repaired %d", run2.Repaired)
	}
}

func TestMissingWithoutFetcherIsRecordedUnrepaired(t *testing.T) {
	e := newEnv(t)
	e.seed("w1", "w2")
	e.sys.Delete("widget", "w2")
	run, err := e.runner(listOnly{e.sys}, nil).Run(context.Background(), tenant, "sys", "widget")
	if err != nil {
		t.Fatal(err)
	}
	if run.MissingInSource != 1 || run.Repaired != 0 || run.InSync != 1 {
		t.Fatalf("run = %+v", run)
	}
	if it := e.driftByKey()["w2"]; it.Kind != store.DriftMissingInSource || it.Repaired {
		t.Fatalf("drift = %+v", it)
	}
	for _, ev := range e.st.AllEvents() {
		if ev.Kind == store.EventDeleted {
			t.Fatal("deletion inferred from absence in a listing")
		}
	}
}

func TestLinksCreatedDuringRunAreNotMissing(t *testing.T) {
	e := newEnv(t)
	e.seed("w1")
	// The listing passes w0 before a concurrent capture links a record
	// that the page had not reached; simulate a record linked at t0.
	rec := e.sys.Put("widget", "w9", map[string]any{"name": "late", "code": "C-w9", "tier": "gold"})
	e.sys.Delete("widget", "w9")
	if err := e.st.WithIntake(context.Background(), func(tx store.IntakeTx) error {
		_, err := e.in.Observe(tx, "sys", rec, store.OriginWebhook, "test")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	run, err := e.runner(e.sys, nil).Run(context.Background(), tenant, "sys", "widget")
	if err != nil {
		t.Fatal(err)
	}
	if run.MissingInSource != 0 {
		t.Fatalf("run = %+v", run)
	}
}

func TestCursorResetAfterCompletedRun(t *testing.T) {
	e := newEnv(t)
	e.seed("w1")
	ctx := context.Background()
	key := func(s string) store.CursorKey { return store.CursorKey{Connection: "sys", Stream: s} }

	// widget: parked in resync_required by its poller.
	l, err := e.st.ClaimCursor(ctx, key("widget"), tenant, "poller", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.st.SetCursorStatus(ctx, l, store.CursorResyncRequired, "window exceeded"); err != nil {
		t.Fatal(err)
	}
	if err := e.st.ReleaseCursor(ctx, l); err != nil {
		t.Fatal(err)
	}
	// gadget: active and held by a running poller; it must not be touched.
	if _, err := e.st.ClaimCursor(ctx, key("gadget"), tenant, "poller", time.Hour); err != nil {
		t.Fatal(err)
	}

	rw := &memRewinder{st: e.st.Store}
	t0 := e.clk.Now()
	run, err := e.runner(resettable{e.sys}, rw).Run(ctx, tenant, "sys", "widget")
	if err != nil {
		t.Fatal(err)
	}
	at := t0.Add(-5 * time.Minute).UTC().Format(time.RFC3339)
	want := []string{fmt.Sprintf(`widget="widget@%s" by reconcile:%s`, at, run.ID)}
	if !reflect.DeepEqual(rw.calls, want) {
		t.Fatalf("rewinds = %v, want %v", rw.calls, want)
	}
	c, _ := e.st.Cursor(key("widget"))
	if c.Status != store.CursorActive || string(c.Position) != fmt.Sprintf(`"widget@%s"`, at) || c.Owner != "" {
		t.Fatalf("widget cursor = %+v", c)
	}
	g, _ := e.st.Cursor(key("gadget"))
	if g.Owner != "poller" || g.Status != store.CursorActive {
		t.Fatalf("gadget cursor = %+v", g)
	}
}

func TestFailedRunDoesNotResetCursors(t *testing.T) {
	e := newEnv(t)
	e.seed("w1")
	ctx := context.Background()
	l, err := e.st.ClaimCursor(ctx, store.CursorKey{Connection: "sys", Stream: "widget"}, tenant, "poller", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	_ = e.st.SetCursorStatus(ctx, l, store.CursorResyncRequired, "x")
	_ = e.st.ReleaseCursor(ctx, l)
	e.sys.SetFault(func(op fakesys.Op, _ string, _ *connector.WriteRequest) *fakesys.Fault {
		if op == fakesys.OpList {
			return &fakesys.Fault{Err: &connector.Error{Class: connector.ClassAuth, Message: "token revoked"}}
		}
		return nil
	})
	rw := &memRewinder{st: e.st.Store}
	run, err := e.runner(resettable{e.sys}, rw).Run(ctx, tenant, "sys", "widget")
	if err == nil || connector.ClassOf(err) != connector.ClassAuth {
		t.Fatalf("err = %v", err)
	}
	if run == nil || run.State != "failed" || run.Error == "" {
		t.Fatalf("run = %+v", run)
	}
	if len(e.st.finished) != 1 || e.st.finished[0].State != "failed" {
		t.Fatalf("finished = %+v", e.st.finished)
	}
	if len(rw.calls) != 0 {
		t.Fatalf("cursor reset after a failed run: %v", rw.calls)
	}
}

func TestTransientListErrorsAreRetried(t *testing.T) {
	e := newEnv(t)
	e.seed("w1", "w2", "w3")
	e.clk.SetAutoAdvance(true)
	failures := 0
	e.sys.SetFault(func(op fakesys.Op, _ string, _ *connector.WriteRequest) *fakesys.Fault {
		if op == fakesys.OpList && failures < 3 {
			failures++
			return &fakesys.Fault{Err: &connector.Error{Class: connector.ClassRetryable, RetryAfter: 10 * time.Second}}
		}
		return nil
	})
	start := e.clk.Now()
	run, err := e.runner(e.sys, nil).Run(context.Background(), tenant, "sys", "widget")
	if err != nil {
		t.Fatal(err)
	}
	if run.Scanned != 3 || run.InSync != 3 {
		t.Fatalf("run = %+v", run)
	}
	if waited := e.clk.Now().Sub(start); waited < 30*time.Second {
		t.Fatalf("Retry-After not honoured: waited %v", waited)
	}
}

func TestRunRejectsUnknownMembers(t *testing.T) {
	e := newEnv(t)
	r := e.runner(e.sys, nil)
	ctx := context.Background()
	if _, err := r.Run(ctx, tenant, "sys", "unmapped"); err == nil {
		t.Fatal("unmapped member accepted")
	}
	if _, err := r.Run(ctx, "other-tenant", "sys", "widget"); err == nil {
		t.Fatal("member of another tenant accepted")
	}
	noList := reconcile.NewRunner(reconcile.Options{Store: e.st, Intake: e.in, Pipelines: e.set, Clock: e.clk,
		Connectors: connector.Set{"sys": webhookOnly{}}})
	if _, err := noList.Run(ctx, tenant, "sys", "widget"); connector.ClassOf(err) != connector.ClassUnavailable {
		t.Fatalf("err = %v", err)
	}
	if len(e.st.finished) != 0 {
		t.Fatal("rejected runs must not be recorded")
	}
}

func TestCancelledRunIsRecordedAsFailed(t *testing.T) {
	e := newEnv(t)
	e.seed("w1", "w2", "w3", "w4", "w5")
	ctx, cancel := context.WithCancel(context.Background())
	e.sys.SetFault(func(op fakesys.Op, _ string, _ *connector.WriteRequest) *fakesys.Fault {
		if op == fakesys.OpList {
			cancel()
		}
		return nil
	})
	run, err := e.runner(e.sys, nil).Run(ctx, tenant, "sys", "widget")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	if len(e.st.finished) != 1 || e.st.finished[0].State != "failed" || run.State != "failed" {
		t.Fatalf("finished = %+v", e.st.finished)
	}
}

type webhookOnly struct{}

func (webhookOnly) ID() string   { return "sys" }
func (webhookOnly) Kind() string { return "webhook" }
func (webhookOnly) Capabilities() connector.Capabilities {
	return connector.Capabilities{Webhooks: true}
}

func counterValue(c prometheus.Collector) float64 {
	ch := make(chan prometheus.Metric, 1)
	c.Collect(ch)
	var d dto.Metric
	if err := (<-ch).Write(&d); err != nil {
		panic(err)
	}
	return d.GetCounter().GetValue()
}

// The run start that separates "linked before the run" from "linked during
// the run" is taken from the store's clock, the clock that stamps links. A
// process clock behind the database must not hide a missing record.
func TestMissingDetectionUsesStoreClock(t *testing.T) {
	e := newEnv(t)
	e.seed("w1", "w2")
	e.sys.Delete("widget", "w2")
	behind := testkit.NewFakeClock(e.clk.Now().Add(-2 * time.Minute))
	r := reconcile.NewRunner(reconcile.Options{
		Store: e.st, Intake: e.in, Connectors: connector.Set{"sys": listOnly{e.sys}}, Pipelines: e.set,
		Clock: behind, Metrics: e.m, IDs: e.ids, Owner: "node-a",
	})
	run, err := r.Run(context.Background(), tenant, "sys", "widget")
	if err != nil {
		t.Fatal(err)
	}
	if run.MissingInSource != 1 || run.InSync != 1 {
		t.Fatalf("run = %+v, want w2 reported missing despite the process clock lagging the store", run)
	}
}

// A run of a connection without a usable credential is not started:
// nothing is listed and no run is recorded, and the error says why
// (NotRunError). A token failure during a run is not retried and stops it.
func TestRunOfParkedConnectionIsNotStarted(t *testing.T) {
	e := newEnv(t)
	e.seed("w1")
	tr := connstate.New(connstate.Options{})
	r := reconcile.NewRunner(reconcile.Options{
		Store: e.st, Intake: e.in, Connectors: connector.Set{"sys": e.sys}, Pipelines: e.set,
		Clock: e.clk, Metrics: e.m, IDs: e.ids, Owner: "node-a", Authorization: tr,
	})
	lists := 0
	missing := &connector.Error{Class: connector.ClassRetryable, Connection: "sys", Op: "list",
		Err: &connector.Error{Class: connector.ClassAuth, Connection: "sys", Op: "oauth_token", Message: "no credential stored", AuthorizationRequired: true}}
	e.sys.SetFault(func(op fakesys.Op, _ string, _ *connector.WriteRequest) *fakesys.Fault {
		if op == fakesys.OpList {
			lists++
			return &fakesys.Fault{Err: missing}
		}
		return nil
	})
	before := len(e.st.ReconcileRuns())
	run, err := r.Run(context.Background(), tenant, "sys", "widget")
	if err == nil || !connector.IsAuthorizationRequired(err) || lists != 1 {
		t.Fatalf("first run: %+v %v after %d lists, want one list and an authorization error", run, err, lists)
	}
	if _, ok := tr.Parked("sys"); !ok {
		t.Fatal("the token failure did not park the connection")
	}
	run, err = r.Run(context.Background(), tenant, "sys", "widget")
	var notRun *reconcile.NotRunError
	if !errors.As(err, &notRun) || run != nil || notRun.Connection != "sys" || !strings.Contains(err.Error(), "no credential stored") {
		t.Fatalf("parked run: %+v %v", run, err)
	}
	if lists != 1 {
		t.Fatalf("%d lists: a parked connection was contacted", lists)
	}
	if got := len(e.st.ReconcileRuns()); got != before+1 {
		t.Fatalf("%d runs recorded, want only the interrupted first one", got-before)
	}
}

// A connection parked by another process while this process's cached view
// is still "usable": the run looks up the token before it records anything,
// so it is not run (NotRunError) instead of starting and being recorded as
// a failed run when its first List fails for lack of a credential.
func TestRunWithStaleViewProbesTheCredentialFirst(t *testing.T) {
	e := newEnv(t)
	e.seed("w1")
	probeErr := error(&connector.Error{Class: connector.ClassAuth, Connection: "sys", Op: "oauth_token",
		Message: "connection requires authorization: refresh token rejected by the provider (invalid_grant)", AuthorizationRequired: true})
	tr := connstate.New(connstate.Options{Durable: []string{"sys"},
		Probe: func(context.Context, string) error { return probeErr }})
	r := reconcile.NewRunner(reconcile.Options{
		Store: e.st, Intake: e.in, Connectors: connector.Set{"sys": e.sys}, Pipelines: e.set,
		Clock: e.clk, Metrics: e.m, IDs: e.ids, Owner: "node-a", Authorization: tr,
	})
	lists := 0
	e.sys.SetFault(func(op fakesys.Op, _ string, _ *connector.WriteRequest) *fakesys.Fault {
		if op == fakesys.OpList {
			lists++
		}
		return nil
	})
	before := len(e.st.ReconcileRuns())
	run, err := r.Run(context.Background(), tenant, "sys", "widget")
	var notRun *reconcile.NotRunError
	if !errors.As(err, &notRun) || run != nil || !strings.Contains(err.Error(), "invalid_grant") {
		t.Fatalf("run with a stale view: %+v %v", run, err)
	}
	if lists != 0 || len(e.st.ReconcileRuns()) != before {
		t.Fatalf("%d lists and %d runs recorded for a connection without a usable credential", lists, len(e.st.ReconcileRuns())-before)
	}
	// A transient token failure is not a reason to skip: the run starts and
	// meets it with its own retry policy.
	probeErr = &connector.Error{Class: connector.ClassRetryable, Connection: "sys", Op: "oauth_token", Message: "token endpoint returned 503"}
	tr2 := connstate.New(connstate.Options{Durable: []string{"sys"}, Probe: func(context.Context, string) error { return probeErr }})
	r2 := reconcile.NewRunner(reconcile.Options{
		Store: e.st, Intake: e.in, Connectors: connector.Set{"sys": e.sys}, Pipelines: e.set,
		Clock: e.clk, Metrics: e.m, IDs: e.ids, Owner: "node-a", Authorization: tr2,
	})
	if run, err := r2.Run(context.Background(), tenant, "sys", "widget"); err != nil || run == nil || lists != 1 {
		t.Fatalf("run after a transient probe failure: %+v %v (%d lists)", run, err, lists)
	}
}
