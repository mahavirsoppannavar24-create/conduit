package capture_test

import (
	"context"
	"math/rand/v2"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/conduitsync/conduit/internal/capture"
	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/intake"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/store/pgstore"
	"github.com/conduitsync/conduit/internal/testkit"
	"github.com/conduitsync/conduit/internal/testkit/fakesys"
)

// startWidgetCreate puts a create intent for the sys/widget member in state
// UNKNOWN on a new entity (introduced by a gadget record), as the engine
// leaves it after a send whose outcome was lost. It returns a function that
// settles the intent as applied.
func startWidgetCreate(t *testing.T, st store.Store, in *intake.Intake, now func() time.Time) (settle func()) {
	t.Helper()
	ctx := context.Background()
	var entity store.EntityID
	err := st.WithIntake(ctx, func(tx store.IntakeTx) error {
		res, err := in.Observe(tx, "sys", connector.Record{ObjectType: "gadget", ID: "g0", Version: 1,
			Data: map[string]any{"name": "G0"}}, store.OriginPoll, "test")
		if err == nil && res.Entity != nil {
			entity = *res.Entity
		}
		return err
	})
	if err != nil || entity == (store.EntityID{}) {
		t.Fatalf("observe origin record: %v", err)
	}
	ls, err := st.ClaimEntities(ctx, "engine", 10, time.Minute)
	if err != nil || len(ls) != 1 || ls[0].Entity != entity {
		t.Fatalf("claim entity: %v %+v", err, ls)
	}
	l := ls[0]
	intent := &store.Intent{
		ID: testkit.NewSeqIDs(99).New(), Tenant: tenant, Entity: entity, Connection: "sys", ObjectType: "widget",
		Kind: store.IntentCreate, LaneSeq: 1, State: store.IntentUnknown, Fence: l.Fence,
		Patch: []store.PatchOp{{Path: "name", Value: []byte(`"G0"`)}}, Fields: []string{"name"},
		NextAttemptAt: now(), SentAt: now(),
	}
	if err := st.WithEntity(ctx, l, func(tx store.EntityTx) error { return tx.InsertIntent(intent) }); err != nil {
		t.Fatal(err)
	}
	if err := st.ReleaseEntity(ctx, l, time.Time{}); err != nil {
		t.Fatal(err)
	}
	return func() {
		t.Helper()
		ls, err := st.ClaimEntities(ctx, "engine", 10, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		var lease *store.Lease
		for i := range ls {
			if ls[i].Entity == entity {
				lease = &ls[i]
			}
		}
		if lease == nil {
			// Released with nothing due: enqueue it as a capture would.
			if err := st.WithIntake(ctx, func(tx store.IntakeTx) error { return tx.EnqueueEntity(entity, tenant, now()) }); err != nil {
				t.Fatal(err)
			}
			if ls, err = st.ClaimEntities(ctx, "engine", 10, time.Minute); err != nil || len(ls) == 0 {
				t.Fatalf("claim entity: %v", err)
			}
			lease = &ls[0]
		}
		applied := *intent
		applied.State, applied.Fence, applied.ResultExternalID = store.IntentApplied, lease.Fence, "w-created"
		if err := st.WithEntity(ctx, *lease, func(tx store.EntityTx) error {
			return tx.TransitionIntent(&applied, store.IntentUnknown)
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.ReleaseEntity(ctx, *lease, time.Time{}); err != nil {
			t.Fatal(err)
		}
	}
}

// A record whose identity resolution intake defers (a create in its member
// is unverified) is read again only after CreateDeferral, not on every
// completion: the deferral re-enqueue made inside the fetch commit must not
// be mistaken for a hint that arrived during the read.
func TestFetcherDeferredIdentityWaitsForCreateDeferral(t *testing.T) {
	e := newEnv(t)
	hf := &hookedFetcher{System: e.sys}
	settle := startWidgetCreate(t, e.st, e.in, e.clk.Now)
	e.sys.Put("widget", "w7", map[string]any{"name": "Unmatched", "code": "C-w7"})
	e.enqueue("sys", "widget", "w7", capture.ReasonWebhook, false)
	f := e.fetcher(connector.Set{"sys": hf})

	if n := e.step(f); n != 1 {
		t.Fatalf("claimed %d", n)
	}
	if n := len(e.eventsFor("sys", "widget", "w7")); n != 0 {
		t.Fatalf("deferred record produced %d events", n)
	}
	for i := 0; i < 3; i++ {
		if n := e.step(f); n != 0 {
			t.Fatalf("deferred task claimed again at once (round %d)", i)
		}
	}
	e.clk.Advance(intake.DefaultCreateDeferral - time.Second)
	if n := e.step(f); n != 0 {
		t.Fatal("deferred task claimed before CreateDeferral elapsed")
	}
	e.clk.Advance(time.Second)
	// Still unverified: deferred again, by the full deferral.
	ts := claimAttempts(t, e)
	if len(ts) != 1 || ts[0].Reason != intake.ReasonDeferredIdentity || ts[0].Attempts != 0 {
		t.Fatalf("deferred task = %+v", ts)
	}
	e.clk.Advance(time.Second) // the peek lease lapses
	if n := e.step(f); n != 1 {
		t.Fatal("deferred task not claimable after CreateDeferral")
	}
	e.clk.Advance(intake.DefaultCreateDeferral - time.Second)
	if n := e.step(f); n != 0 {
		t.Fatal("second deferral not honoured")
	}
	if n := len(hf.callLog()); n != 2 {
		t.Fatalf("%d provider reads during the in-flight window, want 2 (one per deferral)", n)
	}

	// The create settles; the next read resolves the record (widget is an
	// origin member, so it introduces an entity).
	settle()
	e.clk.Advance(time.Second)
	if n := e.step(f); n != 1 {
		t.Fatal("task not claimed after the second deferral")
	}
	evs := e.eventsFor("sys", "widget", "w7")
	if len(evs) != 1 || evs[0].Origin != store.OriginPoll || evs[0].Causation != "fetch:"+intake.ReasonDeferredIdentity {
		t.Fatalf("events = %+v", evs)
	}
	if n := e.pendingFetches(); n != 0 {
		t.Fatalf("%d tasks left", n)
	}
}

// A hint that arrives while a deferred record is being read still re-arms
// the task at once: the record changed, so the deferral is re-evaluated on
// the new state.
func TestFetcherDeferredIdentityHonoursHintDuringRead(t *testing.T) {
	e := newEnv(t)
	hf := &hookedFetcher{System: e.sys}
	startWidgetCreate(t, e.st, e.in, e.clk.Now)
	e.sys.Put("widget", "w7", map[string]any{"name": "Unmatched", "code": "C-w7"})
	e.enqueue("sys", "widget", "w7", capture.ReasonWebhook, false)
	first := true
	hf.after = func([]string) {
		if first {
			first = false
			e.enqueue("sys", "widget", "w7", capture.ReasonWebhook, false)
		}
	}
	f := e.fetcher(connector.Set{"sys": hf})
	e.step(f)
	if n := e.step(f); n != 1 {
		t.Fatal("hint received during the read did not re-arm the task")
	}
	// The second read was not interrupted by a hint: back to the deferral.
	if n := e.step(f); n != 0 {
		t.Fatal("deferral lost after the re-armed read")
	}
	e.clk.Advance(intake.DefaultCreateDeferral)
	if n := e.step(f); n != 1 {
		t.Fatal("deferred task not claimable after CreateDeferral")
	}
}

// The same property against PostgreSQL: CompleteFetch deletes the task and
// the deferral re-creates it in the same transaction, due later.
func TestFetcherDeferredIdentityPostgres(t *testing.T) {
	db := testkit.NewDB(t)
	ctx := context.Background()
	st, err := pgstore.Open(ctx, db.Pool, pgstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	e := newEnv(t) // pipelines only; the clock below is real
	clk := clock.Real{}
	ids := testkit.NewSeqIDs(31)
	const deferral = 800 * time.Millisecond
	sys := fakesys.New(fakesys.Options{ID: "sys", ObjectTypes: []string{"widget", "gadget"}, Clock: clk})
	hf := &hookedFetcher{System: sys}
	conns := connector.Set{"sys": hf}
	in := intake.New(intake.Options{Pipelines: e.set, IDs: ids, Clock: clk, Connectors: conns, CreateDeferral: deferral})
	startWidgetCreate(t, st, in, clk.Now)
	sys.Put("widget", "w7", map[string]any{"name": "Unmatched", "code": "C-w7"})
	if err := st.WithIntake(ctx, func(tx store.IntakeTx) error {
		return tx.EnqueueFetch(store.RecordKey{Connection: "sys", ObjectType: "widget", ExternalID: "w7"}, tenant, time.Time{}, capture.ReasonWebhook, false)
	}); err != nil {
		t.Fatal(err)
	}
	f := capture.NewFetcher(capture.FetcherOptions{Store: st, Intake: in, Connectors: conns, Clock: clk,
		Owner: "node-a", LeaseTTL: time.Minute, IDs: ids, Rand: rand.New(rand.NewPCG(1, 2))})
	start := time.Now()
	if n, err := f.Step(ctx); err != nil || n != 1 {
		t.Fatalf("step: %d %v", n, err)
	}
	n, err := f.Step(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 && time.Since(start) < deferral {
		t.Fatalf("deferred task claimed again %v after the first read, before the deferral", time.Since(start))
	}
	time.Sleep(time.Until(start.Add(deferral + 200*time.Millisecond)))
	ts, err := st.ClaimFetches(ctx, "peek", 10, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(ts) != 1 || ts[0].Reason != intake.ReasonDeferredIdentity || ts[0].Attempts != 0 {
		t.Fatalf("tasks after the deferral = %+v", ts)
	}
	if n := len(hf.callLog()); n != 1 {
		t.Fatalf("%d provider reads, want 1", n)
	}
}

// slowFetcher advances the fake clock on every read, as a rate-limited
// provider does, and lets a takeover node claim whatever has expired while
// the read was in progress.
type slowFetcher struct {
	*fakesys.System
	clk      *testkit.FakeClock
	perRead  time.Duration
	reads    []string
	takeover func() []store.FetchTask
	stolen   []string
}

func (s *slowFetcher) MaxFetchBatch() int { return 1 }

func (s *slowFetcher) Fetch(ctx context.Context, objectType string, ids []string) ([]connector.Record, error) {
	s.reads = append(s.reads, ids...)
	s.clk.Advance(s.perRead)
	if s.takeover != nil {
		for _, t := range s.takeover() {
			s.stolen = append(s.stolen, t.Key.ExternalID)
		}
	}
	return s.System.Fetch(ctx, objectType, ids)
}

// A batch longer than its lease must not read records whose lease will have
// lapsed by the time the read ends: another node would re-claim and read
// them too, and this node's commit would be fenced.
func TestFetcherReadsOnlyWithinTheLease(t *testing.T) {
	e := newEnv(t)
	const ttl, perRead = time.Minute, 20 * time.Second
	sf := &slowFetcher{System: e.sys, clk: e.clk, perRead: perRead}
	ids := []string{"w1", "w2", "w3", "w4", "w5"}
	for _, id := range ids {
		e.sys.Put("widget", id, map[string]any{"name": id, "code": "C-" + id})
		e.enqueue("sys", "widget", id, capture.ReasonWebhook, false)
	}
	inStep := true
	sf.takeover = func() []store.FetchTask {
		if !inStep {
			return nil
		}
		ts, err := e.st.ClaimFetches(context.Background(), "node-b", 10, ttl)
		if err != nil {
			t.Error(err)
		}
		return ts
	}
	f := capture.NewFetcher(capture.FetcherOptions{
		Store: e.st, Intake: e.in, Connectors: connector.Set{"sys": sf}, Clock: e.clk, Owner: "node-a",
		LeaseTTL: ttl, Metrics: e.m, IDs: e.ids, Rand: rand.New(rand.NewPCG(1, 2)),
		RequestTimeout: func(string) time.Duration { return perRead },
	})
	if n := e.step(f); n != 5 {
		t.Fatalf("claimed %d", n)
	}
	inStep = false
	if len(sf.stolen) != 0 {
		t.Fatalf("leases lapsed during the batch; another node re-claimed %v", sf.stolen)
	}
	if v := metricValue(e.m.FencedCommits.WithLabelValues("fetch")); v != 0 {
		t.Fatalf("%v fenced commits", v)
	}
	// Two reads fit in the lease (0-20 s, 20-40 s; a third would end at
	// 60 s with nothing left for the commit). The rest stay leased untouched.
	if want := []string{"w1", "w2"}; !reflect.DeepEqual(sf.reads, want) {
		t.Fatalf("reads = %v, want %v", sf.reads, want)
	}
	if n := e.step(f); n != 0 {
		t.Fatal("unread tasks were released before their lease expired")
	}
	// After the lease lapses the remaining tasks are claimed and read once.
	for i := 0; i < 5 && e.pendingFetches() > 0; i++ {
		e.clk.Advance(ttl)
		e.step(f)
	}
	got := append([]string(nil), sf.reads...)
	sort.Strings(got)
	if !reflect.DeepEqual(got, ids) {
		t.Fatalf("reads = %v, want each of %v exactly once", sf.reads, ids)
	}
	for _, id := range ids {
		if n := len(e.eventsFor("sys", "widget", id)); n != 1 {
			t.Fatalf("%s: %d events", id, n)
		}
	}
}

// A request timeout longer than the lease still makes progress: the first
// read of every batch starts.
func TestFetcherLeaseBudgetAlwaysStartsOneRead(t *testing.T) {
	e := newEnv(t)
	sf := &slowFetcher{System: e.sys, clk: e.clk, perRead: time.Second}
	for _, id := range []string{"w1", "w2"} {
		e.sys.Put("widget", id, map[string]any{"name": id, "code": "C-" + id})
		e.enqueue("sys", "widget", id, capture.ReasonWebhook, false)
	}
	f := capture.NewFetcher(capture.FetcherOptions{
		Store: e.st, Intake: e.in, Connectors: connector.Set{"sys": sf}, Clock: e.clk, Owner: "node-a",
		LeaseTTL: 10 * time.Second, Metrics: e.m, IDs: e.ids,
		RequestTimeout: func(string) time.Duration { return time.Minute },
	})
	e.step(f)
	if !reflect.DeepEqual(sf.reads, []string{"w1"}) {
		t.Fatalf("reads = %v", sf.reads)
	}
}

// fillEntityBacklog makes n entities due for tenant by capturing gadget
// records.
func (e *env) fillEntityBacklog(n int) {
	e.t.Helper()
	for i := 0; i < n; i++ {
		err := e.st.WithIntake(context.Background(), func(tx store.IntakeTx) error {
			_, err := e.in.Observe(tx, "sys", connector.Record{ObjectType: "gadget", ID: "backlog-" + string(rune('a'+i)),
				Version: 1, Data: map[string]any{"name": "x"}}, store.OriginPoll, "test")
			return err
		})
		if err != nil {
			e.t.Fatal(err)
		}
	}
}

func (e *env) drainEntityWork() {
	e.t.Helper()
	ctx := context.Background()
	ls, err := e.st.ClaimEntities(ctx, "engine", 1000, time.Minute)
	if err != nil {
		e.t.Fatal(err)
	}
	for _, l := range ls {
		if err := e.st.ReleaseEntity(ctx, l, time.Time{}); err != nil {
			e.t.Fatal(err)
		}
	}
}

// While a tenant's entity work is above the high watermark, its hints are
// not fetched: they stay queued as due fetch tasks until the webhook ingress
// threshold rejects further deliveries. Fetching resumes at the low
// watermark.
func TestFetcherPausesWithEntityBacklog(t *testing.T) {
	e := newEnv(t)
	hf := &hookedFetcher{System: e.sys}
	gate := capture.NewGate(e.st, config.Backpressure{HighWatermark: 3, LowWatermark: 1, IngressRejectAt: 4}, e.clk, e.m)
	gate.Track(tenant)
	f := capture.NewFetcher(capture.FetcherOptions{
		Store: e.st, Intake: e.in, Connectors: connector.Set{"sys": hf}, Clock: e.clk, Owner: "node-a",
		LeaseTTL: fetchTTL, Metrics: e.m, IDs: e.ids, Gate: gate,
	})
	ctx := context.Background()
	e.fillEntityBacklog(3)
	if err := gate.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if !gate.Paused(tenant) {
		t.Fatal("tenant not paused at the high watermark")
	}
	for _, id := range []string{"w1", "w2", "w3", "w4"} {
		e.sys.Put("widget", id, map[string]any{"name": id, "code": "C-" + id})
		e.enqueue("sys", "widget", id, capture.ReasonWebhook, false)
	}
	if n := e.step(f); n != 0 {
		t.Fatalf("paused fetcher claimed %d tasks", n)
	}
	if n := len(hf.callLog()); n != 0 {
		t.Fatalf("paused fetcher read %d times from the provider", n)
	}
	_ = gate.Refresh(ctx)
	if !gate.RejectIngress(tenant) {
		t.Fatal("queued hints did not reach the ingress threshold")
	}

	e.drainEntityWork()
	_ = gate.Refresh(ctx)
	if gate.Paused(tenant) {
		t.Fatal("fetchers still paused after the entity backlog drained")
	}
	if n := e.step(f); n != 4 {
		t.Fatalf("resumed fetcher claimed %d", n)
	}
	if n := e.pendingFetches(); n != 0 {
		t.Fatalf("%d tasks left", n)
	}
	_ = gate.Refresh(ctx)
	if gate.RejectIngress(tenant) {
		t.Fatal("ingress still rejected after the fetch queue drained")
	}
}

// A gate with no tenant paused does not delay fetching: a hint enqueued after
// the last backlog read (which saw no due fetches) is claimed by the next
// step, without waiting for the gate's next refresh.
func TestFetcherWithUnpausedGateClaimsNewHintsAtOnce(t *testing.T) {
	e := newEnv(t)
	hf := &hookedFetcher{System: e.sys}
	gate := capture.NewGate(e.st, config.Backpressure{HighWatermark: 3, LowWatermark: 1, IngressRejectAt: 4}, e.clk, e.m)
	gate.Track(tenant)
	f := capture.NewFetcher(capture.FetcherOptions{
		Store: e.st, Intake: e.in, Connectors: connector.Set{"sys": hf}, Clock: e.clk, Owner: "node-a",
		LeaseTTL: fetchTTL, Metrics: e.m, IDs: e.ids, Gate: gate,
	})
	if err := gate.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if b, at := gate.Backlog(tenant); at.IsZero() || b.DueFetches != 0 {
		t.Fatalf("backlog = %+v at %v, want a read with no due fetches", b, at)
	}
	e.sys.Put("widget", "w1", map[string]any{"name": "w1", "code": "C-w1"})
	e.enqueue("sys", "widget", "w1", capture.ReasonWebhook, false)
	if n := e.step(f); n != 1 {
		t.Fatalf("claimed %d, want the new hint at once", n)
	}
	if got := hf.callLog(); !reflect.DeepEqual(got, [][]string{{"w1"}}) {
		t.Fatalf("reads = %v", got)
	}
}

// With several tenants, a paused tenant's tasks claimed alongside another
// tenant's are left leased (still due, still counted) while the other
// tenant's tasks are fetched.
func TestFetcherHoldsPausedTenantTasksInMixedBatch(t *testing.T) {
	e := newEnv(t)
	hf := &hookedFetcher{System: e.sys}
	const other = "other-tenant"
	gate := capture.NewGate(e.st, config.Backpressure{HighWatermark: 2, LowWatermark: 0, IngressRejectAt: 100}, e.clk, e.m)
	gate.Track(tenant, other)
	f := capture.NewFetcher(capture.FetcherOptions{
		Store: e.st, Intake: e.in, Connectors: connector.Set{"sys": hf}, Clock: e.clk, Owner: "node-a",
		LeaseTTL: fetchTTL, Metrics: e.m, IDs: e.ids, Gate: gate,
	})
	ctx := context.Background()
	e.fillEntityBacklog(2)
	e.sys.Put("widget", "w1", map[string]any{"name": "w1", "code": "C-w1"})
	e.sys.Put("gadget", "g1", map[string]any{"name": "g1"})
	e.enqueue("sys", "widget", "w1", capture.ReasonWebhook, false)
	if err := e.st.WithIntake(ctx, func(tx store.IntakeTx) error {
		return tx.EnqueueFetch(store.RecordKey{Connection: "sys", ObjectType: "gadget", ExternalID: "g1"}, other, e.clk.Now(), capture.ReasonWebhook, false)
	}); err != nil {
		t.Fatal(err)
	}
	if err := gate.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if !gate.Paused(tenant) || gate.Paused(other) {
		t.Fatal("unexpected gate state")
	}
	if n := e.step(f); n != 2 {
		t.Fatalf("claimed %d", n)
	}
	if got := hf.callLog(); !reflect.DeepEqual(got, [][]string{{"g1"}}) {
		t.Fatalf("reads = %v, want only the unpaused tenant's", got)
	}
	b, err := e.st.Backlog(ctx, tenant)
	if err != nil || b.DueFetches != 1 {
		t.Fatalf("held task not counted as due: %+v %v", b, err)
	}
	if n := e.step(f); n != 0 {
		t.Fatal("held task claimed again before its lease expired")
	}
}
