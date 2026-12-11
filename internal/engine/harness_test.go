package engine

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/conduitsync/conduit/internal/canon"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/telemetry"
	"github.com/conduitsync/conduit/internal/testkit"
	"github.com/conduitsync/conduit/internal/testkit/fakesys"
	"github.com/conduitsync/conduit/internal/testkit/memstore"
)

const testSchemaYAML = `
apiVersion: conduit/v1
kind: CanonicalSchema
version: 1
entities:
  client:
    fields:
      name:   {type: string, required: true}
      domain: {type: string}
`

// The source member (crm) only feeds canonical state; the target member
// (tgt) is created and updated by the engine. The target has an identity
// marker and a natural key, so every create mechanism can be exercised.
const testPipelineYAML = `
apiVersion: conduit/v1
kind: Pipeline
name: clients
tenant: t1
version: 1
entity: client
members:
  - connection: crm
    object: companies
    origin: true
    identity: {path: conduit_id}
    fields:
      - {field: name, path: name, direction: in}
      - {field: domain, path: domain, direction: in}
  - connection: tgt
    object: task
    create: {}
    identity: {path: conduit_id}
    match: [{key: name, field: name}]
    fields:
      - {field: name, path: name}
      - {field: domain, path: domain}
`

const (
	testTTL     = 90 * time.Second
	testMargin  = 20 * time.Second
	testTimeout = 30 * time.Second
	testSettle  = 10 * time.Second
	tgtObject   = "task"
	crmObject   = "companies"
)

type env struct {
	t        *testing.T
	ctx      context.Context
	clk      *testkit.FakeClock
	ids      *testkit.SeqIDs
	mem      *memstore.Store
	spy      *spyStore
	crm      *fakesys.System
	tgt      *fakesys.System
	tgtConn  *interceptConn
	set      *mapping.Set
	pipeline *mapping.Pipeline
	fetched  []store.FetchTask
}

type envOpts struct {
	mode      connector.CreateIdempotency
	lookupLag time.Duration
}

func newEnv(t *testing.T, o envOpts) *env {
	t.Helper()
	if o.mode == "" {
		o.mode = connector.CreateUpsert
	}
	schema, err := canon.ParseSchema([]byte(testSchemaYAML))
	if err != nil {
		t.Fatal(err)
	}
	p, err := mapping.CompilePipeline(schema, []byte(testPipelineYAML))
	if err != nil {
		t.Fatal(err)
	}
	set, err := mapping.NewSet(schema, []*mapping.Pipeline{p})
	if err != nil {
		t.Fatal(err)
	}
	clk := testkit.NewFakeClock(time.Time{})
	ids := testkit.NewSeqIDs(7)
	mem := memstore.New(clk, ids)
	e := &env{
		t: t, ctx: context.Background(), clk: clk, ids: ids, mem: mem, spy: newSpyStore(mem),
		crm: fakesys.New(fakesys.Options{ID: "crm", ObjectTypes: []string{crmObject}, Create: connector.CreateUpsert, Clock: clk, SettleDelay: testSettle}),
		tgt: fakesys.New(fakesys.Options{ID: "tgt", ObjectTypes: []string{tgtObject}, Create: o.mode, Clock: clk,
			SettleDelay: testSettle, LookupLag: o.lookupLag}),
		set: set, pipeline: p,
	}
	e.tgtConn = &interceptConn{System: e.tgt}
	return e
}

func (e *env) connectors() connector.Set {
	return connector.Set{"crm": e.crm, "tgt": e.tgtConn}
}

func (e *env) options(owner string, hook Hook) Options {
	return Options{
		Store: e.spy, Reducer: &testReducer{ids: e.ids}, Connectors: e.connectors(), Pipelines: e.set,
		Clock: e.clk, IDs: e.ids, Rand: rand.New(rand.NewPCG(1, 2)), Owner: owner,
		Workers: config.Workers{Entity: 4, LeaseTTL: config.Duration{D: testTTL}, RenewMargin: config.Duration{D: testMargin},
			ClaimBatch: 8, TurnEvents: 64, LaneParallelism: 1, IdlePoll: config.Duration{D: 20 * time.Millisecond}},
		Intents: config.Intents{BackoffBase: config.Duration{D: time.Second}, BackoffMax: config.Duration{D: 15 * time.Minute},
			MaxAttempts: 5, DependencyRecheck: config.Duration{D: 5 * time.Minute}},
		RequestTimeout: func(string) time.Duration { return testTimeout },
		Hook:           hook,
		Metrics:        telemetry.NewTestMetrics(),
	}
}

func (e *env) worker(owner string, hook Hook, mods ...func(*Options)) *Worker {
	e.t.Helper()
	o := e.options(owner, hook)
	for _, m := range mods {
		m(&o)
	}
	w, err := New(o)
	if err != nil {
		e.t.Fatal(err)
	}
	return w
}

// seed creates an entity with a linked source record and the source's
// observation, as intake would.
func (e *env) seed(name, domain string) store.EntityID {
	e.t.Helper()
	id := e.ids.New()
	extID := "c-" + id.String()[:8]
	rec := e.crm.Put(crmObject, extID, map[string]any{"name": name, "domain": domain})
	err := e.mem.WithIntake(e.ctx, func(tx store.IntakeTx) error {
		if err := tx.CreateEntity(&store.Entity{ID: id, Tenant: "t1", Type: "client", Pipeline: "clients", State: store.EntityActive,
			SchemaVersion: 1, MappingVersion: 1, Fields: map[string]json.RawMessage{}}); err != nil {
			return err
		}
		key := store.RecordKey{Connection: "crm", ObjectType: crmObject, ExternalID: extID}
		if _, err := tx.InsertLink(&store.Link{Key: key, Entity: id, Tenant: "t1", Shadow: store.Shadow{}, Origin: store.LinkObserved}); err != nil {
			return err
		}
		return tx.AppendEvent(observedEvent(id, key, rec, store.OriginPoll))
	})
	if err != nil {
		e.t.Fatal(err)
	}
	return id
}

func observedEvent(id store.EntityID, key store.RecordKey, rec connector.Record, origin store.Origin) *store.Event {
	ev := &store.Event{Tenant: "t1", Entity: id, Key: key, Kind: store.EventObserved, Origin: origin,
		Version: rec.Version, ModifiedAt: rec.ModifiedAt, PayloadSchema: 1, Payload: json.RawMessage("null")}
	if rec.Deleted {
		ev.Kind = store.EventDeleted
	} else {
		ev.Payload = mapping.MustCanonicalJSON(rec.Data)
	}
	return ev
}

// crmEdit changes a source field and records the observation.
func (e *env) crmEdit(id store.EntityID, path string, v any) {
	e.t.Helper()
	l := e.linkOf(id, "crm", crmObject)
	if l == nil {
		e.t.Fatal("no crm link")
	}
	rec, err := e.crm.Set(crmObject, l.Key.ExternalID, path, v)
	if err != nil {
		e.t.Fatal(err)
	}
	e.observe(id, l.Key, rec)
}

// observe appends an observation of a linked record, as intake would after
// a webhook-triggered fetch.
func (e *env) observe(id store.EntityID, key store.RecordKey, rec connector.Record) {
	e.t.Helper()
	if err := e.mem.WithIntake(e.ctx, func(tx store.IntakeTx) error {
		return tx.AppendEvent(observedEvent(id, key, rec, store.OriginWebhook))
	}); err != nil {
		e.t.Fatal(err)
	}
}

// intakeLinkByMarker links a target record to the entity named by its
// identity marker and appends its observation (intake step 6).
func (e *env) intakeLinkByMarker(id store.EntityID, rec connector.Record) {
	e.t.Helper()
	key := store.RecordKey{Connection: "tgt", ObjectType: tgtObject, ExternalID: rec.ID}
	if err := e.mem.WithIntake(e.ctx, func(tx store.IntakeTx) error {
		if _, err := tx.InsertLink(&store.Link{Key: key, Entity: id, Tenant: "t1", Shadow: store.Shadow{}, Origin: store.LinkObserved}); err != nil {
			return err
		}
		return tx.AppendEvent(observedEvent(id, key, rec, store.OriginWebhook))
	}); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) linkOf(id store.EntityID, conn, obj string) *store.Link {
	for _, l := range e.mem.AllLinks() {
		if l.Entity == id && l.Key.Connection == conn && l.Key.ObjectType == obj {
			return l
		}
	}
	return nil
}

func (e *env) laneIntents(id store.EntityID) []*store.Intent {
	var out []*store.Intent
	for _, in := range e.mem.AllIntents() {
		if in.Entity == id && in.Connection == "tgt" {
			out = append(out, in)
		}
	}
	return out
}

func (e *env) lastIntent(id store.EntityID) *store.Intent {
	e.t.Helper()
	ins := e.laneIntents(id)
	if len(ins) == 0 {
		e.t.Fatal("no intents in target lane")
	}
	return ins[len(ins)-1]
}

func (e *env) intent(uid uuid.UUID) *store.Intent {
	e.t.Helper()
	for _, in := range e.mem.AllIntents() {
		if in.ID == uid {
			return in
		}
	}
	e.t.Fatalf("intent %s not found", uid)
	return nil
}

func (e *env) deadLetters(kind store.DeadLetterKind) []*store.DeadLetter {
	var out []*store.DeadLetter
	for _, d := range e.mem.DeadLetters() {
		if d.Kind == kind {
			out = append(out, d)
		}
	}
	return out
}

// step runs one Step and fails the test on any error.
func (e *env) step(w *Worker) int {
	e.t.Helper()
	n, err := w.Step(e.ctx)
	if err != nil {
		e.t.Fatalf("step: %v", err)
	}
	return n
}

// drainFetches stands in for the capture fetcher: it completes fetch tasks
// without observing anything and remembers them for assertions.
func (e *env) drainFetches() {
	e.t.Helper()
	tasks, err := e.mem.ClaimFetches(e.ctx, "test-fetcher", 100, time.Minute)
	if err != nil {
		e.t.Fatal(err)
	}
	for _, ft := range tasks {
		if err := e.mem.WithIntake(e.ctx, func(tx store.IntakeTx) error { return tx.CompleteFetch(ft) }); err != nil {
			e.t.Fatal(err)
		}
	}
	e.fetched = append(e.fetched, tasks...)
}

// drive runs w until no entity work remains, moving the fake clock to the
// next due time whenever nothing is claimable.
func (e *env) drive(w *Worker) {
	e.t.Helper()
	for i := 0; i < 500; i++ {
		e.drainFetches()
		if e.step(w) > 0 {
			continue
		}
		if ents, _ := e.mem.PendingWork(); ents == 0 {
			return
		}
		next, ok := e.mem.NextDue()
		if !ok {
			return
		}
		if next.After(e.clk.Now()) {
			e.clk.Set(next)
		} else {
			e.clk.Advance(time.Second)
		}
	}
	e.t.Fatalf("no quiescence after 500 steps: %s", e.mem)
}

// assertConverged checks the end state every crash and recovery test
// requires: exactly one target record, the create APPLIED, a link to that
// record whose shadow equals the record's tracked values, nothing pending.
func (e *env) assertConverged(id store.EntityID) {
	e.t.Helper()
	live := e.tgt.Live(tgtObject)
	if len(live) != 1 {
		e.t.Fatalf("target holds %d records, want 1: %+v", len(live), live)
	}
	rec := live[0]
	var creates []*store.Intent
	for _, in := range e.laneIntents(id) {
		if !in.State.Terminal() {
			e.t.Fatalf("intent %s still %s", in.ID, in.State)
		}
		if in.Kind == store.IntentCreate && in.State != store.IntentSuperseded {
			creates = append(creates, in)
		}
	}
	if len(creates) != 1 || creates[0].State != store.IntentApplied {
		e.t.Fatalf("want one APPLIED create, got %+v", creates)
	}
	if creates[0].ResultExternalID != rec.ID {
		e.t.Fatalf("create result external id %q, record %q", creates[0].ResultExternalID, rec.ID)
	}
	l := e.linkOf(id, "tgt", tgtObject)
	if l == nil || l.Key.ExternalID != rec.ID || l.Deleted {
		e.t.Fatalf("link %+v does not point at live record %s", l, rec.ID)
	}
	m, _ := e.pipeline.Member("tgt", tgtObject)
	nv, err := m.NativeValues(rec.Data)
	if err != nil {
		e.t.Fatal(err)
	}
	for _, p := range m.Paths() {
		sf, ok := l.Shadow[p]
		if !ok || !rawEq(sf.Value, nv[p]) {
			e.t.Fatalf("shadow %s = %s, record has %s", p, sf.Value, nv[p])
		}
	}
	if l.ShadowVersion > rec.Version {
		e.t.Fatalf("shadow version %d ahead of record version %d", l.ShadowVersion, rec.Version)
	}
	for _, in := range e.mem.AllIntents() {
		if !in.State.Terminal() {
			e.t.Fatalf("non-terminal intent %s (%s)", in.ID, in.State)
		}
	}
	if ents, _ := e.mem.PendingWork(); ents != 0 {
		e.t.Fatalf("%d entities still queued", ents)
	}
	if want := (map[string]any{"name": "Acme", "domain": "acme.test"}); rec.Data["name"] != want["name"] || rec.Data["domain"] != want["domain"] {
		e.t.Fatalf("record data %v", rec.Data)
	}
	if rec.Data["conduit_id"] != id.String() {
		e.t.Fatalf("record marker %v, want %s", rec.Data["conduit_id"], id)
	}
}

// ---- spy store ----

var errKilled = errors.New("test: process killed")

type spyCall struct {
	owner, method string
	reached       bool // the call reached the underlying store
	err           error
}

// spyStore records the engine's store calls per lease owner and injects
// process death and renewal failures.
type spyStore struct {
	store.Store
	mu          sync.Mutex
	calls       []spyCall
	renewErr    map[string]error
	killed      map[string]bool
	killInTx    map[string]bool
	renewed     chan string
	outstanding map[string]int
	peak        map[string]int
}

func newSpyStore(s store.Store) *spyStore {
	return &spyStore{Store: s, renewErr: map[string]error{}, killed: map[string]bool{}, killInTx: map[string]bool{},
		renewed: make(chan string, 64), outstanding: map[string]int{}, peak: map[string]int{}}
}

func (s *spyStore) record(owner, method string, reached bool, err error) {
	s.mu.Lock()
	s.calls = append(s.calls, spyCall{owner, method, reached, err})
	s.mu.Unlock()
}

func (s *spyStore) gate(owner string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.killed[owner] {
		return errKilled
	}
	return nil
}

// callsSince returns the calls by owner after index i.
func (s *spyStore) callsSince(owner string, i int) []spyCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []spyCall
	for _, c := range s.calls[i:] {
		if c.owner == owner {
			out = append(out, c)
		}
	}
	return out
}

func (s *spyStore) mark() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}

func (s *spyStore) setRenewErr(owner string, err error) {
	s.mu.Lock()
	s.renewErr[owner] = err
	s.mu.Unlock()
}

// killDuringNextTx makes owner's next entity transaction run and then roll
// back, after which every call by owner fails: a crash before commit.
func (s *spyStore) killDuringNextTx(owner string) {
	s.mu.Lock()
	s.killInTx[owner] = true
	s.mu.Unlock()
}

func (s *spyStore) ClaimEntities(ctx context.Context, owner string, limit int, ttl time.Duration) ([]store.Lease, error) {
	if err := s.gate(owner); err != nil {
		s.record(owner, "ClaimEntities", false, err)
		return nil, err
	}
	ls, err := s.Store.ClaimEntities(ctx, owner, limit, ttl)
	s.record(owner, "ClaimEntities", true, err)
	s.mu.Lock()
	s.outstanding[owner] += len(ls)
	s.peak[owner] = max(s.peak[owner], s.outstanding[owner])
	s.mu.Unlock()
	return ls, err
}

func (s *spyStore) RenewEntity(ctx context.Context, l store.Lease, ttl time.Duration) (store.Lease, error) {
	if err := s.gate(l.Owner); err != nil {
		s.record(l.Owner, "RenewEntity", false, err)
		return l, err
	}
	s.mu.Lock()
	injected := s.renewErr[l.Owner]
	s.mu.Unlock()
	if injected != nil {
		s.record(l.Owner, "RenewEntity", false, injected)
		return l, injected
	}
	out, err := s.Store.RenewEntity(ctx, l, ttl)
	s.record(l.Owner, "RenewEntity", true, err)
	if err == nil {
		select {
		case s.renewed <- l.Owner:
		default:
		}
	}
	return out, err
}

func (s *spyStore) ReleaseEntity(ctx context.Context, l store.Lease, next time.Time) error {
	if err := s.gate(l.Owner); err != nil {
		s.record(l.Owner, "ReleaseEntity", false, err)
		return err
	}
	err := s.Store.ReleaseEntity(ctx, l, next)
	s.record(l.Owner, "ReleaseEntity", true, err)
	if err == nil {
		s.mu.Lock()
		s.outstanding[l.Owner]--
		s.mu.Unlock()
	}
	return err
}

func (s *spyStore) WithEntity(ctx context.Context, l store.Lease, fn func(store.EntityTx) error) error {
	if err := s.gate(l.Owner); err != nil {
		s.record(l.Owner, "WithEntity", false, err)
		return err
	}
	s.mu.Lock()
	kill := s.killInTx[l.Owner]
	delete(s.killInTx, l.Owner)
	s.mu.Unlock()
	if kill {
		err := s.Store.WithEntity(ctx, l, func(tx store.EntityTx) error {
			if err := fn(tx); err != nil {
				return err
			}
			return errKilled // roll back everything fn wrote
		})
		s.mu.Lock()
		s.killed[l.Owner] = true
		s.mu.Unlock()
		s.record(l.Owner, "WithEntity", true, err)
		return errKilled
	}
	err := s.Store.WithEntity(ctx, l, fn)
	s.record(l.Owner, "WithEntity", true, err)
	return err
}

// ---- connector interception ----

// interceptConn wraps the simulated target so a test can run code inside
// Apply, while the request is in flight.
type interceptConn struct {
	*fakesys.System
	mu          sync.Mutex
	beforeApply func(ctx context.Context, req connector.WriteRequest) error
}

func (c *interceptConn) setBeforeApply(f func(ctx context.Context, req connector.WriteRequest) error) {
	c.mu.Lock()
	c.beforeApply = f
	c.mu.Unlock()
}

func (c *interceptConn) Apply(ctx context.Context, req connector.WriteRequest) (connector.WriteResult, error) {
	c.mu.Lock()
	f := c.beforeApply
	c.mu.Unlock()
	if f != nil {
		if err := f(ctx, req); err != nil {
			return connector.WriteResult{}, err
		}
	}
	return c.System.Apply(ctx, req)
}

// ---- faults ----

func classErr(c connector.Class, msg string) error {
	return &connector.Error{Class: c, Connection: "tgt", Op: "apply", Message: msg}
}

// failApply injects err into writes of the given kind, n times (n < 0:
// always). applied makes the provider apply the write before failing.
func failApply(kind connector.WriteKind, n int, applied bool, err error) fakesys.FaultFunc {
	var mu sync.Mutex
	return func(op fakesys.Op, _ string, req *connector.WriteRequest) *fakesys.Fault {
		if op != fakesys.OpApply || req == nil || req.Kind != kind {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		if n == 0 {
			return nil
		}
		n--
		return &fakesys.Fault{Err: err, Applied: applied}
	}
}

func countCalls(s *fakesys.System, op fakesys.Op) int {
	n := 0
	for _, c := range s.Calls() {
		if c.Op == op {
			n++
		}
	}
	return n
}

// stateLog records the intent states seen at hook points.
type stateLog struct {
	mu     sync.Mutex
	states []store.IntentState
	points []HookPoint
}

func (s *stateLog) hook(p HookPoint, _ store.Lease, in *store.Intent) error {
	if in != nil && (p == HookAfterMarkSending || p == HookAfterOutcome) {
		s.mu.Lock()
		s.states = append(s.states, in.State)
		s.points = append(s.points, p)
		s.mu.Unlock()
	}
	return nil
}

func (s *stateLog) get() []store.IntentState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]store.IntentState(nil), s.states...)
}
