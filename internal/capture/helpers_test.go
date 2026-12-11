package capture_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/conduitsync/conduit/internal/canon"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/intake"
	"github.com/conduitsync/conduit/internal/mapping"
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
    match: [{key: code, field: code}]
    fields:
      - {field: name, path: name}
      - {field: code, path: code}
  - connection: sys
    object: gadget
    origin: true
    fields:
      - {field: name, path: name}
  - connection: hook
    object: ticket
    origin: true
    fields:
      - {field: name, path: name}
`

// testStore wraps memstore with dead-letter support in capture
// transactions and failure injection at commit points.
type testStore struct {
	*memstore.Store
	mu   sync.Mutex
	dead []*store.DeadLetter
	// failCommit, when set, is consulted after fn succeeded; a non-nil error
	// rolls the transaction back as a failed commit would.
	failCommit func() error
	// failAdvance, when set, fails AdvanceCursor.
	failAdvance func() error
	// failAppend, when set, is called with the 1-based append count of the
	// transaction and may fail it.
	failAppend func(n int) error
}

type testTx struct {
	store.IntakeTx
	s       *testStore
	pending []*store.DeadLetter
	appends int
}

func (t *testTx) DeadLetter(d *store.DeadLetter) error {
	c := *d
	t.pending = append(t.pending, &c)
	return nil
}

func (t *testTx) AdvanceCursor(l store.CursorLease, pos json.RawMessage) error {
	t.s.mu.Lock()
	f := t.s.failAdvance
	t.s.mu.Unlock()
	if f != nil {
		if err := f(); err != nil {
			return err
		}
	}
	return t.IntakeTx.AdvanceCursor(l, pos)
}

func (t *testTx) AppendEvent(ev *store.Event) error {
	t.appends++
	t.s.mu.Lock()
	f := t.s.failAppend
	t.s.mu.Unlock()
	if f != nil {
		if err := f(t.appends); err != nil {
			return err
		}
	}
	return t.IntakeTx.AppendEvent(ev)
}

func (s *testStore) WithIntake(ctx context.Context, fn func(store.IntakeTx) error) error {
	var committed []*store.DeadLetter
	err := s.Store.WithIntake(ctx, func(tx store.IntakeTx) error {
		w := &testTx{IntakeTx: tx, s: s}
		if err := fn(w); err != nil {
			return err
		}
		s.mu.Lock()
		f := s.failCommit
		s.mu.Unlock()
		if f != nil {
			if err := f(); err != nil {
				return err
			}
		}
		committed = w.pending
		return nil
	})
	if err == nil {
		s.mu.Lock()
		s.dead = append(s.dead, committed...)
		s.mu.Unlock()
	}
	return err
}

func (s *testStore) intakeDead() []*store.DeadLetter {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*store.DeadLetter(nil), s.dead...)
}

func (s *testStore) set(f func(s *testStore)) {
	s.mu.Lock()
	f(s)
	s.mu.Unlock()
}

type env struct {
	t   *testing.T
	clk *testkit.FakeClock
	ids *testkit.SeqIDs
	st  *testStore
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
	ids := testkit.NewSeqIDs(11)
	m := telemetry.NewTestMetrics()
	e := &env{t: t, clk: clk, ids: ids, st: &testStore{Store: memstore.New(clk, ids)}, set: set, m: m}
	e.sys = fakesys.New(fakesys.Options{ID: "sys", ObjectTypes: []string{"widget", "gadget"}, Clock: clk, PageSize: 2})
	e.in = intake.New(intake.Options{Pipelines: set, IDs: ids, Clock: clk, Metrics: m, Connectors: connector.Set{"sys": e.sys}})
	return e
}

func (e *env) sysConnection() config.Connection {
	return config.Connection{ID: "sys", Kind: "simulated", Tenant: tenant,
		Poll:           &config.Poll{Interval: config.Duration{D: time.Minute}},
		RequestTimeout: config.Duration{D: 10 * time.Second}}
}

func (e *env) enqueue(conn, objectType, id, reason string, deleted bool) {
	e.t.Helper()
	err := e.st.Store.WithIntake(context.Background(), func(tx store.IntakeTx) error {
		return tx.EnqueueFetch(store.RecordKey{Connection: conn, ObjectType: objectType, ExternalID: id}, tenant, e.clk.Now(), reason, deleted)
	})
	if err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) eventsFor(conn, objectType, id string) []store.Event {
	var out []store.Event
	for _, ev := range e.st.AllEvents() {
		if ev.Key == (store.RecordKey{Connection: conn, ObjectType: objectType, ExternalID: id}) {
			out = append(out, ev)
		}
	}
	return out
}

// pendingFetches counts fetch tasks, leased or not.
func (e *env) pendingFetches() int {
	_, f := e.st.PendingWork()
	return f
}

// metricValue reads a counter or gauge.
func metricValue(c prometheus.Collector) float64 {
	ch := make(chan prometheus.Metric, 1)
	c.Collect(ch)
	m := <-ch
	var d dto.Metric
	if err := m.Write(&d); err != nil {
		panic(err)
	}
	if d.Counter != nil {
		return d.Counter.GetValue()
	}
	return d.Gauge.GetValue()
}

// webhookOnly is a connector without Fetch (like the generic webhook connector).
type webhookOnly struct{}

func (webhookOnly) ID() string   { return "hook" }
func (webhookOnly) Kind() string { return "webhook" }
func (webhookOnly) Capabilities() connector.Capabilities {
	return connector.Capabilities{Webhooks: true}
}

// recordingOps records operation requests.
type recordingOps struct {
	mu  sync.Mutex
	ops []*store.Operation
}

func (r *recordingOps) RequestOperation(_ context.Context, op *store.Operation) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	c := *op
	r.ops = append(r.ops, &c)
	return nil
}

func (r *recordingOps) all() []*store.Operation {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]*store.Operation(nil), r.ops...)
}

var errInjected = errors.New("injected failure")
