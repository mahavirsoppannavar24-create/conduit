// Package pgharness assembles the real engine, core reducer, intake and
// fetcher over a PostgreSQL store (one scratch database per test) and two
// simulated systems from internal/testkit/fakesys. It is test code: the
// systems are simulations, not providers.
//
// The pipeline has an origin member "crm" (inbound only) and a target
// member "tgt" that Conduit creates and updates. The target carries an
// identity marker and a natural key, so every create mechanism (upsert,
// request_id, lookup) can be exercised.
package pgharness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/conduitsync/conduit/internal/canon"
	"github.com/conduitsync/conduit/internal/capture"
	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/core"
	"github.com/conduitsync/conduit/internal/engine"
	"github.com/conduitsync/conduit/internal/ids"
	"github.com/conduitsync/conduit/internal/intake"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/store/pgstore"
	"github.com/conduitsync/conduit/internal/telemetry"
	"github.com/conduitsync/conduit/internal/testkit"
	"github.com/conduitsync/conduit/internal/testkit/fakesys"
)

const schemaYAML = `
apiVersion: conduit/v1
kind: CanonicalSchema
version: 1
entities:
  client:
    fields:
      name:   {type: string, required: true}
      domain: {type: string}
`

const pipelineYAML = `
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

// Object types of the two members.
const (
	CRMObject = "companies"
	TgtObject = "task"
	Tenant    = "t1"
)

// Timing holds the real-time durations of a run. Lease expiry is judged by
// the database clock, so tests use short leases and real sleeps.
type Timing struct {
	LeaseTTL       time.Duration
	RenewMargin    time.Duration
	RequestTimeout time.Duration
	Settle         time.Duration
	BackoffBase    time.Duration
	BackoffMax     time.Duration
	IdlePoll       time.Duration
}

// ShortTiming keeps every lease at 300ms so that a crashed worker's lease
// expires quickly.
func ShortTiming() Timing {
	return Timing{
		LeaseTTL: 300 * time.Millisecond, RenewMargin: 100 * time.Millisecond, RequestTimeout: 150 * time.Millisecond,
		Settle: 100 * time.Millisecond, BackoffBase: 20 * time.Millisecond, BackoffMax: 200 * time.Millisecond,
		IdlePoll: 10 * time.Millisecond,
	}
}

// Options configures an Env.
type Options struct {
	Mode connector.CreateIdempotency
	// LookupLag delays lookup visibility of new target records (lookup mode).
	LookupLag time.Duration
	Timing    Timing
	// IDs overrides the id source (default UUIDv7).
	IDs ids.Source
}

// Env is one assembled deployment over a scratch database.
type Env struct {
	T        testing.TB
	Ctx      context.Context
	DB       *testkit.TestDB
	Store    *pgstore.Store
	Clock    clock.Clock
	IDs      ids.Source
	CRM      *fakesys.System
	Tgt      *fakesys.System
	Conns    connector.Set
	Schema   *canon.Schema
	Set      *mapping.Set
	Pipeline *mapping.Pipeline
	Reducer  core.Reducer
	Intake   *intake.Intake
	Timing   Timing
	Logger   *slog.Logger
	Metrics  *telemetry.Metrics

	mu  sync.Mutex
	rng *rand.Rand
}

// New opens a scratch database and assembles the deployment. It skips the
// test when no PostgreSQL test database is configured.
func New(t testing.TB, o Options) *Env {
	t.Helper()
	if o.Mode == "" {
		o.Mode = connector.CreateUpsert
	}
	if o.Timing == (Timing{}) {
		o.Timing = ShortTiming()
	}
	if o.IDs == nil {
		o.IDs = ids.V7()
	}
	schema, err := canon.ParseSchema([]byte(schemaYAML))
	if err != nil {
		t.Fatal(err)
	}
	p, err := mapping.CompilePipeline(schema, []byte(pipelineYAML))
	if err != nil {
		t.Fatal(err)
	}
	set, err := mapping.NewSet(schema, []*mapping.Pipeline{p})
	if err != nil {
		t.Fatal(err)
	}
	db := testkit.NewDB(t)
	ctx := context.Background()
	st, err := pgstore.Open(ctx, db.Pool, pgstore.Options{IDs: o.IDs})
	if err != nil {
		t.Fatalf("pgstore: %v", err)
	}
	t.Cleanup(st.Close)
	clk := clock.Real{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	metrics := telemetry.NewTestMetrics()
	e := &Env{
		T: t, Ctx: ctx, DB: db, Store: st, Clock: clk, IDs: o.IDs,
		CRM: fakesys.New(fakesys.Options{ID: "crm", Kind: "simulated", ObjectTypes: []string{CRMObject},
			Create: connector.CreateUpsert, Clock: clk, SettleDelay: o.Timing.Settle}),
		Tgt: fakesys.New(fakesys.Options{ID: "tgt", Kind: "simulated", ObjectTypes: []string{TgtObject},
			Create: o.Mode, Clock: clk, SettleDelay: o.Timing.Settle, LookupLag: o.LookupLag}),
		Schema: schema, Set: set, Pipeline: p, Timing: o.Timing, Logger: logger, Metrics: metrics,
		rng: rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 1)),
	}
	e.Conns = connector.Set{"crm": e.CRM, "tgt": e.Tgt}
	e.Reducer = core.New(core.Options{IDs: o.IDs, Metrics: metrics, Logger: logger})
	e.Intake = intake.New(intake.Options{Pipelines: set, Connectors: e.Conns, IDs: o.IDs, Clock: clk, Metrics: metrics, Logger: logger})
	return e
}

// WorkerOptions returns the engine options of a worker named owner.
func (e *Env) WorkerOptions(owner string, hook engine.Hook) engine.Options {
	e.mu.Lock()
	seed := e.rng.Uint64()
	e.mu.Unlock()
	tm := e.Timing
	return engine.Options{
		Store: e.Store, Reducer: e.Reducer, Connectors: e.Conns, Pipelines: e.Set, Clock: e.Clock, IDs: e.IDs,
		Rand: rand.New(rand.NewPCG(seed, 7)), Owner: owner,
		Workers: config.Workers{Entity: 4, LeaseTTL: config.Duration{D: tm.LeaseTTL}, RenewMargin: config.Duration{D: tm.RenewMargin},
			ClaimBatch: 8, TurnEvents: 64, LaneParallelism: 2, IdlePoll: config.Duration{D: tm.IdlePoll}},
		Intents: config.Intents{BackoffBase: config.Duration{D: tm.BackoffBase}, BackoffMax: config.Duration{D: tm.BackoffMax},
			MaxAttempts: 50, DependencyRecheck: config.Duration{D: time.Second}},
		RequestTimeout: func(string) time.Duration { return tm.RequestTimeout },
		Hook:           hook,
		Logger:         e.Logger,
		Metrics:        e.Metrics,
	}
}

// Worker builds an engine worker.
func (e *Env) Worker(owner string, hook engine.Hook) *engine.Worker {
	e.T.Helper()
	w, err := engine.New(e.WorkerOptions(owner, hook))
	if err != nil {
		e.T.Fatal(err)
	}
	return w
}

// Fetcher builds a fetch worker.
func (e *Env) Fetcher(owner string) *capture.Fetcher {
	e.mu.Lock()
	seed := e.rng.Uint64()
	e.mu.Unlock()
	return capture.NewFetcher(capture.FetcherOptions{
		Store: e.Store, Intake: e.Intake, Connectors: e.Conns, Clock: e.Clock, Owner: owner, Workers: 2,
		LeaseTTL: e.Timing.LeaseTTL, RequestTimeout: func(string) time.Duration { return e.Timing.RequestTimeout },
		Metrics: e.Metrics, Logger: e.Logger, Rand: rand.New(rand.NewPCG(seed, 9)), IDs: e.IDs, ClaimLimit: 16,
		IdlePoll: e.Timing.IdlePoll,
	})
}

// Seed creates a CRM record and observes it through intake, which creates
// the entity (the CRM is the origin member). It returns the entity id.
func (e *Env) Seed(name, domain string) store.EntityID {
	e.T.Helper()
	extID := "c-" + e.IDs.New().String()
	rec := e.CRM.Put(CRMObject, extID, map[string]any{"name": name, "domain": domain})
	var res intake.Result
	err := e.Store.WithIntake(e.Ctx, func(tx store.IntakeTx) error {
		var err error
		res, err = e.Intake.Observe(tx, "crm", rec, store.OriginPoll, "")
		return err
	})
	if err != nil {
		e.T.Fatalf("seed: %v", err)
	}
	if res.Entity == nil {
		e.T.Fatalf("seed: intake outcome %s without entity", res.Outcome)
	}
	return *res.Entity
}

// EditCRM changes a CRM field and observes the record through intake.
func (e *Env) EditCRM(id store.EntityID, path string, v any) error {
	snap, err := e.Store.Entity(e.Ctx, id)
	if err != nil {
		return err
	}
	var key *store.RecordKey
	for _, l := range snap.Links {
		if l.Key.Connection == "crm" {
			k := l.Key
			key = &k
		}
	}
	if key == nil {
		return fmt.Errorf("entity %s has no crm link", id)
	}
	rec, err := e.CRM.Set(CRMObject, key.ExternalID, path, v)
	if err != nil {
		return err
	}
	return e.Store.WithIntake(e.Ctx, func(tx store.IntakeTx) error {
		_, err := e.Intake.Observe(tx, "crm", rec, store.OriginPoll, "")
		return err
	})
}

// Pending counts the work left: entity work rows, non-terminal intents and
// fetch tasks, due or not.
type Pending struct {
	Work, Intents, Fetches int
}

// Zero reports whether nothing is pending.
func (p Pending) Zero() bool { return p.Work == 0 && p.Intents == 0 && p.Fetches == 0 }

// Pending reads the work left from the database.
func (e *Env) Pending() (Pending, error) {
	var p Pending
	err := e.DB.Pool.QueryRow(e.Ctx, `
SELECT (SELECT count(*) FROM conduit.entity_work),
       (SELECT count(*) FROM conduit.intents WHERE state IN ('planned', 'sending', 'unknown')),
       (SELECT count(*) FROM conduit.fetch_tasks)`).Scan(&p.Work, &p.Intents, &p.Fetches)
	return p, err
}

// Drive steps w and f until nothing is pending or the deadline passes.
func (e *Env) Drive(w *engine.Worker, f *capture.Fetcher, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	transient := 0
	for time.Now().Before(deadline) {
		nf, err := f.Step(e.Ctx)
		if err != nil {
			if !Transient(err) || transient >= maxTransient {
				return fmt.Errorf("fetch step: %w", err)
			}
			transient++
			continue
		}
		n, err := w.Step(e.Ctx)
		if err != nil {
			if !Transient(err) || transient >= maxTransient {
				return fmt.Errorf("engine step: %w", err)
			}
			transient++
			continue
		}
		if n > 0 || nf > 0 {
			continue
		}
		p, err := e.Pending()
		if err != nil {
			return err
		}
		if p.Zero() {
			return nil
		}
		time.Sleep(e.Timing.IdlePoll)
	}
	p, _ := e.Pending()
	return fmt.Errorf("no quiescence within %s: %+v", timeout, p)
}

// maxTransient bounds the transient step errors Drive tolerates.
const maxTransient = 100

// Transient reports a step error a worker process survives and retries:
// a statement that outlived its turn's deadline (the engine bounds every
// transaction by the lease's remaining time, so a loaded machine with
// 300ms leases hits it). Correctness does not depend on the turn
// completing; the next turn starts over from committed state.
func Transient(err error) bool {
	return errors.Is(err, context.DeadlineExceeded)
}

// ErrNotConverged wraps the invariant violations Check finds.
var ErrNotConverged = errors.New("not converged")

// Check asserts the converged end state for the given entities: one live
// target record per entity (by identity marker, and no unmarked strays),
// one APPLIED create per lane whose result is that record, every intent
// terminal, the link pointing at the record with a shadow equal to its
// tracked values, the record equal to the canonical fields, and every event
// applied.
func (e *Env) Check(entities []store.EntityID) error {
	var v []string
	fail := func(format string, args ...any) { v = append(v, fmt.Sprintf(format, args...)) }
	m, _ := e.Pipeline.Member("tgt", TgtObject)

	byMarker := map[string][]connector.Record{}
	for _, r := range e.Tgt.Live(TgtObject) {
		mk, _ := r.Data["conduit_id"].(string)
		byMarker[mk] = append(byMarker[mk], r)
	}
	if strays := byMarker[""]; len(strays) > 0 {
		fail("%d target records without identity marker", len(strays))
	}
	want := map[string]bool{}
	for _, id := range entities {
		if want[id.String()] {
			fail("entity %s listed twice: the scenario expected distinct entities", id)
		}
		want[id.String()] = true
	}
	for mk, recs := range byMarker {
		if mk != "" && !want[mk] {
			fail("target records %v for unknown entity %s", recordIDs(recs), mk)
		}
	}

	for _, id := range entities {
		recs := byMarker[id.String()]
		if len(recs) != 1 {
			fail("entity %s: %d target records %v, want exactly 1", id, len(recs), recordIDs(recs))
			continue
		}
		rec := recs[0]
		snap, err := e.Store.Entity(e.Ctx, id)
		if err != nil {
			fail("entity %s: snapshot: %v", id, err)
			continue
		}
		var creates int
		for _, in := range snap.Intents {
			if !in.State.Terminal() {
				fail("entity %s: intent %s %s still %s (%s %s)", id, in.ID, in.Kind, in.State, in.LastClass, in.LastError)
			}
			if in.Kind == store.IntentCreate && in.Connection == "tgt" && in.State != store.IntentSuperseded {
				creates++
				if in.State != store.IntentApplied || in.ResultExternalID != rec.ID {
					fail("entity %s: create %s is %s with result %q, record %s", id, in.ID, in.State, in.ResultExternalID, rec.ID)
				}
			}
		}
		if creates != 1 {
			fail("entity %s: %d non-superseded creates, want 1", id, creates)
		}
		var link *store.Link
		for _, l := range snap.Links {
			if l.Key.Connection == "tgt" {
				link = l
			}
		}
		if link == nil || link.Deleted || link.Key.ExternalID != rec.ID {
			fail("entity %s: target link %+v does not point at live record %s", id, link, rec.ID)
			continue
		}
		nv, err := m.NativeValues(rec.Data)
		if err != nil {
			fail("entity %s: %v", id, err)
			continue
		}
		for _, p := range m.Paths() {
			sf, ok := link.Shadow[p]
			if !ok || !jsonEq(sf.Value, nv[p]) {
				fail("entity %s: shadow %s = %s, record holds %s", id, p, sf.Value, nv[p])
			}
		}
		if link.ShadowVersion > rec.Version {
			fail("entity %s: shadow version %d ahead of record version %d", id, link.ShadowVersion, rec.Version)
		}
		for _, f := range []string{"name", "domain"} {
			if !jsonEq(snap.Entity.Fields[f], mapping.MustCanonicalJSON(rec.Data[f])) {
				fail("entity %s: canonical %s = %s, target record %v", id, f, snap.Entity.Fields[f], rec.Data[f])
			}
		}
		var last int64
		if err := e.DB.Pool.QueryRow(e.Ctx, `SELECT coalesce(max(seq), 0) FROM conduit.events WHERE entity_id = $1`, id).Scan(&last); err != nil {
			fail("entity %s: %v", id, err)
		} else if snap.Entity.AppliedSeq != last {
			fail("entity %s: applied seq %d, last event %d", id, snap.Entity.AppliedSeq, last)
		}
	}
	dead, err := e.Store.DeadLetters(e.Ctx, store.DeadLetterFilter{})
	if err != nil {
		fail("dead letters: %v", err)
	}
	for _, d := range dead {
		fail("dead letter %s %s: %s", d.Kind, d.Ref, d.Message)
	}
	if len(v) == 0 {
		return nil
	}
	return fmt.Errorf("%w:\n  %s", ErrNotConverged, join(v))
}

// CreateCalls counts create requests the target received.
func (e *Env) CreateCalls() int {
	n := 0
	for _, c := range e.Tgt.Calls() {
		if c.Op == fakesys.OpApply && c.Req != nil && c.Req.Kind == connector.WriteCreate {
			n++
		}
	}
	return n
}

func recordIDs(recs []connector.Record) []string {
	out := make([]string, len(recs))
	for i, r := range recs {
		out[i] = r.ID
	}
	return out
}

func jsonEq(a, b json.RawMessage) bool {
	ca, err1 := mapping.CanonicalizeRaw(a)
	cb, err2 := mapping.CanonicalizeRaw(b)
	if err1 != nil || err2 != nil {
		return string(a) == string(b)
	}
	return string(ca) == string(cb)
}

func join(v []string) string {
	out := ""
	for i, s := range v {
		if i > 0 {
			out += "\n  "
		}
		out += s
	}
	return out
}
