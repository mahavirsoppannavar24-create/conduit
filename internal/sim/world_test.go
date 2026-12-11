package sim

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/conduitsync/conduit/internal/canon"
	"github.com/conduitsync/conduit/internal/capture"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connstate"
	"github.com/conduitsync/conduit/internal/core"
	"github.com/conduitsync/conduit/internal/engine"
	"github.com/conduitsync/conduit/internal/ingress"
	"github.com/conduitsync/conduit/internal/intake"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/testkit"
	"github.com/conduitsync/conduit/internal/testkit/fakesys"
	"github.com/conduitsync/conduit/internal/testkit/memstore"
)

// The simulated deployment mirrors the agency onboarding flow: a CRM that
// originates clients (filter on stage), an accounting system without an
// identity marker whose creates are de-duplicated by request id and whose
// display name is unique, a task tool whose creates are lookup-only, and an
// operations database with upsert creates. Every create mechanism the
// engine supports is exercised, together with all three conflict policies.
const simSchemaYAML = `
apiVersion: conduit/v1
kind: CanonicalSchema
version: 1
entities:
  client:
    fields:
      name:   {type: string, required: true}
      domain: {type: string}
      stage:  {type: string, enum: [lead, customer]}
      phone:  {type: string}
      notes:  {type: string}
`

const simPipelineYAML = `
apiVersion: conduit/v1
kind: Pipeline
name: sim-clients
tenant: sim
version: 1
entity: client
delete_policy: tombstone
default_policy: {conflict: manual}
policies:
  name:   {conflict: authoritative, system: crm}
  domain: {conflict: last_writer}
members:
  - connection: crm
    object: companies
    origin: true
    filter: {field: stage, op: eq, value: customer}
    identity: {path: conduit_id}
    fields:
      - {field: name, path: name}
      - {field: domain, path: domain}
      - {field: stage, path: stage, direction: in}
      - {field: phone, path: phone}
      - {field: notes, path: notes}
  - connection: books
    object: Customer
    create: {when: {field: stage, op: eq, value: customer}}
    match: [{key: name, field: name}]
    fields:
      - {field: name, path: DisplayName}
      - {field: phone, path: PrimaryPhone}
      - {field: notes, path: Notes}
  - connection: tasks
    object: task
    create: {}
    identity: {path: conduit_id}
    fields:
      - {field: name, path: name, direction: out}
      - {field: phone, path: phone}
      - {field: notes, path: description}
  - connection: ops
    object: clients
    create: {}
    identity: {path: conduit_id}
    fields:
      - {field: name, path: name, direction: out}
      - {field: domain, path: domain}
      - {field: stage, path: stage, direction: out}
      - {field: phone, path: phone}
      - {field: notes, path: notes}
`

const (
	simTenant   = "sim"
	simLeaseTTL = 90 * time.Second
	simMargin   = 20 * time.Second
	simTimeout  = 30 * time.Second
)

// profile selects the simulated provider behaviour.
type profile struct {
	name string
	// tasksSettle is the settle delay the lookup-only system declares.
	tasksSettle time.Duration
	// tasksLag draws the lookup visibility lag of the lookup-only system.
	tasksLag func(r *rand.Rand) time.Duration
	// duplicatesExpected: lookup lag beyond the double lookup is configured,
	// so duplicate creates in the lookup-only system are possible and must
	// be detected (identity dead letter or ambiguous unmatched record).
	duplicatesExpected bool
}

var profiles = map[string]profile{
	// default: every lookup lag is within the settle delay, the documented
	// precondition of the lookup-only guarantee (TLA+ IntentProtocol.cfg).
	"default": {
		name: "default", tasksSettle: 10 * time.Second,
		tasksLag: func(r *rand.Rand) time.Duration { return time.Duration(r.Int64N(int64(10*time.Second) + 1)) },
	},
	// lag: the lookup lags beyond two settle delays (IntentProtocolLag.cfg),
	// which opens the documented duplicate-create window.
	"lag": {
		name: "lag", tasksSettle: 10 * time.Second, duplicatesExpected: true,
		tasksLag: func(r *rand.Rand) time.Duration {
			return 25*time.Second + time.Duration(r.Int64N(int64(20*time.Second)))
		},
	},
}

// options control one run.
type options struct {
	seed    uint64
	profile profile
	// steps is the length of the chaos phase.
	steps   int
	verbose bool
	// loseTaskCreates makes every create in the lookup-only system ("tasks")
	// apply and lose its response during the chaos phase, so that each one
	// is UNKNOWN and resolved by lookup. Combined with the lag profile it
	// opens the residual duplicate-create window on purpose instead of
	// waiting for a random schedule to do so.
	loseTaskCreates bool
	// logf receives trace lines when verbose.
	logf func(format string, args ...any)
}

// world is one simulated deployment.
type world struct {
	o   options
	ctx context.Context
	rng *rand.Rand

	clk   *testkit.FakeClock
	start time.Time
	ids   *testkit.SeqIDs
	st    *memstore.Store

	schema   *canon.Schema
	set      *mapping.Set
	pipeline *mapping.Pipeline

	systems []*simSystem // in connection-id order
	byID    map[string]*simSystem
	conns   connector.Set

	reducer core.Reducer
	intake  *intake.Intake
	fetcher *capture.Fetcher
	pollers []*pollerSlot
	ingress *webhookChannel

	worker    *engine.Worker
	workerGen int
	quiet     *slog.Logger

	// auth is the connection state tracker shared by the components.
	// noCredential holds the systems whose credential is currently missing
	// (fault "credential missing, then supplied"): every request to them
	// fails before it is sent, and the durable state reports them
	// reauth_required, as internal/oauth records it.
	auth         *connstate.Tracker
	noCredential map[string]bool

	// chaos is true while user edits, faults and crashes are allowed.
	chaos bool

	// edits records every user and operator change by canonical field, for
	// the conflict assertion.
	edits []edit

	nameSeq   int
	recordSeq int

	trace []string
	step  int
	stats stats
}

// edit is one change a simulated user or operator made.
type edit struct {
	connection string // "operator" for conflict resolutions
	objectType string
	externalID string
	field      string
	entity     string // set for operator edits
}

type stats struct {
	actions        map[string]int
	crashes        int
	faultsLost     int
	faultsThrottle int
	faultsServer   int
	faultsRead     int
	notesDropped   int
	notesDuped     int
	notesDelivered int
	conflicts      int
	duplicates     int
	detectedDups   int
	credentialLost int
	noCredFaults   int
	entities       int
	intents        int
	quiesceRounds  int
}

type pollerSlot struct {
	sys *simSystem
	gen int
	p   *capture.Poller
}

var errSimCrash = errors.New("sim: simulated process crash")

func newWorld(o options) (*world, error) {
	schema, err := canon.ParseSchema([]byte(simSchemaYAML))
	if err != nil {
		return nil, err
	}
	p, err := mapping.CompilePipeline(schema, []byte(simPipelineYAML))
	if err != nil {
		return nil, err
	}
	set, err := mapping.NewSet(schema, []*mapping.Pipeline{p})
	if err != nil {
		return nil, err
	}
	clk := testkit.NewFakeClock(time.Time{})
	ids := testkit.NewSeqIDs(o.seed)
	w := &world{
		o: o, ctx: context.Background(), rng: rand.New(rand.NewPCG(o.seed, o.seed*0x9e3779b97f4a7c15+1)),
		clk: clk, start: clk.Now(), ids: ids, st: memstore.New(clk, ids),
		schema: schema, set: set, pipeline: p, byID: map[string]*simSystem{}, conns: connector.Set{},
		stats: stats{actions: map[string]int{}}, noCredential: map[string]bool{},
	}
	// Component logs go to the trace in verbose runs (warnings and errors
	// only: they explain retries and dead letters).
	var sink io.Writer = io.Discard
	if o.verbose {
		sink = traceWriter{w}
	}
	w.quiet = slog.New(slog.NewTextHandler(sink, &slog.HandlerOptions{Level: slog.LevelWarn,
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey {
				return slog.Attr{}
			}
			return a
		}}))

	tasksLag := o.profile.tasksLag(w.rng)
	specs := []fakesys.Options{
		{ID: "books", ObjectTypes: []string{"Customer"}, Create: connector.CreateRequestID, ConditionalUpdate: true,
			UniqueKey: map[string]string{"Customer": "DisplayName"}, SettleDelay: 5 * time.Second},
		{ID: "crm", ObjectTypes: []string{"companies"}, Create: connector.CreateUpsert, SettleDelay: 2 * time.Second},
		{ID: "ops", ObjectTypes: []string{"clients"}, Create: connector.CreateUpsert, ConditionalUpdate: true, SettleDelay: 2 * time.Second},
		{ID: "tasks", ObjectTypes: []string{"task"}, Create: connector.CreateLookup, SettleDelay: o.profile.tasksSettle, LookupLag: tasksLag},
	}
	for _, spec := range specs {
		spec.Kind = "simulated"
		spec.Clock = clk
		spec.PageSize = 1 + w.rng.IntN(6) // small pages exercise More and cursor commits
		m, ok := p.Member(spec.ID, spec.ObjectTypes[0])
		if !ok {
			return nil, fmt.Errorf("sim: pipeline has no member %s", spec.ID)
		}
		s := newSimSystem(w, fakesys.New(spec), m)
		s.create = spec.Create
		s.SetFault(w.faultFunc(s))
		w.systems = append(w.systems, s)
		w.byID[spec.ID] = s
		w.conns[spec.ID] = s
	}
	caps := map[string]connector.Capabilities{}
	kinds := map[string]string{}
	for _, s := range w.systems {
		caps[s.ID()] = s.Capabilities()
		kinds[s.ID()] = s.Kind()
	}
	if errs := mapping.ValidateCapabilities(set, caps, kinds); len(errs) > 0 {
		return nil, fmt.Errorf("sim: pipeline does not validate against the simulated systems: %v", errors.Join(errs...))
	}
	w.tracef("setup seed=%d profile=%s tasks_lookup_lag=%s tasks_settle=%s", o.seed, o.profile.name, tasksLag, o.profile.tasksSettle)

	durable := make([]string, 0, len(w.systems))
	for _, s := range w.systems {
		durable = append(durable, s.ID())
	}
	w.auth = connstate.New(connstate.Options{Load: w.loadAuth, Durable: durable, Clock: clk, Logger: w.quiet})
	w.reducer = core.New(core.Options{IDs: ids, Logger: w.quiet})
	w.intake = intake.New(intake.Options{Pipelines: set, Connectors: w.conns, IDs: ids, Clock: clk, Logger: w.quiet})
	w.fetcher = capture.NewFetcher(capture.FetcherOptions{
		Store: w.st, Intake: w.intake, Connectors: w.conns, Clock: clk, Owner: "fetcher", LeaseTTL: simLeaseTTL,
		RequestTimeout: func(string) time.Duration { return simTimeout }, Logger: w.quiet,
		Rand: rand.New(rand.NewPCG(o.seed, 11)), IDs: ids, ClaimLimit: 1 + w.rng.IntN(8), Authorization: w.auth,
	})
	tenants := map[string]string{}
	for _, s := range w.systems {
		tenants[s.ID()] = simTenant
		w.pollers = append(w.pollers, &pollerSlot{sys: s})
	}
	for _, ps := range w.pollers {
		w.newPoller(ps)
	}
	handler := ingress.New(ingress.Options{
		Store: w.st, Intake: w.intake, Connectors: w.conns, Tenants: tenants,
		PublicBaseURL: "https://sync.sim.invalid", Clock: clk, Logger: w.quiet,
	})
	w.ingress = newWebhookChannel(w, handler)
	if err := w.newWorker(); err != nil {
		return nil, err
	}
	return w, nil
}

// newWorker starts a fresh engine process (after a crash, a new owner).
func (w *world) newWorker() error {
	w.workerGen++
	owner := fmt.Sprintf("worker-%d", w.workerGen)
	wk, err := engine.New(engine.Options{
		Store: w.st, Reducer: w.reducer, Connectors: w.conns, Pipelines: w.set, Clock: w.clk, IDs: w.ids,
		Rand: rand.New(rand.NewPCG(w.o.seed, uint64(w.workerGen))), Owner: owner,
		Workers: config.Workers{
			Entity: 1, LeaseTTL: config.Duration{D: simLeaseTTL}, RenewMargin: config.Duration{D: simMargin},
			ClaimBatch: 1 + w.rng.IntN(4), TurnEvents: 2 + w.rng.IntN(8),
			// Lanes run sequentially so that every connector call happens on
			// the stepping goroutine, in a seed-determined order.
			LaneParallelism: 1, IdlePoll: config.Duration{D: time.Second},
		},
		Intents: config.Intents{
			BackoffBase: config.Duration{D: time.Second}, BackoffMax: config.Duration{D: 2 * time.Minute},
			MaxAttempts: 20, DependencyRecheck: config.Duration{D: 5 * time.Minute},
		},
		RequestTimeout: func(string) time.Duration { return simTimeout },
		Hook:           w.crashHook,
		Logger:         w.quiet,
		Authorization:  w.auth,
	})
	if err != nil {
		return err
	}
	w.worker = wk
	return nil
}

func (w *world) newPoller(ps *pollerSlot) {
	ps.gen++
	interval := time.Minute
	ps.p = capture.NewPoller(capture.PollerOptions{
		Store: w.st, Intake: w.intake, Connector: ps.sys,
		Connection: config.Connection{ID: ps.sys.ID(), Kind: ps.sys.Kind(), Tenant: simTenant,
			Poll: &config.Poll{Interval: config.Duration{D: interval}}, RequestTimeout: config.Duration{D: simTimeout}},
		Stream: ps.sys.object, Clock: w.clk, Owner: fmt.Sprintf("poller-%s-%d", ps.sys.ID(), ps.gen),
		LeaseTTL: simLeaseTTL, Logger: w.quiet, Rand: rand.New(rand.NewPCG(w.o.seed, uint64(100+ps.gen))), IDs: w.ids,
		Authorization: w.auth,
	})
}

// crashHook aborts engine turns at random hook points during the chaos
// phase, exactly like a process dying at that instruction.
func (w *world) crashHook(p engine.HookPoint, l store.Lease, in *store.Intent) error {
	if !w.chaos || w.rng.Float64() >= 0.03 {
		return nil
	}
	w.stats.crashes++
	what := ""
	if in != nil {
		what = fmt.Sprintf(" intent=%s %s/%s %s attempts=%d", short(in.ID.String()), in.Connection, in.Kind, in.State, in.Attempts)
	}
	w.tracef("CRASH worker=%s at %s entity=%s fence=%d%s", l.Owner, p, short(l.Entity.String()), l.Fence, what)
	return errSimCrash
}

// faultFunc injects provider faults on one simulated system while chaos is on.
func (w *world) faultFunc(s *simSystem) fakesys.FaultFunc {
	return func(op fakesys.Op, objectType string, req *connector.WriteRequest) *fakesys.Fault {
		if w.noCredential[s.ID()] {
			// The token lookup fails before anything is sent, as the HTTP
			// client reports it: an unsent (retryable) request wrapping the
			// token source's authorization error.
			w.stats.noCredFaults++
			return &fakesys.Fault{Err: &connector.Error{Class: connector.ClassRetryable, Connection: s.ID(), Op: string(op),
				Err: &connector.Error{Class: connector.ClassAuth, Connection: s.ID(), Op: "oauth_token",
					Message: simNoCredential, AuthorizationRequired: true}}}
		}
		if !w.chaos {
			return nil
		}
		r := w.rng.Float64()
		switch op {
		case fakesys.OpApply:
			kind := string(req.Kind)
			forced := w.o.loseTaskCreates && s.ID() == "tasks" && req.Kind == connector.WriteCreate
			switch {
			case r < 0.08 || forced:
				w.stats.faultsLost++
				w.tracef("FAULT %s %s: applied, response lost", s.ID(), kind)
				return &fakesys.Fault{Applied: true, Err: &connector.Error{Class: connector.ClassUncertain, Connection: s.ID(), Op: kind,
					Message: "simulated: connection reset after the request was applied"}}
			case r < 0.14:
				w.stats.faultsThrottle++
				ra := time.Duration(w.rng.IntN(6)) * time.Second
				w.tracef("FAULT %s %s: 429 retry-after=%s", s.ID(), kind, ra)
				return &fakesys.Fault{Err: &connector.Error{Class: connector.ClassRetryable, Connection: s.ID(), Op: kind, Status: 429,
					RetryAfter: ra, Message: "simulated: rate limited"}}
			case r < 0.20:
				w.stats.faultsServer++
				w.tracef("FAULT %s %s: 503 not applied", s.ID(), kind)
				return &fakesys.Fault{Err: &connector.Error{Class: connector.ClassUncertain, Connection: s.ID(), Op: kind, Status: 503,
					Sent: true, Message: "simulated: server error, request not applied"}}
			}
		case fakesys.OpFetch, fakesys.OpLookup, fakesys.OpPoll:
			if r < 0.05 {
				w.stats.faultsRead++
				w.tracef("FAULT %s %s %s: read failed", s.ID(), op, objectType)
				return &fakesys.Fault{Err: &connector.Error{Class: connector.ClassRetryable, Connection: s.ID(), Op: string(op),
					Message: "simulated: read timed out"}}
			}
		}
		return nil
	}
}

const simNoCredential = "no credential stored (simulated)"

// loadAuth is the durable connection state the tracker reads.
func (w *world) loadAuth(context.Context) (map[string]string, error) {
	out := map[string]string{}
	for id, missing := range w.noCredential {
		if missing {
			out[id] = simNoCredential
		}
	}
	return out, nil
}

// toggleCredential removes the credential of a random system, or stores it
// again if it is missing. Removal is noticed by the components through
// their own failing requests or the next state refresh; storage only
// through the refresh, as in a deployment where another process imports
// the token.
func (w *world) toggleCredential() {
	s := w.systems[w.rng.IntN(len(w.systems))]
	if w.noCredential[s.ID()] {
		delete(w.noCredential, s.ID())
		w.tracef("CREDENTIAL %s stored again", s.ID())
	} else {
		w.noCredential[s.ID()] = true
		w.stats.credentialLost++
		w.tracef("CREDENTIAL %s missing", s.ID())
	}
}

// restoreCredentials stores every missing credential (quiescence).
func (w *world) restoreCredentials() {
	for _, s := range w.systems {
		if w.noCredential[s.ID()] {
			delete(w.noCredential, s.ID())
			w.tracef("CREDENTIAL %s stored again", s.ID())
		}
	}
	_ = w.auth.Refresh(w.ctx)
}

// traceWriter appends component log lines to the trace.
type traceWriter struct{ w *world }

func (t traceWriter) Write(p []byte) (int, error) {
	t.w.tracef("LOG %s", strings.TrimRight(string(p), "\n"))
	return len(p), nil
}

func (w *world) tracef(format string, args ...any) {
	line := fmt.Sprintf("%05d +%-7s %s", w.step, w.clk.Now().Sub(w.start), fmt.Sprintf(format, args...))
	w.trace = append(w.trace, line)
	if w.o.verbose && w.o.logf != nil {
		w.o.logf("%s", line)
	}
}

// digest summarizes the trace and the final state; two runs of one seed
// must produce equal digests.
func (w *world) digest() string {
	h := sha256.New()
	for _, l := range w.trace {
		h.Write([]byte(l))
		h.Write([]byte{'\n'})
	}
	for _, e := range w.st.AllEntities() {
		fmt.Fprintf(h, "%s %d %d %v\n", e.ID, e.AppliedSeq, e.Version, e.Fields)
	}
	for _, s := range w.systems {
		for _, r := range s.Live(s.object) {
			fmt.Fprintf(h, "%s %s %d %v\n", s.ID(), r.ID, r.Version, r.Data)
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

func short(s string) string {
	if len(s) > 8 {
		return s[:8]
	}
	return s
}

func (s stats) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "entities=%d intents=%d crashes=%d lost=%d throttled=%d server=%d read=%d notes(delivered=%d dropped=%d duplicated=%d) conflicts=%d duplicates=%d detected=%d credential_outages=%d requests_without_credential=%d quiesce_rounds=%d",
		s.entities, s.intents, s.crashes, s.faultsLost, s.faultsThrottle, s.faultsServer, s.faultsRead,
		s.notesDelivered, s.notesDropped, s.notesDuped, s.conflicts, s.duplicates, s.detectedDups, s.credentialLost, s.noCredFaults, s.quiesceRounds)
	return b.String()
}
