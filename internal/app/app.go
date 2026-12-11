package app

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/conduitsync/conduit/internal/capture"
	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connstate"
	"github.com/conduitsync/conduit/internal/core"
	"github.com/conduitsync/conduit/internal/engine"
	"github.com/conduitsync/conduit/internal/ids"
	"github.com/conduitsync/conduit/internal/ingress"
	"github.com/conduitsync/conduit/internal/intake"
	"github.com/conduitsync/conduit/internal/oauth"
	"github.com/conduitsync/conduit/internal/ratelimit"
	"github.com/conduitsync/conduit/internal/reconcile"
	"github.com/conduitsync/conduit/internal/secrets"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/store/pgstore"
	"github.com/conduitsync/conduit/internal/telemetry"
)

// Options configures New.
type Options struct {
	// Logger receives all output. Nil builds one from cfg.Telemetry on stderr.
	Logger *slog.Logger
	// Version is reported in logs, traces and the node table.
	Version string
	// Migrate applies pending migrations before anything else starts. Without
	// it a database that is not at the migration head is refused.
	Migrate bool
	// ShutdownGrace bounds how long Run waits for in-flight work after a
	// termination signal. Zero means 20 seconds, which fits the 30 second
	// termination grace period of the Kubernetes manifests.
	ShutdownGrace time.Duration
	// OperationLeaseTTL is the lease of a claimed operation (reconcile,
	// replay); the holder renews it every third of the TTL, and another node
	// claims the operation only after a holder stopped renewing for a full
	// TTL. Zero means 2 minutes.
	OperationLeaseTTL time.Duration
	// SchedulerTick is how often the scheduler checks whether a reconcile is
	// due. Zero means one minute.
	SchedulerTick time.Duration
	// AuthorizationRecheck is how long the work of a connection without a
	// usable credential is deferred before it is looked at again. Zero
	// means connstate.DefaultRecheck (one minute).
	AuthorizationRecheck time.Duration
	// NodeID overrides the generated node id (hostname-pid-random).
	NodeID string
	// Clock overrides the wall clock.
	Clock clock.Clock
}

const (
	defaultShutdownGrace     = 20 * time.Second
	defaultOperationLeaseTTL = 2 * time.Minute
	defaultSchedulerTick     = time.Minute
	gaugeRefreshEvery        = 15 * time.Second
)

// App is a fully wired conduitd process. Create it with New and run it
// with Run; both listeners are already bound when New returns, so a port
// conflict is a start-up error, not a surprise after the first webhook.
type App struct {
	cfg  *config.Config
	o    Options
	log  *slog.Logger
	node store.NodeInfo
	clk  clock.Clock

	defs       *Definitions
	pool       *pgxpool.Pool
	st         *pgstore.Store
	reader     *Reader
	connectors connector.Set
	oauthMgr   *oauth.Manager
	// auth tells every component which connections have no usable
	// credential; their work is parked until one is stored.
	auth      *connstate.Tracker
	tokens    map[string]connector.TokenSource // credential sources by connection (connstate Probe)
	metrics   *telemetry.Metrics
	registry  http.Handler
	stopTrace func(context.Context) error

	engine    *engine.Worker
	gate      *capture.Gate
	fetcher   *capture.Fetcher
	pollers   []*capture.Poller
	cdcs      []*capture.CDC
	ops       *operations
	sched     *scheduler
	gauges    *gaugeRefresher
	preflight []connector.Connector

	httpLn, adminLn   net.Listener
	httpSrv, adminSrv *http.Server

	draining atomic.Bool
	running  atomic.Bool
	closeMu  sync.Once
}

// Pollers and CDC streams are exposed to tests only through counts.
func (a *App) pollerCount() int { return len(a.pollers) }
func (a *App) cdcCount() int    { return len(a.cdcs) }

// NodeID returns the id this process uses in leases and the node table.
func (a *App) NodeID() string { return a.node.ID }

// HTTPAddr returns the address of the public listener.
func (a *App) HTTPAddr() net.Addr { return a.httpLn.Addr() }

// AdminAddr returns the address of the admin listener.
func (a *App) AdminAddr() net.Addr { return a.adminLn.Addr() }

// Pool returns the database pool. It stays valid until Close.
func (a *App) Pool() *pgxpool.Pool { return a.pool }

// New builds an App from a loaded configuration. Everything that can be
// checked without provider access is checked here, in dependency order, and
// the first failure stops the start: the process either runs a configuration
// it fully validated or does not run.
func New(ctx context.Context, cfg *config.Config, o Options) (*App, error) {
	a := &App{cfg: cfg, o: o, clk: o.Clock}
	if a.clk == nil {
		a.clk = clock.Real{}
	}
	if a.o.ShutdownGrace <= 0 {
		a.o.ShutdownGrace = defaultShutdownGrace
	}
	if a.o.OperationLeaseTTL <= 0 {
		a.o.OperationLeaseTTL = defaultOperationLeaseTTL
	}
	if a.o.SchedulerTick <= 0 {
		a.o.SchedulerTick = defaultSchedulerTick
	}
	if a.o.Version == "" {
		a.o.Version = "dev"
	}

	// Telemetry first, so that every later step is logged and traced.
	a.log = o.Logger
	if a.log == nil {
		l, err := telemetry.NewLogger(os.Stderr, cfg.Telemetry.LogLevel, cfg.Telemetry.LogFormat)
		if err != nil {
			return nil, err
		}
		a.log = l
	}
	stop, err := telemetry.SetupTracing(ctx, cfg.Telemetry.OTLPEndpoint, cfg.Telemetry.ServiceName, a.o.Version, cfg.Telemetry.TraceSampleRatio)
	if err != nil {
		return nil, err
	}
	a.stopTrace = stop
	a.metrics, a.registry = newMetricsHandler()

	if err := a.build(ctx); err != nil {
		a.Close()
		return nil, err
	}
	return a, nil
}

func (a *App) build(ctx context.Context) (err error) {
	cfg := a.cfg
	nodeID := a.o.NodeID
	if nodeID == "" {
		nodeID = newNodeID()
	}
	host, _ := os.Hostname()
	a.node = store.NodeInfo{ID: nodeID, Version: a.o.Version, Hostname: host, StartedAt: a.clk.Now().UTC()}
	a.log = a.log.With("node", nodeID)

	// Declarative inputs are read before the database is touched: a typo in a
	// pipeline must not leave a half-migrated database behind a failed start.
	a.defs, err = LoadDefinitions(cfg)
	if err != nil {
		return err
	}
	if err := CheckSecrets(cfg); err != nil {
		return err
	}

	if a.o.Migrate {
		if err := a.migrate(ctx); err != nil {
			return err
		}
	}
	a.pool, err = OpenPool(ctx, cfg, PoolOptions{
		ApplicationName:  "conduitd " + nodeID,
		StatementTimeout: cfg.Database.StatementTimeout.D,
	})
	if err != nil {
		return err
	}
	if need := int32(cfg.Workers.Entity + cfg.Workers.Fetch + 2); cfg.Database.MaxConns < need {
		a.log.Warn("database.max_conns is below the worker count; workers will queue for connections",
			"max_conns", cfg.Database.MaxConns, "recommended_at_least", need)
	}
	a.reader = NewReader(a.pool)

	// OAuth credentials need the key provider; static-token and unauthenticated
	// deployments need neither.
	var kp secrets.KeyProvider
	if cfg.Secrets.Local.Current != "" {
		kp, err = secrets.NewLocalKeyProvider(cfg.Secrets.Local)
		if err != nil {
			return err
		}
	}
	oauthConns := a.oauthConnections()
	durable := make([]string, 0, len(oauthConns))
	for _, c := range oauthConns {
		durable = append(durable, c.ID)
	}
	a.tokens = map[string]connector.TokenSource{}
	a.auth = connstate.New(connstate.Options{
		Load: a.reader.AuthorizationRequired, Durable: durable, Clock: a.clk,
		Logger: a.log.With("component", "connections"), Metrics: a.metrics, Recheck: a.o.AuthorizationRecheck,
		// A token lookup, never a provider API request: a cached token is
		// returned without I/O, an absent or unusable one fails before
		// anything is sent.
		Probe: func(ctx context.Context, conn string) error {
			ts := a.tokens[conn]
			if ts == nil {
				return nil
			}
			_, err := ts.Token(ctx)
			return err
		},
		OnResume: a.resumeDeferred,
	})
	if len(oauthConns) > 0 {
		a.oauthMgr, err = oauth.NewManager(a.pool, kp, &http.Client{Timeout: 45 * time.Second}, a.clk, oauth.Options{
			PublicBaseURL: cfg.HTTP.PublicBaseURL,
			Logger:        a.log,
			Metrics:       a.metrics,
			Connections:   oauthConns,
			// A credential stored by the callback served here resumes the
			// connection's work at once; one imported by another process is
			// noticed at the next refresh.
			OnAuthorized: func(string) { a.auth.Kick() },
		})
		if err != nil {
			return err
		}
	}

	limiter := ratelimit.NewPG(a.pool, ratelimit.Options{})
	a.connectors, err = buildConnectors(cfg, Registry(), func(c config.Connection) (connector.Deps, error) {
		d := connector.Deps{HTTP: newHTTPClient(c), Limiter: limiter, Clock: a.clk, Logger: a.log.With("connection", c.ID), Metrics: a.metrics}
		switch c.Auth.Type {
		case "oauth2":
			ts, err := a.oauthMgr.TokenSource(c)
			if err != nil {
				return d, err
			}
			d.Tokens = ts
		case "token":
			d.Tokens = oauth.StaticToken(c.Auth.Token)
		}
		if d.Tokens != nil {
			a.tokens[c.ID] = d.Tokens
		}
		return d, nil
	})
	if err != nil {
		return err
	}

	if errs := checkCapabilities(a.defs, a.connectors); len(errs) > 0 {
		return fmt.Errorf("pipelines do not fit the connectors:\n%w", errors.Join(errs...))
	}

	// The schema check comes before the first statement that touches
	// Conduit's tables, so an unmigrated database is reported as such and
	// not as whichever relation happens to be read first.
	a.st, err = pgstore.Open(ctx, a.pool, pgstore.Options{Logger: a.log})
	if err != nil {
		if errors.Is(err, pgstore.ErrSchema) && !a.o.Migrate {
			return fmt.Errorf("%w, or start conduitd run with --migrate", err)
		}
		return err
	}

	specs, err := bucketSpecs(a.connectors)
	if err != nil {
		return err
	}
	if len(specs) > 0 {
		if err := limiter.Ensure(ctx, specs); err != nil {
			return fmt.Errorf("rate limits: %w", err)
		}
	}
	if err := a.recordTopology(ctx); err != nil {
		return err
	}
	if err := a.clearStaleAuthorization(ctx); err != nil {
		return err
	}
	if a.oauthMgr != nil {
		// A connection that was never authorized is recorded as such now,
		// so status output shows it before any component asks for a token.
		if _, err := a.oauthMgr.MarkMissingCredentials(ctx); err != nil {
			return fmt.Errorf("record connections without credentials: %w", err)
		}
	}
	if err := a.auth.Refresh(ctx); err != nil {
		return fmt.Errorf("read connection states: %w", err)
	}
	// Work deferred for authorization by an earlier process is due again
	// for every connection that is usable now (a credential may have been
	// stored while no process was running to observe it).
	for _, c := range a.cfg.Connections() {
		if _, parked := a.auth.Parked(c.ID); !parked {
			a.resumeDeferred(ctx, c.ID)
		}
	}
	if err := a.wire(); err != nil {
		return err
	}
	return a.listen()
}

// clearStaleAuthorization returns configured connections that do not keep
// a credential in the database (auth.type token or none) from
// reauth_required to active. Their row can carry that state from an earlier
// configuration of the same id as an OAuth connection; nothing else would
// ever clear it, and status output would tell the operator to authorize a
// connection that cannot be authorized. The tracker never parks them from
// the database either (only OAuth connections are Durable).
func (a *App) clearStaleAuthorization(ctx context.Context) error {
	var ids []string
	authType := map[string]string{}
	for _, c := range a.cfg.Connections() {
		if c.Auth.Type != "oauth2" {
			ids = append(ids, c.ID)
			authType[c.ID] = c.Auth.Type
		}
	}
	cleared, err := a.st.ClearReauthRequired(ctx, ids)
	if err != nil {
		return fmt.Errorf("record connection states: %w", err)
	}
	for _, id := range cleared {
		a.log.Info("connection state reauth_required cleared: the connection does not use OAuth in this configuration",
			"connection", id, "auth_type", orNone(authType[id]))
	}
	return nil
}

func orNone(s string) string {
	if s == "" {
		return "none"
	}
	return s
}

// resumeDeferred makes the work that was deferred while conn had no usable
// credential due now (connstate Options.OnResume, and once per connection at
// start). Failures are logged: the work is then picked up at its deferral
// time, which is bounded by connstate.DefaultMaxDefer.
func (a *App) resumeDeferred(ctx context.Context, conn string) {
	if a.st == nil {
		return
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	intents, fetches, err := a.st.ResumeDeferred(rctx, conn)
	if err != nil {
		a.log.Warn("deferred work of the connection could not be made due; it runs at its deferral time", "connection", conn, "error", err)
		return
	}
	if intents > 0 || fetches > 0 {
		a.log.Info("deferred work of the connection is due again", "connection", conn, "intents", intents, "fetches", fetches)
	}
}

func (a *App) oauthConnections() []config.Connection {
	var out []config.Connection
	for _, c := range a.cfg.Connections() {
		if c.Auth.Type == "oauth2" {
			out = append(out, *c)
		}
	}
	return out
}

// migrate applies pending migrations, see ApplyMigrations.
func (a *App) migrate(ctx context.Context) error {
	applied, err := ApplyMigrations(ctx, a.cfg, "conduitd:"+a.node.ID, a.o.Version)
	if len(applied) > 0 {
		a.log.Info("migrations applied", "versions", applied)
	}
	return err
}

// recordTopology writes the configured connections and every pipeline
// version to the database, so that foreign keys, status views and
// `conduitctl mapping diff` see what this process runs.
func (a *App) recordTopology(ctx context.Context) error {
	var infos []store.ConnectionInfo
	for _, c := range a.cfg.Connections() {
		infos = append(infos, store.ConnectionInfo{ID: c.ID, Tenant: c.Tenant, Kind: c.Kind})
	}
	if err := a.st.UpsertConnections(ctx, infos); err != nil {
		return fmt.Errorf("record connections: %w", err)
	}
	for _, p := range a.defs.Pipelines.Pipelines {
		doc, ok := a.defs.Document(p.Tenant, p.Name)
		if !ok {
			return fmt.Errorf("pipeline %s/%s: source document not found", p.Tenant, p.Name)
		}
		err := a.st.RecordMapping(ctx, store.MappingVersion{
			Tenant: p.Tenant, Pipeline: p.Name, Version: p.Version, Digest: p.Digest, Document: doc})
		if errors.Is(err, store.ErrDuplicate) {
			return fmt.Errorf("pipeline %s/%s: version %d was deployed with different content; "+
				"raise `version` in the pipeline file (conduitctl mapping diff shows the change)", p.Tenant, p.Name, p.Version)
		}
		if err != nil {
			return fmt.Errorf("record pipeline %s/%s: %w", p.Tenant, p.Name, err)
		}
	}
	return nil
}

// wire constructs the engine, capture components and background services.
func (a *App) wire() error {
	cfg := a.cfg
	idSource := ids.V7()
	reqTimeout := func(conn string) time.Duration {
		if c, ok := cfg.Connection(conn); ok {
			return c.RequestTimeout.D
		}
		return 30 * time.Second
	}

	reducer := core.New(core.Options{IDs: idSource, Metrics: a.metrics, Logger: a.log})
	var err error
	a.engine, err = engine.New(engine.Options{
		Store: a.st, Reducer: reducer, Connectors: a.connectors, Pipelines: a.defs.Pipelines,
		Clock: a.clk, IDs: idSource, Owner: a.node.ID + "/entity",
		Workers: cfg.Workers, Intents: cfg.Intents, RequestTimeout: reqTimeout,
		Logger: a.log, Metrics: a.metrics, DrainTimeout: engineDrainTimeout(a.o.ShutdownGrace),
		Authorization: a.auth,
	})
	if err != nil {
		return err
	}

	in := intake.New(intake.Options{Pipelines: a.defs.Pipelines, Connectors: a.connectors, IDs: idSource,
		Clock: a.clk, Metrics: a.metrics, Logger: a.log})

	a.gate = capture.NewGate(a.st, cfg.Backpressure, a.clk, a.metrics)
	a.gate.SetLogger(a.log)
	tenants := make([]string, 0, len(cfg.Tenants))
	for _, t := range cfg.Tenants {
		tenants = append(tenants, t.ID)
	}
	a.gate.Track(tenants...)

	a.fetcher = capture.NewFetcher(capture.FetcherOptions{
		Store: a.st, Intake: in, Connectors: a.connectors, Gate: a.gate, Clock: a.clk, Owner: a.node.ID,
		Workers: cfg.Workers.Fetch, LeaseTTL: cfg.Workers.LeaseTTL.D, RequestTimeout: reqTimeout,
		Metrics: a.metrics, Logger: a.log, IDs: idSource, IdlePoll: cfg.Workers.IdlePoll.D,
		Authorization: a.auth,
	})

	for _, c := range a.cfg.Connections() {
		conn := *c
		cn := a.connectors[conn.ID]
		caps := cn.Capabilities()
		mapped := in.ObjectTypes(conn.ID)
		if len(mapped) == 0 {
			// A connection no pipeline reads from needs no capture.
			continue
		}
		if p, ok := cn.(connector.Poller); ok && caps.Poll {
			for _, stream := range intersect(p.Streams(), mapped) {
				a.pollers = append(a.pollers, capture.NewPoller(capture.PollerOptions{
					Store: a.st, Intake: in, Connector: cn, Connection: conn, Stream: stream,
					Gate: a.gate, Ops: a.st, Clock: a.clk, Owner: a.node.ID, LeaseTTL: cfg.Workers.LeaseTTL.D,
					Metrics: a.metrics, Logger: a.log, ObjectTypes: []string{stream}, IDs: idSource,
					Authorization: a.auth,
				}))
			}
		}
		if _, ok := cn.(connector.CDCSource); ok && caps.CDC {
			a.cdcs = append(a.cdcs, capture.NewCDC(capture.CDCOptions{
				Store: a.st, Intake: in, Connector: cn, Connection: conn, Gate: a.gate, Ops: a.st,
				Clock: a.clk, Owner: a.node.ID, LeaseTTL: cfg.Workers.LeaseTTL.D,
				Metrics: a.metrics, Logger: a.log, ObjectTypes: mapped, IDs: idSource,
				Authorization: a.auth,
			}))
		}
	}

	runner := reconcile.NewRunner(reconcile.Options{
		Store: a.st, Intake: in, Connectors: a.connectors, Pipelines: a.defs.Pipelines, Cursors: a.st,
		Clock: a.clk, PageDelay: cfg.Reconcile.PageDelay.D,
		Overlap: func(conn string) time.Duration {
			if c, ok := cfg.Connection(conn); ok && c.Poll != nil {
				return c.Poll.Overlap.D
			}
			return 0
		},
		Metrics: a.metrics, Logger: a.log, RequestTimeout: reqTimeout, IDs: idSource, Owner: a.node.ID,
		Authorization: a.auth,
	})
	a.ops = &operations{ops: a.st, reconcile: runner, owner: a.node.ID, ttl: a.o.OperationLeaseTTL,
		idle: 2 * time.Second, workers: 2, clk: a.clk, log: a.log.With("component", "operations")}

	a.sched = &scheduler{ops: a.st, reader: a.reader, node: a.node, actor: "conduitd:" + a.node.ID,
		interval: cfg.Reconcile.Interval.D, members: a.reconcileMembers(), ret: cfg.Retention,
		tick: a.o.SchedulerTick, clk: a.clk, log: a.log.With("component", "scheduler"), auth: a.auth}
	a.gauges = &gaugeRefresher{reader: a.reader, m: a.metrics, every: gaugeRefreshEvery, clk: a.clk,
		log: a.log.With("component", "metrics")}

	for _, c := range a.cfg.Connections() {
		a.preflight = append(a.preflight, a.connectors[c.ID])
	}

	var cb http.Handler
	if a.oauthMgr != nil {
		cb = a.oauthMgr.CallbackHandler()
	}
	tenantOf := map[string]string{}
	for _, c := range cfg.Connections() {
		tenantOf[c.ID] = c.Tenant
	}
	public := ingress.New(ingress.Options{
		Store: a.st, Intake: in, Connectors: a.connectors, Tenants: tenantOf,
		PublicBaseURL: cfg.HTTP.PublicBaseURL, MaxBodyBytes: cfg.HTTP.MaxBodyBytes,
		IngestTimeout: cfg.HTTP.IngestTimeout.D, Gate: a.gate, OAuthCallback: cb,
		Clock: a.clk, Metrics: a.metrics, Logger: a.log,
	})
	a.httpSrv = &http.Server{
		Handler:           public,
		ReadHeaderTimeout: cfg.HTTP.ReadTimeout.D,
		ReadTimeout:       cfg.HTTP.ReadTimeout.D,
		WriteTimeout:      90 * time.Second, // covers the OAuth callback, which exchanges the code with the provider
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          slog.NewLogLogger(a.log.Handler(), slog.LevelWarn),
	}
	a.adminSrv = &http.Server{
		Handler:           a.adminHandler(),
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          slog.NewLogLogger(a.log.Handler(), slog.LevelWarn),
	}
	return nil
}

// reconcileMembers lists the (connection, object type) pairs the scheduler
// keeps reconciled: members of a pipeline whose connector can enumerate.
func (a *App) reconcileMembers() []reconcileMember {
	var out []reconcileMember
	seen := map[reconcileMember]bool{}
	for _, p := range a.defs.Pipelines.Pipelines {
		for _, m := range p.Members {
			cn, ok := a.connectors[m.Connection]
			if !ok || !cn.Capabilities().List {
				continue
			}
			rm := reconcileMember{Tenant: p.Tenant, Connection: m.Connection, ObjectType: m.ObjectType}
			if !seen[rm] {
				seen[rm] = true
				out = append(out, rm)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Connection != out[j].Connection {
			return out[i].Connection < out[j].Connection
		}
		return out[i].ObjectType < out[j].ObjectType
	})
	return out
}

func (a *App) listen() error {
	var err error
	a.httpLn, err = net.Listen("tcp", a.cfg.HTTP.Listen)
	if err != nil {
		return fmt.Errorf("http.listen %q: %w", a.cfg.HTTP.Listen, err)
	}
	a.adminLn, err = net.Listen("tcp", a.cfg.Admin.Listen)
	if err != nil {
		return fmt.Errorf("admin.listen %q: %w", a.cfg.Admin.Listen, err)
	}
	return nil
}

func intersect(a, b []string) []string {
	in := make(map[string]bool, len(b))
	for _, s := range b {
		in[s] = true
	}
	var out []string
	for _, s := range a {
		if in[s] {
			out = append(out, s)
		}
	}
	return out
}

// engineDrainTimeout is how long the engine lets provider requests already in
// flight continue once Run cancels the workers. The engine's drain starts
// after the public listener has drained, and the store is closed when the
// grace expires; half the grace leaves the other half to the HTTP drain
// before it and to recording outcomes and releasing leases after it. A
// request cut short is recorded UNKNOWN and verified by the next holder; one
// whose outcome cannot be recorded before the store closes leaves its intent
// SENDING and its lease held until expiry, which is safe but slow.
func engineDrainTimeout(grace time.Duration) time.Duration {
	if d := grace / 2; d > 0 {
		return d
	}
	return grace
}

func newNodeID() string {
	host, _ := os.Hostname()
	if host == "" {
		host = "node"
	}
	var b [3]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), hex.EncodeToString(b[:]))
}

// Run starts every component and blocks until a termination signal, the
// cancellation of ctx, or a fatal component error. It then shuts down in
// the order that keeps data safe (ARCHITECTURE 18.1):
//
//  1. readiness turns false, so load balancers stop sending traffic;
//  2. the public listener stops accepting and in-flight webhook captures
//     finish, so every acknowledged delivery is durable;
//  3. workers are cancelled: the engine stops claiming and starts no new
//     request; requests in flight finish under their own timeout (up to the
//     engine's DrainTimeout, half the grace, after which they are
//     interrupted and recorded UNKNOWN for verification by the next holder);
//     leases are released so another replica continues at once;
//  4. after the grace period at most, the store, connectors, database pool
//     and trace exporter are closed.
//
// It returns the first fatal error, nil after a clean shutdown.
func (a *App) Run(ctx context.Context) error {
	if !a.running.CompareAndSwap(false, true) {
		return errors.New("app: already running")
	}
	defer a.Close()

	sigCtx, stopSignals := signal.NotifyContext(ctx, syscall.SIGTERM, syscall.SIGINT)
	defer stopSignals()
	// Workers outlive the signal context: they are cancelled explicitly, after
	// the public listener has drained.
	workCtx, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWork()

	fatal := make(chan error, 32)
	var wg sync.WaitGroup
	start := func(name string, fn func(context.Context) error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := fn(workCtx)
			if workCtx.Err() != nil {
				if err != nil && !errors.Is(err, context.Canceled) {
					a.log.Warn("component stopped with an error during shutdown", "component", name, "error", err)
				}
				return
			}
			if err == nil {
				err = errors.New("exited before shutdown")
			}
			fatal <- fmt.Errorf("%s: %w", name, err)
		}()
	}
	// The listeners are tracked apart from the workers: the admin listener has
	// to outlive them, so waiting for the workers must not wait for it.
	var serving sync.WaitGroup
	serve := func(name string, srv *http.Server, ln net.Listener) {
		serving.Add(1)
		go func() {
			defer serving.Done()
			if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				fatal <- fmt.Errorf("%s: %w", name, err)
			}
		}()
	}

	a.log.Info("starting", "version", a.o.Version, "http", a.httpLn.Addr().String(), "admin", a.adminLn.Addr().String(),
		"connections", len(a.connectors), "pipelines", len(a.defs.Pipelines.Pipelines),
		"pollers", len(a.pollers), "cdc_streams", len(a.cdcs))

	start("engine", a.engine.Run)
	start("capture gate", a.gate.Run)
	start("connection states", a.auth.Run)
	start("fetcher", a.fetcher.Run)
	for _, p := range a.pollers {
		start("poller", p.Run)
	}
	for _, c := range a.cdcs {
		start("cdc", c.Run)
	}
	start("operations", a.ops.Run)
	start("scheduler", a.sched.Run)
	start("metrics", a.gauges.Run)
	serve("http server", a.httpSrv, a.httpLn)
	serve("admin server", a.adminSrv, a.adminLn)
	go a.runPreflight(workCtx)

	var runErr error
	select {
	case <-sigCtx.Done():
		a.log.Info("shutdown requested")
		// A second signal during the drain terminates the process at once.
		stopSignals()
	case runErr = <-fatal:
		a.log.Error("fatal error; shutting down", "error", runErr)
	}

	a.draining.Store(true)
	grace, cancelGrace := context.WithTimeout(context.WithoutCancel(ctx), a.o.ShutdownGrace)
	defer cancelGrace()
	if err := a.httpSrv.Shutdown(grace); err != nil {
		a.log.Warn("public listener did not drain in time", "error", err)
		_ = a.httpSrv.Close()
	}
	cancelWork()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	// The admin listener stays up while workers drain, so that /readyz reports
	// the drain and metrics remain scrapeable until the end.
	adminDone := make(chan struct{})
	go func() {
		select {
		case <-done:
		case <-grace.Done():
		}
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_ = a.adminSrv.Shutdown(sctx)
		close(adminDone)
	}()
	select {
	case <-done:
	case <-grace.Done():
		a.log.Warn("shutdown grace period elapsed with components still running; closing resources anyway",
			"grace", a.o.ShutdownGrace.String())
	}
	<-adminDone
	serving.Wait()
	// Components that failed while draining may have queued errors; the first
	// fatal one stands.
	if runErr == nil {
		select {
		case runErr = <-fatal:
		default:
		}
	}
	a.log.Info("stopped")
	return runErr
}

// Close releases every resource. It is idempotent and safe to call after Run
// returned (Run calls it) or instead of Run.
func (a *App) Close() {
	a.closeMu.Do(func() {
		a.draining.Store(true)
		if a.httpLn != nil {
			_ = a.httpLn.Close()
		}
		if a.adminLn != nil {
			_ = a.adminLn.Close()
		}
		if a.st != nil {
			a.st.Close()
		}
		closeConnectors(a.connectors)
		if a.pool != nil {
			a.pool.Close()
		}
		if a.stopTrace != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := a.stopTrace(ctx); err != nil {
				a.log.Warn("flushing traces failed", "error", err)
			}
		}
	})
}

// runPreflight lets connectors check their remote prerequisites once, in
// the background. Problems are logged, never fatal: a provider outage must
// not keep webhooks from being captured, and writes re-check lazily.
func (a *App) runPreflight(ctx context.Context) {
	for _, c := range a.preflight {
		if _, parked := a.auth.Parked(c.ID()); parked {
			// Announced by the connection state tracker; checked after
			// authorization by the work itself.
			continue
		}
		pctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		checked, err := preflight(pctx, c)
		cancel()
		switch {
		case ctx.Err() != nil:
			return
		case a.auth.Report(c.ID(), err):
			// No usable credential: the tracker logged it once.
		case err != nil:
			a.log.Warn("connector preflight reported problems", "connection", c.ID(), "kind", c.Kind(), "error", err)
		case checked:
			a.log.Info("connector preflight passed", "connection", c.ID(), "kind", c.Kind())
		}
	}
}

var errDraining = errors.New("the process is shutting down")
