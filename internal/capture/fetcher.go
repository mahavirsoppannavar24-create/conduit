package capture

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connstate"
	"github.com/conduitsync/conduit/internal/ids"
	"github.com/conduitsync/conduit/internal/intake"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/telemetry"
)

// Fetch retry policy.
const (
	FetchBackoffBase = 2 * time.Second
	FetchBackoffMax  = 10 * time.Minute
	// FetchMaxAttempts bounds attempts for failures that need operator
	// action (Auth, Rejected, Unavailable); the task is then dead-lettered.
	// Transient failures are retried without bound.
	FetchMaxAttempts = 8
)

// Fetch task reasons. The reason selects the origin recorded on the event.
const (
	ReasonWebhook   = "webhook"
	ReasonVerify    = "verify"
	ReasonReconcile = "reconcile"
)

// FetcherOptions configures a Fetcher.
type FetcherOptions struct {
	Store      store.Store
	Intake     *intake.Intake
	Connectors connector.Resolver
	Clock      clock.Clock
	// Owner prefixes the lease owner of every worker (node id).
	Owner string
	// Workers is the number of concurrent claim loops in Run (default 1).
	Workers  int
	LeaseTTL time.Duration
	// RequestTimeout bounds one Fetch call per connection (default 30 s).
	RequestTimeout func(connection string) time.Duration
	Metrics        *telemetry.Metrics
	Logger         *slog.Logger

	// Rand drives backoff jitter (seeded in simulation). Optional.
	Rand *rand.Rand
	// IDs generates dead-letter ids (default UUIDv7).
	IDs ids.Source
	// ClaimLimit is the number of tasks claimed per Step (default 64).
	ClaimLimit int
	// IdlePoll is the longest wait for new work in Run (default 2 s).
	IdlePoll time.Duration
	// Gate, when set, stops fetching for tenants whose entity backlog is
	// above the high watermark (section 7.6 of the design). Their hints stay
	// queued as due fetch tasks, so a sustained backlog eventually trips
	// Gate.RejectIngress for webhooks instead of growing entity work without
	// bound. Without a Gate the fetcher never pauses.
	Gate *Gate
	// Authorization parks the tasks of connections without a usable
	// credential: they are deferred by its Defer interval without being
	// fetched and without counting an attempt, so they are never
	// dead-lettered for it. Nil parks nothing (a token failure is still
	// recognised and deferred).
	Authorization *connstate.Tracker
}

// Fetcher turns fetch tasks into observations: it reads the authoritative
// current state of each hinted record and passes it to intake in the same
// transaction that completes the task.
//
// Coalescing happens in the store: hints for one record key share one task
// whose generation is bumped by every hint. CompleteFetch removes the task
// only if no hint arrived since the claim; otherwise the task is re-armed and
// fetched again, so a change that happened after the provider served our
// read is never lost.
type Fetcher struct {
	o   FetcherOptions
	log *slog.Logger
	m   *telemetry.Metrics
	j   *jitter
	ids ids.Source
}

// NewFetcher returns a Fetcher. Store, Intake, Connectors and Clock are required.
func NewFetcher(o FetcherOptions) *Fetcher {
	if o.Store == nil || o.Intake == nil || o.Connectors == nil || o.Clock == nil {
		panic("capture: Fetcher needs Store, Intake, Connectors and Clock")
	}
	if o.Workers <= 0 {
		o.Workers = 1
	}
	if o.LeaseTTL <= 0 {
		o.LeaseTTL = 90 * time.Second
	}
	if o.ClaimLimit <= 0 {
		o.ClaimLimit = 64
	}
	if o.IdlePoll <= 0 {
		o.IdlePoll = 2 * time.Second
	}
	if o.Owner == "" {
		o.Owner = "fetcher"
	}
	f := &Fetcher{o: o, log: logger(o.Logger), m: o.Metrics, j: newJitter(o.Rand, o.Clock), ids: o.IDs}
	if f.m == nil {
		f.m = telemetry.NewTestMetrics()
	}
	if f.ids == nil {
		f.ids = ids.V7()
	}
	return f
}

// Run runs Workers claim loops until ctx ends. Each loop claims a batch,
// processes it, and waits for new work (store notification or IdlePoll)
// when the queue was empty.
func (f *Fetcher) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	for i := 0; i < f.o.Workers; i++ {
		owner := fmt.Sprintf("%s/fetch-%d", f.o.Owner, i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			f.loop(ctx, owner)
		}()
	}
	wg.Wait()
	return nil
}

func (f *Fetcher) loop(ctx context.Context, owner string) {
	failures := 0
	for ctx.Err() == nil {
		r, err := f.step(ctx, owner)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			failures++
			d := f.j.backoff(failures, time.Second, time.Minute, 0)
			f.log.Error("fetch worker step failed", telemetry.AttrComponent, "fetch", "error", err, "retry_in", d)
			if f.o.Clock.Sleep(ctx, d) != nil {
				return
			}
			continue
		}
		failures = 0
		switch {
		case r.gated:
			// Store notifications keep arriving from the paused tenants'
			// webhooks; the gate only changes at its refresh interval.
			if f.o.Clock.Sleep(ctx, GateRefreshInterval) != nil {
				return
			}
		case r.claimed == 0:
			if err := f.o.Store.WaitForWork(ctx, f.o.IdlePoll); err != nil {
				return
			}
		}
	}
}

// Step claims one batch of due fetch tasks and processes it. It returns the
// number of tasks claimed (including tasks left leased unprocessed because
// their tenant is paused or the lease budget ran out). Simulations call it
// directly.
func (f *Fetcher) Step(ctx context.Context) (int, error) {
	r, err := f.step(ctx, f.o.Owner)
	return r.claimed, err
}

type groupKey struct{ connection, objectType string }

// stepResult describes one claim batch.
type stepResult struct {
	claimed int
	// gated: no claim was made because every tenant that may have due
	// fetch tasks is paused by the gate.
	gated bool
}

// leaseBudget keeps provider reads of one claim batch inside the batch's
// lease. All tasks of a batch share one LeaseTTL and nothing renews it, so a
// read that starts too late would finish after the lease expired: another
// worker may then have re-claimed the task and read the record again, and
// this worker's commit is fenced and discarded. Under provider rate limiting
// (when quota matters most) each read can take up to the request timeout,
// which makes late reads the rule rather than the exception for long
// batches.
//
// A read is started only if it can finish, at the connection's request
// timeout (which also bounds the rate-limiter wait inside the call), with a
// reserve left for the commit. Tasks that do not fit are left leased and
// untouched: they become claimable when the lease expires, at most one
// request timeout plus the reserve later, and are read once by whoever
// claims them. The first read of a batch always starts, so a request timeout
// configured longer than the lease still makes progress.
type leaseBudget struct {
	clk      clock.Clock
	deadline time.Time
	reserve  time.Duration
	started  bool
	skipped  int
}

func (b *leaseBudget) admit(call time.Duration) bool {
	if !b.started {
		b.started = true
		return true
	}
	return !b.clk.Now().Add(call + b.reserve).After(b.deadline)
}

func (f *Fetcher) step(ctx context.Context, owner string) (stepResult, error) {
	if f.o.Gate != nil && !f.o.Gate.fetchWorkAvailable() {
		return stepResult{gated: true}, nil
	}
	// The lease deadline is measured from before the claim on this
	// process's clock: the store sets expiry later (claim time plus TTL),
	// so the local deadline is never past the real one, whatever the offset
	// between this clock and the database clock.
	budget := &leaseBudget{clk: f.o.Clock, deadline: f.o.Clock.Now().Add(f.o.LeaseTTL), reserve: f.o.LeaseTTL / 10}
	tasks, err := f.o.Store.ClaimFetches(ctx, owner, f.o.ClaimLimit, f.o.LeaseTTL)
	if err != nil {
		return stepResult{}, err
	}
	res := stepResult{claimed: len(tasks)}
	if len(tasks) == 0 {
		return res, nil
	}
	tasks, held := f.withoutPaused(tasks)
	tasks, err = f.withoutParked(ctx, tasks)
	if err != nil {
		return res, err
	}
	// Group in claim order (oldest due first) so a large group does not
	// starve the others within a batch.
	var order []groupKey
	groups := map[groupKey][]store.FetchTask{}
	for _, t := range tasks {
		k := groupKey{t.Key.Connection, t.Key.ObjectType}
		if _, ok := groups[k]; !ok {
			order = append(order, k)
		}
		groups[k] = append(groups[k], t)
	}
	var firstErr error
	for _, k := range order {
		if err := f.runGroup(ctx, budget, k, groups[k]); err != nil {
			if ctx.Err() != nil {
				return res, ctx.Err()
			}
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	if budget.skipped > 0 || held > 0 {
		f.log.Debug("fetch tasks left leased for a later claim", telemetry.AttrComponent, "fetch",
			"lease_budget_exhausted", budget.skipped, "backpressure_paused", held)
	}
	return res, firstErr
}

// withoutPaused removes the tasks of tenants the gate has paused and returns
// how many it removed. ClaimFetches cannot filter by tenant, so those tasks
// were leased by this claim; they are left leased and untouched. That keeps
// them due (they count towards DueFetches, which drives RejectIngress) and
// keeps every worker from claiming them again until the lease expires.
func (f *Fetcher) withoutPaused(tasks []store.FetchTask) ([]store.FetchTask, int) {
	if f.o.Gate == nil {
		return tasks, 0
	}
	kept := tasks[:0:0]
	for _, t := range tasks {
		if !f.o.Gate.Paused(t.Tenant) {
			kept = append(kept, t)
		}
	}
	return kept, len(tasks) - len(kept)
}

// withoutParked defers the tasks of connections whose work is parked
// (no usable credential) and returns the others.
func (f *Fetcher) withoutParked(ctx context.Context, tasks []store.FetchTask) ([]store.FetchTask, error) {
	if f.o.Authorization == nil {
		return tasks, nil
	}
	kept := tasks[:0:0]
	var firstErr error
	for _, t := range tasks {
		reason, parked := f.o.Authorization.Parked(t.Key.Connection)
		if !parked {
			kept = append(kept, t)
			continue
		}
		if err := f.deferTask(ctx, t, reason); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return kept, firstErr
}

// deferTask releases a task of a parked connection for the tracker's
// deferral from now, without counting an attempt.
func (f *Fetcher) deferTask(ctx context.Context, t store.FetchTask, reason string) error {
	err := f.o.Store.DeferFetch(ctx, t, f.o.Clock.Now().Add(f.o.Authorization.Defer(t.Key.Connection)), store.DeferredForAuthorization+reason)
	if errors.Is(err, store.ErrFenced) {
		f.m.FencedCommits.WithLabelValues("fetch").Inc()
		return nil
	}
	return err
}

func (f *Fetcher) runGroup(ctx context.Context, budget *leaseBudget, k groupKey, tasks []store.FetchTask) error {
	c, ok := f.o.Connectors.Connector(k.connection)
	if !ok {
		return f.deadAll(ctx, tasks, "unavailable",
			fmt.Sprintf("connection %q is not configured; hints for it cannot be fetched", k.connection))
	}
	fr, ok := c.(connector.Fetcher)
	if !ok {
		// The generic webhook connector delivers snapshots and cannot be
		// read back. A fetch task for it is a configuration error (for
		// example a deferred identity on a member without fetch), never
		// silently dropped.
		return f.deadAll(ctx, tasks, "unavailable",
			fmt.Sprintf("connector %q (%s) cannot fetch records; the %s hint cannot be resolved", k.connection, c.Kind(), k.objectType))
	}
	size := fr.MaxFetchBatch()
	if size <= 0 {
		size = 1
	}
	var firstErr error
	for start := 0; start < len(tasks); start += size {
		end := min(start+size, len(tasks))
		if err := f.fetchChunk(ctx, budget, fr, k, tasks[start:end]); err != nil {
			if ctx.Err() != nil {
				return err
			}
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (f *Fetcher) fetchChunk(ctx context.Context, budget *leaseBudget, fr connector.Fetcher, k groupKey, chunk []store.FetchTask) error {
	timeout := requestTimeout(f.o.RequestTimeout, k.connection)
	if !budget.admit(timeout) {
		budget.skipped += len(chunk)
		return nil
	}
	ctx, span := telemetry.Tracer().Start(ctx, "capture.fetch", trace.WithAttributes(
		attribute.String(telemetry.AttrConnection, k.connection),
		attribute.String(telemetry.AttrObjectType, k.objectType),
		attribute.Int("records", len(chunk))))
	defer span.End()

	idList := make([]string, len(chunk))
	for i, t := range chunk {
		idList[i] = t.Key.ExternalID
	}
	fctx, cancel := context.WithTimeout(ctx, timeout)
	recs, err := fr.Fetch(fctx, k.objectType, idList)
	cancel()
	if ctx.Err() != nil {
		// Shutting down: leave the tasks leased; they are re-claimed after
		// the lease expires.
		return ctx.Err()
	}
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, connector.ClassOf(err).String())
		if f.o.Authorization.Report(k.connection, err) {
			// Nothing was read: the connection has no usable credential.
			var firstErr error
			for _, t := range chunk {
				if e := f.deferTask(ctx, t, err.Error()); e != nil && firstErr == nil {
					firstErr = e
				}
			}
			return firstErr
		}
		if connector.ClassOf(err) == connector.ClassNotFound {
			if len(chunk) == 1 {
				// The record is gone: observe a tombstone.
				return f.commit(ctx, chunk[0], connector.Record{ObjectType: k.objectType, ID: chunk[0].Key.ExternalID, Deleted: true})
			}
			// A batch read should report absent ids as tombstones; a
			// call-level NotFound is ambiguous, so isolate each id.
			var firstErr error
			for _, t := range chunk {
				if err := f.fetchChunk(ctx, budget, fr, k, []store.FetchTask{t}); err != nil && firstErr == nil {
					firstErr = err
				}
			}
			return firstErr
		}
		return f.failAll(ctx, chunk, err)
	}
	byID := make(map[string]connector.Record, len(recs))
	for _, r := range recs {
		if r.ObjectType == "" {
			r.ObjectType = k.objectType
		}
		byID[r.ID] = r
	}
	var firstErr error
	for _, t := range chunk {
		r, ok := byID[t.Key.ExternalID]
		if !ok {
			// Fetch must return a tombstone for absent ids. A missing entry
			// is a connector defect; assuming deletion could destroy data.
			err := &connector.Error{Class: connector.ClassRejected, Connection: k.connection, Op: "fetch",
				Message: "fetch returned no record (and no tombstone) for id " + t.Key.ExternalID}
			if e := f.fail(ctx, t, err); e != nil && firstErr == nil {
				firstErr = e
			}
			continue
		}
		if err := f.commit(ctx, t, r); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// originFor maps a fetch reason to the event origin.
func originFor(reason string) store.Origin {
	switch reason {
	case ReasonWebhook:
		return store.OriginWebhook
	case ReasonVerify:
		return store.OriginVerify
	case ReasonReconcile:
		return store.OriginReconcile
	}
	return store.OriginPoll
}

// commit observes rec and completes the task in one capture transaction.
func (f *Fetcher) commit(ctx context.Context, t store.FetchTask, rec connector.Record) error {
	origin := originFor(t.Reason)
	err := f.o.Store.WithIntake(ctx, func(tx store.IntakeTx) error {
		htx := &heldTaskTx{IntakeTx: tx, task: t}
		if _, err := f.o.Intake.Observe(htx, t.Key.Connection, rec, origin, "fetch:"+t.Reason); err != nil {
			return err
		}
		if err := tx.CompleteFetch(t); err != nil {
			return err
		}
		return htx.reschedule()
	})
	switch {
	case err == nil:
		return nil
	case errors.Is(err, store.ErrFenced):
		// Another worker re-claimed the task after our lease expired; it
		// fetches again and commits its own read.
		f.m.FencedCommits.WithLabelValues("fetch").Inc()
		f.log.Debug("fetch task fenced", telemetry.AttrConnection, t.Key.Connection,
			telemetry.AttrExternalID, t.Key.ExternalID, telemetry.AttrFence, t.Fence)
		return nil
	case errors.Is(err, intake.ErrInvalidRecord):
		return f.dead(ctx, t, "invalid_record", err.Error())
	case ctx.Err() != nil:
		return ctx.Err()
	}
	f.log.Warn("fetch capture failed; retrying", telemetry.AttrConnection, t.Key.Connection,
		telemetry.AttrObjectType, t.Key.ObjectType, telemetry.AttrExternalID, t.Key.ExternalID, "error", err)
	return f.retry(ctx, t, f.j.backoff(t.Attempts+1, FetchBackoffBase, FetchBackoffMax, 0), err.Error())
}

// heldTaskTx is the capture transaction of a fetch commit. It intercepts a
// fetch enqueued during Observe for the very record whose task this worker
// holds, and applies it only after CompleteFetch.
//
// Intake enqueues such a fetch when it defers identity resolution (a create
// in the member is unverified): the record must be read again after
// CreateDeferral. Applied in place, that enqueue would coalesce into the
// leased task (bumping gen, keeping the task's past due time), and
// CompleteFetch would then take the gen change for a hint that arrived
// during the read and re-arm the task due now with attempts reset. The
// fetcher would read the record again immediately, be deferred again, and
// spin for as long as the create stays unverified, spending provider quota
// that the create's own verification needs.
//
// Applied after the completion, the enqueue does what intake meant: when no
// hint arrived during the read, the completion removed the task and the
// enqueue creates a fresh one due at the deferral time; when a hint did
// arrive, the completion re-armed the task due now and the enqueue coalesces
// into it, so the new hint is honoured at once. Lock order is unchanged:
// entity rows (Observe) before the fetch row (completion).
type heldTaskTx struct {
	store.IntakeTx
	task    store.FetchTask
	pending *pendingEnqueue
}

type pendingEnqueue struct {
	tenant, reason string
	due            time.Time
	hintDeleted    bool
}

func (h *heldTaskTx) EnqueueFetch(key store.RecordKey, tenant string, due time.Time, reason string, hintDeleted bool) error {
	if key != h.task.Key {
		return h.IntakeTx.EnqueueFetch(key, tenant, due, reason, hintDeleted)
	}
	p := h.pending
	if p == nil {
		h.pending = &pendingEnqueue{tenant: tenant, reason: reason, due: due, hintDeleted: hintDeleted}
		return nil
	}
	// Coalesce like the store does: earliest due, latest reason, hints OR-ed.
	if due.Before(p.due) {
		p.due = due
	}
	if reason != "" {
		p.reason = reason
	}
	p.hintDeleted = p.hintDeleted || hintDeleted
	return nil
}

// reschedule applies the intercepted enqueue; it must run after CompleteFetch.
func (h *heldTaskTx) reschedule() error {
	p := h.pending
	if p == nil {
		return nil
	}
	return h.IntakeTx.EnqueueFetch(h.task.Key, p.tenant, p.due, p.reason, p.hintDeleted)
}

func (f *Fetcher) failAll(ctx context.Context, chunk []store.FetchTask, err error) error {
	var firstErr error
	for _, t := range chunk {
		if e := f.fail(ctx, t, err); e != nil && firstErr == nil {
			firstErr = e
		}
	}
	return firstErr
}

// fail applies the read error-class table to one task.
func (f *Fetcher) fail(ctx context.Context, t store.FetchTask, err error) error {
	attempt := t.Attempts + 1
	delay := f.j.backoff(attempt, FetchBackoffBase, FetchBackoffMax, connector.RetryAfterOf(err))
	if retryableRead(err) {
		return f.retry(ctx, t, delay, err.Error())
	}
	// Auth, Rejected, Unavailable (and classes that do not apply to reads):
	// these need an operator unless they clear up on their own (a refreshed
	// grant, a provider fix). Bounded retries, then a dead letter.
	if attempt >= FetchMaxAttempts {
		return f.dead(ctx, t, connector.ClassOf(err).String(), err.Error())
	}
	f.log.Warn("fetch failed", telemetry.AttrConnection, t.Key.Connection, telemetry.AttrObjectType, t.Key.ObjectType,
		telemetry.AttrExternalID, t.Key.ExternalID, telemetry.AttrClass, connector.ClassOf(err).String(),
		"attempt", attempt, "error", err)
	return f.retry(ctx, t, delay, err.Error())
}

func (f *Fetcher) retry(ctx context.Context, t store.FetchTask, delay time.Duration, cause string) error {
	err := f.o.Store.RetryFetch(ctx, t, f.o.Clock.Now().Add(delay), cause)
	if errors.Is(err, store.ErrFenced) {
		f.m.FencedCommits.WithLabelValues("fetch").Inc()
		return nil
	}
	return err
}

func (f *Fetcher) dead(ctx context.Context, t store.FetchTask, class, msg string) error {
	d := &store.DeadLetter{
		ID: f.ids.New(), Tenant: t.Tenant, Kind: store.DeadFetch, Ref: t.Key.String(),
		Connection: t.Key.Connection, Class: class, Message: msg,
	}
	err := f.o.Store.DeadFetch(ctx, t, d)
	if errors.Is(err, store.ErrFenced) {
		f.m.FencedCommits.WithLabelValues("fetch").Inc()
		return nil
	}
	if err == nil {
		f.log.Error("fetch task dead-lettered", telemetry.AttrConnection, t.Key.Connection,
			telemetry.AttrObjectType, t.Key.ObjectType, telemetry.AttrExternalID, t.Key.ExternalID,
			telemetry.AttrClass, class, "error", msg)
	}
	return err
}

func (f *Fetcher) deadAll(ctx context.Context, tasks []store.FetchTask, class, msg string) error {
	var firstErr error
	for _, t := range tasks {
		if err := f.dead(ctx, t, class, msg); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
