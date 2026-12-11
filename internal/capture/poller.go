package capture

import (
	"context"
	"encoding/json"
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
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connstate"
	"github.com/conduitsync/conduit/internal/ids"
	"github.com/conduitsync/conduit/internal/intake"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/telemetry"
)

// PollBackoffMax bounds the wait after consecutive poll failures.
const PollBackoffMax = 10 * time.Minute

// PollerOptions configures a Poller for one (connection, stream).
type PollerOptions struct {
	Store  store.Store
	Intake *intake.Intake
	// Connector must implement connector.Poller.
	Connector  connector.Connector
	Connection config.Connection
	Stream     string
	// Gate pauses polling under backpressure. Optional.
	Gate *Gate
	// Authorization pauses polling while the connection has no usable
	// credential. Optional (a token failure is still recognised and not
	// treated as a poll failure).
	Authorization *connstate.Tracker
	// Ops receives a reconciliation request per object type when the source
	// reports that the cursor can no longer be served.
	Ops      OperationRequester
	Clock    clock.Clock
	Owner    string
	LeaseTTL time.Duration
	Metrics  *telemetry.Metrics
	Logger   *slog.Logger

	// ObjectTypes are the object types the stream carries (default: the
	// stream name). Reconciliation is requested for the mapped ones.
	ObjectTypes []string
	// Rand drives backoff jitter. Optional.
	Rand *rand.Rand
	// IDs generates dead-letter and operation ids (default UUIDv7).
	IDs ids.Source
}

// StepResult describes one poll iteration.
type StepResult struct {
	// Records is the number of records in the committed page.
	Records int
	// More reports that another page is immediately available.
	More bool
	// Wait is how long the caller should wait before the next Step.
	Wait time.Duration
	// State is "polled", "lease_held", "fenced", "paused", "inactive",
	// "authorization_required", "resync_required" or "error".
	State string
}

// Poller reads one stream of one connection incrementally. At most one
// replica polls a stream at a time (cursor lease). Records of a page and the
// cursor position after them commit in one transaction, so a crash between
// reading a page and committing it re-reads the page; intake drops what is
// already in the log.
type Poller struct {
	o      PollerOptions
	key    store.CursorKey
	tenant string
	log    *slog.Logger
	m      *telemetry.Metrics
	j      *jitter
	ids    ids.Source

	mu        sync.Mutex
	lease     *store.CursorLease
	renewedAt time.Time
	failures  int
	cancelOp  context.CancelCauseFunc
}

// errLeaseLost cancels an in-flight poll whose cursor lease was taken over.
var errLeaseLost = errors.New("capture: cursor lease lost")

// NewPoller returns a Poller.
func NewPoller(o PollerOptions) *Poller {
	if o.Store == nil || o.Intake == nil || o.Connector == nil || o.Clock == nil {
		panic("capture: Poller needs Store, Intake, Connector and Clock")
	}
	if o.LeaseTTL <= 0 {
		o.LeaseTTL = 90 * time.Second
	}
	if o.Owner == "" {
		o.Owner = "poller"
	}
	if len(o.ObjectTypes) == 0 {
		o.ObjectTypes = []string{o.Stream}
	}
	p := &Poller{
		o: o, key: store.CursorKey{Connection: o.Connection.ID, Stream: o.Stream}, tenant: o.Connection.Tenant,
		log: logger(o.Logger).With(telemetry.AttrConnection, o.Connection.ID, telemetry.AttrStream, o.Stream),
		m:   o.Metrics, j: newJitter(o.Rand, o.Clock), ids: o.IDs,
	}
	if p.m == nil {
		p.m = telemetry.NewTestMetrics()
	}
	if p.ids == nil {
		p.ids = ids.V7()
	}
	return p
}

func (p *Poller) interval() time.Duration {
	if p.o.Connection.Poll != nil && p.o.Connection.Poll.Interval.D > 0 {
		return p.o.Connection.Poll.Interval.D
	}
	return 30 * time.Second
}

// Run polls until ctx ends, renewing the cursor lease in the background and
// releasing it on exit.
func (p *Poller) Run(ctx context.Context) error {
	if _, ok := p.o.Connector.(connector.Poller); !ok {
		return connector.Unavailable(p.o.Connection.ID, "poll", "connector does not implement incremental polling")
	}
	var wg sync.WaitGroup
	rctx, stop := context.WithCancel(ctx)
	wg.Add(1)
	go func() {
		defer wg.Done()
		p.renewLoop(rctx)
	}()
	defer func() {
		stop()
		wg.Wait()
		p.release()
	}()
	for {
		res, err := p.Step(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			p.log.Warn("poll failed", "state", res.State, "error", err, "retry_in", res.Wait)
		}
		if res.Wait > 0 {
			if p.o.Clock.Sleep(ctx, res.Wait) != nil {
				return nil
			}
		}
	}
}

// renewLoop renews the held lease every LeaseTTL/3. A takeover cancels the
// in-flight poll so that its page is not committed under a lost lease (the
// commit would be fenced anyway; cancelling saves the provider call).
func (p *Poller) renewLoop(ctx context.Context) {
	for {
		if p.o.Clock.Sleep(ctx, p.o.LeaseTTL/3) != nil {
			return
		}
		p.renew(ctx, true)
	}
}

// renew renews the held lease when force is set or a third of the TTL has
// passed since the last renewal. It returns false when the lease was lost.
func (p *Poller) renew(ctx context.Context, force bool) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.lease == nil {
		return false
	}
	if !force && p.o.Clock.Now().Sub(p.renewedAt) < p.o.LeaseTTL/3 {
		return true
	}
	l, err := p.o.Store.RenewCursor(ctx, *p.lease, p.o.LeaseTTL)
	switch {
	case err == nil:
		p.lease, p.renewedAt = &l, p.o.Clock.Now()
		return true
	case errors.Is(err, store.ErrFenced):
		p.m.FencedCommits.WithLabelValues("poll").Inc()
		p.log.Warn("cursor lease taken over")
		p.lease = nil
		if p.cancelOp != nil {
			p.cancelOp(errLeaseLost)
		}
		return false
	default:
		// Keep the lease; the next renewal retries. Commits stay safe
		// because AdvanceCursor checks the fence.
		p.log.Warn("cursor lease renewal failed", "error", err)
		return true
	}
}

func (p *Poller) release() {
	p.mu.Lock()
	l := p.lease
	p.lease = nil
	p.mu.Unlock()
	if l == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
	defer cancel()
	if err := p.o.Store.ReleaseCursor(ctx, *l); err != nil && !errors.Is(err, store.ErrFenced) {
		p.log.Warn("cursor release failed", "error", err)
	}
}

// heldLease returns a copy of the current lease, claiming the cursor when
// none is held. ok is false when no lease is held after the call.
func (p *Poller) heldLease(ctx context.Context) (store.CursorLease, bool, StepResult, error) {
	p.mu.Lock()
	held := p.lease != nil
	p.mu.Unlock()
	if held {
		if !p.renew(ctx, false) {
			return store.CursorLease{}, false, StepResult{State: "fenced"}, nil
		}
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.lease == nil {
			return store.CursorLease{}, false, StepResult{State: "fenced"}, nil
		}
		return *p.lease, true, StepResult{}, nil
	}
	nl, err := p.o.Store.ClaimCursor(ctx, p.key, p.tenant, p.o.Owner, p.o.LeaseTTL)
	if errors.Is(err, store.ErrLeaseHeld) {
		return store.CursorLease{}, false, StepResult{State: "lease_held", Wait: p.interval()}, nil
	}
	if err != nil {
		return store.CursorLease{}, false, StepResult{State: "error", Wait: p.failed()}, err
	}
	p.mu.Lock()
	cp := nl
	p.lease, p.renewedAt = &cp, p.o.Clock.Now()
	p.mu.Unlock()
	return nl, true, StepResult{}, nil
}

// parked is the result of a step while the connection has no usable
// credential: the cursor stays where it is (the next poll after
// authorization covers the gap) and the check repeats at most every
// the tracker's recheck interval.
func (p *Poller) parked() StepResult {
	p.mu.Lock()
	p.failures = 0
	p.mu.Unlock()
	return StepResult{State: "authorization_required", Wait: min(p.interval(), p.o.Authorization.Recheck())}
}

func (p *Poller) failed() time.Duration {
	p.mu.Lock()
	p.failures++
	n := p.failures
	p.mu.Unlock()
	return p.j.backoff(n, p.interval()/4, PollBackoffMax, 0)
}

// Step performs one poll iteration: hold the cursor lease, check status and
// backpressure, read one page, and commit its records with the new position.
func (p *Poller) Step(ctx context.Context) (StepResult, error) {
	src, ok := p.o.Connector.(connector.Poller)
	if !ok {
		return StepResult{State: "error", Wait: p.interval()},
			connector.Unavailable(p.o.Connection.ID, "poll", "connector does not implement incremental polling")
	}
	l, ok, res, err := p.heldLease(ctx)
	if !ok {
		return res, err
	}
	if l.Status != store.CursorActive {
		// resync_required waits for a reconciliation to reset the position;
		// paused and failed wait for an operator. The lease is released so
		// that RewindCursor (which takes the lease itself) can proceed.
		p.release()
		return StepResult{State: "inactive", Wait: p.interval()}, nil
	}
	if p.o.Gate != nil && p.o.Gate.Paused(p.tenant) {
		return StepResult{State: "paused", Wait: GateRefreshInterval}, nil
	}
	if _, parked := p.o.Authorization.Parked(p.key.Connection); parked {
		return p.parked(), nil
	}

	start := p.o.Clock.Now()
	ctx, span := telemetry.Tracer().Start(ctx, "capture.poll", trace.WithAttributes(
		attribute.String(telemetry.AttrConnection, p.key.Connection), attribute.String(telemetry.AttrStream, p.key.Stream)))
	defer span.End()

	opCtx, cancel := context.WithCancelCause(ctx)
	p.mu.Lock()
	p.cancelOp = cancel
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		p.cancelOp = nil
		p.mu.Unlock()
		cancel(nil)
	}()

	pctx, pcancel := context.WithTimeout(opCtx, connTimeout(p.o.Connection))
	page, err := src.Poll(pctx, p.key.Stream, nullToNil(l.Position))
	pcancel()
	if errors.Is(context.Cause(opCtx), errLeaseLost) {
		return StepResult{State: "fenced"}, nil
	}
	if ctx.Err() != nil {
		return StepResult{State: "error"}, ctx.Err()
	}
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "poll failed")
		if errors.Is(err, connector.ErrResyncRequired) {
			return p.resync(ctx, l, err)
		}
		if p.o.Authorization.Report(p.key.Connection, err) {
			// Nothing was read: no usable credential. Not a poll failure.
			return p.parked(), nil
		}
		return StepResult{State: "error", Wait: p.failed()}, err
	}

	err = p.o.Store.WithIntake(opCtx, func(tx store.IntakeTx) error {
		for _, rec := range page.Records {
			if err := p.observe(tx, rec); err != nil {
				return err
			}
		}
		return tx.AdvanceCursor(l, page.Cursor)
	})
	if err != nil {
		if errors.Is(err, store.ErrFenced) || errors.Is(context.Cause(opCtx), errLeaseLost) {
			p.m.FencedCommits.WithLabelValues("poll").Inc()
			p.mu.Lock()
			p.lease = nil
			p.mu.Unlock()
			return StepResult{State: "fenced"}, nil
		}
		if ctx.Err() != nil {
			return StepResult{State: "error"}, ctx.Err()
		}
		span.RecordError(err)
		span.SetStatus(codes.Error, "capture commit failed")
		return StepResult{State: "error", Wait: p.failed()}, fmt.Errorf("capture: poll commit %s/%s: %w", p.key.Connection, p.key.Stream, err)
	}

	p.mu.Lock()
	p.failures = 0
	if p.lease != nil && p.lease.Fence == l.Fence {
		p.lease.Position = append(json.RawMessage(nil), page.Cursor...)
	}
	p.mu.Unlock()
	now := p.o.Clock.Now()
	p.m.PollDuration.WithLabelValues(p.key.Connection, p.key.Stream).Observe(now.Sub(start).Seconds())
	if lag, known := lagSeconds(now, page.Records, page.More); known {
		p.m.CursorLagSeconds.WithLabelValues(p.key.Connection, p.key.Stream).Set(lag)
	}
	span.SetAttributes(attribute.Int("records", len(page.Records)), attribute.Bool("more", page.More))

	res = StepResult{State: "polled", Records: len(page.Records), More: page.More}
	if !page.More {
		res.Wait = p.interval()
	}
	return res, nil
}

// observe passes one record to intake. A record intake cannot store at all
// (connector defect) is dead-lettered and skipped rather than blocking the
// stream forever; ErrInvalidRecord is raised before any write, so the
// transaction remains usable.
func (p *Poller) observe(tx store.IntakeTx, rec connector.Record) error {
	_, err := p.o.Intake.Observe(tx, p.key.Connection, rec, store.OriginPoll, "poll:"+p.key.Stream)
	if !errors.Is(err, intake.ErrInvalidRecord) {
		return err
	}
	p.log.Error("skipping invalid record from poll", telemetry.AttrExternalID, rec.ID, "error", err)
	return tx.DeadLetter(&store.DeadLetter{
		ID: p.ids.New(), Tenant: p.tenant, Kind: store.DeadCursor, Ref: p.key.Connection + "/" + p.key.Stream,
		Connection: p.key.Connection, Class: "invalid_record", Message: err.Error(),
	})
}

// resync handles connector.ErrResyncRequired: the source can no longer serve
// changes from the stored position. The cursor is parked, an operator-visible
// dead letter is written, and a reconciliation is requested for every mapped
// object type of the stream; the reconciliation resets the cursor when done.
func (p *Poller) resync(ctx context.Context, l store.CursorLease, cause error) (StepResult, error) {
	err := handleResync(ctx, resyncDeps{
		st: p.o.Store, in: p.o.Intake, ops: p.o.Ops, ids: p.ids, clk: p.o.Clock, log: p.log,
		tenant: p.tenant, key: p.key, objectTypes: p.o.ObjectTypes, owner: p.o.Owner,
	}, l, cause)
	p.release()
	if errors.Is(err, store.ErrFenced) {
		return StepResult{State: "fenced"}, nil
	}
	return StepResult{State: "resync_required", Wait: p.interval()}, err
}

type resyncDeps struct {
	st          store.Store
	in          *intake.Intake
	ops         OperationRequester
	ids         ids.Source
	clk         clock.Clock
	log         *slog.Logger
	tenant      string
	key         store.CursorKey
	objectTypes []string
	owner       string
}

// ReconcileArgs is the argument document of an OpReconcile operation.
type ReconcileArgs struct {
	Tenant     string `json:"tenant"`
	Connection string `json:"connection"`
	ObjectType string `json:"object_type"`
	// Reason explains why the run was requested.
	Reason string `json:"reason,omitempty"`
}

func handleResync(ctx context.Context, d resyncDeps, l store.CursorLease, cause error) error {
	msg := cause.Error()
	if err := d.st.SetCursorStatus(ctx, l, store.CursorResyncRequired, msg); err != nil {
		return err
	}
	d.log.Error("cursor position no longer available at the source; reconciliation required", "error", cause)
	dl := &store.DeadLetter{
		ID: d.ids.New(), Tenant: d.tenant, Kind: store.DeadCursor, Ref: d.key.Connection + "/" + d.key.Stream,
		Connection: d.key.Connection, Class: "resync_required", Message: msg,
	}
	var errs []error
	if err := writeDeadLetter(ctx, d.st, dl); err != nil {
		errs = append(errs, err)
	}
	if d.ops == nil {
		d.log.Error("no operation requester configured; request reconciliation manually")
		return errors.Join(errs...)
	}
	for _, ot := range d.objectTypes {
		if d.in != nil && !d.in.Maps(d.key.Connection, ot) {
			continue
		}
		args, _ := json.Marshal(ReconcileArgs{Tenant: d.tenant, Connection: d.key.Connection, ObjectType: ot,
			Reason: "cursor " + d.key.Stream + " requires resynchronization"})
		op := &store.Operation{
			ID: d.ids.New(), Kind: store.OpReconcile, Args: args, State: "pending",
			RequestedBy: d.owner, RequestedAt: d.clk.Now(),
		}
		if err := d.ops.RequestOperation(ctx, op); err != nil {
			errs = append(errs, fmt.Errorf("capture: request reconcile of %s/%s: %w", d.key.Connection, ot, err))
		}
	}
	return errors.Join(errs...)
}

func nullToNil(pos json.RawMessage) json.RawMessage {
	if len(pos) == 0 || string(pos) == "null" {
		return nil
	}
	return pos
}

// connTimeout is the connection's request timeout (30 s when unset).
func connTimeout(c config.Connection) time.Duration {
	if c.RequestTimeout.D > 0 {
		return c.RequestTimeout.D
	}
	return 30 * time.Second
}

// lagSeconds estimates the age of the newest change covered by a committed
// position: now minus the newest modification time in the batch. An empty
// final page means the reader is caught up (lag 0). known is false when the
// batch carries no modification times.
func lagSeconds(now time.Time, recs []connector.Record, more bool) (lag float64, known bool) {
	if len(recs) == 0 {
		return 0, !more
	}
	var newest time.Time
	for _, r := range recs {
		if r.ModifiedAt.After(newest) {
			newest = r.ModifiedAt
		}
	}
	if newest.IsZero() {
		return 0, false
	}
	if d := now.Sub(newest); d > 0 {
		return d.Seconds(), true
	}
	return 0, true
}
