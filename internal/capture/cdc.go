package capture

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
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

// CDCStream is the cursor stream name of a connection's change stream.
const CDCStream = "cdc"

// CDCOptions configures the CDC runner of one connection.
type CDCOptions struct {
	Store  store.Store
	Intake *intake.Intake
	// Connector must implement connector.CDCSource.
	Connector  connector.Connector
	Connection config.Connection
	// Gate pauses the stream under backpressure. Optional.
	Gate *Gate
	// Authorization holds the stream while the connection has no usable
	// credential. Optional.
	Authorization *connstate.Tracker
	Ops           OperationRequester
	Clock         clock.Clock
	Owner         string
	LeaseTTL      time.Duration
	Metrics       *telemetry.Metrics
	Logger        *slog.Logger

	// ObjectTypes for which reconciliation is requested when the position is
	// lost (default: every object type of the connection that is mapped).
	ObjectTypes []string
	// RetryInterval is the wait before re-trying to claim a cursor held by
	// another replica or not active (default 10 s).
	RetryInterval time.Duration
	Rand          *rand.Rand
	IDs           ids.Source
}

// CDC runs a connection's change stream. One replica holds the cursor lease
// and streams; each sink commit stores the observed records and the source
// position after them in one transaction, and the source acknowledges that
// position upstream only after the commit returned. A takeover of the lease
// makes the next commit fail with store.ErrFenced, which cancels the stream.
type CDC struct {
	o      CDCOptions
	key    store.CursorKey
	tenant string
	log    *slog.Logger
	m      *telemetry.Metrics
	j      *jitter
	ids    ids.Source

	mu       sync.Mutex
	position json.RawMessage
}

// Cancellation causes of a running stream.
var (
	errPaused = errors.New("capture: ingestion paused by backpressure")
)

// NewCDC returns a CDC runner.
func NewCDC(o CDCOptions) *CDC {
	if o.Store == nil || o.Intake == nil || o.Connector == nil || o.Clock == nil {
		panic("capture: CDC needs Store, Intake, Connector and Clock")
	}
	if o.LeaseTTL <= 0 {
		o.LeaseTTL = 90 * time.Second
	}
	if o.RetryInterval <= 0 {
		o.RetryInterval = 10 * time.Second
	}
	if o.Owner == "" {
		o.Owner = "cdc"
	}
	if len(o.ObjectTypes) == 0 {
		o.ObjectTypes = o.Intake.ObjectTypes(o.Connection.ID)
	}
	c := &CDC{
		o: o, key: store.CursorKey{Connection: o.Connection.ID, Stream: CDCStream}, tenant: o.Connection.Tenant,
		log: logger(o.Logger).With(telemetry.AttrConnection, o.Connection.ID, telemetry.AttrStream, CDCStream),
		m:   o.Metrics, j: newJitter(o.Rand, o.Clock), ids: o.IDs,
	}
	if c.m == nil {
		c.m = telemetry.NewTestMetrics()
	}
	if c.ids == nil {
		c.ids = ids.V7()
	}
	return c
}

// Position returns the last committed position known to this runner.
func (c *CDC) Position() json.RawMessage {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append(json.RawMessage(nil), c.position...)
}

func (c *CDC) setPosition(p json.RawMessage) {
	c.mu.Lock()
	c.position = append(json.RawMessage(nil), p...)
	c.mu.Unlock()
}

// Run streams until ctx ends.
func (c *CDC) Run(ctx context.Context) error {
	src, ok := c.o.Connector.(connector.CDCSource)
	if !ok {
		return connector.Unavailable(c.o.Connection.ID, "cdc", "connector does not implement a change stream")
	}
	failures := 0
	for ctx.Err() == nil {
		l, err := c.o.Store.ClaimCursor(ctx, c.key, c.tenant, c.o.Owner, c.o.LeaseTTL)
		if errors.Is(err, store.ErrLeaseHeld) {
			if c.o.Clock.Sleep(ctx, c.o.RetryInterval) != nil {
				return nil
			}
			continue
		}
		if err != nil {
			failures++
			d := c.j.backoff(failures, time.Second, PollBackoffMax, 0)
			c.log.Warn("cdc cursor claim failed", "error", err, "retry_in", d)
			if c.o.Clock.Sleep(ctx, d) != nil {
				return nil
			}
			continue
		}
		failures = 0
		if l.Status != store.CursorActive {
			c.release(l)
			if c.o.Clock.Sleep(ctx, c.o.RetryInterval) != nil {
				return nil
			}
			continue
		}
		c.session(ctx, src, l)
	}
	return nil
}

func (c *CDC) release(l store.CursorLease) {
	ctx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
	defer cancel()
	if err := c.o.Store.ReleaseCursor(ctx, l); err != nil && !errors.Is(err, store.ErrFenced) {
		c.log.Warn("cdc cursor release failed", "error", err)
	}
}

// session streams while the lease is held. It returns when ctx ends, the
// lease is lost, or the source requires resynchronization.
func (c *CDC) session(ctx context.Context, src connector.CDCSource, l store.CursorLease) {
	sctx, cancel := context.WithCancelCause(ctx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		c.renewLoop(sctx, cancel, l)
	}()
	lost := false
	defer func() {
		cancel(nil)
		wg.Wait()
		if !lost {
			c.release(l)
		}
	}()

	c.setPosition(l.Position)
	failures := 0
	for {
		if c.o.Gate != nil {
			if c.o.Gate.waitWhilePaused(sctx, c.o.Clock, c.tenant) != nil {
				lost = errors.Is(context.Cause(sctx), errLeaseLost)
				return
			}
		}
		for {
			if _, parked := c.o.Authorization.Parked(c.key.Connection); !parked {
				break
			}
			if c.o.Clock.Sleep(sctx, connstate.RefreshInterval) != nil {
				lost = errors.Is(context.Cause(sctx), errLeaseLost)
				return
			}
		}
		rctx, rcancel := context.WithCancelCause(sctx)
		var wwg sync.WaitGroup
		if c.o.Gate != nil {
			wwg.Add(1)
			go func() {
				defer wwg.Done()
				c.watchGate(rctx, rcancel)
			}()
		}
		sink := &cdcSink{c: c, lease: l, cancel: rcancel}
		start := c.Position()
		err := src.RunCDC(rctx, nullToNil(start), sink)
		cause := context.Cause(rctx)
		rcancel(nil)
		wwg.Wait()

		switch {
		case errors.Is(cause, errLeaseLost) || errors.Is(err, store.ErrFenced):
			lost = true
			c.log.Warn("cdc cursor lease lost; stream stopped")
			return
		case ctx.Err() != nil:
			return
		case errors.Is(cause, errPaused):
			c.log.Info("cdc stream paused by backpressure")
			continue
		case errors.Is(err, connector.ErrResyncRequired):
			err := handleResync(ctx, resyncDeps{
				st: c.o.Store, in: c.o.Intake, ops: c.o.Ops, ids: c.ids, clk: c.o.Clock, log: c.log,
				tenant: c.tenant, key: c.key, objectTypes: c.o.ObjectTypes, owner: c.o.Owner,
			}, l, err)
			if errors.Is(err, store.ErrFenced) {
				lost = true
			} else if err != nil {
				c.log.Error("cdc resync handling incomplete", "error", err)
			}
			return
		}
		if err == nil {
			err = errors.New("change stream ended without error")
		}
		if c.o.Authorization.Report(c.key.Connection, err) {
			// No usable credential: wait for one instead of failing. With a
			// tracker the loop above waits; without one, retry slowly.
			failures = 0
			if c.o.Authorization == nil && c.o.Clock.Sleep(sctx, c.o.Authorization.Recheck()) != nil {
				lost = errors.Is(context.Cause(sctx), errLeaseLost)
				return
			}
			continue
		}
		failures++
		d := c.j.backoff(failures, time.Second, PollBackoffMax, connector.RetryAfterOf(err))
		c.log.Warn("cdc stream failed; restarting from the committed position", "error", err, "retry_in", d)
		if c.o.Clock.Sleep(sctx, d) != nil {
			lost = errors.Is(context.Cause(sctx), errLeaseLost)
			return
		}
	}
}

func (c *CDC) renewLoop(ctx context.Context, cancel context.CancelCauseFunc, l store.CursorLease) {
	for {
		if c.o.Clock.Sleep(ctx, c.o.LeaseTTL/3) != nil {
			return
		}
		nl, err := c.o.Store.RenewCursor(ctx, l, c.o.LeaseTTL)
		switch {
		case err == nil:
			l = nl
		case errors.Is(err, store.ErrFenced):
			c.m.FencedCommits.WithLabelValues("cdc").Inc()
			cancel(errLeaseLost)
			return
		case ctx.Err() != nil:
			return
		default:
			c.log.Warn("cdc cursor lease renewal failed", "error", err)
		}
	}
}

func (c *CDC) watchGate(ctx context.Context, cancel context.CancelCauseFunc) {
	for {
		if c.o.Gate.Paused(c.tenant) {
			cancel(errPaused)
			return
		}
		if c.o.Clock.Sleep(ctx, GateRefreshInterval) != nil {
			return
		}
	}
}

// cdcSink commits source transactions for one lease.
type cdcSink struct {
	c      *CDC
	lease  store.CursorLease
	cancel context.CancelCauseFunc
}

// Commit implements connector.CDCSink.
func (s *cdcSink) Commit(ctx context.Context, records []connector.Record, position json.RawMessage) error {
	c := s.c
	ctx, span := telemetry.Tracer().Start(ctx, "capture.cdc_commit", trace.WithAttributes(
		attribute.String(telemetry.AttrConnection, c.key.Connection), attribute.Int("records", len(records))))
	defer span.End()
	causation := "cdc:" + string(position)
	err := c.o.Store.WithIntake(ctx, func(tx store.IntakeTx) error {
		for _, rec := range records {
			if _, err := c.o.Intake.Observe(tx, c.key.Connection, rec, store.OriginCDC, causation); err != nil {
				if errors.Is(err, intake.ErrInvalidRecord) {
					if derr := c.skipInvalid(tx, rec, err); derr != nil {
						return derr
					}
					continue
				}
				return err
			}
		}
		return tx.AdvanceCursor(s.lease, position)
	})
	if errors.Is(err, store.ErrFenced) {
		c.m.FencedCommits.WithLabelValues("cdc").Inc()
		s.cancel(errLeaseLost)
		return err
	}
	if err != nil {
		span.RecordError(err)
		return err
	}
	c.setPosition(position)
	if lag, known := lagSeconds(c.o.Clock.Now(), records, false); known && len(records) > 0 {
		c.m.CursorLagSeconds.WithLabelValues(c.key.Connection, c.key.Stream).Set(lag)
	}
	return nil
}

func (c *CDC) skipInvalid(tx store.IntakeTx, rec connector.Record, cause error) error {
	c.log.Error("skipping invalid record from change stream", telemetry.AttrExternalID, rec.ID, "error", cause)
	return tx.DeadLetter(&store.DeadLetter{
		ID: c.ids.New(), Tenant: c.tenant, Kind: store.DeadCursor, Ref: c.key.Connection + "/" + c.key.Stream,
		Connection: c.key.Connection, Class: "invalid_record", Message: cause.Error(),
	})
}
