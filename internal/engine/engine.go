// Package engine runs entity turns: it leases an entity, folds the entity's
// unapplied events through the core reducer, persists the result in one
// fenced transaction, and executes the write intents that are due, one in
// flight per lane, following the write-intent state machine.
//
// The protocol in one paragraph. Every outbound effect is a recorded intent.
// Before the network call the intent is moved to SENDING in its own
// transaction, so a crash at any later instruction leaves evidence that a
// request may have been made. An outcome that does not prove the request was
// or was not applied is UNKNOWN, and UNKNOWN is resolved only by reading the
// target (lookup by identity for creates, fetch for updates and deletes),
// never by resending blindly and never by giving up. Every state change
// commits under the entity's lease fence; a holder whose lease was taken over
// cannot commit anything. spec/tla/IntentProtocol.tla models this protocol.
//
// Transition table (ARCHITECTURE 11.1), with the function implementing each
// row:
//
//	PLANNED  -> SENDING     executor picks lane head          send
//	SENDING  -> APPLIED     2xx                               sendOutcome
//	SENDING  -> PLANNED     Retryable (backoff)               sendOutcome
//	SENDING  -> FAILED      Retryable at MaxAttempts,
//	                        Rejected, Unavailable,
//	                        Duplicate on update, NotFound on create
//	SENDING  -> UNKNOWN     Uncertain / unclassified,
//	                        Duplicate on create               sendOutcome
//	SENDING  -> SUPERSEDED  Conflict, NotFound (+ refetch)    sendOutcome
//	SENDING  -> PLANNED     Auth (attempt not counted, 5 min) sendOutcome
//	SENDING  -> PLANNED     no usable credential (Retryable,
//	                        Auth or Unavailable marked
//	                        AuthorizationRequired; attempt not
//	                        counted, Authorization.Defer)      sendOutcome
//	SENDING  -> UNKNOWN     fence below the lease's (dead holder)  fold
//	UNKNOWN  -> APPLIED     lookup finds / fetch matches      verifyCreate, verifyRecord
//	UNKNOWN  -> PLANNED     lookup empty after settle
//	                        (two spaced lookups for lookup-only creates)
//	UNKNOWN  -> UNKNOWN     read error (backoff), first lookup miss
//	UNKNOWN  -> SUPERSEDED  fetch shows other content / record gone
//	                        (observation event appended)      verifyRecord
//	UNKNOWN  -> APPLIED     observation equal to the patch    fold (Output.Settled)
//	PLANNED  -> SUPERSEDED  newer plan                        fold (Output.Superseded)
//
// A connection without a usable credential (Options.Authorization) is not a
// state: its PLANNED intents are not marked SENDING and its UNKNOWN intents
// are not verified; both keep their state, attempts and protocol markers
// and are looked at again after Authorization.Defer (park), or when the
// process that observes the authorization makes them due (store
// Ops.ResumeDeferred).
package engine

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connstate"
	"github.com/conduitsync/conduit/internal/core"
	"github.com/conduitsync/conduit/internal/ids"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/telemetry"
)

// HookPoint names an instruction boundary of a turn at which a Hook runs.
// Crash tests and the deterministic simulation abort turns at these points.
type HookPoint int

// Hook points, in the order a turn reaches them.
const (
	// HookAfterFold: a fold transaction (canonical state, shadows, new
	// PLANNED intents, dead-holder recovery) has committed. in is nil.
	HookAfterFold HookPoint = iota + 1
	// HookAfterMarkSending: PLANNED -> SENDING has committed; no request has
	// been made yet.
	HookAfterMarkSending
	// HookAfterSend: the connector call returned (applied or not); its
	// outcome is not recorded.
	HookAfterSend
	// HookAfterOutcome: the outcome transaction of a send or a verification
	// has committed.
	HookAfterOutcome
	// HookAfterVerifyRead: the verification read (lookup or fetch) of an
	// UNKNOWN intent returned; its outcome is not recorded.
	HookAfterVerifyRead
	// HookBeforeRelease: the turn is about to release its lease. in is nil.
	HookBeforeRelease
)

var hookNames = map[HookPoint]string{
	HookAfterFold:        "after_fold",
	HookAfterMarkSending: "after_mark_sending",
	HookAfterSend:        "after_send",
	HookAfterOutcome:     "after_outcome",
	HookAfterVerifyRead:  "after_verify_read",
	HookBeforeRelease:    "before_release",
}

func (p HookPoint) String() string {
	if s, ok := hookNames[p]; ok {
		return s
	}
	return fmt.Sprintf("hook(%d)", int(p))
}

// AllHookPoints returns every hook point in turn order.
func AllHookPoints() []HookPoint {
	return []HookPoint{HookAfterFold, HookAfterMarkSending, HookAfterSend, HookAfterOutcome, HookAfterVerifyRead, HookBeforeRelease}
}

// Hook observes a turn at a hook point. l is the turn's lease; in is a copy
// of the intent concerned (nil for HookAfterFold and HookBeforeRelease).
//
// A non-nil error aborts the turn at that point with no further store calls
// and no release, exactly like a process crash: the lease stays held until
// it expires, and whatever was committed before the hook point stays
// committed. Turn then returns ErrCrashed.
type Hook func(p HookPoint, l store.Lease, in *store.Intent) error

// ErrCrashed is returned by Turn, Step and Run when a hook aborted a turn.
var ErrCrashed = errors.New("engine: turn aborted by hook")

// Options configures a Worker.
type Options struct {
	Store      store.Store
	Reducer    core.Reducer
	Connectors connector.Resolver
	Pipelines  *mapping.Set
	Clock      clock.Clock
	IDs        ids.Source
	// Rand drives retry jitter. Simulations pass a seeded source; nil means
	// a source seeded from crypto/rand. Access is serialized internally.
	Rand *rand.Rand
	// Owner identifies this worker in leases ("node-id/index").
	Owner   string
	Workers config.Workers
	Intents config.Intents
	// RequestTimeout returns the connector request timeout of a connection.
	// Configuration guarantees RequestTimeout + Workers.RenewMargin <
	// Workers.LeaseTTL for every connection.
	RequestTimeout func(connection string) time.Duration
	// DrainTimeout bounds how long Run lets requests that are already in
	// flight continue after its context ends (see Run); zero means
	// defaultDrainTimeout. A caller that closes the store after a fixed
	// shutdown grace sets it below that grace, so that interrupted requests
	// still get their UNKNOWN outcome recorded and their leases released.
	DrainTimeout time.Duration
	// Hook is called at every HookPoint; nil disables hooks.
	Hook    Hook
	Logger  *slog.Logger
	Metrics *telemetry.Metrics
	// Authorization tells whether a connection's work is parked because it
	// has no usable credential. Intents of a parked connection are not sent
	// or verified; they keep their state and are looked at again after
	// Authorization.Defer. Nil parks nothing (token failures are still
	// recognised and never counted as attempts).
	Authorization *connstate.Tracker
}

// Worker executes entity turns. One Worker may run many turns concurrently
// (Run); every turn holds its own entity lease.
type Worker struct {
	o            Options
	log          *slog.Logger
	m            *telemetry.Metrics
	storeTimeout time.Duration

	randMu sync.Mutex
	rng    *rand.Rand
}

// Defaults applied to zero-valued Options fields. They equal the
// configuration defaults (conduit.yaml) so that a Worker built directly, as
// the simulation does, behaves like a configured one.
const (
	defaultEntityWorkers     = 8
	defaultLeaseTTL          = 90 * time.Second
	defaultRenewMargin       = 20 * time.Second
	defaultClaimBatch        = 8
	defaultTurnEvents        = 256
	defaultLaneParallelism   = 4
	defaultIdlePoll          = 2 * time.Second
	defaultBackoffBase       = time.Second
	defaultBackoffMax        = 15 * time.Minute
	defaultMaxAttempts       = 20
	defaultDependencyRecheck = 5 * time.Minute
	// defaultDrainTimeout leaves half of the default 20 s process shutdown
	// grace (ARCHITECTURE 18.1) to the HTTP drain before it and to recording
	// outcomes and releasing leases after it. Provider requests normally
	// finish well within it; one that does not is interrupted and verified.
	defaultDrainTimeout = 10 * time.Second

	// authBackoff is the pause after a send failed with ClassAuth: the
	// operator has to re-authorize, so retrying sooner only burns requests.
	authBackoff = 5 * time.Minute
	// maxRounds bounds fold/execute rounds per turn (ARCHITECTURE 8.3).
	maxRounds = 8
	// maxFoldBatches bounds TurnEvents-sized folds per round so one entity
	// with a large backlog cannot monopolise a worker; the remainder is
	// folded in the next turn (the entity is released due now).
	maxFoldBatches = 16
)

// New validates o and returns a Worker.
func New(o Options) (*Worker, error) {
	var missing []string
	if o.Store == nil {
		missing = append(missing, "Store")
	}
	if o.Reducer == nil {
		missing = append(missing, "Reducer")
	}
	if o.Connectors == nil {
		missing = append(missing, "Connectors")
	}
	if o.Pipelines == nil {
		missing = append(missing, "Pipelines")
	}
	if o.Clock == nil {
		missing = append(missing, "Clock")
	}
	if o.IDs == nil {
		missing = append(missing, "IDs")
	}
	if o.RequestTimeout == nil {
		missing = append(missing, "RequestTimeout")
	}
	if o.Owner == "" {
		missing = append(missing, "Owner")
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("engine: options missing %v", missing)
	}
	w := &o.Workers
	defInt(&w.Entity, defaultEntityWorkers)
	defDur(&w.LeaseTTL.D, defaultLeaseTTL)
	defDur(&w.RenewMargin.D, defaultRenewMargin)
	defInt(&w.ClaimBatch, defaultClaimBatch)
	defInt(&w.TurnEvents, defaultTurnEvents)
	defInt(&w.LaneParallelism, defaultLaneParallelism)
	defDur(&w.IdlePoll.D, defaultIdlePoll)
	in := &o.Intents
	defDur(&in.BackoffBase.D, defaultBackoffBase)
	defDur(&in.BackoffMax.D, defaultBackoffMax)
	defInt(&in.MaxAttempts, defaultMaxAttempts)
	defDur(&in.DependencyRecheck.D, defaultDependencyRecheck)
	defDur(&o.DrainTimeout, defaultDrainTimeout)
	switch {
	case w.Entity < 0 || w.ClaimBatch < 0 || w.TurnEvents < 0 || w.LaneParallelism < 0 || in.MaxAttempts < 0:
		return nil, fmt.Errorf("engine: worker counts and limits must be positive")
	case w.LeaseTTL.D < 0 || w.RenewMargin.D < 0 || w.IdlePoll.D < 0 || o.DrainTimeout < 0:
		return nil, fmt.Errorf("engine: negative worker duration")
	case w.RenewMargin.D >= w.LeaseTTL.D:
		return nil, fmt.Errorf("engine: renew margin %s must be below lease ttl %s", w.RenewMargin.D, w.LeaseTTL.D)
	case in.BackoffBase.D <= 0 || in.BackoffMax.D < in.BackoffBase.D:
		return nil, fmt.Errorf("engine: backoff base %s must be positive and not above backoff max %s", in.BackoffBase.D, in.BackoffMax.D)
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if o.Metrics == nil {
		o.Metrics = telemetry.NewTestMetrics()
	}
	rng := o.Rand
	if rng == nil {
		var seed [16]byte
		if _, err := crand.Read(seed[:]); err != nil {
			return nil, fmt.Errorf("engine: seed jitter source: %w", err)
		}
		rng = rand.New(rand.NewPCG(binary.LittleEndian.Uint64(seed[:8]), binary.LittleEndian.Uint64(seed[8:])))
	}
	return &Worker{
		o:   o,
		log: o.Logger.With(telemetry.AttrComponent, "engine", "owner", o.Owner),
		m:   o.Metrics,
		// A store call that takes longer than a renewal interval is
		// pathological; bounding it keeps a turn from outliving its lease
		// while blocked on the database.
		storeTimeout: w.LeaseTTL.D / 3,
		rng:          rng,
	}, nil
}

func defInt(p *int, v int) {
	if *p == 0 {
		*p = v
	}
}

func defDur(p *time.Duration, v time.Duration) {
	if *p == 0 {
		*p = v
	}
}

// errDrainTimeout cancels turns whose requests outlived Options.DrainTimeout
// after shutdown began.
var errDrainTimeout = errors.New("engine: drain timeout elapsed during shutdown")

// Run claims due entities and runs up to Workers.Entity turns concurrently
// until ctx ends. It then drains instead of aborting:
//
//   - claiming stops at once, and no turn starts a new request (send or
//     verification read) or a new fold/execute round;
//   - a request already in flight runs to completion under its own
//     RequestTimeout and its outcome is recorded as usual. Cancelling it
//     instead would make every in-flight write of a rolling deploy UNKNOWN:
//     the provider may already have received it, and resolving that takes a
//     verification read after the settle delay (two spaced lookups for
//     lookup-only creates, the path with the residual duplicate window);
//   - leases stay renewed until each turn releases its entity (due now when
//     work remains), so another worker continues at once.
//
// DrainTimeout after ctx ended, requests still in flight are interrupted:
// they are recorded UNKNOWN, verified by the next holder, and their leases
// are released. Run returns nil once every turn has ended.
//
// Run returns ErrCrashed when a hook aborted a turn: like a crashed process
// it abandons every other turn in progress without releasing.
func (w *Worker) Run(ctx context.Context) error {
	// claimCtx ends claiming when ctx ends or a turn crashed.
	claimCtx, stopClaiming := context.WithCancelCause(ctx)
	defer stopClaiming(nil)
	// turnCtx bounds turns. It outlives ctx by at most DrainTimeout and ends
	// at once on a crash.
	turnCtx, abortTurns := context.WithCancelCause(context.WithoutCancel(ctx))
	defer abortTurns(nil)
	stopDrainTimer := context.AfterFunc(ctx, func() {
		// Sleep fails when Run returned first (turnCtx ended): nothing to
		// interrupt.
		if w.o.Clock.Sleep(turnCtx, w.o.DrainTimeout) == nil {
			w.log.Warn("drain timeout elapsed; interrupting requests in flight", "drain_timeout", w.o.DrainTimeout.String())
			abortTurns(errDrainTimeout)
		}
	})
	defer stopDrainTimer()
	stop := ctx.Done()
	crash := func() {
		stopClaiming(ErrCrashed)
		abortTurns(ErrCrashed)
	}

	slots := make(chan struct{}, w.o.Workers.Entity)
	var wg sync.WaitGroup
	var crashed atomic.Bool
	claimFailures := 0
	for claimCtx.Err() == nil {
		select {
		case slots <- struct{}{}:
		case <-claimCtx.Done():
			continue
		}
		// One slot is held; take more without blocking, up to a claim batch.
		free := 1
		for free < w.o.Workers.ClaimBatch {
			select {
			case slots <- struct{}{}:
				free++
				continue
			default:
			}
			break
		}
		claimedAt := w.o.Clock.Now()
		leases, err := w.o.Store.ClaimEntities(claimCtx, w.o.Owner, free, w.o.Workers.LeaseTTL.D)
		for i := len(leases); i < free; i++ {
			<-slots
		}
		if err != nil {
			if claimCtx.Err() != nil {
				break
			}
			claimFailures++
			w.log.Error("claim entities failed", "error", err, "consecutive", claimFailures)
			_ = w.o.Clock.Sleep(claimCtx, min(w.o.Workers.IdlePoll.D, w.backoff(claimFailures)))
			continue
		}
		claimFailures = 0
		// Leases claimed as ctx ended still get a turn: it folds, starts no
		// request (stop is closed) and releases the entity due now.
		for _, l := range leases {
			wg.Add(1)
			go func(l store.Lease) {
				defer wg.Done()
				defer func() { <-slots }()
				err := w.turn(turnCtx, stop, l, claimedAt)
				switch {
				case err == nil:
				case errors.Is(err, ErrCrashed):
					crashed.Store(true)
					crash()
				case errors.Is(err, store.ErrFenced):
					w.log.Debug("turn abandoned: lease taken over", telemetry.AttrEntity, l.Entity, telemetry.AttrFence, l.Fence)
				case errors.As(err, new(*errDependency)):
					// Already logged by the turn, at warn level.
				default:
					w.log.Error("entity turn failed", telemetry.AttrEntity, l.Entity, telemetry.AttrFence, l.Fence, "error", err)
				}
			}(l)
		}
		if len(leases) == 0 {
			if err := w.o.Store.WaitForWork(claimCtx, w.o.Workers.IdlePoll.D); err != nil && claimCtx.Err() == nil {
				w.log.Warn("wait for work failed", "error", err)
				_ = w.o.Clock.Sleep(claimCtx, w.o.Workers.IdlePoll.D)
			}
		}
	}
	wg.Wait()
	if crashed.Load() {
		return ErrCrashed
	}
	return nil
}

// Step claims one batch of due entities and runs their turns one after the
// other. It is the deterministic driver for simulation. When a hook aborts a
// turn, Step returns ErrCrashed immediately and leaves the remaining claimed
// leases to expire, as a crashed process would. Errors of individual turns
// (other than lease takeover, which is not an error) are joined.
func (w *Worker) Step(ctx context.Context) (turns int, err error) {
	claimedAt := w.o.Clock.Now()
	leases, err := w.o.Store.ClaimEntities(ctx, w.o.Owner, w.o.Workers.ClaimBatch, w.o.Workers.LeaseTTL.D)
	if err != nil {
		return 0, fmt.Errorf("engine: claim entities: %w", err)
	}
	var errs []error
	for _, l := range leases {
		err := w.turn(ctx, nil, l, claimedAt)
		turns++
		switch {
		case err == nil, errors.Is(err, store.ErrFenced):
		case errors.Is(err, ErrCrashed):
			return turns, ErrCrashed
		default:
			errs = append(errs, err)
		}
	}
	return turns, errors.Join(errs...)
}

// Turn runs one turn under l. It returns nil when the turn completed and
// released its lease, ErrCrashed when a hook aborted it, an error wrapping
// store.ErrFenced when the lease was taken over (nothing further was
// written), and any other error after releasing the lease with a backoff.
// Cancelling ctx interrupts a request in flight (recorded UNKNOWN); Turn has
// no drain phase, unlike Run.
func (w *Worker) Turn(ctx context.Context, l store.Lease) error {
	return w.turn(ctx, nil, l, time.Time{})
}

// backoff returns the jittered retry delay after the given number of
// attempts: min(BackoffMax, BackoffBase * 2^(attempts-1)) * U[0.8, 1.2].
func (w *Worker) backoff(attempts int) time.Duration {
	if attempts < 1 {
		attempts = 1
	}
	base, maxD := w.o.Intents.BackoffBase.D, w.o.Intents.BackoffMax.D
	d := base
	for i := 1; i < attempts && d < maxD; i++ {
		d *= 2
	}
	return w.jitter(min(d, maxD))
}

// jitter scales d by a factor drawn uniformly from [0.8, 1.2].
func (w *Worker) jitter(d time.Duration) time.Duration {
	w.randMu.Lock()
	f := 0.8 + 0.4*w.rng.Float64()
	w.randMu.Unlock()
	return time.Duration(float64(d) * f)
}
