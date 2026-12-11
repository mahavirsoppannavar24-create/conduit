package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/core"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/telemetry"
)

// turn is the state of one entity turn.
//
// Contexts and stopping. A turn distinguishes "stop starting work" from
// "abort work in flight", because aborting a provider request after it was
// written is what creates an UNKNOWN outcome:
//
//   - stop closes when the worker is shutting down. The turn then starts no
//     new request (no PLANNED -> SENDING, no verification read) and no new
//     round, but a request already in flight runs to completion under its own
//     RequestTimeout and its outcome is recorded as usual.
//   - ctx bounds network calls and is cancelled by lease loss, a hook crash,
//     or the caller (Turn's ctx; for Run, the drain deadline after shutdown).
//     A request interrupted that way is recorded UNKNOWN and verified later.
//
// Store calls use sctx, which ignores the caller's cancellation: a request
// that was interrupted still has its outcome (UNKNOWN) recorded and the lease
// is still released. Lease loss and crashes are enforced separately by
// halted(), which every store call checks first, so a fenced or crashed turn
// issues no further store calls.
type turn struct {
	w      *Worker
	ctx    context.Context
	cancel context.CancelCauseFunc
	sctx   context.Context
	stop   <-chan struct{} // nil: never stopping

	leaseMu    sync.Mutex
	lease      store.Lease
	validUntil time.Time  // local-clock bound of the lease from the last claim or renewal
	renewMu    sync.Mutex // serializes background and on-demand renewals

	fenced  atomic.Bool
	crashed atomic.Bool

	// State as of the last commit of this turn. Lane goroutines read these
	// fields but never write them; execute merges lane results afterwards.
	pipeline *mapping.Pipeline
	caps     map[string]connector.Capabilities
	entity   *store.Entity
	intents  map[uuid.UUID]*store.Intent // non-terminal intents

	dueNow bool // release due now: events left over, or the lease could not cover a request
	refold bool // a settled intent changed shadows and needs re-planning
}

// errDependency marks failures that wait for configuration or a newer
// binary rather than for a transient condition (pipeline removed, payload
// written by a newer connector version). The entity is re-examined after
// Intents.DependencyRecheck instead of BackoffBase.
type errDependency struct{ msg string }

func (e *errDependency) Error() string { return "engine: " + e.msg }

func (w *Worker) turn(parent context.Context, stop <-chan struct{}, l store.Lease, claimedAt time.Time) error {
	started := w.o.Clock.Now()
	ctx, span := telemetry.Tracer().Start(parent, "entity.turn")
	span.SetAttributes(attribute.String(telemetry.AttrEntity, l.Entity.String()), attribute.Int64(telemetry.AttrFence, l.Fence))
	defer span.End()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	t := &turn{w: w, ctx: ctx, cancel: cancel, sctx: context.WithoutCancel(ctx), stop: stop, lease: l, validUntil: l.ExpiresAt}
	if !claimedAt.IsZero() {
		// The claim's expiry is in database time; the local time taken
		// before the claim plus the TTL is a bound the local clock can
		// compare against without trusting clock agreement.
		t.validUntil = claimedAt.Add(w.o.Workers.LeaseTTL.D)
	}

	renewCtx, stopRenew := context.WithCancel(context.WithoutCancel(ctx))
	var renewing sync.WaitGroup
	renewing.Add(1)
	go func() {
		defer renewing.Done()
		t.renewLoop(renewCtx)
	}()
	err := t.run()
	stopRenew()
	renewing.Wait()

	switch {
	case err == nil:
		w.m.EntityTurns.WithLabelValues("ok").Inc()
	case errors.Is(err, ErrCrashed):
		// A crashed process reports nothing.
		return ErrCrashed
	case errors.Is(err, store.ErrFenced):
		w.m.EntityTurns.WithLabelValues("fenced").Inc()
		span.SetAttributes(attribute.Bool("fenced", true))
		err = fmt.Errorf("engine: turn on entity %s abandoned: %w", l.Entity, store.ErrFenced)
	default:
		w.m.EntityTurns.WithLabelValues("error").Inc()
		span.SetStatus(codes.Error, err.Error())
	}
	w.m.TurnDuration.Observe(w.o.Clock.Now().Sub(started).Seconds())
	return err
}

func (t *turn) run() error {
	next, err := t.rounds()
	if errors.Is(err, ErrCrashed) || errors.Is(err, store.ErrFenced) {
		return err
	}
	if err != nil {
		var dep *errDependency
		if errors.As(err, &dep) {
			// Waiting for configuration or an upgraded binary is an
			// expected state during rollouts, not a fault.
			next = t.w.o.Clock.Now().Add(t.w.o.Intents.DependencyRecheck.D)
			t.w.log.Warn("entity turn waits for a configuration or version change", telemetry.AttrEntity, t.currentLease().Entity, "retry_at", next, "error", err)
		} else {
			next = t.w.o.Clock.Now().Add(t.w.jitter(t.w.o.Intents.BackoffBase.D))
			t.w.log.Error("entity turn failed; retrying later", telemetry.AttrEntity, t.currentLease().Entity, "retry_at", next, "error", err)
		}
	}
	if herr := t.hook(HookBeforeRelease, nil); herr != nil {
		return herr
	}
	if rerr := t.release(next); rerr != nil {
		if errors.Is(rerr, store.ErrFenced) || errors.Is(rerr, ErrCrashed) {
			return rerr
		}
		return errors.Join(err, fmt.Errorf("engine: release: %w", rerr))
	}
	return err
}

// rounds runs FOLD/EXECUTE rounds and returns when the entity should be
// due again.
func (t *turn) rounds() (time.Time, error) {
	for round := 0; round < maxRounds; round++ {
		for batch := 0; ; batch++ {
			full, err := t.fold()
			if err != nil {
				return time.Time{}, err
			}
			if !full {
				break
			}
			if batch+1 >= maxFoldBatches {
				t.dueNow = true
				break
			}
		}
		t.refold = false
		if t.dueNow || t.ctx.Err() != nil || t.stopping() {
			break
		}
		progress, err := t.execute()
		if err != nil {
			return time.Time{}, err
		}
		if !progress || t.dueNow {
			break
		}
		// A settled intent changed shadows (or appended a verification
		// event); the next fold re-plans with that knowledge. A stopping
		// worker leaves that to the next holder: refold releases the entity
		// due now.
		t.refold = true
		if t.stopping() {
			break
		}
	}
	if err := t.halted(); err != nil {
		return time.Time{}, err
	}
	return t.nextDue(), nil
}

// nextDue is the earliest time the entity needs another turn: the earliest
// NextAttemptAt among lane heads (intents behind a head cannot act before
// it settles); zero when nothing is pending. Intent due times are the only
// timer source: the reducer never defers a decision to a later time, and a
// plan blocked on data (a missing required value, an unlinked dependency)
// is re-evaluated when the event that supplies the data arrives.
func (t *turn) nextDue() time.Time {
	now := t.w.o.Clock.Now()
	if t.dueNow || t.refold {
		return now
	}
	var next time.Time
	consider := func(at time.Time) {
		if at.IsZero() {
			at = now
		}
		if next.IsZero() || at.Before(next) {
			next = at
		}
	}
	for _, h := range laneHeads(t.intents) {
		consider(h.NextAttemptAt)
	}
	return next
}

// ---- lease keeping ----

func (t *turn) currentLease() store.Lease {
	t.leaseMu.Lock()
	defer t.leaseMu.Unlock()
	return t.lease
}

func (t *turn) fence() int64 { return t.currentLease().Fence }

func (t *turn) remaining(now time.Time) time.Duration {
	t.leaseMu.Lock()
	defer t.leaseMu.Unlock()
	return t.validUntil.Sub(now)
}

// stopping reports whether the worker is shutting down, in which case the
// turn starts no new request and no new round (see turn).
func (t *turn) stopping() bool {
	if t.stop == nil {
		return false
	}
	select {
	case <-t.stop:
		return true
	default:
		return false
	}
}

// halted reports whether the turn may no longer touch the store.
func (t *turn) halted() error {
	if t.crashed.Load() {
		return ErrCrashed
	}
	if t.fenced.Load() {
		return store.ErrFenced
	}
	return nil
}

func (t *turn) markFenced() {
	if t.fenced.CompareAndSwap(false, true) {
		t.w.m.FencedCommits.WithLabelValues("engine").Inc()
		t.cancel(store.ErrFenced)
	}
}

func (t *turn) renewLoop(ctx context.Context) {
	interval := t.w.o.Workers.LeaseTTL.D / 3
	for {
		if err := t.w.o.Clock.Sleep(ctx, interval); err != nil {
			return
		}
		if err := t.renew(); errors.Is(err, store.ErrFenced) || errors.Is(err, ErrCrashed) {
			return
		}
	}
}

// renew extends the lease. Transient failures are logged and left to the
// next attempt: the fence, not the expiry, protects every commit.
func (t *turn) renew() error {
	t.renewMu.Lock()
	defer t.renewMu.Unlock()
	if err := t.halted(); err != nil {
		return err
	}
	start := t.w.o.Clock.Now()
	ctx, cancel := context.WithTimeout(t.sctx, t.w.storeTimeout)
	defer cancel()
	cur := t.currentLease()
	l, err := t.w.o.Store.RenewEntity(ctx, cur, t.w.o.Workers.LeaseTTL.D)
	if errors.Is(err, store.ErrFenced) {
		t.markFenced()
		return store.ErrFenced
	}
	if err != nil {
		t.w.log.Warn("lease renewal failed", telemetry.AttrEntity, cur.Entity, telemetry.AttrFence, cur.Fence, "error", err)
		return err
	}
	l.Gen = cur.Gen // release compares the generation observed at claim
	t.leaseMu.Lock()
	t.lease = l
	t.validUntil = start.Add(t.w.o.Workers.LeaseTTL.D)
	t.leaseMu.Unlock()
	return nil
}

// errLeaseShort: the lease cannot cover another request even after renewal.
var errLeaseShort = errors.New("engine: remaining lease too short for a request")

// ensureLease guarantees that the lease outlives a request of the given
// timeout plus the renewal margin (ARCHITECTURE 8.1), renewing if needed.
func (t *turn) ensureLease(timeout time.Duration) error {
	need := timeout + t.w.o.Workers.RenewMargin.D
	if t.remaining(t.w.o.Clock.Now()) > need {
		return nil
	}
	if err := t.renew(); errors.Is(err, store.ErrFenced) || errors.Is(err, ErrCrashed) {
		return err
	}
	if t.remaining(t.w.o.Clock.Now()) > need {
		return nil
	}
	return errLeaseShort
}

// ---- store access ----

func (t *turn) withEntity(fn func(store.EntityTx) error) error {
	if err := t.halted(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(t.sctx, t.w.storeTimeout)
	defer cancel()
	err := t.w.o.Store.WithEntity(ctx, t.currentLease(), fn)
	if errors.Is(err, store.ErrFenced) {
		t.markFenced()
		return store.ErrFenced
	}
	return err
}

func (t *turn) release(next time.Time) error {
	if err := t.halted(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(t.sctx, t.w.storeTimeout)
	defer cancel()
	err := t.w.o.Store.ReleaseEntity(ctx, t.currentLease(), next)
	if errors.Is(err, store.ErrFenced) {
		t.markFenced()
		return store.ErrFenced
	}
	return err
}

func (t *turn) hook(p HookPoint, in *store.Intent) error {
	if err := t.halted(); err != nil {
		return err
	}
	if t.w.o.Hook == nil {
		return nil
	}
	var c *store.Intent
	if in != nil {
		c = cloneIntent(in)
	}
	if err := t.w.o.Hook(p, t.currentLease(), c); err != nil {
		t.crashed.Store(true)
		t.cancel(ErrCrashed)
		return ErrCrashed
	}
	return nil
}

// ---- FOLD ----

// transition is a committed intent state change, reported to metrics after
// its transaction commits.
type transition struct {
	in       *store.Intent
	from, to store.IntentState
}

func (t *turn) recordTransitions(ts []transition) {
	for _, tr := range ts {
		t.w.m.IntentTransitions.WithLabelValues(tr.in.Connection, string(tr.in.Kind), string(tr.from), string(tr.to)).Inc()
		if tr.to == store.IntentApplied || tr.to == store.IntentFailed {
			t.w.m.IntentAttempts.WithLabelValues(tr.in.Connection, string(tr.in.Kind)).Observe(float64(tr.in.Attempts))
		}
	}
}

// fold runs one FOLD transaction. full reports that the event batch was
// full, so more events may be waiting.
func (t *turn) fold() (full bool, err error) {
	now := t.w.o.Clock.Now()
	var (
		out         core.Output
		pipeline    *mapping.Pipeline
		caps        map[string]connector.Capabilities
		intents     map[uuid.UUID]*store.Intent
		transitions []transition
		applied     []store.Event
	)
	err = t.withEntity(func(tx store.EntityTx) error {
		transitions, applied = transitions[:0], nil
		lease := tx.Lease()
		snap, err := tx.Snapshot()
		if err != nil {
			return fmt.Errorf("snapshot: %w", err)
		}
		p, ok := t.w.o.Pipelines.Pipeline(snap.Entity.Tenant, snap.Entity.Pipeline)
		if !ok {
			return &errDependency{msg: fmt.Sprintf("entity %s belongs to pipeline %s/%s, which is not configured", snap.Entity.ID, snap.Entity.Tenant, snap.Entity.Pipeline)}
		}
		pipeline = p
		caps = t.capabilities(p)

		// Dead holders: a SENDING intent under an older fence belongs to a
		// worker that lost its lease between marking and recording the
		// outcome. Whether its request reached the target is unknown.
		for _, in := range snap.Intents {
			if in.State != store.IntentSending || in.Fence >= lease.Fence {
				continue
			}
			next := cloneIntent(in)
			sent := in.SentAt
			if sent.IsZero() {
				sent = now
			}
			next.State = store.IntentUnknown
			next.Fence = lease.Fence
			next.NextAttemptAt = sent.Add(caps[in.Connection].SettleDelay)
			next.LastClass = "abandoned"
			next.LastError = fmt.Sprintf("send under fence %d recorded no outcome", in.Fence)
			if err := tx.TransitionIntent(next, store.IntentSending); err != nil {
				return fmt.Errorf("recover intent %s: %w", in.ID, err)
			}
			*in = *next
			transitions = append(transitions, transition{next, store.IntentSending, store.IntentUnknown})
		}

		evs, err := tx.Events(snap.Entity.AppliedSeq, t.w.o.Workers.TurnEvents)
		if err != nil {
			return fmt.Errorf("events: %w", err)
		}
		obs, poison, err := t.decode(snap.Entity, evs)
		if err != nil {
			return err
		}
		out, err = t.w.o.Reducer.Reduce(t.ctx, core.Input{
			Pipeline: p, Snapshot: snap, Observations: obs, Capabilities: caps, Now: now, Fence: lease.Fence,
		})
		if errors.Is(err, core.ErrSchemaAhead) {
			// A newer binary stored this entity during a rolling upgrade.
			// Retrying at BackoffBase cannot help; an upgraded worker will
			// claim it once the entity is due again.
			return &errDependency{msg: "reduce: " + err.Error()}
		}
		if err != nil {
			return fmt.Errorf("reduce: %w", err)
		}
		if out.Entity == nil {
			return errors.New("reduce: output has no entity")
		}
		if n := len(evs); n > 0 && out.Entity.AppliedSeq < evs[n-1].Seq {
			// Poison events are not presented to the reducer but are
			// consumed: AppliedSeq covers every event of the batch.
			out.Entity.AppliedSeq = evs[n-1].Seq
		}
		ts, err := t.persist(tx, lease, snap, &out, poison, now)
		if err != nil {
			return err
		}
		transitions = append(transitions, ts...)
		applied = evs
		intents = postIntents(snap, &out)
		full = t.w.o.Workers.TurnEvents > 0 && len(evs) == t.w.o.Workers.TurnEvents
		return nil
	})
	if err != nil {
		return false, err
	}
	t.recordTransitions(transitions)
	for _, tr := range transitions {
		if tr.from == store.IntentUnknown && tr.to == store.IntentApplied {
			t.w.m.UnknownResolved.WithLabelValues(tr.in.Connection, "applied").Inc()
		}
	}
	t.observeApplyLag(applied)
	t.pipeline, t.caps, t.entity, t.intents = pipeline, caps, out.Entity, intents
	if err := t.hook(HookAfterFold, nil); err != nil {
		return false, err
	}
	return full, nil
}

// observeApplyLag records, for every event whose AppliedSeq advance has just
// committed, the delay between its capture and that commit. It is called
// only after the fold transaction committed: a fenced or failed fold applied
// nothing, and its events are observed when the holder that does commit them
// folds them. Poison events count too, because the commit consumes them and
// the metric measures how long events wait in the log, the primary signal of
// a stuck or backlogged engine.
//
// CapturedAt is assigned by the store (database time in pgstore), the
// application time by this process's clock; a negative difference is clock
// skew and is recorded as zero rather than dropped, so that the count stays
// equal to the number of applied events. An event without a capture time has
// no lag to report (both stores always assign one).
func (t *turn) observeApplyLag(evs []store.Event) {
	if len(evs) == 0 {
		return
	}
	now := t.w.o.Clock.Now()
	for i := range evs {
		if evs[i].CapturedAt.IsZero() {
			continue
		}
		t.w.m.EventApplyLagSec.Observe(max(now.Sub(evs[i].CapturedAt), 0).Seconds())
	}
}

func (t *turn) capabilities(p *mapping.Pipeline) map[string]connector.Capabilities {
	caps := make(map[string]connector.Capabilities, len(p.Members))
	for _, m := range p.Members {
		if _, done := caps[m.Connection]; done {
			continue
		}
		if c, ok := t.w.o.Connectors.Connector(m.Connection); ok {
			caps[m.Connection] = c.Capabilities()
		}
	}
	return caps
}

// decode turns stored events into observations. Events that cannot be
// decoded (corrupt JSON, failed upcast, unknown kind) are poison: they are
// returned as dead letters and skipped. A payload written by a newer
// connector version than this binary knows is not poison; the turn fails
// with errDependency so an upgraded worker can process it.
func (t *turn) decode(e *store.Entity, evs []store.Event) ([]core.Observation, []*store.DeadLetter, error) {
	obs := make([]core.Observation, 0, len(evs))
	var poison []*store.DeadLetter
	for i := range evs {
		ev := &evs[i]
		o := core.Observation{Seq: ev.Seq, Kind: ev.Kind, Origin: ev.Origin, Key: ev.Key, CapturedAt: ev.CapturedAt}
		var bad error
		switch ev.Kind {
		case store.EventObserved, store.EventDeleted:
			rec, err := t.decodeRecord(ev)
			if err != nil {
				var dep *errDependency
				if errors.As(err, &dep) {
					return nil, nil, err
				}
				bad = err
			}
			o.Record = rec
		case store.EventResolution:
			var r store.Resolution
			if err := json.Unmarshal(ev.Payload, &r); err != nil {
				bad = fmt.Errorf("resolution payload: %w", err)
			} else {
				o.Resolution = &r
			}
		default:
			bad = fmt.Errorf("unknown event kind %q", ev.Kind)
		}
		if bad != nil {
			ent := e.ID
			poison = append(poison, &store.DeadLetter{
				ID: t.w.o.IDs.New(), Tenant: e.Tenant, Kind: store.DeadEvent, Ref: strconv.FormatInt(ev.Seq, 10),
				Entity: &ent, Connection: ev.Key.Connection, Class: "decode",
				Message: fmt.Sprintf("event %d of %s skipped: %v", ev.Seq, ev.Key, bad),
			})
			continue
		}
		obs = append(obs, o)
	}
	return obs, poison, nil
}

func (t *turn) decodeRecord(ev *store.Event) (connector.Record, error) {
	rec := connector.Record{
		ObjectType: ev.Key.ObjectType, ID: ev.Key.ExternalID, Version: ev.Version, ModifiedAt: ev.ModifiedAt,
		PayloadSchema: ev.PayloadSchema, Partial: ev.Partial, Deleted: ev.Kind == store.EventDeleted,
	}
	if rec.Deleted {
		return rec, nil
	}
	doc, err := mapping.DecodeDocument(ev.Payload)
	if err != nil {
		return rec, err
	}
	if doc == nil {
		return rec, errors.New("observed event without a payload")
	}
	if c, ok := t.w.o.Connectors.Connector(ev.Key.Connection); ok {
		if up, ok := c.(connector.PayloadUpcaster); ok {
			cur := up.CurrentPayloadSchema()
			switch {
			case ev.PayloadSchema > cur:
				return rec, &errDependency{msg: fmt.Sprintf("event %d has payload schema %d; connector %s reads up to %d", ev.Seq, ev.PayloadSchema, ev.Key.Connection, cur)}
			case ev.PayloadSchema < cur:
				if doc, err = up.Upcast(ev.Key.ObjectType, ev.PayloadSchema, doc); err != nil {
					return rec, fmt.Errorf("upcast from payload schema %d: %w", ev.PayloadSchema, err)
				}
				rec.PayloadSchema = cur
			}
		}
	}
	rec.Data = doc
	return rec, nil
}

// persist writes a reduce Output in the order documented on core.Output:
// supersede intents, save entity, save links, put match keys, save
// conflicts, settle intents, insert new intents, dead letters, fetches.
// Superseding before inserting matters: the store admits one non-superseded
// create per lane and unique lane sequence numbers.
func (t *turn) persist(tx store.EntityTx, lease store.Lease, snap *store.EntitySnapshot, out *core.Output, poison []*store.DeadLetter, now time.Time) ([]transition, error) {
	var ts []transition
	byID := make(map[uuid.UUID]*store.Intent, len(snap.Intents))
	for _, in := range snap.Intents {
		byID[in.ID] = in
	}
	move := func(id uuid.UUID, to store.IntentState, edit func(*store.Intent)) error {
		in, ok := byID[id]
		if !ok {
			return fmt.Errorf("reduce: output names intent %s, which is not in the snapshot", id)
		}
		if in.State.Terminal() {
			return fmt.Errorf("reduce: output moves terminal intent %s (%s) to %s", id, in.State, to)
		}
		next := cloneIntent(in)
		from := in.State
		next.State, next.Fence = to, lease.Fence
		if to.Terminal() {
			next.SettledAt = now
		}
		if edit != nil {
			edit(next)
		}
		if err := tx.TransitionIntent(next, from); err != nil {
			return fmt.Errorf("intent %s %s -> %s: %w", id, from, to, err)
		}
		*in = *next
		ts = append(ts, transition{next, from, to})
		return nil
	}

	for _, id := range out.Superseded {
		if err := move(id, store.IntentSuperseded, nil); err != nil {
			return nil, err
		}
	}
	if err := tx.SaveEntity(out.Entity); err != nil {
		return nil, fmt.Errorf("save entity: %w", err)
	}
	for _, l := range out.Links {
		if err := tx.SaveLink(l); err != nil {
			return nil, fmt.Errorf("save link %s: %w", l.Key, err)
		}
	}
	if out.MatchKeys != nil {
		if err := tx.PutMatchKeys(out.Entity.ID, out.Entity.Tenant, out.Entity.Type, out.MatchKeys); err != nil {
			return nil, fmt.Errorf("put match keys: %w", err)
		}
	}
	for _, c := range out.Conflicts {
		if err := tx.SaveConflict(c); err != nil {
			return nil, fmt.Errorf("save conflict on %s: %w", c.Field, err)
		}
	}
	for _, s := range out.Settled {
		in, ok := byID[s.Intent]
		if ok && in.State != s.From {
			return nil, fmt.Errorf("reduce: settles intent %s from %s, but it is %s", s.Intent, s.From, in.State)
		}
		err := move(s.Intent, store.IntentApplied, func(n *store.Intent) {
			n.ResultVersion = s.Version
			if s.ExternalID != "" {
				n.ResultExternalID = s.ExternalID
				if n.ExternalID == "" {
					// A create confirmed by an observation of our record,
					// linked by intake through the identity marker.
					n.ExternalID = s.ExternalID
				}
			}
		})
		if err != nil {
			return nil, err
		}
	}
	for _, in := range out.NewIntents {
		if in.Fence == 0 {
			in.Fence = lease.Fence
		}
		if in.Entity == uuid.Nil {
			in.Entity = out.Entity.ID
		}
		if in.Tenant == "" {
			in.Tenant = out.Entity.Tenant
		}
		if err := tx.InsertIntent(in); err != nil {
			return nil, fmt.Errorf("insert intent %s: %w", in.ID, err)
		}
	}
	dls := append(append([]*store.DeadLetter(nil), out.DeadLetters...), poison...)
	for _, d := range dls {
		if d.ID == uuid.Nil {
			d.ID = t.w.o.IDs.New()
		}
		if d.Tenant == "" {
			d.Tenant = out.Entity.Tenant
		}
		if d.Entity == nil {
			id := out.Entity.ID
			d.Entity = &id
		}
		if err := tx.DeadLetter(d); err != nil {
			return nil, fmt.Errorf("dead letter: %w", err)
		}
	}
	for _, k := range out.Fetch {
		if err := tx.EnqueueFetch(k, out.Entity.Tenant, now, "reduce"); err != nil {
			return nil, fmt.Errorf("enqueue fetch %s: %w", k, err)
		}
	}
	return ts, nil
}

// postIntents returns the non-terminal intents after out was persisted.
// snap.Intents already reflect the transitions made by persist.
func postIntents(snap *store.EntitySnapshot, out *core.Output) map[uuid.UUID]*store.Intent {
	m := map[uuid.UUID]*store.Intent{}
	for _, in := range snap.Intents {
		if !in.State.Terminal() {
			m[in.ID] = cloneIntent(in)
		}
	}
	for _, in := range out.NewIntents {
		if !in.State.Terminal() {
			m[in.ID] = cloneIntent(in)
		}
	}
	return m
}

// laneHeads returns, per lane, the non-terminal intent with the lowest
// LaneSeq, ordered by lane for determinism.
func laneHeads(intents map[uuid.UUID]*store.Intent) []*store.Intent {
	heads := map[store.LaneKey]*store.Intent{}
	for _, in := range intents {
		if in.State.Terminal() {
			continue
		}
		if h, ok := heads[in.Lane()]; !ok || in.LaneSeq < h.LaneSeq {
			heads[in.Lane()] = in
		}
	}
	out := make([]*store.Intent, 0, len(heads))
	for _, h := range heads {
		out = append(out, h)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Entity != b.Entity {
			return a.Entity.String() < b.Entity.String()
		}
		if a.Connection != b.Connection {
			return a.Connection < b.Connection
		}
		return a.ObjectType < b.ObjectType
	})
	return out
}

func cloneIntent(i *store.Intent) *store.Intent {
	c := *i
	c.Patch = clonePatch(i.Patch)
	c.Base = clonePatch(i.Base)
	c.Fields = append([]string(nil), i.Fields...)
	c.Identity.Keys = append([]store.KeyValue(nil), i.Identity.Keys...)
	if i.Scope != nil {
		c.Scope = make(map[string]string, len(i.Scope))
		for k, v := range i.Scope {
			c.Scope[k] = v
		}
	}
	return &c
}

func clonePatch(ops []store.PatchOp) []store.PatchOp {
	if ops == nil {
		return nil
	}
	out := make([]store.PatchOp, len(ops))
	for k, p := range ops {
		out[k] = store.PatchOp{Path: p.Path, Value: append(json.RawMessage(nil), p.Value...)}
	}
	return out
}

func cloneLink(l *store.Link) *store.Link {
	c := *l
	c.Shadow = l.Shadow.Clone()
	return &c
}
