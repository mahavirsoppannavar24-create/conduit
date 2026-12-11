package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/core"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/telemetry"
)

// lastClassVerifyMiss marks an UNKNOWN create whose identity lookup found
// nothing once. Lookup-only connectors need a second empty lookup, spaced by
// the settle delay, before the create may be resent.
const lastClassVerifyMiss = "verify_miss"

// lastClassDuplicateMiss marks a create that the target rejected as a
// duplicate and whose identity lookup then found no record. The conflicting
// record is one Conduit's identity cannot see (QuickBooks: DisplayName is
// unique across Customer, Vendor and Employee). The create is resent once,
// because the conflicting record may have been renamed in between; a second
// duplicate fails the intent with an identity dead letter instead of
// cycling until MaxAttempts.
const lastClassDuplicateMiss = "duplicate_miss"

// LastClassAuthorizationRequired marks a PLANNED intent deferred because its
// connection has no usable credential (connstate). The intent was not sent
// (or the attempt was rejected before anything was applied) and no attempt
// was counted.
const LastClassAuthorizationRequired = "authorization_required"

// parkedClass is the LastClass of an intent deferred for authorization.
// Protocol markers that later outcomes depend on are kept.
func parkedClass(in *store.Intent) string {
	if in.State == store.IntentUnknown {
		return in.LastClass
	}
	switch in.LastClass {
	case lastClassDuplicateMiss, lastClassVerifyMiss:
		return in.LastClass
	}
	return LastClassAuthorizationRequired
}

// park defers an intent of a connection without a usable credential. It is
// only called for an intent that is due (execute selects due lane heads),
// which is what lets store Ops.ResumeDeferred make a parked intent due
// again at once without shortening a settle delay. The state does not
// change (PLANNED stays PLANNED and is not sent; UNKNOWN
// stays UNKNOWN and is not verified, which only makes its eventual
// verification later); attempts and protocol markers are untouched. It is
// not a transition of the intent protocol.
func (t *turn) park(in *store.Intent, reason string) laneResult {
	t.w.log.Debug("intent deferred: connection requires authorization", telemetry.AttrIntent, in.ID,
		telemetry.AttrConnection, in.Connection, "state", in.State, "reason", reason)
	next := cloneIntent(in)
	next.LastClass, next.LastError = parkedClass(in), store.DeferredForAuthorization+reason
	next.NextAttemptAt = t.w.o.Clock.Now().Add(t.w.o.Authorization.Defer(in.Connection))
	next.Fence = t.fence()
	r := t.settle(in, next, nil)
	r.progress = false
	return r
}

// laneResult is the outcome of acting on one lane head.
type laneResult struct {
	// intent is the head's state after this lane's last commit; nil when
	// nothing was committed.
	intent   *store.Intent
	progress bool // the lane reached a state that needs re-planning or immediate action
	// endTurn asks the turn to stop and release the entity due now (the
	// lease could not be extended enough for another request).
	endTurn bool
	err     error
}

// execute acts on every due lane head, at most LaneParallelism at a time.
// It reports progress when an intent became terminal or became due again
// immediately (for example UNKNOWN -> PLANNED after verification).
func (t *turn) execute() (bool, error) {
	if err := t.halted(); err != nil {
		return false, err
	}
	now := t.w.o.Clock.Now()
	var ready []*store.Intent
	for _, h := range laneHeads(t.intents) {
		if (h.State == store.IntentPlanned || h.State == store.IntentUnknown) && !h.NextAttemptAt.After(now) {
			ready = append(ready, h)
		}
	}
	if len(ready) == 0 {
		return false, nil
	}
	results := make([]laneResult, len(ready))
	if par := t.w.o.Workers.LaneParallelism; par <= 1 || len(ready) == 1 {
		for i, in := range ready {
			if t.ctx.Err() != nil || t.stopping() {
				break
			}
			results[i] = t.runLane(in)
			if results[i].err != nil && (errors.Is(results[i].err, ErrCrashed) || errors.Is(results[i].err, store.ErrFenced)) {
				break
			}
		}
	} else {
		sem := make(chan struct{}, par)
		var wg sync.WaitGroup
		for i, in := range ready {
			sem <- struct{}{}
			if t.halted() != nil || t.ctx.Err() != nil || t.stopping() {
				<-sem
				break
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				results[i] = t.runLane(in)
			}()
		}
		wg.Wait()
	}
	if err := t.halted(); err != nil {
		return false, err
	}
	progress := false
	var errs []error
	for _, r := range results {
		if r.intent != nil {
			if r.intent.State.Terminal() {
				delete(t.intents, r.intent.ID)
			} else {
				t.intents[r.intent.ID] = r.intent
			}
		}
		progress = progress || r.progress
		if r.endTurn {
			t.dueNow = true
		}
		if r.err != nil {
			errs = append(errs, r.err)
		}
	}
	return progress, errors.Join(errs...)
}

func (t *turn) runLane(in *store.Intent) laneResult {
	switch in.State {
	case store.IntentPlanned:
		return t.send(in)
	case store.IntentUnknown:
		return t.verify(in)
	}
	return laneResult{}
}

// commitIntent runs one outcome transaction: fn may write links, events,
// dead letters and fetches; then next is stored with compare-and-set on
// from. A lost compare-and-set means the intent changed outside this turn
// (an operator requeue); the lane is re-read by the next fold.
func (t *turn) commitIntent(next *store.Intent, from store.IntentState, fn func(tx store.EntityTx) error) error {
	return t.withEntity(func(tx store.EntityTx) error {
		if fn != nil {
			if err := fn(tx); err != nil {
				return err
			}
		}
		return tx.TransitionIntent(next, from)
	})
}

// settle records a transition of in (currently in state from) to next and
// returns the lane result. Store failures other than fencing and stale CAS
// are returned as errors; the intent then keeps its previous state.
func (t *turn) settle(prev, next *store.Intent, fn func(tx store.EntityTx) error) laneResult {
	from := prev.State
	err := t.commitIntent(next, from, fn)
	if errors.Is(err, store.ErrStale) {
		t.w.log.Warn("intent changed concurrently; re-reading", telemetry.AttrIntent, prev.ID, "error", err)
		return laneResult{progress: true}
	}
	if err != nil {
		return laneResult{err: err}
	}
	t.recordTransitions([]transition{{next, from, next.State}})
	res := laneResult{
		intent:   next,
		progress: next.State.Terminal() || !next.NextAttemptAt.After(t.w.o.Clock.Now()),
	}
	if herr := t.hook(HookAfterOutcome, next); herr != nil {
		res.err = herr
	}
	return res
}

// deferIntent keeps an intent in its state and reschedules it, recording
// why. It is used when the intent cannot be acted on for configuration
// reasons: never a reason to fail it.
func (t *turn) deferIntent(in *store.Intent, class, msg string, delay time.Duration) laneResult {
	t.w.log.Error("intent cannot be executed", telemetry.AttrIntent, in.ID, telemetry.AttrConnection, in.Connection, "reason", msg)
	next := cloneIntent(in)
	next.LastClass, next.LastError = class, msg
	next.NextAttemptAt = t.w.o.Clock.Now().Add(delay)
	next.Fence = t.fence()
	r := t.settle(in, next, nil)
	r.progress = false
	return r
}

func (t *turn) writer(connection string) (connector.Connector, connector.Writer, bool) {
	c, ok := t.w.o.Connectors.Connector(connection)
	if !ok {
		return nil, nil, false
	}
	wr, ok := c.(connector.Writer)
	return c, wr, ok
}

func (t *turn) requestTimeout(connection string) (time.Duration, error) {
	d := t.w.o.RequestTimeout(connection)
	if d <= 0 {
		return 0, fmt.Errorf("connection %s has no positive request timeout", connection)
	}
	if d+t.w.o.Workers.RenewMargin.D >= t.w.o.Workers.LeaseTTL.D {
		return 0, fmt.Errorf("connection %s: request timeout %s plus renew margin %s is not below lease ttl %s",
			connection, d, t.w.o.Workers.RenewMargin.D, t.w.o.Workers.LeaseTTL.D)
	}
	return d, nil
}

func (t *turn) deadLetter(in *store.Intent, kind store.DeadLetterKind, class, msg string, detail any) *store.DeadLetter {
	ent := in.Entity
	d := &store.DeadLetter{
		ID: t.w.o.IDs.New(), Tenant: in.Tenant, Kind: kind, Ref: in.ID.String(), Entity: &ent,
		Connection: in.Connection, Class: class, Message: msg,
	}
	if detail != nil {
		if b, err := json.Marshal(detail); err == nil {
			d.Detail = b
		}
	}
	return d
}

// ---- send (ARCHITECTURE 11.2) ----

func (t *turn) send(in *store.Intent) laneResult {
	ctx, span := telemetry.Tracer().Start(t.ctx, "intent.send")
	span.SetAttributes(attribute.String(telemetry.AttrIntent, in.ID.String()), attribute.String(telemetry.AttrConnection, in.Connection),
		attribute.String("kind", string(in.Kind)))
	defer span.End()

	_, wr, ok := t.writer(in.Connection)
	if !ok {
		return t.deferIntent(in, connector.ClassUnavailable.String(),
			fmt.Sprintf("connection %q is not configured or cannot write", in.Connection), t.w.o.Intents.DependencyRecheck.D)
	}
	timeout, err := t.requestTimeout(in.Connection)
	if err != nil {
		return t.deferIntent(in, connector.ClassUnavailable.String(), err.Error(), t.w.o.Intents.DependencyRecheck.D)
	}
	req, err := buildRequest(in)
	if err != nil {
		// The stored intent cannot be turned into a request: resending
		// can never succeed. Nothing was sent, so failing is safe.
		next := cloneIntent(in)
		next.State, next.Fence, next.SettledAt = store.IntentFailed, t.fence(), t.w.o.Clock.Now()
		next.LastClass, next.LastError = connector.ClassRejected.String(), err.Error()
		dl := t.deadLetter(in, store.DeadIntent, connector.ClassRejected.String(), "intent payload cannot be decoded: "+err.Error(), nil)
		return t.settle(in, next, func(tx store.EntityTx) error { return tx.DeadLetter(dl) })
	}
	if reason, parked := t.w.o.Authorization.Parked(in.Connection); parked {
		// Nothing can be sent without a credential; the intent waits.
		return t.park(in, reason)
	}
	if err := t.ensureLease(timeout); err != nil {
		if errors.Is(err, errLeaseShort) {
			// End the turn; the entity is released due now and the next
			// claim starts with a full lease.
			t.w.log.Warn("lease too short to send; ending turn", telemetry.AttrIntent, in.ID)
			return laneResult{endTurn: true}
		}
		return laneResult{err: err}
	}
	if t.stopping() {
		// Last point at which not sending is free: the intent stays PLANNED
		// and due, and the next holder sends it.
		return laneResult{}
	}

	now := t.w.o.Clock.Now()
	sending := cloneIntent(in)
	sending.State = store.IntentSending
	sending.Attempts++
	sending.SentAt = now
	sending.Fence = t.fence()
	if err := t.commitIntent(sending, store.IntentPlanned, nil); err != nil {
		if errors.Is(err, store.ErrStale) {
			return laneResult{progress: true}
		}
		return laneResult{err: err}
	}
	t.recordTransitions([]transition{{sending, store.IntentPlanned, store.IntentSending}})
	if err := t.hook(HookAfterMarkSending, sending); err != nil {
		return laneResult{intent: sending, err: err}
	}

	// The request is bounded by its own timeout and by ctx, which shutdown
	// does not cancel until the drain deadline: cutting a request the
	// provider may already have received would turn a known outcome into an
	// UNKNOWN one that needs settle-delay verification (Worker.Run).
	actx, cancel := context.WithTimeout(ctx, timeout)
	res, applyErr := wr.Apply(actx, req)
	cancel()
	if err := t.hook(HookAfterSend, sending); err != nil {
		return laneResult{intent: sending, err: err}
	}
	if err := t.halted(); err != nil {
		// The lease was lost while the request was in flight. The new
		// holder treats the SENDING intent as UNKNOWN and verifies it.
		return laneResult{intent: sending, err: err}
	}
	if applyErr != nil {
		span.SetAttributes(attribute.String(telemetry.AttrClass, connector.ClassOf(applyErr).String()))
	}
	return t.sendOutcome(sending, res, applyErr)
}

// sendOutcome records the result of Apply (table 11.1).
func (t *turn) sendOutcome(sending *store.Intent, res connector.WriteResult, applyErr error) laneResult {
	now := t.w.o.Clock.Now()
	next := cloneIntent(sending)
	next.Fence = t.fence()
	if applyErr == nil {
		next.LastClass, next.LastError = "", ""
		// A request-id create that was sent before may be answered with the
		// provider's stored result of the earlier attempt: a snapshot from
		// that time, possibly of a record that was edited or deleted since
		// (and whose observations intake could not link while the intent
		// was PLANNED). Treat it as a read-back and re-read the record.
		replay := sending.Kind == store.IntentCreate && sending.Attempts > 1 &&
			t.caps[sending.Connection].Create == connector.CreateRequestID
		return t.applied(sending, next, res, replay, nil)
	}
	class := connector.ClassOf(applyErr)
	if (class == connector.ClassRetryable || class == connector.ClassAuth || class == connector.ClassUnavailable) &&
		t.w.o.Authorization.Report(sending.Connection, applyErr) {
		// The connection has no usable credential. The outcome class says
		// nothing was applied (the token lookup failed before the request
		// was written, or the provider refused the token): back to PLANNED
		// exactly like the ClassAuth row of the table, but deferred by
		// the tracker (Defer) and recorded as authorization_required. The
		// attempt is not counted, so a long wait for an operator can never
		// fail the intent.
		t.w.log.Debug("intent deferred: connection requires authorization", telemetry.AttrIntent, sending.ID,
			telemetry.AttrConnection, sending.Connection, "error", applyErr)
		next.State = store.IntentPlanned
		next.Attempts--
		next.NextAttemptAt = now.Add(t.w.o.Authorization.Defer(sending.Connection))
		next.LastClass, next.LastError = parkedClass(sending), store.DeferredForAuthorization+applyErr.Error()
		return t.settle(sending, next, nil)
	}
	next.LastClass, next.LastError = class.String(), applyErr.Error()
	settleAt := sending.SentAt.Add(t.caps[sending.Connection].SettleDelay)
	var dl *store.DeadLetter
	var refetch bool
	switch class {
	case connector.ClassRetryable:
		if sending.Attempts >= t.w.o.Intents.MaxAttempts {
			next.State, next.SettledAt = store.IntentFailed, now
			dl = t.deadLetter(next, store.DeadIntent, class.String(), fmt.Sprintf("gave up after %d attempts: %v", sending.Attempts, applyErr), nil)
		} else {
			next.State = store.IntentPlanned
			next.NextAttemptAt = now.Add(max(connector.RetryAfterOf(applyErr), t.w.backoff(sending.Attempts)))
		}
	case connector.ClassDuplicate, connector.ClassConflict:
		if sending.Kind == store.IntentCreate && class == connector.ClassDuplicate && sending.LastClass == lastClassDuplicateMiss {
			next.State, next.SettledAt = store.IntentFailed, now
			dl = t.deadLetter(next, store.DeadIdentity, "duplicate_unresolved",
				"the target rejects the create as a duplicate, but no record matches the entity's identity; "+
					"another record holds a unique value of this entity (rename it, or link it with `conduitctl unmatched link`), then requeue: "+applyErr.Error(), nil)
			break
		}
		if sending.Kind == store.IntentCreate {
			// A uniqueness violation on create may be our own earlier
			// attempt: resolve it by lookup, never by resending.
			next.State, next.NextAttemptAt = store.IntentUnknown, settleAt
			break
		}
		if class == connector.ClassConflict {
			next.State, next.SettledAt, refetch = store.IntentSuperseded, now, true
			break
		}
		next.State, next.SettledAt = store.IntentFailed, now
		dl = t.deadLetter(next, store.DeadIntent, class.String(), applyErr.Error(), nil)
	case connector.ClassNotFound:
		if sending.Kind == store.IntentCreate {
			next.State, next.SettledAt = store.IntentFailed, now
			dl = t.deadLetter(next, store.DeadIntent, class.String(), applyErr.Error(), nil)
			break
		}
		// The record is gone; the refetch delivers the tombstone through
		// intake and the merge decides what follows.
		next.State, next.SettledAt, refetch = store.IntentSuperseded, now, true
	case connector.ClassRejected, connector.ClassUnavailable:
		next.State, next.SettledAt = store.IntentFailed, now
		dl = t.deadLetter(next, store.DeadIntent, class.String(), applyErr.Error(), nil)
	case connector.ClassAuth:
		// Credentials are not the request's fault: the attempt does not
		// count toward MaxAttempts.
		next.State = store.IntentPlanned
		next.Attempts--
		next.NextAttemptAt = now.Add(authBackoff)
	default:
		// ClassUncertain, unclassified errors, and context deadlines after
		// the request may have been written.
		next.State, next.NextAttemptAt = store.IntentUnknown, settleAt
	}
	key := store.RecordKey{Connection: sending.Connection, ObjectType: sending.ObjectType, ExternalID: sending.ExternalID}
	return t.settle(sending, next, func(tx store.EntityTx) error {
		if dl != nil {
			if err := tx.DeadLetter(dl); err != nil {
				return err
			}
		}
		if refetch && key.ExternalID != "" {
			return tx.EnqueueFetch(key, sending.Tenant, now, "conflict")
		}
		return nil
	})
}

// applied commits prev -> APPLIED for a confirmed effect. extra runs first
// in the same transaction (verification events).
//
// readBack marks res.Record as read after the write rather than returned by
// it (core.WriteOutcome.ReadBack): it is appended as an observation when it
// differs from what the shadow keeps. On the send path readBack means the
// response may be a replay of an earlier attempt, so a fetch of the record
// is also enqueued and its current content reaches the merge.
func (t *turn) applied(prev, next *store.Intent, res connector.WriteResult, readBack bool, extra func(tx store.EntityTx) error) laneResult {
	now := t.w.o.Clock.Now()
	next.State, next.SettledAt = store.IntentApplied, now
	if next.Kind != store.IntentCreate && res.ExternalID == "" {
		res.ExternalID = next.ExternalID
	}
	if res.Record != nil {
		next.ResultVersion = res.Record.Version
		if res.ExternalID == "" {
			res.ExternalID = res.Record.ID
		}
	}
	next.ResultExternalID = res.ExternalID
	var conflicted bool
	r := t.settle(prev, next, func(tx store.EntityTx) error {
		if extra != nil {
			if err := extra(tx); err != nil {
				return err
			}
		}
		var err error
		if next.Kind == store.IntentCreate {
			conflicted, err = t.linkCreated(tx, next, res, readBack, now)
		} else {
			err = t.updateLink(tx, next, res, readBack, now)
		}
		// A verification read is current; only a replayed write response
		// (readBack on the send path) needs a fresh read of the record.
		if err != nil || !readBack || prev.State != store.IntentSending || next.ExternalID == "" {
			return err
		}
		key := store.RecordKey{Connection: next.Connection, ObjectType: next.ObjectType, ExternalID: next.ExternalID}
		return tx.EnqueueFetch(key, next.Tenant, now, "verify")
	})
	if conflicted && r.err == nil && r.intent != nil {
		t.w.m.IdentityConflicts.WithLabelValues(next.Connection, next.ObjectType).Inc()
	}
	return r
}

// linkCreated inserts the link for a confirmed create (ARCHITECTURE 11.4).
// It sets next.ExternalID and reports whether the created record is linked
// to another entity.
func (t *turn) linkCreated(tx store.EntityTx, next *store.Intent, res connector.WriteResult, readBack bool, now time.Time) (bool, error) {
	link, err := t.w.o.Reducer.AfterWrite(core.WriteOutcome{
		Pipeline: t.pipeline, Entity: t.entity, Intent: next, Result: res, ReadBack: readBack, Now: now,
	})
	if err != nil {
		return false, fmt.Errorf("derive link of created record: %w", err)
	}
	if link == nil || link.Key.ExternalID == "" {
		return false, errors.New("derive link of created record: no external id")
	}
	link.Origin = store.LinkCreated
	next.ExternalID, next.ResultExternalID = link.Key.ExternalID, link.Key.ExternalID
	observe := t.guardUntouched(nil, link, next, res, readBack)
	existing, err := tx.InsertLink(link)
	switch {
	case err == nil && existing == nil:
	case err == nil || (errors.Is(err, store.ErrIdentityConflict) && existing != nil && existing.Key == link.Key && existing.Entity == link.Entity):
		// Intake linked our record by its identity marker before this
		// outcome was recorded. Keep whichever shadow is newer.
		if link.ShadowVersion >= existing.ShadowVersion {
			if err := tx.SaveLink(link); err != nil {
				return false, err
			}
		}
	case errors.Is(err, store.ErrIdentityConflict) && existing != nil && existing.Key == link.Key:
		// The created record is already linked to a different entity.
		return true, tx.DeadLetter(t.deadLetter(next, store.DeadIdentity, "identity_conflict",
			fmt.Sprintf("created record %s is linked to entity %s", link.Key, existing.Entity),
			map[string]string{"record": link.Key.String(), "linked_entity": existing.Entity.String()}))
	case errors.Is(err, store.ErrIdentityConflict) && existing != nil:
		// The entity already has a different record in this member: the
		// create duplicated (lookup-only connector, residual window).
		return false, tx.DeadLetter(t.deadLetter(next, store.DeadIdentity, "duplicate_record",
			fmt.Sprintf("entity already linked to %s; created record %s is a duplicate", existing.Key, link.Key),
			map[string]string{"linked": existing.Key.String(), "created": link.Key.String()}))
	default:
		return false, fmt.Errorf("insert link %s: %w", link.Key, err)
	}
	if observe {
		return false, t.appendObservation(tx, next, link.Key, res.Record)
	}
	return false, nil
}

// updateLink saves the link of a confirmed update or delete.
func (t *turn) updateLink(tx store.EntityTx, next *store.Intent, res connector.WriteResult, readBack bool, now time.Time) error {
	key := store.RecordKey{Connection: next.Connection, ObjectType: next.ObjectType, ExternalID: next.ExternalID}
	cur, err := tx.LinkByRecord(key)
	if err != nil {
		return err
	}
	if cur == nil || cur.Entity != next.Entity {
		t.w.log.Warn("applied intent has no link to update", telemetry.AttrIntent, next.ID, "record", key.String())
		return nil
	}
	link, err := t.w.o.Reducer.AfterWrite(core.WriteOutcome{
		Pipeline: t.pipeline, Entity: t.entity, Link: cur, Intent: next, Result: res, ReadBack: readBack, Now: now,
	})
	if err != nil {
		return fmt.Errorf("derive link after write: %w", err)
	}
	observe := t.guardUntouched(cur, link, next, res, readBack)
	if err := tx.SaveLink(link); err != nil {
		return err
	}
	if observe {
		return t.appendObservation(tx, next, key, res.Record)
	}
	return nil
}

// guardUntouched keeps a returned record from silently advancing the shadow
// of paths the intent did not write.
//
// A record returned by a write (or read during verification) reflects the
// target after our patch, including changes other actors made to other
// tracked paths. If the shadow absorbed those values, the merge would see
// them as "unchanged" and the planner would overwrite them with the old
// canonical value. So the shadow of every untouched path keeps its previous
// value (or stays absent for a new link), and the record is appended as an
// observation (origin verify) so those changes go through the merge. The
// patched paths keep the {Value, Written} pair from AfterWrite, which is
// what absorbs provider normalisation in the write's own response. For a
// read-back record (readBack) AfterWrite keeps the patch on patched paths,
// and a record value that differs from the patch is someone else's change:
// it also needs the observation. Returns whether an observation is needed.
func (t *turn) guardUntouched(prev, link *store.Link, in *store.Intent, res connector.WriteResult, readBack bool) bool {
	if res.Record == nil || res.Record.Deleted || link.Shadow == nil || in.Kind == store.IntentDelete {
		return false
	}
	patched := make(map[string]bool, len(in.Patch))
	observe := false
	for _, op := range in.Patch {
		patched[op.Path] = true
		if !readBack || observe {
			continue
		}
		path, err := mapping.ParsePath(op.Path)
		if err != nil {
			continue
		}
		raw, found := path.Get(res.Record.Data)
		if !found && res.Record.Partial {
			continue
		}
		got, err := mapping.CanonicalJSON(raw)
		if err != nil || !rawEqual(got, op.Value) {
			observe = true
		}
	}
	for p, sf := range link.Shadow {
		if patched[p] {
			continue
		}
		var old store.ShadowField
		had := false
		if prev != nil {
			old, had = prev.Shadow[p]
		}
		if had && rawEqual(old.Value, sf.Value) {
			continue
		}
		observe = true
		if had {
			link.Shadow[p] = old
		} else {
			delete(link.Shadow, p)
		}
	}
	return observe
}

func rawEqual(a, b json.RawMessage) bool {
	x, err1 := mapping.CanonicalizeRaw(a)
	y, err2 := mapping.CanonicalizeRaw(b)
	return err1 == nil && err2 == nil && bytes.Equal(x, y)
}

// appendObservation appends rec as an observed (or deleted) event of key
// with origin verify, under the entity lock (ARCHITECTURE 8.2).
func (t *turn) appendObservation(tx store.EntityTx, in *store.Intent, key store.RecordKey, rec *connector.Record) error {
	ev := &store.Event{
		Tenant: in.Tenant, Entity: in.Entity, Key: key, Origin: store.OriginVerify,
		Causation: "intent:" + in.ID.String(), Payload: json.RawMessage("null"), PayloadSchema: 1,
	}
	if rec == nil || rec.Deleted {
		ev.Kind = store.EventDeleted
		if rec != nil {
			ev.Version, ev.ModifiedAt, ev.PayloadSchema = rec.Version, rec.ModifiedAt, max(rec.PayloadSchema, 1)
		}
	} else {
		payload, err := mapping.CanonicalJSON(rec.Data)
		if err != nil {
			return fmt.Errorf("encode verification observation: %w", err)
		}
		ev.Kind, ev.Payload = store.EventObserved, payload
		ev.Version, ev.ModifiedAt, ev.Partial, ev.PayloadSchema = rec.Version, rec.ModifiedAt, rec.Partial, max(rec.PayloadSchema, 1)
	}
	return tx.AppendEvent(ev)
}

// ---- verify (ARCHITECTURE 11.3) ----

func (t *turn) verify(in *store.Intent) laneResult {
	ctx, span := telemetry.Tracer().Start(t.ctx, "intent.verify")
	span.SetAttributes(attribute.String(telemetry.AttrIntent, in.ID.String()), attribute.String(telemetry.AttrConnection, in.Connection),
		attribute.String("kind", string(in.Kind)))
	defer span.End()

	if t.stopping() {
		// A verification read changes nothing at the target; the next
		// holder performs it.
		return laneResult{}
	}
	conn, wr, ok := t.writer(in.Connection)
	if !ok {
		return t.deferIntent(in, connector.ClassUnavailable.String(),
			fmt.Sprintf("connection %q is not configured or cannot write; outcome stays unknown", in.Connection), t.w.o.Intents.DependencyRecheck.D)
	}
	timeout, err := t.requestTimeout(in.Connection)
	if err != nil {
		return t.deferIntent(in, connector.ClassUnavailable.String(), err.Error(), t.w.o.Intents.DependencyRecheck.D)
	}
	if reason, parked := t.w.o.Authorization.Parked(in.Connection); parked {
		return t.park(in, reason)
	}
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if in.Kind == store.IntentCreate {
		return t.verifyCreate(rctx, conn, wr, in)
	}
	f, ok := conn.(connector.Fetcher)
	if !ok {
		return t.deferIntent(in, connector.ClassUnavailable.String(),
			fmt.Sprintf("connection %q cannot fetch; outcome stays unknown", in.Connection), t.w.o.Intents.DependencyRecheck.D)
	}
	return t.verifyRecord(rctx, f, in)
}

// readFailed keeps an UNKNOWN intent UNKNOWN after a failed verification
// read. The delay grows with the time since the send (clamped to the
// backoff bounds), which is exponential in the number of failed reads
// without a separate counter. UNKNOWN is never failed for lack of a read.
func (t *turn) readFailed(in *store.Intent, err error) laneResult {
	if t.w.o.Authorization.Report(in.Connection, err) {
		// No read was made: the connection has no usable credential.
		return t.park(in, err.Error())
	}
	now := t.w.o.Clock.Now()
	next := cloneIntent(in)
	next.Fence = t.fence()
	next.LastClass, next.LastError = connector.ClassOf(err).String(), "verification read failed: "+err.Error()
	wait := min(max(now.Sub(in.SentAt), t.w.o.Intents.BackoffBase.D), t.w.o.Intents.BackoffMax.D)
	next.NextAttemptAt = now.Add(max(t.w.jitter(wait), connector.RetryAfterOf(err)))
	r := t.settle(in, next, nil)
	r.progress = false
	return r
}

// notApplied handles a verification that proved the effect absent: the
// intent goes back to PLANNED with the same id (so request-id connectors
// de-duplicate) unless it has used its attempts.
func (t *turn) notApplied(in *store.Intent, why string) laneResult {
	now := t.w.o.Clock.Now()
	next := cloneIntent(in)
	next.Fence = t.fence()
	next.LastClass, next.LastError = "not_applied", why
	if in.Kind == store.IntentCreate && in.LastClass == connector.ClassDuplicate.String() {
		next.LastClass = lastClassDuplicateMiss
	}
	var dl *store.DeadLetter
	if in.Attempts >= t.w.o.Intents.MaxAttempts {
		next.State, next.SettledAt = store.IntentFailed, now
		dl = t.deadLetter(next, store.DeadIntent, "not_applied", fmt.Sprintf("verified not applied after %d attempts: %s", in.Attempts, why), nil)
	} else {
		next.State, next.NextAttemptAt = store.IntentPlanned, now
	}
	r := t.settle(in, next, func(tx store.EntityTx) error {
		if dl != nil {
			return tx.DeadLetter(dl)
		}
		return nil
	})
	if r.err == nil && r.intent != nil {
		t.w.m.UnknownResolved.WithLabelValues(in.Connection, "not_applied").Inc()
	}
	return r
}

func (t *turn) verifyCreate(ctx context.Context, conn connector.Connector, wr connector.Writer, in *store.Intent) laneResult {
	id, err := identity(in)
	if err != nil {
		return t.deferIntent(in, connector.ClassRejected.String(), "identity cannot be decoded: "+err.Error(), t.w.o.Intents.DependencyRecheck.D)
	}
	rec, lerr := wr.LookupByIdentity(ctx, in.ObjectType, id)
	if err := t.hook(HookAfterVerifyRead, in); err != nil {
		return laneResult{err: err}
	}
	if err := t.halted(); err != nil {
		return laneResult{err: err}
	}
	if lerr != nil {
		return t.readFailed(in, lerr)
	}
	if rec != nil {
		next := cloneIntent(in)
		next.Fence = t.fence()
		next.LastClass, next.LastError = "", ""
		r := t.applied(in, next, connector.WriteResult{ExternalID: rec.ID, Record: rec}, true, nil)
		if r.err == nil && r.intent != nil {
			t.w.m.UnknownResolved.WithLabelValues(in.Connection, "applied").Inc()
		}
		return r
	}
	now := t.w.o.Clock.Now()
	caps := conn.Capabilities()
	settleAt := in.SentAt.Add(caps.SettleDelay)
	if now.Before(settleAt) {
		// Too early to trust an empty lookup.
		next := cloneIntent(in)
		next.Fence, next.NextAttemptAt = t.fence(), settleAt
		r := t.settle(in, next, nil)
		r.progress = false
		return r
	}
	if caps.Create != connector.CreateUpsert && caps.Create != connector.CreateRequestID && in.LastClass != lastClassVerifyMiss {
		// Without provider-side de-duplication an empty lookup is only
		// trusted when a second one, a settle delay later, agrees.
		next := cloneIntent(in)
		next.Fence = t.fence()
		next.LastClass, next.LastError = lastClassVerifyMiss, "identity lookup found no record; confirming after the settle delay"
		next.NextAttemptAt = now.Add(caps.SettleDelay)
		r := t.settle(in, next, nil)
		r.progress = false
		return r
	}
	return t.notApplied(in, "identity lookup found no record after the settle delay")
}

func (t *turn) verifyRecord(ctx context.Context, f connector.Fetcher, in *store.Intent) laneResult {
	recs, ferr := f.Fetch(ctx, in.ObjectType, []string{in.ExternalID})
	if err := t.hook(HookAfterVerifyRead, in); err != nil {
		return laneResult{err: err}
	}
	if err := t.halted(); err != nil {
		return laneResult{err: err}
	}
	if ferr != nil {
		return t.readFailed(in, ferr)
	}
	var rec *connector.Record
	for i := range recs {
		if recs[i].ID == in.ExternalID {
			rec = &recs[i]
			break
		}
	}
	if rec == nil {
		return t.readFailed(in, fmt.Errorf("fetch of %s returned no record or tombstone", in.ExternalID))
	}
	key := store.RecordKey{Connection: in.Connection, ObjectType: in.ObjectType, ExternalID: in.ExternalID}
	next := cloneIntent(in)
	next.Fence = t.fence()
	if in.Kind == store.IntentDelete {
		if rec.Deleted {
			next.LastClass, next.LastError = "", ""
			r := t.applied(in, next, connector.WriteResult{ExternalID: in.ExternalID, Record: rec}, true, nil)
			if r.err == nil && r.intent != nil {
				t.w.m.UnknownResolved.WithLabelValues(in.Connection, "applied").Inc()
			}
			return r
		}
		// Deletes are idempotent at every supported target; a live record
		// after the settle delay means the delete did not happen.
		return t.notApplied(in, "record is still live")
	}
	if !rec.Deleted {
		ok, merr := t.w.o.Reducer.Matches(t.pipeline, in, *rec)
		if merr == nil && ok {
			next.LastClass, next.LastError = "", ""
			r := t.applied(in, next, connector.WriteResult{ExternalID: in.ExternalID, Record: rec}, true, nil)
			if r.err == nil && r.intent != nil {
				t.w.m.UnknownResolved.WithLabelValues(in.Connection, "applied").Inc()
			}
			return r
		}
		if merr != nil {
			t.w.log.Warn("cannot compare verification read with patch; superseding", telemetry.AttrIntent, in.ID, "error", merr)
		}
	}
	// The record shows other content (or is gone): our write was not
	// applied, or was overwritten. Either way the observation goes through
	// the merge, which re-plans; resending the old patch blindly could
	// overwrite a newer change.
	next.State, next.SettledAt = store.IntentSuperseded, t.w.o.Clock.Now()
	next.LastClass, next.LastError = "verify_mismatch", "verification read shows other content"
	if rec.Deleted {
		next.LastError = "verification read found the record deleted"
	}
	r := t.settle(in, next, func(tx store.EntityTx) error { return t.appendObservation(tx, in, key, rec) })
	if r.err == nil && r.intent != nil {
		t.w.m.UnknownResolved.WithLabelValues(in.Connection, "superseded").Inc()
	}
	return r
}

// ---- requests ----

func buildRequest(in *store.Intent) (connector.WriteRequest, error) {
	var kind connector.WriteKind
	switch in.Kind {
	case store.IntentCreate:
		kind = connector.WriteCreate
	case store.IntentUpdate:
		kind = connector.WriteUpdate
	case store.IntentDelete:
		kind = connector.WriteDelete
	default:
		return connector.WriteRequest{}, fmt.Errorf("unknown intent kind %q", in.Kind)
	}
	if kind != connector.WriteCreate && in.ExternalID == "" {
		return connector.WriteRequest{}, fmt.Errorf("%s intent without external id", in.Kind)
	}
	patch, err := decodeOps(in.Patch)
	if err != nil {
		return connector.WriteRequest{}, fmt.Errorf("patch: %w", err)
	}
	base, err := decodeOps(in.Base)
	if err != nil {
		return connector.WriteRequest{}, fmt.Errorf("base: %w", err)
	}
	id, err := identity(in)
	if err != nil {
		return connector.WriteRequest{}, err
	}
	var scope map[string]string
	if in.Scope != nil {
		scope = make(map[string]string, len(in.Scope))
		for k, v := range in.Scope {
			scope[k] = v
		}
	}
	return connector.WriteRequest{
		Kind: kind, ObjectType: in.ObjectType, ExternalID: in.ExternalID, IntentID: in.ID.String(),
		Identity: id, Patch: patch, BaseVersion: in.BaseVersion, Base: base, Scope: scope, DeleteAction: in.DeleteAction,
	}, nil
}

func identity(in *store.Intent) (connector.Identity, error) {
	id := connector.Identity{EntityID: in.Entity.String(), MarkerPath: in.Identity.MarkerPath}
	for _, k := range in.Identity.Keys {
		v, err := mapping.DecodeNative(k.Value)
		if err != nil {
			return connector.Identity{}, fmt.Errorf("identity key %s: %w", k.Path, err)
		}
		id.Keys = append(id.Keys, connector.KeyValue{Path: k.Path, Value: v})
	}
	return id, nil
}

func decodeOps(ops []store.PatchOp) ([]connector.PatchOp, error) {
	if ops == nil {
		return nil, nil
	}
	out := make([]connector.PatchOp, len(ops))
	for i, op := range ops {
		v, err := mapping.DecodeNative(op.Value)
		if err != nil {
			return nil, fmt.Errorf("path %s: %w", op.Path, err)
		}
		out[i] = connector.PatchOp{Path: op.Path, Value: v}
	}
	return out, nil
}
