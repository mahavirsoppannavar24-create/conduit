// Package intake resolves captured records to canonical entities and appends
// them to the per-entity event log.
//
// Every capture path (webhook snapshot, fetch, poll, CDC, reconciliation)
// funnels records through Observe inside the capture transaction that also
// records the capture position (inbox entry, fetch completion, cursor
// advance). Identity resolution and the event append therefore commit or
// roll back together with the evidence of capture.
//
// Resolution order for a record that is not linked yet: the Conduit identity
// marker stored in the record, then natural keys in priority order, then
// creation of a new entity by an origin member. Natural-key lookups and the
// natural keys of newly created entities are serialized by transaction-scoped
// locks on the key values, so two members observing the same business entity
// concurrently resolve to one entity.
package intake

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/ids"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/telemetry"
)

// Outcome says what Observe did with a record.
type Outcome string

// Outcomes.
const (
	// OutcomeAppended: an event was appended to an entity's log (the record
	// was linked already, or was linked or created by this call).
	OutcomeAppended Outcome = "appended"
	// OutcomeStale: the record version is older than the latest captured one.
	OutcomeStale Outcome = "stale"
	// OutcomeDuplicate: the latest captured event already carries this
	// version and content.
	OutcomeDuplicate Outcome = "duplicate"
	// OutcomeUnmatched: the record was recorded as unmatched (see Reason).
	OutcomeUnmatched Outcome = "unmatched"
	// OutcomeDeferred: identity resolution was postponed because a create in
	// the same member has an uncertain outcome; a fetch of the record was
	// enqueued in tx, due after CreateDeferral. A caller that holds the
	// record's own fetch task and completes it in the same transaction must
	// apply that enqueue after the completion, otherwise the completion
	// takes it for a new hint and re-arms the task due now (capture.Fetcher
	// does this).
	OutcomeDeferred Outcome = "deferred"
	// OutcomeIgnored: no pipeline maps the object type, or a tombstone
	// arrived for a record that was never linked.
	OutcomeIgnored Outcome = "ignored"
)

// Result is the outcome of one Observe call.
type Result struct {
	Outcome Outcome
	// Entity is set when the record is (now) linked to an entity.
	Entity *store.EntityID
	// Reason is set for OutcomeUnmatched.
	Reason store.UnmatchedReason
}

// ReasonDeferredIdentity is the fetch reason used to re-observe a record whose
// identity resolution was deferred.
const ReasonDeferredIdentity = "deferred_identity"

// DefaultCreateDeferral is the default delay before a deferred record is
// observed again.
const DefaultCreateDeferral = 30 * time.Second

// ErrInvalidRecord marks records that cannot be stored at all (no id, or a
// document that is not a native JSON value). It is detected before any write
// to the transaction, so callers may skip the record and continue using the
// same transaction. It indicates a connector defect, not a mapping problem:
// mapping problems produce unmatched records with reason invalid.
var ErrInvalidRecord = errors.New("intake: invalid record")

// Options configures an Intake.
type Options struct {
	Pipelines  *mapping.Set
	Connectors connector.Resolver
	IDs        ids.Source
	Clock      clock.Clock
	Metrics    *telemetry.Metrics
	Logger     *slog.Logger
	// CreateDeferral is how long resolution of a record is postponed while a
	// create in its member has an uncertain outcome (default 30 s).
	CreateDeferral time.Duration
}

// Intake performs identity resolution. It is stateless apart from its
// configuration and safe for concurrent use.
type Intake struct {
	o   Options
	log *slog.Logger
	m   *telemetry.Metrics
}

// New returns an Intake. Pipelines, IDs and Clock are required.
func New(o Options) *Intake {
	if o.Pipelines == nil || o.IDs == nil || o.Clock == nil {
		panic("intake: Pipelines, IDs and Clock are required")
	}
	if o.CreateDeferral <= 0 {
		o.CreateDeferral = DefaultCreateDeferral
	}
	in := &Intake{o: o, log: o.Logger, m: o.Metrics}
	if in.log == nil {
		in.log = slog.New(slog.DiscardHandler)
	}
	if in.m == nil {
		in.m = telemetry.NewTestMetrics()
	}
	return in
}

// Maps reports whether a pipeline maps the connection's object type.
func (in *Intake) Maps(connection, objectType string) bool {
	_, _, ok := in.o.Pipelines.ForMember(connection, objectType)
	return ok
}

// Tenant returns the tenant of the pipeline that maps the member.
func (in *Intake) Tenant(connection, objectType string) (string, bool) {
	p, _, ok := in.o.Pipelines.ForMember(connection, objectType)
	if !ok {
		return "", false
	}
	return p.Tenant, true
}

// ObjectTypes returns the object types of a connection that pipelines map,
// in pipeline and member declaration order.
func (in *Intake) ObjectTypes(connection string) []string {
	var out []string
	for _, p := range in.o.Pipelines.Pipelines {
		for _, m := range p.Members {
			if m.Connection == connection {
				out = append(out, m.ObjectType)
			}
		}
	}
	return out
}

// Observe resolves rec to an entity and appends an event, following the
// identity-resolution procedure (see the package documentation). It must be
// called inside a capture transaction; any returned error must roll the
// transaction back. causation identifies the triggering notification or
// capture batch for operators.
func (in *Intake) Observe(tx store.IntakeTx, connection string, rec connector.Record, origin store.Origin, causation string) (Result, error) {
	// 1. Member lookup.
	p, m, ok := in.o.Pipelines.ForMember(connection, rec.ObjectType)
	if !ok {
		return Result{Outcome: OutcomeIgnored}, nil
	}
	if rec.ID == "" {
		return Result{}, fmt.Errorf("%w: %s/%s record without id", ErrInvalidRecord, connection, rec.ObjectType)
	}
	key := store.RecordKey{Connection: connection, ObjectType: rec.ObjectType, ExternalID: rec.ID}

	// 2. Canonical payload. Validated before the first write so that
	// ErrInvalidRecord leaves the transaction untouched.
	payload, err := canonicalPayload(rec)
	if err != nil {
		return Result{}, fmt.Errorf("%w: %s: %v", ErrInvalidRecord, key, err)
	}
	kind := store.EventObserved
	if rec.Deleted {
		kind = store.EventDeleted
	}
	in.m.ObservationsTotal.WithLabelValues(connection, rec.ObjectType, string(origin)).Inc()

	// 3. Stale and duplicate snapshots are dropped before anything is
	// written. Version 0 (unknown) is never stale; two version-0 snapshots
	// are compared by content only, and an identical one adds nothing to the
	// log because the merge would treat it as an echo of the latest event.
	latest, err := tx.LatestEvent(key)
	if err != nil {
		return Result{}, err
	}
	if latest != nil {
		if rec.Version != 0 && rec.Version < latest.Version {
			in.m.StaleObservations.WithLabelValues(connection, rec.ObjectType).Inc()
			return Result{Outcome: OutcomeStale}, nil
		}
		if rec.Version == latest.Version && latest.Kind == kind && samePayload(latest.Payload, payload) {
			return Result{Outcome: OutcomeDuplicate}, nil
		}
	}

	ev := &store.Event{
		Tenant: p.Tenant, Key: key, Kind: kind, Origin: origin,
		Version: rec.Version, ModifiedAt: rec.ModifiedAt,
		PayloadSchema: in.payloadSchema(connection, rec), Partial: rec.Partial,
		Payload: payload, Causation: causation,
	}

	// 4. Already linked: the link decides.
	link, err := tx.LinkByRecord(key)
	if err != nil {
		return Result{}, err
	}
	if link != nil {
		return in.append(tx, ev, link.Entity)
	}

	// 5. A tombstone for a record that never entered a pipeline.
	if rec.Deleted {
		if err := tx.ClearUnmatched(key); err != nil {
			return Result{}, err
		}
		return Result{Outcome: OutcomeIgnored}, nil
	}

	r := resolution{in: in, tx: tx, p: p, m: m, key: key, rec: rec, payload: payload, ev: ev}

	// 6. Identity marker written by a Conduit create.
	if res, done, err := r.byMarker(); done || err != nil {
		return res, err
	}

	// 7. Projection of the fields identity resolution depends on.
	fields, ferrs := m.Inbound(rec.Data)
	if bad := criticalFieldErrors(m, ferrs); len(bad) > 0 {
		return r.unmatched(store.UnmatchedInvalid, strings.Join(bad, "; "), nil)
	}

	// 8. The filter gates entry only; linked records were handled above.
	if m.Filter != nil && !m.Filter.Eval(fields) {
		return r.unmatched(store.UnmatchedOutOfScope, "member filter rejected the record", nil)
	}

	// 9. Natural keys. Every key value this transaction may read or write is
	// locked once, in sorted order, before the first lookup: the member's own
	// keys (read here) and the pipeline-wide keys a new entity would receive
	// (written in step 11). A concurrent transaction resolving any of these
	// values waits for this one and then sees its entity.
	allKeys := toStoreKeys(p.PipelineMatchKeys(fields))
	if len(allKeys) > 0 {
		if err := tx.LockMatchKeys(p.Tenant, p.EntityType, allKeys); err != nil {
			return Result{}, err
		}
	}
	for _, k := range toStoreKeys(m.MatchKeys(fields)) {
		cands, err := r.candidates(k)
		if err != nil {
			return Result{}, err
		}
		switch len(cands) {
		case 0:
			continue
		case 1:
			// A member with an identity marker: this record carries no
			// marker byMarker accepted (step 6), so it is not a record of
			// ours that we can recognise. While one of our creates in the
			// member is uncertain, the candidate may be the entity that
			// create is for; linking now would claim the entity's member
			// slot and turn our own marked record into an identity
			// conflict when it is observed. Wait for the create to settle.
			if m.Identity != nil {
				if res, deferred, err := r.deferWhileCreateInFlight(); deferred || err != nil {
					return res, err
				}
			}
			return r.link(cands[0])
		default:
			return r.unmatched(store.UnmatchedAmbiguous,
				fmt.Sprintf("match key %s=%s matches %d entities", k.Key, k.Value, len(cands)), cands)
		}
	}

	// 10. A create of ours in this member may still be unverified. Without a
	// marker the record cannot be told apart from it, so resolution waits
	// until the create's verification has linked its own record. Members
	// with a marker recognise their own records in step 6, so an unmarked
	// record that matched no entity is not ours and proceeds; one that
	// matched an entity was handled (and possibly deferred) in step 9.
	// Marker-less members link natural-key matches in step 9 without
	// waiting: natural-key adoption is their identity rule, and the record
	// may well be the one our create produced.
	if m.Identity == nil {
		if res, deferred, err := r.deferWhileCreateInFlight(); deferred || err != nil {
			return res, err
		}
	}

	// 11. Origin members introduce new entities.
	if m.Origin {
		return r.create(allKeys)
	}

	// 12. Nothing matched and the member may not originate entities.
	return r.unmatched(store.UnmatchedNoOrigin, "no entity matched and the member is not an origin", nil)
}

func (in *Intake) append(tx store.IntakeTx, ev *store.Event, entity store.EntityID) (Result, error) {
	ev.Entity = entity
	if err := tx.AppendEvent(ev); err != nil {
		return Result{}, err
	}
	id := entity
	return Result{Outcome: OutcomeAppended, Entity: &id}, nil
}

func (in *Intake) payloadSchema(connection string, rec connector.Record) int {
	if rec.PayloadSchema > 0 {
		return rec.PayloadSchema
	}
	if in.o.Connectors != nil {
		if c, ok := in.o.Connectors.Connector(connection); ok {
			if u, ok := c.(connector.PayloadUpcaster); ok {
				return u.CurrentPayloadSchema()
			}
		}
	}
	return 1
}

// resolution carries the state of one identity resolution.
type resolution struct {
	in      *Intake
	tx      store.IntakeTx
	p       *mapping.Pipeline
	m       *mapping.Member
	key     store.RecordKey
	rec     connector.Record
	payload json.RawMessage
	ev      *store.Event
}

// byMarker links the record to the entity named by its identity marker.
// done is false when the marker is absent, unparsable or names no entity of
// this pipeline; resolution then continues with natural keys.
func (r *resolution) byMarker() (Result, bool, error) {
	if r.m.Identity == nil {
		return Result{}, false, nil
	}
	raw, ok := r.m.Identity.Get(r.rec.Data)
	if !ok {
		return Result{}, false, nil
	}
	s, ok := raw.(string)
	if !ok || strings.TrimSpace(s) == "" {
		return Result{}, false, nil
	}
	id, err := uuid.Parse(strings.TrimSpace(s))
	if err != nil {
		return Result{}, false, nil
	}
	h, err := r.tx.EntityHeader(id)
	if err != nil {
		return Result{}, true, err
	}
	if h == nil || h.Pipeline != r.p.Name || h.Tenant != r.p.Tenant || h.Type != r.p.EntityType {
		// A marker copied from another environment, or naming a purged
		// entity: not evidence of identity in this pipeline.
		r.in.log.Warn("identity marker names no entity of this pipeline; resolving by natural keys",
			telemetry.AttrConnection, r.key.Connection, telemetry.AttrObjectType, r.key.ObjectType,
			telemetry.AttrExternalID, r.key.ExternalID, telemetry.AttrEntity, id.String(),
			telemetry.AttrPipeline, r.p.Name)
		return Result{}, false, nil
	}
	has, err := r.tx.HasLink(id, r.key.Connection, r.key.ObjectType)
	if err != nil {
		return Result{}, true, err
	}
	if has {
		// Each statement of a READ COMMITTED transaction reads the latest
		// committed data, so the link HasLink found may be this record's
		// own, committed by an engine turn (confirming a create, or
		// verifying an uncertain one) after the step-4 lookup. Read it again
		// before calling it a conflict.
		own, err := r.tx.LinkByRecord(r.key)
		if err != nil {
			return Result{}, true, err
		}
		if own != nil {
			res, err := r.in.append(r.tx, r.ev, own.Entity)
			return res, true, err
		}
		// The entity owns a different record in this member. Two records
		// carry one marker: a duplicate create, or a copy made by a user. An
		// operator decides.
		res, err := r.identityConflict(id)
		return res, true, err
	}
	res, err := r.link(id)
	return res, true, err
}

// deferWhileCreateInFlight postpones resolution when a create in the record's
// member has an uncertain outcome (SENDING or UNKNOWN): it enqueues a fetch of
// the record due after CreateDeferral and reports deferred. Nothing else is
// written, so the record leaves no unmatched entry, link or event.
func (r *resolution) deferWhileCreateInFlight() (Result, bool, error) {
	n, err := r.tx.InflightCreates(r.key.Connection, r.key.ObjectType)
	if err != nil {
		return Result{}, true, err
	}
	if n == 0 {
		return Result{}, false, nil
	}
	due := r.in.o.Clock.Now().Add(r.in.o.CreateDeferral)
	if err := r.tx.EnqueueFetch(r.key, r.p.Tenant, due, ReasonDeferredIdentity, false); err != nil {
		return Result{}, true, err
	}
	r.in.log.Debug("identity resolution deferred: create in flight",
		telemetry.AttrConnection, r.key.Connection, telemetry.AttrObjectType, r.key.ObjectType,
		telemetry.AttrExternalID, r.key.ExternalID, "inflight_creates", n)
	return Result{Outcome: OutcomeDeferred}, true, nil
}

func (r *resolution) identityConflict(id store.EntityID) (Result, error) {
	detail := fmt.Sprintf("identity marker names entity %s, which already has a different record in %s/%s",
		id, r.key.Connection, r.key.ObjectType)
	r.in.m.IdentityConflicts.WithLabelValues(r.key.Connection, r.key.ObjectType).Inc()
	res, err := r.unmatched(store.UnmatchedAmbiguous, detail, []store.EntityID{id})
	if err != nil {
		return res, err
	}
	eid := id
	dl := &store.DeadLetter{
		ID: r.in.o.IDs.New(), Tenant: r.p.Tenant, Kind: store.DeadIdentity, Ref: r.key.String(),
		Entity: &eid, Connection: r.key.Connection, Class: "identity_conflict", Message: detail,
	}
	if err := r.tx.DeadLetter(dl); err != nil {
		return Result{}, err
	}
	return res, nil
}

// candidates returns the entities of this pipeline that hold the key value
// and have no record in this member yet. Deleted entities are excluded: an
// entity whose records are all gone is never extended by a new record.
func (r *resolution) candidates(k store.MatchKeyValue) ([]store.EntityID, error) {
	ids, err := r.tx.FindByMatchKey(r.p.Tenant, r.p.EntityType, k)
	if err != nil {
		return nil, err
	}
	var out []store.EntityID
	for _, id := range ids {
		h, err := r.tx.EntityHeader(id)
		if err != nil {
			return nil, err
		}
		if h == nil || h.Pipeline != r.p.Name || h.State == store.EntityDeleted {
			continue
		}
		has, err := r.tx.HasLink(id, r.key.Connection, r.key.ObjectType)
		if err != nil {
			return nil, err
		}
		if !has {
			out = append(out, id)
		}
	}
	return out, nil
}

// link inserts an observed link from the record to entity and appends the event.
func (r *resolution) link(entity store.EntityID) (Result, error) {
	l := &store.Link{
		Key: r.key, Entity: entity, Tenant: r.p.Tenant,
		Shadow: store.Shadow{}, Origin: store.LinkObserved,
	}
	existing, err := r.tx.InsertLink(l)
	if err != nil {
		// Steps 4 and 6/9 ran in this transaction, so a collision means a
		// concurrent transaction linked the record or the member first. The
		// caller rolls back and retries; the retry finds the link in step 4.
		if errors.Is(err, store.ErrIdentityConflict) && existing != nil {
			return Result{}, fmt.Errorf("intake: %s: concurrent link to entity %s: %w", r.key, existing.Entity, err)
		}
		return Result{}, err
	}
	if err := r.tx.ClearUnmatched(r.key); err != nil {
		return Result{}, err
	}
	return r.in.append(r.tx, r.ev, entity)
}

func (r *resolution) create(keys []store.MatchKeyValue) (Result, error) {
	e := &store.Entity{
		ID: r.in.o.IDs.New(), Tenant: r.p.Tenant, Type: r.p.EntityType, Pipeline: r.p.Name,
		Fields: map[string]json.RawMessage{}, Meta: map[string]store.FieldMeta{},
		SchemaVersion: r.p.SchemaVersion, MappingVersion: r.p.Version, State: store.EntityActive,
	}
	if err := r.tx.CreateEntity(e); err != nil {
		return Result{}, err
	}
	// The keys are stored before the transaction commits (and before the
	// engine first folds the entity) so that a record of another member
	// resolving the same values after this commit finds this entity instead
	// of creating a second one.
	if len(keys) > 0 {
		if err := r.tx.PutMatchKeys(e.ID, r.p.Tenant, r.p.EntityType, keys); err != nil {
			return Result{}, err
		}
	}
	return r.link(e.ID)
}

func (r *resolution) unmatched(reason store.UnmatchedReason, detail string, cands []store.EntityID) (Result, error) {
	u := &store.Unmatched{
		Key: r.key, Tenant: r.p.Tenant, Pipeline: r.p.Name, Reason: reason, Detail: detail,
		Candidates: cands, Version: r.rec.Version, Payload: r.payload,
	}
	if err := r.tx.RecordUnmatched(u); err != nil {
		return Result{}, err
	}
	r.in.m.UnmatchedRecords.WithLabelValues(r.key.Connection, r.key.ObjectType, string(reason)).Inc()
	return Result{Outcome: OutcomeUnmatched, Reason: reason}, nil
}

// canonicalPayload encodes the record document in canonical JSON; tombstones
// carry JSON null.
func canonicalPayload(rec connector.Record) (json.RawMessage, error) {
	if rec.Deleted {
		return json.RawMessage("null"), nil
	}
	if rec.Data == nil {
		return nil, errors.New("live record without data")
	}
	return mapping.CanonicalJSON(rec.Data)
}

// samePayload compares a stored payload with a canonical one. Stored
// payloads are re-canonicalized because the database may re-serialize JSON
// (jsonb reorders keys).
func samePayload(stored, canonical json.RawMessage) bool {
	c, err := mapping.CanonicalizeRaw(stored)
	if err != nil {
		return false
	}
	return bytes.Equal(c, canonical)
}

// criticalFieldErrors returns the projection errors of fields that identity
// resolution reads (match keys and the filter). Errors on other fields are
// handled per field by the merge.
func criticalFieldErrors(m *mapping.Member, errs []*mapping.FieldError) []string {
	if len(errs) == 0 {
		return nil
	}
	critical := map[string]bool{}
	for _, r := range m.Match {
		critical[r.Field] = true
	}
	for _, f := range m.Filter.Fields() {
		critical[f] = true
	}
	var out []string
	for _, e := range errs {
		if critical[e.Field] {
			out = append(out, e.Error())
		}
	}
	return out
}

func toStoreKeys(ks []mapping.MatchKeyValue) []store.MatchKeyValue {
	if len(ks) == 0 {
		return nil
	}
	out := make([]store.MatchKeyValue, len(ks))
	for i, k := range ks {
		out[i] = store.MatchKeyValue{Key: k.Key, Value: k.Value}
	}
	return out
}
