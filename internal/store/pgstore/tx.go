package pgstore

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/conduitsync/conduit/internal/store"
)

// entityTx is a fenced transaction: WithEntity locked the work row and
// verified the fence before handing it out.
type entityTx struct {
	*txn
	lease store.Lease
}

// intakeTx is a capture transaction.
type intakeTx struct{ *txn }

var (
	_ store.EntityTx = (*entityTx)(nil)
	_ store.IntakeTx = (*intakeTx)(nil)
)

// ---- shared writes ----

// lockWork upserts the entity's work row, bumping gen and pulling due_at
// forward to due. It is the lock that orders event appends (ARCHITECTURE
// 8.2): concurrent appenders for one entity serialize on this row, and so
// does the worker's fence check. It reports ErrNotFound for unknown
// entities and requests a notification when the row is claimable now.
func (t *txn) lockWork(op string, id store.EntityID, due time.Time) error {
	var claimable bool
	err := t.tx.QueryRow(t.ctx, `
INSERT INTO conduit.entity_work AS w (entity_id, tenant_id, due_at)
SELECT id, tenant_id, coalesce($2, now()) FROM conduit.entities WHERE id = $1
ON CONFLICT (entity_id) DO UPDATE
   SET gen = w.gen + 1, due_at = least(w.due_at, excluded.due_at), updated_at = now()
RETURNING w.due_at <= now() AND (w.lease_owner IS NULL OR w.lease_expires_at < now())`,
		id, nullTime(due)).Scan(&claimable)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("pgstore: %s: entity %s: %w", op, id, store.ErrNotFound)
	}
	if err != nil {
		return mapErr(op, err)
	}
	if claimable {
		t.notify = true
	}
	return nil
}

// appendEvent locks the work row (due now, gen+1) and then inserts the
// event; the order of the two statements is the ordering invariant.
func (t *txn) appendEvent(ev *store.Event) error {
	switch ev.Kind {
	case store.EventObserved, store.EventDeleted, store.EventResolution:
	default:
		return fmt.Errorf("pgstore: append event: unknown kind %q", ev.Kind)
	}
	if err := t.lockWork("append event", ev.Entity, time.Time{}); err != nil {
		return err
	}
	schema := ev.PayloadSchema
	if schema == 0 {
		schema = 1
	}
	var captured time.Time
	err := t.tx.QueryRow(t.ctx, `
INSERT INTO conduit.events (tenant_id, entity_id, connection_id, object_type, external_id, kind, origin,
                            source_version, source_modified_at, payload_schema, partial, payload, causation)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
RETURNING seq, captured_at`, ev.Tenant, ev.Entity, ev.Key.Connection, ev.Key.ObjectType, ev.Key.ExternalID,
		string(ev.Kind), string(ev.Origin), ev.Version, nullTime(ev.ModifiedAt), schema, ev.Partial,
		jsonParam(ev.Payload), ev.Causation).Scan(&ev.Seq, &captured)
	if err != nil {
		return mapErr("append event", err)
	}
	ev.PayloadSchema = schema
	ev.CapturedAt = captured.UTC()
	return nil
}

func (t *txn) enqueueFetch(key store.RecordKey, tenant string, due time.Time, reason string, hintDeleted bool) error {
	var dueNow bool
	err := t.tx.QueryRow(t.ctx, `
INSERT INTO conduit.fetch_tasks AS f (connection_id, object_type, external_id, tenant_id, due_at, reason, hint_deleted)
VALUES ($1, $2, $3, $4, coalesce($5, now()), $6, $7)
ON CONFLICT (connection_id, object_type, external_id) DO UPDATE
   SET gen = f.gen + 1,
       due_at = least(f.due_at, excluded.due_at),
       hint_deleted = f.hint_deleted OR excluded.hint_deleted,
       reason = CASE WHEN excluded.reason <> '' THEN excluded.reason ELSE f.reason END,
       updated_at = now()
RETURNING f.due_at <= now() AND (f.lease_owner IS NULL OR f.lease_expires_at < now())`,
		key.Connection, key.ObjectType, key.ExternalID, tenant, nullTime(due), reason, hintDeleted).Scan(&dueNow)
	if err != nil {
		return mapErr("enqueue fetch", err)
	}
	if dueNow {
		t.notify = true
	}
	return nil
}

func (t *txn) deadLetter(d *store.DeadLetter) error {
	if d.ID == uuid.Nil {
		d.ID = t.s.ids.New()
	}
	var created time.Time
	err := t.tx.QueryRow(t.ctx, `
INSERT INTO conduit.dead_letters (id, tenant_id, kind, ref, entity_id, connection_id, error_class, message, detail)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
RETURNING created_at`, d.ID, d.Tenant, string(d.Kind), d.Ref, d.Entity, d.Connection, d.Class, d.Message,
		jsonParam(d.Detail)).Scan(&created)
	if err != nil {
		return mapErr("dead letter", err)
	}
	d.CreatedAt = created.UTC()
	return nil
}

func (t *txn) linkByRecord(key store.RecordKey) (*store.Link, error) {
	l, err := scanLink(t.tx.QueryRow(t.ctx, `
SELECT `+linkCols+` FROM conduit.entity_links
 WHERE connection_id = $1 AND object_type = $2 AND external_id = $3`, key.Connection, key.ObjectType, key.ExternalID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, mapErr("link by record", err)
	}
	return l, nil
}

// insertLink implements the InsertLink contract without aborting the
// transaction: ON CONFLICT DO NOTHING (no arbiter) absorbs violations of
// both the record-key primary key and the one-record-per-member constraint.
// A concurrent insert of the same key is waited for, after which the
// follow-up SELECT (a new statement, so a new snapshot) sees it.
func (t *txn) insertLink(l *store.Link) (*store.Link, error) {
	shadow, err := encodeShadow(l.Shadow)
	if err != nil {
		return nil, fmt.Errorf("pgstore: insert link: %w", err)
	}
	origin := l.Origin
	if origin == "" {
		origin = store.LinkObserved
	}
	tag, err := t.tx.Exec(t.ctx, `
INSERT INTO conduit.entity_links (connection_id, object_type, external_id, entity_id, tenant_id, shadow, shadow_hash,
                                  shadow_version, shadow_modified_at, deleted, origin)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
ON CONFLICT DO NOTHING`, l.Key.Connection, l.Key.ObjectType, l.Key.ExternalID, l.Entity, l.Tenant, shadow,
		l.Shadow.Hash(), l.ShadowVersion, nullTime(l.ShadowModifiedAt), l.Deleted, string(origin))
	if err != nil {
		return nil, mapErr("insert link", err)
	}
	if tag.RowsAffected() == 1 {
		return nil, nil
	}
	ex, err := t.linkByRecord(l.Key)
	if err != nil {
		return nil, err
	}
	if ex != nil {
		if ex.Entity == l.Entity {
			return ex, nil
		}
		return ex, fmt.Errorf("pgstore: insert link %s: linked to entity %s: %w", l.Key, ex.Entity, store.ErrIdentityConflict)
	}
	other, err := scanLink(t.tx.QueryRow(t.ctx, `
SELECT `+linkCols+` FROM conduit.entity_links
 WHERE entity_id = $1 AND connection_id = $2 AND object_type = $3`, l.Entity, l.Key.Connection, l.Key.ObjectType))
	if err != nil {
		return nil, mapErr("insert link", err)
	}
	return other, fmt.Errorf("pgstore: insert link %s: entity %s already has record %s in the member: %w",
		l.Key, l.Entity, other.Key.ExternalID, store.ErrIdentityConflict)
}

func (t *txn) putMatchKeys(entity store.EntityID, tenant, entityType string, keys []store.MatchKeyValue) error {
	if _, err := t.tx.Exec(t.ctx, `DELETE FROM conduit.match_keys WHERE entity_id = $1`, entity); err != nil {
		return mapErr("put match keys", err)
	}
	if len(keys) == 0 {
		return nil
	}
	names, values := make([]string, len(keys)), make([]string, len(keys))
	for i, k := range keys {
		names[i], values[i] = k.Key, k.Value
	}
	_, err := t.tx.Exec(t.ctx, `
INSERT INTO conduit.match_keys (entity_id, key_name, key_value, tenant_id, entity_type)
SELECT $1, k, v, $4, $5 FROM unnest($2::text[], $3::text[]) AS u(k, v)
ON CONFLICT DO NOTHING`, entity, names, values, tenant, entityType)
	return mapErr("put match keys", err)
}

// ---- EntityTx ----

func (t *entityTx) Lease() store.Lease { return t.lease }

func (t *entityTx) Snapshot() (*store.EntitySnapshot, error) {
	return snapshot(t.ctx, t.tx, t.lease.Entity)
}

func (t *entityTx) Events(afterSeq int64, limit int) ([]store.Event, error) {
	return events(t.ctx, t.tx, t.lease.Entity, afterSeq, limit)
}

func (t *entityTx) SaveEntity(e *store.Entity) error {
	fields := e.Fields
	if fields == nil {
		fields = map[string]json.RawMessage{}
	}
	fb, err := marshal(fields)
	if err != nil {
		return fmt.Errorf("pgstore: save entity: %w", err)
	}
	meta := e.Meta
	if meta == nil {
		meta = map[string]store.FieldMeta{}
	}
	mb, err := marshal(meta)
	if err != nil {
		return fmt.Errorf("pgstore: save entity: %w", err)
	}
	state := e.State
	if state == "" {
		state = store.EntityActive
	}
	var (
		version int64
		updated time.Time
	)
	err = t.tx.QueryRow(t.ctx, `
UPDATE conduit.entities
   SET fields = $3, field_meta = $4, schema_version = $5, mapping_version = $6, applied_seq = $7,
       state = $8, version = version + 1, updated_at = now()
 WHERE id = $1 AND version = $2
RETURNING version, updated_at`, e.ID, e.Version, fb, mb, e.SchemaVersion, e.MappingVersion, e.AppliedSeq,
		string(state)).Scan(&version, &updated)
	if errors.Is(err, pgx.ErrNoRows) {
		var exists bool
		if err := t.tx.QueryRow(t.ctx, `SELECT EXISTS (SELECT 1 FROM conduit.entities WHERE id = $1)`, e.ID).Scan(&exists); err != nil {
			return mapErr("save entity", err)
		}
		if !exists {
			return fmt.Errorf("pgstore: save entity %s: %w", e.ID, store.ErrNotFound)
		}
		return fmt.Errorf("pgstore: save entity %s at version %d: %w", e.ID, e.Version, store.ErrStale)
	}
	if err != nil {
		return mapErr("save entity", err)
	}
	e.Version, e.UpdatedAt = version, updated.UTC()
	return nil
}

func (t *entityTx) SaveLink(l *store.Link) error {
	shadow, err := encodeShadow(l.Shadow)
	if err != nil {
		return fmt.Errorf("pgstore: save link: %w", err)
	}
	tag, err := t.tx.Exec(t.ctx, `
UPDATE conduit.entity_links
   SET shadow = $5, shadow_hash = $6, shadow_version = $7, shadow_modified_at = $8, deleted = $9, updated_at = now()
 WHERE connection_id = $1 AND object_type = $2 AND external_id = $3 AND entity_id = $4`,
		l.Key.Connection, l.Key.ObjectType, l.Key.ExternalID, l.Entity, shadow, l.Shadow.Hash(), l.ShadowVersion,
		nullTime(l.ShadowModifiedAt), l.Deleted)
	if err != nil {
		return mapErr("save link", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("pgstore: save link %s of entity %s: %w", l.Key, l.Entity, store.ErrNotFound)
	}
	return nil
}

func (t *entityTx) InsertLink(l *store.Link) (*store.Link, error) { return t.insertLink(l) }

func (t *entityTx) PutMatchKeys(entity store.EntityID, tenant, entityType string, keys []store.MatchKeyValue) error {
	return t.putMatchKeys(entity, tenant, entityType, keys)
}

// intentParams returns the encoded jsonb parameters of an intent.
func intentParams(in *store.Intent) (patch, base, identity, scope json.RawMessage, err error) {
	if patch, err = encodePatch(in.Patch); err != nil {
		return
	}
	if base, err = encodePatch(in.Base); err != nil {
		return
	}
	if identity, err = encodeIdentity(in.Identity); err != nil {
		return
	}
	sc := in.Scope
	if sc == nil {
		sc = map[string]string{}
	}
	scope, err = marshal(sc)
	return
}

func fieldsParam(f []string) []string {
	if f == nil {
		return []string{}
	}
	return f
}

// settledSQL stamps the settlement time of a terminal intent when the caller
// left it zero (retention pruning keys on it). %s are the settled_at and
// state parameters.
const settledSQL = `coalesce(%s::timestamptz, CASE WHEN %s IN ('applied', 'failed', 'superseded') THEN now() END)`

// InsertIntent inserts a new intent. ON CONFLICT DO NOTHING without an
// arbiter covers the primary key, lane order and the partial
// intents_one_create index, so a violation is reported as ErrDuplicate
// without aborting the transaction.
func (t *entityTx) InsertIntent(in *store.Intent) error {
	patch, base, identity, scope, err := intentParams(in)
	if err != nil {
		return fmt.Errorf("pgstore: insert intent: %w", err)
	}
	tag, err := t.tx.Exec(t.ctx, `
INSERT INTO conduit.intents (id, tenant_id, entity_id, connection_id, object_type, external_id, kind, lane_seq, state,
                             patch, base, fields, identity, base_version, delete_action, scope, attempts,
                             next_attempt_at, sent_at, last_error, last_class, fence, result_external_id,
                             result_version, settled_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23,
        $24, `+fmt.Sprintf(settledSQL, "$25", "$9")+`)
ON CONFLICT DO NOTHING`, in.ID, in.Tenant, in.Entity, in.Connection, in.ObjectType, in.ExternalID, string(in.Kind),
		in.LaneSeq, string(in.State), patch, base, fieldsParam(in.Fields), identity, in.BaseVersion, in.DeleteAction,
		scope, in.Attempts, in.NextAttemptAt, nullTime(in.SentAt), in.LastError, in.LastClass, in.Fence,
		in.ResultExternalID, in.ResultVersion, nullTime(in.SettledAt))
	if err != nil {
		return mapErr("insert intent", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("pgstore: insert intent %s (lane %s/%s seq %d, %s): %w", in.ID, in.Connection, in.ObjectType,
			in.LaneSeq, in.Kind, store.ErrDuplicate)
	}
	return nil
}

// TransitionIntent writes the mutable fields with compare-and-set on the
// stored state. Identity columns (entity, lane, kind, lane_seq) never change.
func (t *entityTx) TransitionIntent(in *store.Intent, from store.IntentState) error {
	patch, base, identity, scope, err := intentParams(in)
	if err != nil {
		return fmt.Errorf("pgstore: transition intent: %w", err)
	}
	q := `
UPDATE conduit.intents
   SET external_id = $3, state = $4, patch = $5, base = $6, fields = $7, identity = $8, base_version = $9,
       delete_action = $10, scope = $11, attempts = $12, next_attempt_at = $13, sent_at = $14, last_error = $15,
       last_class = $16, fence = $17, result_external_id = $18, result_version = $19,
       settled_at = ` + fmt.Sprintf(settledSQL, "$20", "$4") + `, updated_at = now()
 WHERE id = $1 AND state = $2`
	args := []any{in.ID, string(from), in.ExternalID, string(in.State), patch, base, fieldsParam(in.Fields), identity,
		in.BaseVersion, in.DeleteAction, scope, in.Attempts, in.NextAttemptAt, nullTime(in.SentAt), in.LastError,
		in.LastClass, in.Fence, in.ResultExternalID, in.ResultVersion, nullTime(in.SettledAt)}
	var rows int64
	run := func(q2 querier) error {
		tag, err := q2.Exec(t.ctx, q, args...)
		rows = tag.RowsAffected()
		return err
	}
	// Only reviving a superseded create can violate intents_one_create; that
	// rare path runs under a savepoint so the violation does not abort the
	// transaction. Every other transition is a plain update.
	if in.Kind == store.IntentCreate && from == store.IntentSuperseded && in.State != store.IntentSuperseded {
		err = t.guarded("transition intent", run)
	} else {
		err = mapErr("transition intent", run(t.tx))
	}
	if err != nil {
		return err
	}
	if rows == 1 {
		return nil
	}
	var cur string
	err = t.tx.QueryRow(t.ctx, `SELECT state FROM conduit.intents WHERE id = $1`, in.ID).Scan(&cur)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("pgstore: transition intent %s: %w", in.ID, store.ErrNotFound)
	}
	if err != nil {
		return mapErr("transition intent", err)
	}
	return fmt.Errorf("pgstore: intent %s is %s, not %s: %w", in.ID, cur, from, store.ErrStale)
}

// SaveConflict inserts or updates a conflict. Opening a second conflict on a
// field runs under a savepoint so ErrDuplicate leaves the transaction usable.
func (t *entityTx) SaveConflict(c *store.Conflict) error {
	cands := c.Candidates
	if cands == nil {
		cands = []store.ConflictCandidate{}
	}
	enc := make([]store.ConflictCandidate, len(cands))
	for i, cd := range cands {
		enc[i] = cd
		enc[i].Value = jsonOrNull(cd.Value)
	}
	cb, err := marshal(enc)
	if err != nil {
		return fmt.Errorf("pgstore: save conflict: %w", err)
	}
	state := c.State
	if state == "" {
		state = store.ConflictOpen
	}
	const q = `
INSERT INTO conduit.conflicts (id, tenant_id, entity_id, field, state, base, candidates, resolution, opened_at,
                               resolved_at, resolved_by)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, coalesce($9, now()), $10, $11)
ON CONFLICT (id) DO UPDATE
   SET state = excluded.state, base = excluded.base, candidates = excluded.candidates,
       resolution = excluded.resolution, resolved_at = excluded.resolved_at, resolved_by = excluded.resolved_by`
	args := []any{c.ID, c.Tenant, c.Entity, c.Field, string(state), jsonParam(c.Base), cb, jsonParam(c.Resolution),
		nullTime(c.OpenedAt), nullTime(c.ResolvedAt), c.ResolvedBy}
	run := func(q2 querier) error {
		_, err := q2.Exec(t.ctx, q, args...)
		return err
	}
	if state == store.ConflictOpen {
		return t.guarded("save conflict", run)
	}
	return mapErr("save conflict", run(t.tx))
}

func (t *entityTx) AppendEvent(ev *store.Event) error {
	if ev.Entity != t.lease.Entity {
		return fmt.Errorf("pgstore: event for entity %s appended under the lease of %s", ev.Entity, t.lease.Entity)
	}
	return t.appendEvent(ev)
}

func (t *entityTx) EnqueueFetch(key store.RecordKey, tenant string, due time.Time, reason string) error {
	return t.enqueueFetch(key, tenant, due, reason, false)
}

func (t *entityTx) DeadLetter(d *store.DeadLetter) error { return t.deadLetter(d) }

func (t *entityTx) LinkByRecord(key store.RecordKey) (*store.Link, error) { return t.linkByRecord(key) }

// ---- IntakeTx ----

// DeadLetter implements store.IntakeTx.
func (t *intakeTx) DeadLetter(d *store.DeadLetter) error { return t.deadLetter(d) }

func (t *intakeTx) InsertInbox(connection, dedupeKey string) (bool, error) {
	tag, err := t.tx.Exec(t.ctx, `
INSERT INTO conduit.inbox (connection_id, dedupe_key) VALUES ($1, $2)
ON CONFLICT (connection_id, dedupe_key) DO NOTHING`, connection, dedupeKey)
	if err != nil {
		return false, mapErr("insert inbox", err)
	}
	return tag.RowsAffected() == 1, nil
}

func (t *intakeTx) EnqueueFetch(key store.RecordKey, tenant string, due time.Time, reason string, hintDeleted bool) error {
	return t.enqueueFetch(key, tenant, due, reason, hintDeleted)
}

func (t *intakeTx) CompleteFetch(f store.FetchTask) error {
	gen, err := t.lockFetch("complete fetch", f)
	if err != nil {
		return err
	}
	if gen != f.Gen {
		return t.rearmFetch("complete fetch", f.Key)
	}
	_, err = t.tx.Exec(t.ctx, `
DELETE FROM conduit.fetch_tasks WHERE connection_id = $1 AND object_type = $2 AND external_id = $3`,
		f.Key.Connection, f.Key.ObjectType, f.Key.ExternalID)
	return mapErr("complete fetch", err)
}

func (t *intakeTx) LinkByRecord(key store.RecordKey) (*store.Link, error) { return t.linkByRecord(key) }

func (t *intakeTx) EntityHeader(id store.EntityID) (*store.EntityHeader, error) {
	var (
		h     store.EntityHeader
		state string
	)
	err := t.tx.QueryRow(t.ctx, `
SELECT id, tenant_id, entity_type, pipeline, state FROM conduit.entities WHERE id = $1`, id).
		Scan(&h.ID, &h.Tenant, &h.Type, &h.Pipeline, &state)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, mapErr("entity header", err)
	}
	h.State = store.EntityState(state)
	return &h, nil
}

// advisoryLockSeed separates Conduit's match-key lock space from other
// users of hashtextextended-based advisory locks in a shared database.
const advisoryLockSeed = 0x636f6e64756974

// LockMatchKeys takes one transaction-scoped advisory lock per distinct key
// value, in sorted order so that two resolvers with overlapping key sets
// cannot deadlock. The locks are queued in one batch, which executes the
// statements in order on one connection.
func (t *intakeTx) LockMatchKeys(tenant, entityType string, keys []store.MatchKeyValue) error {
	if len(keys) == 0 {
		return nil
	}
	names := make([]string, 0, len(keys))
	seen := make(map[string]bool, len(keys))
	for _, k := range keys {
		// A JSON array encodes the four parts unambiguously.
		b, err := json.Marshal([4]string{tenant, entityType, k.Key, k.Value})
		if err != nil {
			return fmt.Errorf("pgstore: lock match keys: %w", err)
		}
		if n := string(b); !seen[n] {
			seen[n] = true
			names = append(names, n)
		}
	}
	sort.Strings(names)
	b := &pgx.Batch{}
	for _, n := range names {
		b.Queue(`SELECT pg_advisory_xact_lock(hashtextextended($1, $2))`, n, int64(advisoryLockSeed))
	}
	return mapErr("lock match keys", t.tx.SendBatch(t.ctx, b).Close())
}

func (t *intakeTx) FindByMatchKey(tenant, entityType string, key store.MatchKeyValue) ([]store.EntityID, error) {
	rows, err := t.tx.Query(t.ctx, `
SELECT entity_id FROM conduit.match_keys
 WHERE tenant_id = $1 AND entity_type = $2 AND key_name = $3 AND key_value = $4
 ORDER BY entity_id`, tenant, entityType, key.Key, key.Value)
	if err != nil {
		return nil, mapErr("find by match key", err)
	}
	out, err := collect(rows, func(r pgx.Row) (store.EntityID, error) {
		var id store.EntityID
		return id, r.Scan(&id)
	})
	return out, mapErr("find by match key", err)
}

func (t *intakeTx) HasLink(entity store.EntityID, connection, objectType string) (bool, error) {
	var ok bool
	err := t.tx.QueryRow(t.ctx, `
SELECT EXISTS (SELECT 1 FROM conduit.entity_links WHERE entity_id = $1 AND connection_id = $2 AND object_type = $3)`,
		entity, connection, objectType).Scan(&ok)
	return ok, mapErr("has link", err)
}

func (t *intakeTx) InflightCreates(connection, objectType string) (int, error) {
	var n int
	err := t.tx.QueryRow(t.ctx, `
SELECT count(*) FROM conduit.intents
 WHERE connection_id = $1 AND object_type = $2 AND kind = 'create' AND state IN ('sending', 'unknown')`,
		connection, objectType).Scan(&n)
	return n, mapErr("inflight creates", err)
}

func (t *intakeTx) CreateEntity(e *store.Entity) error {
	return createEntity(t.txn, e)
}

func createEntity(t *txn, e *store.Entity) error {
	fields := e.Fields
	if fields == nil {
		fields = map[string]json.RawMessage{}
	}
	fb, err := marshal(fields)
	if err != nil {
		return fmt.Errorf("pgstore: create entity: %w", err)
	}
	meta := e.Meta
	if meta == nil {
		meta = map[string]store.FieldMeta{}
	}
	mb, err := marshal(meta)
	if err != nil {
		return fmt.Errorf("pgstore: create entity: %w", err)
	}
	state := e.State
	if state == "" {
		state = store.EntityActive
	}
	tag, err := t.tx.Exec(t.ctx, `
INSERT INTO conduit.entities (id, tenant_id, entity_type, pipeline, fields, field_meta, schema_version, mapping_version,
                              applied_seq, version, state)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
ON CONFLICT (id) DO NOTHING`, e.ID, e.Tenant, e.Type, e.Pipeline, fb, mb, e.SchemaVersion, e.MappingVersion,
		e.AppliedSeq, e.Version, string(state))
	if err != nil {
		return mapErr("create entity", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("pgstore: create entity %s: %w", e.ID, store.ErrDuplicate)
	}
	return nil
}

func (t *intakeTx) InsertLink(l *store.Link) (*store.Link, error) { return t.insertLink(l) }

func (t *intakeTx) PutMatchKeys(entity store.EntityID, tenant, entityType string, keys []store.MatchKeyValue) error {
	return t.putMatchKeys(entity, tenant, entityType, keys)
}

func (t *intakeTx) AppendEvent(ev *store.Event) error { return t.appendEvent(ev) }

func (t *intakeTx) EnqueueEntity(id store.EntityID, _ string, due time.Time) error {
	return t.lockWork("enqueue entity", id, due)
}

// AdvanceCursor stores the position under the cursor lease. The row lock it
// takes is held until commit, so a concurrent takeover (claim or rewind)
// serializes with this transaction and the loser is fenced.
func (t *intakeTx) AdvanceCursor(l store.CursorLease, position json.RawMessage) error {
	tag, err := t.tx.Exec(t.ctx, `
UPDATE conduit.cursors SET position = $5, advanced_at = now(), updated_at = now()
 WHERE connection_id = $1 AND stream = $2 AND fence = $3 AND lease_owner = $4`,
		l.Key.Connection, l.Key.Stream, l.Fence, l.Owner, jsonOrNull(position))
	if err != nil {
		return mapErr("advance cursor", err)
	}
	if tag.RowsAffected() == 0 {
		return cursorFenced("advance cursor", l)
	}
	return nil
}

func (t *intakeTx) LatestEvent(key store.RecordKey) (*store.Event, error) {
	ev, err := scanEvent(t.tx.QueryRow(t.ctx, `
SELECT `+eventCols+` FROM conduit.events
 WHERE connection_id = $1 AND object_type = $2 AND external_id = $3 AND kind IN ('observed', 'deleted')
 ORDER BY seq DESC
 LIMIT 1`, key.Connection, key.ObjectType, key.ExternalID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, mapErr("latest event", err)
	}
	return &ev, nil
}

func (t *intakeTx) RecordUnmatched(u *store.Unmatched) error {
	cands := u.Candidates
	if cands == nil {
		cands = []uuid.UUID{}
	}
	_, err := t.tx.Exec(t.ctx, `
INSERT INTO conduit.unmatched (connection_id, object_type, external_id, tenant_id, pipeline, reason, detail, candidates,
                               source_version, payload, observed_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, now())
ON CONFLICT (connection_id, object_type, external_id) DO UPDATE
   SET tenant_id = excluded.tenant_id, pipeline = excluded.pipeline, reason = excluded.reason,
       detail = excluded.detail, candidates = excluded.candidates, source_version = excluded.source_version,
       payload = excluded.payload, observed_at = excluded.observed_at`,
		u.Key.Connection, u.Key.ObjectType, u.Key.ExternalID, u.Tenant, u.Pipeline, string(u.Reason), u.Detail, cands,
		u.Version, jsonParam(u.Payload))
	return mapErr("record unmatched", err)
}

func (t *intakeTx) ClearUnmatched(key store.RecordKey) error {
	_, err := t.tx.Exec(t.ctx, `
DELETE FROM conduit.unmatched WHERE connection_id = $1 AND object_type = $2 AND external_id = $3`,
		key.Connection, key.ObjectType, key.ExternalID)
	return mapErr("clear unmatched", err)
}
