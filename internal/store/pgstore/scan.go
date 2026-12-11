package pgstore

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/conduitsync/conduit/internal/store"
)

// Column lists and scanners for every row type. Each const lists columns in
// the order its scan function consumes them; keep the pairs together.

const entityCols = `id, tenant_id, entity_type, pipeline, fields, field_meta, schema_version,
	mapping_version, applied_seq, version, state, created_at, updated_at`

func scanEntity(row pgx.Row) (*store.Entity, error) {
	var (
		e              store.Entity
		fields, meta   []byte
		state          string
		created, updat time.Time
	)
	if err := row.Scan(&e.ID, &e.Tenant, &e.Type, &e.Pipeline, &fields, &meta, &e.SchemaVersion,
		&e.MappingVersion, &e.AppliedSeq, &e.Version, &state, &created, &updat); err != nil {
		return nil, err
	}
	e.State = store.EntityState(state)
	e.CreatedAt, e.UpdatedAt = created.UTC(), updat.UTC()
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(fields, &raw); err != nil {
		return nil, fmt.Errorf("decode entity fields: %w", err)
	}
	e.Fields = make(map[string]json.RawMessage, len(raw))
	for k, v := range raw {
		e.Fields[k] = canonical(v)
	}
	if err := json.Unmarshal(meta, &e.Meta); err != nil {
		return nil, fmt.Errorf("decode entity field meta: %w", err)
	}
	for k, m := range e.Meta {
		m.ModifiedAt = m.ModifiedAt.UTC()
		e.Meta[k] = m
	}
	return &e, nil
}

// shadowJSON is the stored form of a ShadowField. Both members are omitted
// when nil so that nil and JSON null stay distinguishable.
type shadowJSON struct {
	V json.RawMessage `json:"v,omitempty"`
	W json.RawMessage `json:"w,omitempty"`
}

func encodeShadow(s store.Shadow) (json.RawMessage, error) {
	m := make(map[string]shadowJSON, len(s))
	for k, f := range s {
		m[k] = shadowJSON{V: f.Value, W: f.Written}
	}
	return marshal(m)
}

func decodeShadow(b []byte) (store.Shadow, error) {
	var m map[string]shadowJSON
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, fmt.Errorf("decode shadow: %w", err)
	}
	s := make(store.Shadow, len(m))
	for k, f := range m {
		s[k] = store.ShadowField{Value: canonical(f.V), Written: canonical(f.W)}
	}
	return s, nil
}

const linkCols = `connection_id, object_type, external_id, entity_id, tenant_id, shadow,
	shadow_version, shadow_modified_at, deleted, origin, created_at, updated_at`

func scanLink(row pgx.Row) (*store.Link, error) {
	var (
		l              store.Link
		shadow         []byte
		modified       *time.Time
		origin         string
		created, updat time.Time
	)
	if err := row.Scan(&l.Key.Connection, &l.Key.ObjectType, &l.Key.ExternalID, &l.Entity, &l.Tenant, &shadow,
		&l.ShadowVersion, &modified, &l.Deleted, &origin, &created, &updat); err != nil {
		return nil, err
	}
	sh, err := decodeShadow(shadow)
	if err != nil {
		return nil, err
	}
	l.Shadow = sh
	l.ShadowModifiedAt = tz(modified)
	l.Origin = store.LinkOrigin(origin)
	l.CreatedAt, l.UpdatedAt = created.UTC(), updat.UTC()
	return &l, nil
}

const intentCols = `id, tenant_id, entity_id, connection_id, object_type, external_id, kind, lane_seq,
	state, patch, base, fields, identity, base_version, delete_action, scope, attempts,
	next_attempt_at, sent_at, last_error, last_class, fence, result_external_id,
	result_version, created_at, updated_at, settled_at`

func decodePatch(b []byte) ([]store.PatchOp, error) {
	var ops []store.PatchOp
	if err := json.Unmarshal(b, &ops); err != nil {
		return nil, err
	}
	if len(ops) == 0 {
		return nil, nil
	}
	for i := range ops {
		ops[i].Value = canonical(ops[i].Value)
	}
	return ops, nil
}

func encodePatch(ops []store.PatchOp) (json.RawMessage, error) {
	if ops == nil {
		return json.RawMessage("[]"), nil
	}
	out := make([]store.PatchOp, len(ops))
	for i, op := range ops {
		out[i] = store.PatchOp{Path: op.Path, Value: jsonOrNull(op.Value)}
	}
	return marshal(out)
}

func encodeIdentity(id store.IdentitySpec) (json.RawMessage, error) {
	c := id
	c.Keys = make([]store.KeyValue, len(id.Keys))
	for i, k := range id.Keys {
		c.Keys[i] = store.KeyValue{Path: k.Path, Value: jsonOrNull(k.Value)}
	}
	return marshal(c)
}

func scanIntent(row pgx.Row) (*store.Intent, error) {
	var (
		in                     store.Intent
		kind, state            string
		patch, base, identity  []byte
		scope                  []byte
		next, created, updated time.Time
		sent, settled          *time.Time
	)
	if err := row.Scan(&in.ID, &in.Tenant, &in.Entity, &in.Connection, &in.ObjectType, &in.ExternalID, &kind,
		&in.LaneSeq, &state, &patch, &base, &in.Fields, &identity, &in.BaseVersion, &in.DeleteAction, &scope,
		&in.Attempts, &next, &sent, &in.LastError, &in.LastClass, &in.Fence, &in.ResultExternalID,
		&in.ResultVersion, &created, &updated, &settled); err != nil {
		return nil, err
	}
	in.Kind, in.State = store.IntentKind(kind), store.IntentState(state)
	var err error
	if in.Patch, err = decodePatch(patch); err != nil {
		return nil, fmt.Errorf("decode intent patch: %w", err)
	}
	if in.Base, err = decodePatch(base); err != nil {
		return nil, fmt.Errorf("decode intent base: %w", err)
	}
	if err := json.Unmarshal(identity, &in.Identity); err != nil {
		return nil, fmt.Errorf("decode intent identity: %w", err)
	}
	if len(in.Identity.Keys) == 0 {
		in.Identity.Keys = nil
	}
	for i := range in.Identity.Keys {
		in.Identity.Keys[i].Value = canonical(in.Identity.Keys[i].Value)
	}
	if err := json.Unmarshal(scope, &in.Scope); err != nil {
		return nil, fmt.Errorf("decode intent scope: %w", err)
	}
	if len(in.Scope) == 0 {
		in.Scope = nil
	}
	if len(in.Fields) == 0 {
		in.Fields = nil
	}
	in.NextAttemptAt = next.UTC()
	in.SentAt, in.SettledAt = tz(sent), tz(settled)
	in.CreatedAt, in.UpdatedAt = created.UTC(), updated.UTC()
	return &in, nil
}

const conflictCols = `id, tenant_id, entity_id, field, state, base, candidates, resolution,
	opened_at, resolved_at, resolved_by`

func scanConflict(row pgx.Row) (*store.Conflict, error) {
	var (
		c                       store.Conflict
		state                   string
		base, cands, resolution []byte
		opened                  time.Time
		resolved                *time.Time
	)
	if err := row.Scan(&c.ID, &c.Tenant, &c.Entity, &c.Field, &state, &base, &cands, &resolution,
		&opened, &resolved, &c.ResolvedBy); err != nil {
		return nil, err
	}
	c.State = store.ConflictState(state)
	c.Base, c.Resolution = canonical(base), canonical(resolution)
	if err := json.Unmarshal(cands, &c.Candidates); err != nil {
		return nil, fmt.Errorf("decode conflict candidates: %w", err)
	}
	for i := range c.Candidates {
		c.Candidates[i].Value = canonical(c.Candidates[i].Value)
		c.Candidates[i].ModifiedAt = c.Candidates[i].ModifiedAt.UTC()
	}
	c.OpenedAt, c.ResolvedAt = opened.UTC(), tz(resolved)
	return &c, nil
}

const eventCols = `seq, tenant_id, entity_id, connection_id, object_type, external_id, kind, origin,
	source_version, source_modified_at, payload_schema, partial, payload, causation, captured_at`

func scanEvent(row pgx.Row) (store.Event, error) {
	var (
		ev           store.Event
		kind, origin string
		modified     *time.Time
		payload      []byte
		captured     time.Time
	)
	if err := row.Scan(&ev.Seq, &ev.Tenant, &ev.Entity, &ev.Key.Connection, &ev.Key.ObjectType, &ev.Key.ExternalID,
		&kind, &origin, &ev.Version, &modified, &ev.PayloadSchema, &ev.Partial, &payload, &ev.Causation,
		&captured); err != nil {
		return ev, err
	}
	ev.Kind, ev.Origin = store.EventKind(kind), store.Origin(origin)
	ev.ModifiedAt = tz(modified)
	ev.Payload = canonical(payload)
	ev.CapturedAt = captured.UTC()
	return ev, nil
}

const deadLetterCols = `id, tenant_id, kind, ref, entity_id, connection_id, error_class, message, detail,
	created_at, requeued_at, requeued_by`

func scanDeadLetter(row pgx.Row) (*store.DeadLetter, error) {
	var (
		d        store.DeadLetter
		kind     string
		entity   *uuid.UUID
		detail   []byte
		created  time.Time
		requeued *time.Time
	)
	if err := row.Scan(&d.ID, &d.Tenant, &kind, &d.Ref, &entity, &d.Connection, &d.Class, &d.Message, &detail,
		&created, &requeued, &d.RequeuedBy); err != nil {
		return nil, err
	}
	d.Kind = store.DeadLetterKind(kind)
	d.Entity = entity
	d.Detail = canonical(detail)
	d.CreatedAt, d.RequeuedAt = created.UTC(), tz(requeued)
	return &d, nil
}

// scanFetch reads the columns ClaimFetches returns: connection_id,
// object_type, external_id, tenant_id, due_at, gen, fence, lease owner,
// attempts, reason, hint_deleted.
func scanFetch(row pgx.Row) (store.FetchTask, error) {
	var (
		f   store.FetchTask
		due time.Time
	)
	if err := row.Scan(&f.Key.Connection, &f.Key.ObjectType, &f.Key.ExternalID, &f.Tenant, &due, &f.Gen, &f.Fence,
		&f.Owner, &f.Attempts, &f.Reason, &f.HintDeleted); err != nil {
		return f, err
	}
	f.DueAt = due.UTC()
	return f, nil
}

const cursorCols = `connection_id, stream, tenant_id, coalesce(lease_owner, ''), fence, position, status,
	status_detail, lease_expires_at, advanced_at`

func scanCursor(row pgx.Row) (store.CursorLease, error) {
	var (
		c                 store.CursorLease
		position          []byte
		status            string
		expires, advanced *time.Time
	)
	if err := row.Scan(&c.Key.Connection, &c.Key.Stream, &c.Tenant, &c.Owner, &c.Fence, &position, &status,
		&c.StatusDetail, &expires, &advanced); err != nil {
		return c, err
	}
	c.Position = canonical(position)
	c.Status = store.CursorStatus(status)
	c.ExpiresAt, c.AdvancedAt = tz(expires), tz(advanced)
	return c, nil
}

const unmatchedCols = `connection_id, object_type, external_id, tenant_id, pipeline, reason, detail,
	candidates, source_version, payload, observed_at`

func scanUnmatched(row pgx.Row) (*store.Unmatched, error) {
	var (
		u        store.Unmatched
		reason   string
		payload  []byte
		observed time.Time
	)
	if err := row.Scan(&u.Key.Connection, &u.Key.ObjectType, &u.Key.ExternalID, &u.Tenant, &u.Pipeline, &reason,
		&u.Detail, &u.Candidates, &u.Version, &payload, &observed); err != nil {
		return nil, err
	}
	u.Reason = store.UnmatchedReason(reason)
	if len(u.Candidates) == 0 {
		u.Candidates = nil
	}
	u.Payload = canonical(payload)
	u.ObservedAt = observed.UTC()
	return &u, nil
}

const runCols = `id, tenant_id, connection_id, object_type, state, started_at, finished_at, scanned, in_sync,
	drifted, missing_in_source, unlinked, repaired, error`

func scanRun(row pgx.Row) (*store.ReconcileRun, error) {
	var (
		r        store.ReconcileRun
		started  time.Time
		finished *time.Time
	)
	if err := row.Scan(&r.ID, &r.Tenant, &r.Connection, &r.ObjectType, &r.State, &started, &finished, &r.Scanned,
		&r.InSync, &r.Drifted, &r.MissingInSource, &r.Unlinked, &r.Repaired, &r.Error); err != nil {
		return nil, err
	}
	r.StartedAt, r.FinishedAt = started.UTC(), tz(finished)
	return &r, nil
}

const operationCols = `id, kind, args, state, requested_by, requested_at, coalesce(lease_owner, ''), fence,
	started_at, finished_at, result, error`

func scanOperation(row pgx.Row) (*store.Operation, error) {
	var (
		op               store.Operation
		kind             string
		args, result     []byte
		requested        time.Time
		started, finshed *time.Time
	)
	if err := row.Scan(&op.ID, &kind, &args, &op.State, &op.RequestedBy, &requested, &op.Owner, &op.Fence,
		&started, &finshed, &result, &op.Error); err != nil {
		return nil, err
	}
	op.Kind = store.OperationKind(kind)
	op.Args, op.Result = canonical(args), canonical(result)
	op.RequestedAt, op.StartedAt, op.FinishedAt = requested.UTC(), tz(started), tz(finshed)
	return &op, nil
}

// collect scans every row with fn.
func collect[T any](rows pgx.Rows, fn func(pgx.Row) (T, error)) ([]T, error) {
	defer rows.Close()
	var out []T
	for rows.Next() {
		v, err := fn(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}
