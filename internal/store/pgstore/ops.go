package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/conduitsync/conduit/internal/store"
)

// Operator surface (store.Ops). Every method that changes state on behalf
// of an operator records an audit_log row in the same transaction as the
// change, so the audit trail cannot claim an action that did not commit or
// miss one that did.

func (t *txn) audit(actor, action, target string, detail any) error {
	var raw json.RawMessage
	if detail != nil {
		b, err := json.Marshal(detail)
		if err != nil {
			return fmt.Errorf("pgstore: audit detail: %w", err)
		}
		raw = b
	}
	_, err := t.tx.Exec(t.ctx, `
INSERT INTO conduit.audit_log (actor, action, target, detail) VALUES ($1, $2, $3, $4)`, actor, action, target,
		jsonParam(raw))
	return mapErr("audit", err)
}

func requireActor(op, by string) error {
	if strings.TrimSpace(by) == "" {
		return fmt.Errorf("%w: %s: actor is required for the audit log", ErrInvalid, op)
	}
	return nil
}

// ---- status ----

// Status implements store.Ops. All figures come from one repeatable-read
// snapshot.
func (s *Store) Status(ctx context.Context) (*store.StatusReport, error) {
	rep := &store.StatusReport{}
	err := s.read(ctx, func(t *txn) error {
		var now time.Time
		if err := t.tx.QueryRow(ctx, `SELECT now()`).Scan(&now); err != nil {
			return mapErr("status", err)
		}
		rep.GeneratedAt = now.UTC()

		byID := map[string]*store.ConnectionStatus{}
		get := func(id string) *store.ConnectionStatus {
			c, ok := byID[id]
			if !ok {
				c = &store.ConnectionStatus{ConnectionInfo: store.ConnectionInfo{ID: id}, Intents: map[store.IntentState]int64{}}
				byID[id] = c
			}
			return c
		}
		rows, err := t.tx.Query(ctx, `SELECT id, tenant_id, kind, state, state_detail FROM conduit.connections`)
		if err != nil {
			return mapErr("status connections", err)
		}
		if _, err := collect(rows, func(r pgx.Row) (struct{}, error) {
			var id, tenant, kind, state, detail string
			if err := r.Scan(&id, &tenant, &kind, &state, &detail); err != nil {
				return struct{}{}, err
			}
			c := get(id)
			c.Tenant, c.Kind, c.State, c.StateDetail = tenant, kind, store.ConnectionState(state), detail
			return struct{}{}, nil
		}); err != nil {
			return mapErr("status connections", err)
		}

		rows, err = t.tx.Query(ctx, `
SELECT connection_id, stream, status, status_detail, position, advanced_at,
       CASE WHEN lease_expires_at > now() THEN coalesce(lease_owner, '') ELSE '' END
  FROM conduit.cursors
 ORDER BY connection_id, stream`)
		if err != nil {
			return mapErr("status cursors", err)
		}
		if _, err := collect(rows, func(r pgx.Row) (struct{}, error) {
			var (
				conn, status string
				ci           store.CursorStatusInfo
				pos          []byte
				adv          *time.Time
			)
			if err := r.Scan(&conn, &ci.Stream, &status, &ci.StatusDetail, &pos, &adv, &ci.LeaseOwner); err != nil {
				return struct{}{}, err
			}
			ci.Status, ci.Position, ci.AdvancedAt = store.CursorStatus(status), canonical(pos), tz(adv)
			c := get(conn)
			c.Cursors = append(c.Cursors, ci)
			return struct{}{}, nil
		}); err != nil {
			return mapErr("status cursors", err)
		}

		rows, err = t.tx.Query(ctx, `
SELECT connection_id, state, count(*),
       min(coalesce(sent_at, updated_at)) FILTER (WHERE state = 'unknown')
  FROM conduit.intents
 GROUP BY connection_id, state`)
		if err != nil {
			return mapErr("status intents", err)
		}
		if _, err := collect(rows, func(r pgx.Row) (struct{}, error) {
			var (
				conn, state string
				n           int64
				oldest      *time.Time
			)
			if err := r.Scan(&conn, &state, &n, &oldest); err != nil {
				return struct{}{}, err
			}
			c := get(conn)
			c.Intents[store.IntentState(state)] = n
			if oldest != nil {
				c.OldestUnknown = oldest.UTC()
			}
			return struct{}{}, nil
		}); err != nil {
			return mapErr("status intents", err)
		}

		countBy := func(op, q string, set func(*store.ConnectionStatus, int64)) error {
			rows, err := t.tx.Query(ctx, q)
			if err != nil {
				return mapErr(op, err)
			}
			_, err = collect(rows, func(r pgx.Row) (struct{}, error) {
				var (
					conn string
					n    int64
				)
				if err := r.Scan(&conn, &n); err != nil {
					return struct{}{}, err
				}
				if conn != "" { // dead letters without a connection (e.g. poison events)
					set(get(conn), n)
				}
				return struct{}{}, nil
			})
			return mapErr(op, err)
		}
		if err := countBy("status dead letters", `
SELECT connection_id, count(*) FROM conduit.dead_letters WHERE requeued_at IS NULL GROUP BY connection_id`,
			func(c *store.ConnectionStatus, n int64) { c.DeadLetters = n }); err != nil {
			return err
		}
		if err := countBy("status unmatched", `
SELECT connection_id, count(*) FROM conduit.unmatched GROUP BY connection_id`,
			func(c *store.ConnectionStatus, n int64) { c.Unmatched = n }); err != nil {
			return err
		}
		ids := make([]string, 0, len(byID))
		for id := range byID {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			rep.Connections = append(rep.Connections, *byID[id])
		}

		// Only entities with a work row can have unapplied events: appending an
		// event always creates or bumps the row, and the row is deleted only by
		// a release that saw no new work.
		var oldestDue, oldestUnapplied *time.Time
		q := &rep.Queues
		if err := t.tx.QueryRow(ctx, `
SELECT (SELECT count(*) FROM conduit.entity_work
         WHERE due_at <= now() AND (lease_owner IS NULL OR lease_expires_at < now())),
       (SELECT count(*) FROM conduit.entity_work WHERE lease_owner IS NOT NULL AND lease_expires_at >= now()),
       (SELECT min(due_at) FROM conduit.entity_work
         WHERE due_at <= now() AND (lease_owner IS NULL OR lease_expires_at < now())),
       (SELECT count(*) FROM conduit.fetch_tasks WHERE due_at <= now()),
       (SELECT min(ev.captured_at)
          FROM conduit.entity_work w
          JOIN conduit.entities en ON en.id = w.entity_id
          CROSS JOIN LATERAL (SELECT e.captured_at FROM conduit.events e
                               WHERE e.entity_id = w.entity_id AND e.seq > en.applied_seq
                               ORDER BY e.seq LIMIT 1) ev),
       (SELECT count(*) FROM conduit.conflicts WHERE state = 'open'),
       (SELECT count(*) FROM conduit.operations WHERE state IN ('pending', 'running'))`).
			Scan(&q.DueEntities, &q.LeasedEntities, &oldestDue, &q.DueFetches, &oldestUnapplied, &q.OpenConflicts,
				&q.PendingOperations); err != nil {
			return mapErr("status queues", err)
		}
		q.OldestDueEntity, q.OldestUnapplied = tz(oldestDue), tz(oldestUnapplied)

		rows, err = t.tx.Query(ctx, `SELECT id, version, hostname, started_at, heartbeat_at FROM conduit.nodes ORDER BY id`)
		if err != nil {
			return mapErr("status nodes", err)
		}
		rep.Nodes, err = collect(rows, scanNode)
		return mapErr("status nodes", err)
	})
	if err != nil {
		return nil, err
	}
	return rep, nil
}

func scanNode(r pgx.Row) (store.NodeInfo, error) {
	var n store.NodeInfo
	err := r.Scan(&n.ID, &n.Version, &n.Hostname, &n.StartedAt, &n.HeartbeatAt)
	n.StartedAt, n.HeartbeatAt = n.StartedAt.UTC(), n.HeartbeatAt.UTC()
	return n, err
}

// ---- entity inspection ----

// Entity implements store.Ops.
func (s *Store) Entity(ctx context.Context, id store.EntityID) (*store.EntitySnapshot, error) {
	var snap *store.EntitySnapshot
	err := s.read(ctx, func(t *txn) error {
		var err error
		snap, err = snapshot(ctx, t.tx, id)
		return err
	})
	return snap, err
}

// EntityByRecord implements store.Ops.
func (s *Store) EntityByRecord(ctx context.Context, key store.RecordKey) (*store.EntitySnapshot, error) {
	var snap *store.EntitySnapshot
	err := s.read(ctx, func(t *txn) error {
		l, err := t.linkByRecord(key)
		if err != nil {
			return err
		}
		if l == nil {
			return fmt.Errorf("pgstore: record %s is not linked: %w", key, store.ErrNotFound)
		}
		snap, err = snapshot(ctx, t.tx, l.Entity)
		return err
	})
	return snap, err
}

// Events implements store.Ops.
func (s *Store) Events(ctx context.Context, id store.EntityID, afterSeq int64, limit int) ([]store.Event, error) {
	return events(ctx, s.pool, id, afterSeq, limit)
}

// ---- dead letters ----

// DeadLetters implements store.Ops. Oldest first; Limit <= 0 is unlimited.
func (s *Store) DeadLetters(ctx context.Context, f store.DeadLetterFilter) ([]*store.DeadLetter, error) {
	rows, err := s.pool.Query(ctx, `
SELECT `+deadLetterCols+` FROM conduit.dead_letters
 WHERE ($1 = '' OR tenant_id = $1) AND ($2 = '' OR connection_id = $2) AND ($3 = '' OR kind = $3)
   AND ($4 OR requeued_at IS NULL)
 ORDER BY created_at, id
 LIMIT $5`, f.Tenant, f.Connection, string(f.Kind), f.IncludeRequeued, nullLimit(f.Limit))
	if err != nil {
		return nil, mapErr("dead letters", err)
	}
	out, err := collect(rows, scanDeadLetter)
	return out, mapErr("dead letters", err)
}

// Requeue implements store.Ops.
//
//   - intent: FAILED -> PLANNED with attempts reset and next_attempt_at now;
//     the entity's work row is locked first (and made due), so the change
//     serializes with any fold in progress.
//   - fetch: the record's fetch task is re-enqueued, due now.
//   - event: the poison event is appended again (same kind, origin and
//     payload) so the entity re-attempts it, for example after an upcaster
//     fix; the original was skipped when it was dead-lettered.
//   - cursor: the cursor status returns to active.
//   - identity: the entity is made due so the engine re-evaluates the lane
//     after the operator has fixed the links.
//
// The dead letter is stamped requeued_at/by. Requeueing an already requeued
// dead letter fails with store.ErrStale.
func (s *Store) Requeue(ctx context.Context, id uuid.UUID, by string) error {
	if err := requireActor("requeue", by); err != nil {
		return err
	}
	return s.write(ctx, func(t *txn) error {
		d, err := scanDeadLetter(t.tx.QueryRow(ctx, `
SELECT `+deadLetterCols+` FROM conduit.dead_letters WHERE id = $1 FOR UPDATE`, id))
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("pgstore: requeue: dead letter %s: %w", id, store.ErrNotFound)
		}
		if err != nil {
			return mapErr("requeue", err)
		}
		if !d.RequeuedAt.IsZero() {
			return fmt.Errorf("pgstore: requeue: dead letter %s was requeued at %s by %s: %w", id,
				d.RequeuedAt.Format(time.RFC3339), d.RequeuedBy, store.ErrStale)
		}
		detail := map[string]any{"kind": d.Kind, "ref": d.Ref}
		switch d.Kind {
		case store.DeadIntent:
			if err := t.requeueIntent(d); err != nil {
				return err
			}
		case store.DeadFetch:
			key, err := parseRecordKey(d.Ref)
			if err != nil {
				return err
			}
			if err := t.enqueueFetch(key, d.Tenant, time.Time{}, "requeue", false); err != nil {
				return err
			}
		case store.DeadEvent:
			seq, err := t.requeueEvent(d)
			if err != nil {
				return err
			}
			detail["new_seq"] = seq
		case store.DeadCursor:
			conn, stream, ok := strings.Cut(d.Ref, "/")
			if !ok {
				return fmt.Errorf("%w: requeue: cursor reference %q is not connection/stream", ErrInvalid, d.Ref)
			}
			tag, err := t.tx.Exec(ctx, `
UPDATE conduit.cursors SET status = 'active', status_detail = '', updated_at = now()
 WHERE connection_id = $1 AND stream = $2`, conn, stream)
			if err != nil {
				return mapErr("requeue cursor", err)
			}
			if tag.RowsAffected() == 0 {
				return fmt.Errorf("pgstore: requeue: cursor %s: %w", d.Ref, store.ErrNotFound)
			}
		case store.DeadIdentity:
			if d.Entity != nil {
				if err := t.lockWork("requeue identity", *d.Entity, time.Time{}); err != nil {
					return err
				}
			}
		default:
			return fmt.Errorf("%w: requeue: unknown dead-letter kind %q", ErrInvalid, d.Kind)
		}
		if _, err := t.tx.Exec(ctx, `
UPDATE conduit.dead_letters SET requeued_at = now(), requeued_by = $2 WHERE id = $1`, id, by); err != nil {
			return mapErr("requeue", err)
		}
		return t.audit(by, "deadletter.requeue", id.String(), detail)
	})
}

func parseRecordKey(ref string) (store.RecordKey, error) {
	// External ids may contain "/", connection ids and object types do not.
	parts := strings.SplitN(ref, "/", 3)
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return store.RecordKey{}, fmt.Errorf("%w: record reference %q is not connection/object/id", ErrInvalid, ref)
	}
	return store.RecordKey{Connection: parts[0], ObjectType: parts[1], ExternalID: parts[2]}, nil
}

func (t *txn) requeueIntent(d *store.DeadLetter) error {
	iid, err := uuid.Parse(d.Ref)
	if err != nil {
		return fmt.Errorf("%w: requeue: intent reference %q: %v", ErrInvalid, d.Ref, err)
	}
	var entity store.EntityID
	err = t.tx.QueryRow(t.ctx, `SELECT entity_id FROM conduit.intents WHERE id = $1`, iid).Scan(&entity)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("pgstore: requeue: intent %s: %w", iid, store.ErrNotFound)
	}
	if err != nil {
		return mapErr("requeue intent", err)
	}
	if err := t.lockWork("requeue intent", entity, time.Time{}); err != nil {
		return err
	}
	tag, err := t.tx.Exec(t.ctx, `
UPDATE conduit.intents
   SET state = 'planned', attempts = 0, next_attempt_at = now(), last_class = '', settled_at = NULL,
       updated_at = now()
 WHERE id = $1 AND state = 'failed'`, iid)
	if err != nil {
		return mapErr("requeue intent", err)
	}
	if tag.RowsAffected() == 0 {
		var state string
		if err := t.tx.QueryRow(t.ctx, `SELECT state FROM conduit.intents WHERE id = $1`, iid).Scan(&state); err != nil {
			return mapErr("requeue intent", err)
		}
		return fmt.Errorf("pgstore: requeue: intent %s is %s, not failed: %w", iid, state, store.ErrStale)
	}
	return nil
}

func (t *txn) requeueEvent(d *store.DeadLetter) (int64, error) {
	seq, err := strconv.ParseInt(d.Ref, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: requeue: event reference %q: %v", ErrInvalid, d.Ref, err)
	}
	ev, err := scanEvent(t.tx.QueryRow(t.ctx, `SELECT `+eventCols+` FROM conduit.events WHERE seq = $1`, seq))
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("pgstore: requeue: event %d (pruned?): %w", seq, store.ErrNotFound)
	}
	if err != nil {
		return 0, mapErr("requeue event", err)
	}
	cp := ev
	cp.Seq = 0
	cp.Causation = "requeue:" + d.ID.String()
	if err := t.appendEvent(&cp); err != nil {
		return 0, err
	}
	return cp.Seq, nil
}

// ---- conflicts ----

// Conflicts implements store.Ops. Oldest first; Limit <= 0 is unlimited.
func (s *Store) Conflicts(ctx context.Context, f store.ConflictFilter) ([]*store.Conflict, error) {
	rows, err := s.pool.Query(ctx, `
SELECT c.id, c.tenant_id, c.entity_id, c.field, c.state, c.base, c.candidates, c.resolution, c.opened_at,
       c.resolved_at, c.resolved_by
  FROM conduit.conflicts c
  JOIN conduit.entities e ON e.id = c.entity_id
 WHERE ($1 = '' OR c.tenant_id = $1) AND ($2 = '' OR e.pipeline = $2) AND ($3::uuid IS NULL OR c.entity_id = $3)
   AND ($4 = '' OR c.state = $4)
 ORDER BY c.opened_at, c.id
 LIMIT $5`, f.Tenant, f.Pipeline, f.Entity, string(f.State), nullLimit(f.Limit))
	if err != nil {
		return nil, mapErr("conflicts", err)
	}
	out, err := collect(rows, scanConflict)
	return out, mapErr("conflicts", err)
}

// ResolveConflict implements store.Ops. It validates the resolution against
// the open conflict and appends a resolution event under the entity's work
// row lock; the conflict itself is closed by the engine when it folds the
// event, in log order with every other change to the entity.
func (s *Store) ResolveConflict(ctx context.Context, r store.Resolution) error {
	if err := requireActor("resolve conflict", r.By); err != nil {
		return err
	}
	if r.ConflictID == uuid.Nil {
		return fmt.Errorf("%w: resolve conflict: conflict id is required", ErrInvalid)
	}
	if (r.TakeFrom == "") == (len(r.Value) == 0) {
		return fmt.Errorf("%w: resolve conflict: exactly one of take-from and value is required", ErrInvalid)
	}
	if len(r.Value) > 0 && !json.Valid(r.Value) {
		return fmt.Errorf("%w: resolve conflict: value is not valid JSON", ErrInvalid)
	}
	return s.write(ctx, func(t *txn) error {
		load := func() (*store.Conflict, error) {
			c, err := scanConflict(t.tx.QueryRow(ctx, `SELECT `+conflictCols+` FROM conduit.conflicts WHERE id = $1`,
				r.ConflictID))
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, fmt.Errorf("pgstore: resolve conflict %s: %w", r.ConflictID, store.ErrNotFound)
			}
			return c, mapErr("resolve conflict", err)
		}
		c, err := load()
		if err != nil {
			return err
		}
		if err := t.lockWork("resolve conflict", c.Entity, time.Time{}); err != nil {
			return err
		}
		// Re-read under the entity lock: a fold may have resolved it meanwhile.
		if c, err = load(); err != nil {
			return err
		}
		if c.State != store.ConflictOpen {
			return fmt.Errorf("pgstore: resolve conflict %s: already %s: %w", c.ID, c.State, store.ErrStale)
		}
		if r.Field != "" && r.Field != c.Field {
			return fmt.Errorf("%w: resolve conflict %s: field %q, conflict is on %q", ErrInvalid, c.ID, r.Field, c.Field)
		}
		r.Field = c.Field
		if r.TakeFrom != "" {
			found := false
			for _, cd := range c.Candidates {
				found = found || cd.Source == r.TakeFrom
			}
			if !found {
				return fmt.Errorf("%w: resolve conflict %s: %q is not a candidate source", ErrInvalid, c.ID, r.TakeFrom)
			}
		}
		payload, err := marshal(r)
		if err != nil {
			return fmt.Errorf("pgstore: resolve conflict: %w", err)
		}
		ev := &store.Event{Tenant: c.Tenant, Entity: c.Entity, Kind: store.EventResolution, Origin: store.OriginOperator,
			Payload: payload, Causation: "conflict:" + c.ID.String()}
		if err := t.appendEvent(ev); err != nil {
			return err
		}
		return t.audit(r.By, "conflict.resolve", c.ID.String(),
			map[string]any{"entity": c.Entity, "field": c.Field, "take_from": r.TakeFrom, "value": r.Value, "seq": ev.Seq})
	})
}

// ---- unmatched ----

// Unmatched implements store.Ops. Ordered by record key; Limit <= 0 is
// unlimited.
func (s *Store) Unmatched(ctx context.Context, f store.UnmatchedFilter) ([]*store.Unmatched, error) {
	rows, err := s.pool.Query(ctx, `
SELECT `+unmatchedCols+` FROM conduit.unmatched
 WHERE ($1 = '' OR tenant_id = $1) AND ($2 = '' OR connection_id = $2) AND ($3 = '' OR reason = $3)
 ORDER BY connection_id, object_type, external_id
 LIMIT $4`, f.Tenant, f.Connection, string(f.Reason), nullLimit(f.Limit))
	if err != nil {
		return nil, mapErr("unmatched", err)
	}
	out, err := collect(rows, scanUnmatched)
	return out, mapErr("unmatched", err)
}

// LinkUnmatched implements store.Ops.
//
// With entity nil a new entity is created. Its entity type, schema version
// and mapping version are taken from the most recently updated entity of the
// same tenant and pipeline (the store does not parse pipeline documents);
// when the pipeline has no entity yet the call fails with ErrInvalid and the
// operator links to an existing entity instead.
func (s *Store) LinkUnmatched(ctx context.Context, key store.RecordKey, entity *store.EntityID, by string) (store.EntityID, error) {
	if err := requireActor("link unmatched", by); err != nil {
		return uuid.Nil, err
	}
	var out store.EntityID
	err := s.write(ctx, func(t *txn) error {
		u, err := scanUnmatched(t.tx.QueryRow(ctx, `
SELECT `+unmatchedCols+` FROM conduit.unmatched
 WHERE connection_id = $1 AND object_type = $2 AND external_id = $3
   FOR UPDATE`, key.Connection, key.ObjectType, key.ExternalID))
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("pgstore: link unmatched: %s is not unmatched: %w", key, store.ErrNotFound)
		}
		if err != nil {
			return mapErr("link unmatched", err)
		}
		var id store.EntityID
		created := false
		if entity != nil {
			var tenant, pipeline string
			err := t.tx.QueryRow(ctx, `SELECT tenant_id, pipeline FROM conduit.entities WHERE id = $1`, *entity).
				Scan(&tenant, &pipeline)
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("pgstore: link unmatched: entity %s: %w", *entity, store.ErrNotFound)
			}
			if err != nil {
				return mapErr("link unmatched", err)
			}
			if tenant != u.Tenant || pipeline != u.Pipeline {
				return fmt.Errorf("%w: link unmatched: entity %s belongs to %s/%s, record to %s/%s", ErrInvalid,
					*entity, tenant, pipeline, u.Tenant, u.Pipeline)
			}
			id = *entity
		} else {
			var tmpl store.Entity
			err := t.tx.QueryRow(ctx, `
SELECT entity_type, schema_version, mapping_version FROM conduit.entities
 WHERE tenant_id = $1 AND pipeline = $2
 ORDER BY updated_at DESC
 LIMIT 1`, u.Tenant, u.Pipeline).Scan(&tmpl.Type, &tmpl.SchemaVersion, &tmpl.MappingVersion)
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("%w: link unmatched: pipeline %s/%s has no entity to derive the entity type from; "+
					"link the record to an existing entity", ErrInvalid, u.Tenant, u.Pipeline)
			}
			if err != nil {
				return mapErr("link unmatched", err)
			}
			id = t.s.ids.New()
			e := &store.Entity{ID: id, Tenant: u.Tenant, Type: tmpl.Type, Pipeline: u.Pipeline,
				SchemaVersion: tmpl.SchemaVersion, MappingVersion: tmpl.MappingVersion, State: store.EntityActive}
			if err := createEntity(t, e); err != nil {
				return err
			}
			created = true
		}
		// Lock the work row before linking so a fold in progress cannot plan
		// a create for this member while the link appears.
		if err := t.lockWork("link unmatched", id, time.Time{}); err != nil {
			return err
		}
		if _, err := t.insertLink(&store.Link{Key: key, Entity: id, Tenant: u.Tenant, Shadow: store.Shadow{},
			Origin: store.LinkOperator}); err != nil {
			return err
		}
		ev := &store.Event{Tenant: u.Tenant, Entity: id, Key: key, Kind: store.EventObserved, Origin: store.OriginOperator,
			Version: u.Version, Payload: u.Payload, Causation: "unmatched.link:" + by}
		if len(u.Payload) == 0 || string(u.Payload) == "null" {
			ev.Kind, ev.Payload = store.EventDeleted, nil
		}
		if err := t.appendEvent(ev); err != nil {
			return err
		}
		if _, err := t.tx.Exec(ctx, `
DELETE FROM conduit.unmatched WHERE connection_id = $1 AND object_type = $2 AND external_id = $3`,
			key.Connection, key.ObjectType, key.ExternalID); err != nil {
			return mapErr("link unmatched", err)
		}
		out = id
		return t.audit(by, "unmatched.link", key.String(),
			map[string]any{"entity": id, "created_entity": created, "reason": u.Reason, "seq": ev.Seq})
	})
	return out, err
}

// ---- replay ----

const replayPage = 200

// replayFrom selects, for every live link of entity $1, the record's latest
// observed-or-deleted event, keeping it only when it is an observation: a
// replayed snapshot of a deleted record would resurrect the tombstoned link.
const replayFrom = `
  FROM conduit.entity_links l
  CROSS JOIN LATERAL (
        SELECT e.* FROM conduit.events e
         WHERE e.connection_id = l.connection_id AND e.object_type = l.object_type
           AND e.external_id = l.external_id AND e.kind IN ('observed', 'deleted')
         ORDER BY e.seq DESC
         LIMIT 1) ev
 WHERE l.entity_id = $1 AND NOT l.deleted AND ev.kind = 'observed'`

// ReplayLog implements store.Ops (ARCHITECTURE 17). Entities are processed
// one transaction each, so a large replay never holds more than one entity
// lock and cannot deadlock with intake; a failure part-way leaves the
// entities already replayed replayed (replay is idempotent in effect: a
// second replay event re-derives the same fields). The audit entry records
// the scope and the number of events appended.
func (s *Store) ReplayLog(ctx context.Context, scope store.ReplayScope, by string) (int64, error) {
	if err := requireActor("replay", by); err != nil {
		return 0, err
	}
	if scope.Tenant == "" || scope.Pipeline == "" {
		return 0, fmt.Errorf("%w: replay: tenant and pipeline are required", ErrInvalid)
	}
	var (
		total int64
		after uuid.UUID
	)
	for {
		rows, err := s.pool.Query(ctx, `
SELECT id FROM conduit.entities
 WHERE tenant_id = $1 AND pipeline = $2 AND ($3::uuid IS NULL OR id = $3)
   AND ($4 = 0 OR mapping_version < $4) AND id > $5
 ORDER BY id
 LIMIT $6`, scope.Tenant, scope.Pipeline, scope.Entity, scope.BelowMappingVersion, after, replayPage)
		if err != nil {
			return total, mapErr("replay", err)
		}
		page, err := collect(rows, func(r pgx.Row) (uuid.UUID, error) {
			var id uuid.UUID
			return id, r.Scan(&id)
		})
		if err != nil {
			return total, mapErr("replay", err)
		}
		for _, id := range page {
			n, err := s.replayEntity(ctx, id, by)
			if err != nil {
				return total, err
			}
			total += n
		}
		if len(page) < replayPage {
			break
		}
		after = page[len(page)-1]
	}
	err := s.write(ctx, func(t *txn) error {
		return t.audit(by, "replay", scope.Tenant+"/"+scope.Pipeline, map[string]any{
			"entity": scope.Entity, "below_mapping_version": scope.BelowMappingVersion, "events": total})
	})
	return total, err
}

func (s *Store) replayEntity(ctx context.Context, id store.EntityID, by string) (int64, error) {
	var n int64
	err := s.write(ctx, func(t *txn) error {
		var eligible bool
		if err := t.tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 `+replayFrom+`)`, id).Scan(&eligible); err != nil {
			return mapErr("replay entity", err)
		}
		if !eligible {
			return nil
		}
		if err := t.lockWork("replay entity", id, time.Time{}); err != nil {
			return err
		}
		tag, err := t.tx.Exec(ctx, `
INSERT INTO conduit.events (tenant_id, entity_id, connection_id, object_type, external_id, kind, origin,
                            source_version, source_modified_at, payload_schema, partial, payload, causation)
SELECT l.tenant_id, l.entity_id, ev.connection_id, ev.object_type, ev.external_id, 'observed', 'replay',
       ev.source_version, ev.source_modified_at, ev.payload_schema, ev.partial, ev.payload, $2
`+replayFrom+`
 ORDER BY l.connection_id, l.object_type, l.external_id`, id, "replay:"+by)
		if err != nil {
			return mapErr("replay entity", err)
		}
		n = tag.RowsAffected()
		return nil
	})
	return n, err
}

// ---- cursors ----

// RewindCursor implements store.Ops. In one transaction it takes the
// cursor (fails with ErrLeaseHeld while a live lease exists), draws a new
// fence so a holder whose lease expired can no longer advance it, stores the
// position, sets status active and leaves the cursor unleased for the next
// poller.
func (s *Store) RewindCursor(ctx context.Context, key store.CursorKey, position json.RawMessage, by string) error {
	if err := requireActor("rewind cursor", by); err != nil {
		return err
	}
	if len(position) == 0 || !json.Valid(position) {
		return fmt.Errorf("%w: rewind cursor: position must be valid JSON", ErrInvalid)
	}
	return s.write(ctx, func(t *txn) error {
		var (
			owner string
			held  bool
			prev  []byte
		)
		err := t.tx.QueryRow(ctx, `
SELECT coalesce(lease_owner, ''), lease_owner IS NOT NULL AND lease_expires_at >= now(), position
  FROM conduit.cursors WHERE connection_id = $1 AND stream = $2
   FOR UPDATE`, key.Connection, key.Stream).Scan(&owner, &held, &prev)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("pgstore: rewind cursor %s/%s: %w", key.Connection, key.Stream, store.ErrNotFound)
		}
		if err != nil {
			return mapErr("rewind cursor", err)
		}
		if held {
			return fmt.Errorf("pgstore: rewind cursor %s/%s: held by %s: %w", key.Connection, key.Stream, owner,
				store.ErrLeaseHeld)
		}
		if _, err := t.tx.Exec(ctx, `
UPDATE conduit.cursors
   SET position = $3, status = 'active', status_detail = '', fence = nextval('conduit.fence_seq'),
       lease_owner = NULL, lease_expires_at = NULL, advanced_at = now(), updated_at = now()
 WHERE connection_id = $1 AND stream = $2`, key.Connection, key.Stream, position); err != nil {
			return mapErr("rewind cursor", err)
		}
		return t.audit(by, "cursor.rewind", key.Connection+"/"+key.Stream,
			map[string]any{"from": json.RawMessage(prev), "to": position})
	})
}

// ---- operations ----

// RequestOperation implements store.Ops.
func (s *Store) RequestOperation(ctx context.Context, op *store.Operation) error {
	if err := requireActor("request operation", op.RequestedBy); err != nil {
		return err
	}
	switch op.Kind {
	case store.OpReconcile, store.OpReplay:
	default:
		return fmt.Errorf("%w: request operation: unknown kind %q", ErrInvalid, op.Kind)
	}
	if op.ID == uuid.Nil {
		op.ID = s.ids.New()
	}
	args := op.Args
	if len(args) == 0 {
		args = json.RawMessage("{}")
	}
	return s.write(ctx, func(t *txn) error {
		var at time.Time
		err := t.tx.QueryRow(ctx, `
INSERT INTO conduit.operations (id, kind, args, state, requested_by) VALUES ($1, $2, $3, 'pending', $4)
RETURNING requested_at`, op.ID, string(op.Kind), args, op.RequestedBy).Scan(&at)
		if err != nil {
			return mapErr("request operation", err)
		}
		op.State, op.RequestedAt, op.Args = "pending", at.UTC(), args
		return t.audit(op.RequestedBy, "operation.request", op.ID.String(),
			map[string]any{"kind": op.Kind, "args": args})
	})
}

// ClaimOperation implements store.Ops. It returns (nil, nil) when nothing is
// pending. A running operation whose lease expired is claimed again with a
// new fence; operations are therefore executed at least once and must be
// idempotent (reconcile and replay are). The holder keeps the claim with
// RenewOperation.
func (s *Store) ClaimOperation(ctx context.Context, owner string, ttl time.Duration) (*store.Operation, error) {
	if owner == "" {
		return nil, errors.New("pgstore: claim operation: empty owner")
	}
	op, err := scanOperation(s.pool.QueryRow(ctx, `
WITH c AS (
  SELECT id FROM conduit.operations
   WHERE state = 'pending' OR (state = 'running' AND lease_expires_at < now())
   ORDER BY requested_at, id
   LIMIT 1
   FOR UPDATE SKIP LOCKED)
UPDATE conduit.operations o
   SET state = 'running', lease_owner = $1, lease_expires_at = now() + $2::bigint * interval '1 microsecond',
       fence = nextval('conduit.fence_seq'), started_at = coalesce(o.started_at, now())
  FROM c
 WHERE o.id = c.id
RETURNING o.id, o.kind, o.args, o.state, o.requested_by, o.requested_at, coalesce(o.lease_owner, ''), o.fence,
          o.started_at, o.finished_at, o.result, o.error`, owner, micros(ttl)))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, mapErr("claim operation", err)
	}
	return op, nil
}

// RenewOperation implements store.Ops. The lease is extended from database
// time, fenced on op.Fence and op.Owner.
func (s *Store) RenewOperation(ctx context.Context, op *store.Operation, ttl time.Duration) error {
	tag, err := s.pool.Exec(ctx, `
UPDATE conduit.operations
   SET lease_expires_at = now() + $4::bigint * interval '1 microsecond'
 WHERE id = $1 AND fence = $2 AND lease_owner = $3 AND state = 'running'`, op.ID, op.Fence, op.Owner, micros(ttl))
	if err != nil {
		return mapErr("renew operation", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("pgstore: renew operation %s (fence %d, owner %s): %w", op.ID, op.Fence, op.Owner, store.ErrFenced)
	}
	return nil
}

// CompleteOperation implements store.Ops. op.State must be "done",
// "failed" or "skipped" (not run; op.Error says why); the write is fenced
// on op.Fence and op.Owner.
func (s *Store) CompleteOperation(ctx context.Context, op *store.Operation) error {
	if op.State != "done" && op.State != "failed" && op.State != "skipped" {
		return fmt.Errorf("%w: complete operation: state %q, want done, failed or skipped", ErrInvalid, op.State)
	}
	var finished time.Time
	err := s.pool.QueryRow(ctx, `
UPDATE conduit.operations
   SET state = $4, result = $5, error = $6, finished_at = now(), lease_owner = NULL, lease_expires_at = NULL
 WHERE id = $1 AND fence = $2 AND lease_owner = $3 AND state = 'running'
RETURNING finished_at`, op.ID, op.Fence, op.Owner, op.State, jsonParam(op.Result), op.Error).Scan(&finished)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("pgstore: complete operation %s (fence %d, owner %s): %w", op.ID, op.Fence, op.Owner,
			store.ErrFenced)
	}
	if err != nil {
		return mapErr("complete operation", err)
	}
	op.FinishedAt = finished.UTC()
	return nil
}

// Operation implements store.Ops.
func (s *Store) Operation(ctx context.Context, id uuid.UUID) (*store.Operation, error) {
	op, err := scanOperation(s.pool.QueryRow(ctx, `SELECT `+operationCols+` FROM conduit.operations WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("pgstore: operation %s: %w", id, store.ErrNotFound)
	}
	if err != nil {
		return nil, mapErr("operation", err)
	}
	return op, nil
}

// ---- reconciliation ----

// ReconcileRuns implements store.Ops. Newest first; Limit <= 0 is unlimited.
func (s *Store) ReconcileRuns(ctx context.Context, f store.ReconcileFilter) ([]*store.ReconcileRun, error) {
	rows, err := s.pool.Query(ctx, `
SELECT `+runCols+` FROM conduit.reconcile_runs
 WHERE ($1 = '' OR tenant_id = $1) AND ($2 = '' OR connection_id = $2)
 ORDER BY started_at DESC, id
 LIMIT $3`, f.Tenant, f.Connection, nullLimit(f.Limit))
	if err != nil {
		return nil, mapErr("reconcile runs", err)
	}
	out, err := collect(rows, scanRun)
	return out, mapErr("reconcile runs", err)
}

// DriftItems implements store.Ops. Ordered by record key; limit <= 0 is
// unlimited.
func (s *Store) DriftItems(ctx context.Context, runID uuid.UUID, limit int) ([]store.DriftItem, error) {
	rows, err := s.pool.Query(ctx, `
SELECT run_id, connection_id, object_type, external_id, entity_id, kind, paths, repaired
  FROM conduit.drift_items
 WHERE run_id = $1
 ORDER BY connection_id, object_type, external_id
 LIMIT $2`, runID, nullLimit(limit))
	if err != nil {
		return nil, mapErr("drift items", err)
	}
	out, err := collect(rows, func(r pgx.Row) (store.DriftItem, error) {
		var (
			it   store.DriftItem
			kind string
		)
		err := r.Scan(&it.RunID, &it.Key.Connection, &it.Key.ObjectType, &it.Key.ExternalID, &it.Entity, &kind,
			&it.Paths, &it.Repaired)
		it.Kind = store.DriftKind(kind)
		if len(it.Paths) == 0 {
			it.Paths = nil
		}
		return it, err
	})
	return out, mapErr("drift items", err)
}

// ---- mappings ----

// RecordMapping implements store.Ops. Recording the same version with the
// same digest again is a no-op (every replica records its pipelines at
// start); the same version with another digest fails with
// store.ErrDuplicate, because a version must identify one document.
func (s *Store) RecordMapping(ctx context.Context, m store.MappingVersion) error {
	if m.Tenant == "" || m.Pipeline == "" || m.Version <= 0 || m.Digest == "" {
		return fmt.Errorf("%w: record mapping: tenant, pipeline, positive version and digest are required", ErrInvalid)
	}
	return s.write(ctx, func(t *txn) error {
		tag, err := t.tx.Exec(ctx, `
INSERT INTO conduit.mapping_versions (tenant_id, pipeline, version, digest, document, activated_at)
VALUES ($1, $2, $3, $4, $5, coalesce($6, now()))
ON CONFLICT (tenant_id, pipeline, version) DO NOTHING`, m.Tenant, m.Pipeline, m.Version, m.Digest, string(m.Document),
			nullTime(m.ActivatedAt))
		if err != nil {
			return mapErr("record mapping", err)
		}
		if tag.RowsAffected() == 1 {
			return nil
		}
		var digest string
		if err := t.tx.QueryRow(ctx, `
SELECT digest FROM conduit.mapping_versions WHERE tenant_id = $1 AND pipeline = $2 AND version = $3`,
			m.Tenant, m.Pipeline, m.Version).Scan(&digest); err != nil {
			return mapErr("record mapping", err)
		}
		if digest != m.Digest {
			return fmt.Errorf("pgstore: pipeline %s/%s version %d is recorded with digest %s, not %s "+
				"(increase the pipeline version when its document changes): %w", m.Tenant, m.Pipeline, m.Version,
				digest, m.Digest, store.ErrDuplicate)
		}
		return nil
	})
}

// Mappings implements store.Ops. Ordered by version.
func (s *Store) Mappings(ctx context.Context, tenant, pipeline string) ([]store.MappingVersion, error) {
	rows, err := s.pool.Query(ctx, `
SELECT tenant_id, pipeline, version, digest, document, activated_at FROM conduit.mapping_versions
 WHERE tenant_id = $1 AND pipeline = $2
 ORDER BY version`, tenant, pipeline)
	if err != nil {
		return nil, mapErr("mappings", err)
	}
	out, err := collect(rows, func(r pgx.Row) (store.MappingVersion, error) {
		var (
			m   store.MappingVersion
			doc string
		)
		err := r.Scan(&m.Tenant, &m.Pipeline, &m.Version, &m.Digest, &doc, &m.ActivatedAt)
		m.Document, m.ActivatedAt = []byte(doc), m.ActivatedAt.UTC()
		return m, err
	})
	return out, mapErr("mappings", err)
}

// ---- audit, nodes, retention, connections ----

// Audit implements store.Ops, for operator actions recorded by the caller
// (for example conduitctl prune).
func (s *Store) Audit(ctx context.Context, a store.AuditEntry) error {
	if err := requireActor("audit", a.Actor); err != nil {
		return err
	}
	if a.Action == "" {
		return fmt.Errorf("%w: audit: action is required", ErrInvalid)
	}
	_, err := s.pool.Exec(ctx, `
INSERT INTO conduit.audit_log (at, actor, action, target, detail) VALUES (coalesce($1, now()), $2, $3, $4, $5)`,
		nullTime(a.At), a.Actor, a.Action, a.Target, jsonParam(a.Detail))
	return mapErr("audit", err)
}

// Heartbeat implements store.Ops. heartbeat_at is database time.
func (s *Store) Heartbeat(ctx context.Context, n store.NodeInfo) error {
	if n.ID == "" {
		return fmt.Errorf("%w: heartbeat: node id is required", ErrInvalid)
	}
	_, err := s.pool.Exec(ctx, `
INSERT INTO conduit.nodes (id, version, hostname, started_at, heartbeat_at)
VALUES ($1, $2, $3, coalesce($4, now()), now())
ON CONFLICT (id) DO UPDATE
   SET version = excluded.version, hostname = excluded.hostname, started_at = excluded.started_at,
       heartbeat_at = now()`, n.ID, n.Version, n.Hostname, nullTime(n.StartedAt))
	return mapErr("heartbeat", err)
}

const defaultPruneBatch = 1000

// Prune implements store.Ops. Each category is deleted in batches of
// BatchSize rows (default 1000), one autocommit statement per batch, so
// pruning never holds long locks or builds one huge transaction. A zero
// bound skips the category.
//
// Events: an event is deleted only when it is older than EventsBefore, has
// been folded (seq <= the entity's applied_seq), is not the record's latest
// observed-or-deleted event (capture's staleness check and replay read it),
// and is not referenced by an open dead letter.
//
// Intents: only APPLIED and SUPERSEDED intents settled before IntentsBefore,
// never a non-superseded create (the one-create-per-lane invariant holds
// "forever") and never the lane's highest lane_seq (MaxLaneSeq must not go
// backwards). FAILED intents stay for operators and failed suppression.
//
// The action is audited (actor p.By, action "retention.prune", detail the bounds and
// counts) after the last batch, also when a batch failed part-way, so the
// log shows what was deleted.
func (s *Store) Prune(ctx context.Context, p store.PruneSpec) (res store.PruneResult, err error) {
	if err := requireActor("prune", p.By); err != nil {
		return res, err
	}
	defer func() {
		detail, _ := json.Marshal(map[string]any{
			"events_before": p.EventsBefore, "inbox_before": p.InboxBefore, "intents_before": p.IntentsBefore,
			"events": res.Events, "inbox": res.Inbox, "intents": res.Intents, "complete": err == nil, "error": errString(err),
		})
		actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if aerr := s.Audit(actx, store.AuditEntry{Actor: p.By, Action: "retention.prune", Target: "retention", Detail: detail}); aerr != nil && err == nil {
			err = aerr
		}
	}()
	batch := p.BatchSize
	if batch <= 0 {
		batch = defaultPruneBatch
	}
	loop := func(op, q string, bound time.Time, n *int64) error {
		if bound.IsZero() {
			return nil
		}
		for {
			tag, err := s.pool.Exec(ctx, q, bound, batch)
			if err != nil {
				return mapErr(op, err)
			}
			*n += tag.RowsAffected()
			if tag.RowsAffected() < int64(batch) {
				return nil
			}
			if err := ctx.Err(); err != nil {
				return err
			}
		}
	}
	if err := loop("prune events", `
DELETE FROM conduit.events d
 USING (SELECT e.seq FROM conduit.events e
          JOIN conduit.entities en ON en.id = e.entity_id
         WHERE e.captured_at < $1 AND e.seq <= en.applied_seq
           AND (e.kind = 'resolution' OR EXISTS (
                 SELECT 1 FROM conduit.events n
                  WHERE n.connection_id = e.connection_id AND n.object_type = e.object_type
                    AND n.external_id = e.external_id AND n.kind IN ('observed', 'deleted') AND n.seq > e.seq))
           AND NOT EXISTS (SELECT 1 FROM conduit.dead_letters dl
                            WHERE dl.kind = 'event' AND dl.ref = e.seq::text AND dl.requeued_at IS NULL)
         ORDER BY e.seq
         LIMIT $2) x
 WHERE d.seq = x.seq`, p.EventsBefore, &res.Events); err != nil {
		return res, err
	}
	if err := loop("prune inbox", `
DELETE FROM conduit.inbox i
 USING (SELECT connection_id, dedupe_key FROM conduit.inbox WHERE received_at < $1 LIMIT $2) x
 WHERE i.connection_id = x.connection_id AND i.dedupe_key = x.dedupe_key`, p.InboxBefore, &res.Inbox); err != nil {
		return res, err
	}
	if err := loop("prune intents", `
DELETE FROM conduit.intents d
 USING (SELECT i.id FROM conduit.intents i
         WHERE i.state IN ('applied', 'superseded') AND i.settled_at < $1
           AND NOT (i.kind = 'create' AND i.state <> 'superseded')
           AND i.lane_seq < (SELECT max(m.lane_seq) FROM conduit.intents m
                              WHERE m.entity_id = i.entity_id AND m.connection_id = i.connection_id
                                AND m.object_type = i.object_type)
         LIMIT $2) x
 WHERE d.id = x.id`, p.IntentsBefore, &res.Intents); err != nil {
		return res, err
	}
	return res, nil
}

// UpsertConnections implements store.Ops. It records id, tenant and kind
// and never touches state: a restart must not clear reauth_required.
func (s *Store) UpsertConnections(ctx context.Context, conns []store.ConnectionInfo) error {
	if len(conns) == 0 {
		return nil
	}
	b := &pgx.Batch{}
	for _, c := range conns {
		if c.ID == "" {
			return fmt.Errorf("%w: upsert connections: empty connection id", ErrInvalid)
		}
		b.Queue(`
INSERT INTO conduit.connections (id, tenant_id, kind) VALUES ($1, $2, $3)
ON CONFLICT (id) DO UPDATE SET tenant_id = excluded.tenant_id, kind = excluded.kind, updated_at = now()
 WHERE conduit.connections.tenant_id <> excluded.tenant_id OR conduit.connections.kind <> excluded.kind`,
			c.ID, c.Tenant, c.Kind)
	}
	return mapErr("upsert connections", s.pool.SendBatch(ctx, b).Close())
}

// SetConnectionState implements store.Ops.
func (s *Store) SetConnectionState(ctx context.Context, id string, state store.ConnectionState, detail string) error {
	switch state {
	case store.ConnectionActive, store.ConnectionReauthRequired, store.ConnectionDisabled:
	default:
		return fmt.Errorf("%w: set connection state: unknown state %q", ErrInvalid, state)
	}
	tag, err := s.pool.Exec(ctx, `
UPDATE conduit.connections SET state = $2, state_detail = $3, updated_at = now() WHERE id = $1`,
		id, string(state), detail)
	if err != nil {
		return mapErr("set connection state", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("pgstore: set connection state: connection %s: %w", id, store.ErrNotFound)
	}
	return nil
}

// ClearReauthRequired implements store.Ops.
func (s *Store) ClearReauthRequired(ctx context.Context, ids []string) ([]string, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, `
UPDATE conduit.connections SET state = 'active', state_detail = '', updated_at = now()
 WHERE id = ANY($1) AND state = 'reauth_required'
RETURNING id`, ids)
	if err != nil {
		return nil, mapErr("clear reauth_required", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, mapErr("clear reauth_required", err)
	}
	sort.Strings(out)
	return out, nil
}

// ResumeDeferred implements store.Ops. The statements run one at a time,
// not in one transaction: the intents are updated first and their entities
// afterwards, so no statement waits for an entity row while holding intent
// rows (the engine locks the entity row first). An interruption between
// them leaves intents due whose entities are due at their deferral time at
// the latest; nothing is lost.
func (s *Store) ResumeDeferred(ctx context.Context, connection string) (int64, int64, error) {
	rows, err := s.pool.Query(ctx, `
UPDATE conduit.intents
   SET next_attempt_at = now(), updated_at = now()
 WHERE connection_id = $1 AND state IN ('planned', 'unknown') AND next_attempt_at > now()
   AND starts_with(last_error, $2)
RETURNING entity_id, tenant_id`, connection, store.DeferredForAuthorization)
	if err != nil {
		return 0, 0, mapErr("resume deferred intents", err)
	}
	var (
		intents  int64
		entities []uuid.UUID
		tenants  []string
		seen     = map[uuid.UUID]bool{}
	)
	for rows.Next() {
		var e uuid.UUID
		var tenant string
		if err := rows.Scan(&e, &tenant); err != nil {
			rows.Close()
			return 0, 0, mapErr("resume deferred intents", err)
		}
		intents++
		if !seen[e] {
			seen[e] = true
			entities, tenants = append(entities, e), append(tenants, tenant)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, 0, mapErr("resume deferred intents", err)
	}
	if len(entities) > 0 {
		// gen + 1: an entity leased now is due again when it is released,
		// even if its holder read the intents before they were made due.
		if _, err := s.pool.Exec(ctx, `
INSERT INTO conduit.entity_work AS w (entity_id, tenant_id, due_at)
SELECT e, t, now() FROM unnest($1::uuid[], $2::text[]) AS x(e, t)
ON CONFLICT (entity_id) DO UPDATE
   SET gen = w.gen + 1, due_at = least(w.due_at, excluded.due_at), updated_at = now()`, entities, tenants); err != nil {
			return intents, 0, mapErr("resume deferred entities", err)
		}
	}
	// A leased task is being handled right now; a process that still saw
	// the connection parked defers it again and then resumes it itself
	// when its own state refresh observes the authorization.
	ftag, err := s.pool.Exec(ctx, `
UPDATE conduit.fetch_tasks
   SET due_at = now(), updated_at = now()
 WHERE connection_id = $1 AND (lease_owner IS NULL OR lease_expires_at < now()) AND due_at > now()
   AND starts_with(last_error, $2)`,
		connection, store.DeferredForAuthorization)
	if err != nil {
		return intents, 0, mapErr("resume deferred fetches", err)
	}
	if intents > 0 || ftag.RowsAffected() > 0 {
		s.notifyNow(ctx)
	}
	return intents, ftag.RowsAffected(), nil
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
