package app

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/store/migrations"
)

// Reader answers the read-only questions the composition needs that the
// store.Ops surface does not cover: scheduling decisions, per-tenant lag,
// metric gauges, retention dry runs and readiness. Every query is a SELECT
// (or an advisory lock) over tables whose writes stay with pgstore; the
// request to move them behind store.Ops is recorded in the work package's
// contract requests. Time-dependent answers are computed with the database
// clock so replicas with skewed clocks agree.
type Reader struct {
	pool *pgxpool.Pool
}

// NewReader returns a Reader over pool.
func NewReader(pool *pgxpool.Pool) *Reader { return &Reader{pool: pool} }

// ReconcileSchedule describes the operations queue for one member: whether a
// reconcile is pending or running and how long ago the latest one was
// requested (HasLast false when none ever was). HasRun and RunAge describe
// the latest request that was not skipped (not run because the connection
// required authorization): once the connection is authorized, a skipped
// request must not hold back the reconciliation it stood for, including the
// first one that brings in records predating the deployment.
type ReconcileSchedule struct {
	Active  bool
	HasLast bool
	Age     time.Duration
	HasRun  bool
	RunAge  time.Duration
}

// ReconcileSchedule reads the reconcile requests of a member.
func (r *Reader) ReconcileSchedule(ctx context.Context, connection, objectType string) (ReconcileSchedule, error) {
	var (
		s           ReconcileSchedule
		age, runAge *float64
	)
	err := r.pool.QueryRow(ctx, `
SELECT coalesce(bool_or(state IN ('pending', 'running')), false),
       extract(epoch FROM now() - max(requested_at))::float8,
       extract(epoch FROM now() - max(requested_at) FILTER (WHERE state <> 'skipped'))::float8
  FROM conduit.operations
 WHERE kind = 'reconcile' AND args->>'connection' = $1 AND args->>'object_type' = $2`,
		connection, objectType).Scan(&s.Active, &age, &runAge)
	if err != nil {
		return s, fmt.Errorf("app: read reconcile schedule: %w", err)
	}
	if age != nil {
		s.HasLast, s.Age = true, time.Duration(*age*float64(time.Second))
	}
	if runAge != nil {
		s.HasRun, s.RunAge = true, time.Duration(*runAge*float64(time.Second))
	}
	return s, nil
}

// AuthorizationRequired returns the connections in state reauth_required
// with their state detail (connstate.Options.Load).
func (r *Reader) AuthorizationRequired(ctx context.Context) (map[string]string, error) {
	rows, err := r.pool.Query(ctx, `SELECT id, state_detail FROM conduit.connections WHERE state = 'reauth_required'`)
	if err != nil {
		return nil, fmt.Errorf("app: read connection states: %w", err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var id, detail string
		if err := rows.Scan(&id, &detail); err != nil {
			return nil, fmt.Errorf("app: read connection states: %w", err)
		}
		out[id] = detail
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("app: read connection states: %w", err)
	}
	return out, nil
}

// ResyncRequired returns the connections that have a cursor in status
// resync_required, sorted.
func (r *Reader) ResyncRequired(ctx context.Context) ([]string, error) {
	rows, err := r.pool.Query(ctx, `
SELECT DISTINCT connection_id FROM conduit.cursors WHERE status = 'resync_required' ORDER BY connection_id`)
	if err != nil {
		return nil, fmt.Errorf("app: read resync_required cursors: %w", err)
	}
	conns, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("app: read resync_required cursors: %w", err)
	}
	return conns, nil
}

// LastAudit returns how long ago an audit entry with the action was written.
func (r *Reader) LastAudit(ctx context.Context, action string) (age time.Duration, ok bool, err error) {
	var secs *float64
	if err := r.pool.QueryRow(ctx, `
SELECT extract(epoch FROM now() - max(at))::float8 FROM conduit.audit_log WHERE action = $1`, action).Scan(&secs); err != nil {
		return 0, false, fmt.Errorf("app: read audit log: %w", err)
	}
	if secs == nil {
		return 0, false, nil
	}
	return time.Duration(*secs * float64(time.Second)), true, nil
}

// WithLock runs fn while holding a cluster-wide advisory lock named key. When
// another process holds it, fn is not run and acquired is false: the caller
// treats that as "someone else is doing this tick". The lock is held on one
// pooled connection for the duration of fn.
func (r *Reader) WithLock(ctx context.Context, key string, fn func(context.Context) error) (acquired bool, err error) {
	conn, err := r.pool.Acquire(ctx)
	if err != nil {
		return false, fmt.Errorf("app: acquire lock connection: %w", err)
	}
	defer conn.Release()
	var got bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtextextended($1, 0))`, "conduit.schedule:"+key).Scan(&got); err != nil {
		return false, fmt.Errorf("app: advisory lock %s: %w", key, err)
	}
	if !got {
		return false, nil
	}
	defer func() {
		// The caller's context may be cancelled by now; the lock must still
		// be released or the pooled connection would keep it.
		uctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, uerr := conn.Exec(uctx, `SELECT pg_advisory_unlock(hashtextextended($1, 0))`, "conduit.schedule:"+key); uerr != nil {
			// A connection that cannot unlock must not return to the pool.
			conn.Conn().Close(uctx)
		}
	}()
	return true, fn(ctx)
}

// SampleEntities returns up to n active entities of a pipeline, most
// recently updated first (conduitctl mapping diff).
func (r *Reader) SampleEntities(ctx context.Context, tenant, pipeline string, n int) ([]store.EntityID, error) {
	rows, err := r.pool.Query(ctx, `
SELECT id FROM conduit.entities
 WHERE tenant_id = $1 AND pipeline = $2 AND state = 'active'
 ORDER BY updated_at DESC, id
 LIMIT $3`, tenant, pipeline, n)
	if err != nil {
		return nil, fmt.Errorf("app: sample entities: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return nil, fmt.Errorf("app: sample entities: %w", err)
	}
	return ids, nil
}

// OldestUnapplied returns, per tenant, the capture time of the oldest event
// that no entity turn has folded yet. Tenants without backlog are absent.
func (r *Reader) OldestUnapplied(ctx context.Context) (map[string]time.Time, error) {
	rows, err := r.pool.Query(ctx, `
SELECT w.tenant_id, min(ev.captured_at)
  FROM conduit.entity_work w
  JOIN conduit.entities en ON en.id = w.entity_id
  CROSS JOIN LATERAL (SELECT e.captured_at FROM conduit.events e
                       WHERE e.entity_id = w.entity_id AND e.seq > en.applied_seq
                       ORDER BY e.seq LIMIT 1) ev
 GROUP BY w.tenant_id`)
	if err != nil {
		return nil, fmt.Errorf("app: oldest unapplied: %w", err)
	}
	defer rows.Close()
	out := map[string]time.Time{}
	for rows.Next() {
		var (
			tenant string
			at     time.Time
		)
		if err := rows.Scan(&tenant, &at); err != nil {
			return nil, fmt.Errorf("app: oldest unapplied: %w", err)
		}
		out[tenant] = at.UTC()
	}
	return out, rows.Err()
}

// DeadLettersByKind counts unresolved dead letters per kind.
func (r *Reader) DeadLettersByKind(ctx context.Context) (map[string]int64, error) {
	return r.counts(ctx, "dead letters", `
SELECT kind, count(*) FROM conduit.dead_letters WHERE requeued_at IS NULL GROUP BY kind`)
}

// OpenConflictsByPipeline counts open conflicts per pipeline.
func (r *Reader) OpenConflictsByPipeline(ctx context.Context) (map[string]int64, error) {
	return r.counts(ctx, "open conflicts", `
SELECT e.pipeline, count(*) FROM conduit.conflicts c JOIN conduit.entities e ON e.id = c.entity_id
 WHERE c.state = 'open' GROUP BY e.pipeline`)
}

func (r *Reader) counts(ctx context.Context, what, q string) (map[string]int64, error) {
	rows, err := r.pool.Query(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("app: count %s: %w", what, err)
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var (
			k string
			n int64
		)
		if err := rows.Scan(&k, &n); err != nil {
			return nil, fmt.Errorf("app: count %s: %w", what, err)
		}
		out[k] = n
	}
	return out, rows.Err()
}

// PruneCounts reports how many rows store.Ops.Prune would delete for spec.
// The predicates mirror pgstore's Prune statements; a test runs both against
// the same data and requires equal counts, so a change to one without the
// other fails there.
func (r *Reader) PruneCounts(ctx context.Context, p store.PruneSpec) (store.PruneResult, error) {
	var res store.PruneResult
	count := func(bound time.Time, q string, into *int64) error {
		if bound.IsZero() {
			return nil
		}
		if err := r.pool.QueryRow(ctx, q, bound).Scan(into); err != nil {
			return fmt.Errorf("app: prune dry run: %w", err)
		}
		return nil
	}
	if err := count(p.EventsBefore, `
SELECT count(*) FROM conduit.events e
  JOIN conduit.entities en ON en.id = e.entity_id
 WHERE e.captured_at < $1 AND e.seq <= en.applied_seq
   AND (e.kind = 'resolution' OR EXISTS (
         SELECT 1 FROM conduit.events n
          WHERE n.connection_id = e.connection_id AND n.object_type = e.object_type
            AND n.external_id = e.external_id AND n.kind IN ('observed', 'deleted') AND n.seq > e.seq))
   AND NOT EXISTS (SELECT 1 FROM conduit.dead_letters dl
                    WHERE dl.kind = 'event' AND dl.ref = e.seq::text AND dl.requeued_at IS NULL)`, &res.Events); err != nil {
		return res, err
	}
	if err := count(p.InboxBefore, `SELECT count(*) FROM conduit.inbox WHERE received_at < $1`, &res.Inbox); err != nil {
		return res, err
	}
	if err := count(p.IntentsBefore, `
SELECT count(*) FROM conduit.intents i
 WHERE i.state IN ('applied', 'superseded') AND i.settled_at < $1
   AND NOT (i.kind = 'create' AND i.state <> 'superseded')
   AND i.lane_seq < (SELECT max(m.lane_seq) FROM conduit.intents m
                      WHERE m.entity_id = i.entity_id AND m.connection_id = i.connection_id
                        AND m.object_type = i.object_type)`, &res.Intents); err != nil {
		return res, err
	}
	return res, nil
}

// SchemaAtHead reports whether the database has applied every migration
// embedded in this binary.
func (r *Reader) SchemaAtHead(ctx context.Context) (bool, error) {
	ms, err := migrations.All()
	if err != nil {
		return false, err
	}
	if len(ms) == 0 {
		return true, nil
	}
	// The table is probed first: referencing a missing relation is a
	// statement error, not an empty result.
	var present bool
	if err := r.pool.QueryRow(ctx, `SELECT to_regclass('conduit.schema_migrations') IS NOT NULL`).Scan(&present); err != nil {
		return false, fmt.Errorf("app: check schema version: %w", err)
	}
	if !present {
		return false, nil
	}
	var ok bool
	if err := r.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM conduit.schema_migrations WHERE version = $1)`,
		ms[len(ms)-1].Version).Scan(&ok); err != nil {
		return false, fmt.Errorf("app: check schema version: %w", err)
	}
	return ok, nil
}

// QueueDue counts work items that are due now and not leased: entities with
// unfolded or unsent work, and fetch tasks, as the queue-depth gauges report.
func (r *Reader) QueueDue(ctx context.Context) (entity, fetch int64, err error) {
	err = r.pool.QueryRow(ctx, `
SELECT (SELECT count(*) FROM conduit.entity_work
         WHERE due_at <= now() AND (lease_owner IS NULL OR lease_expires_at < now())),
       (SELECT count(*) FROM conduit.fetch_tasks WHERE due_at <= now())`).Scan(&entity, &fetch)
	if err != nil {
		return 0, 0, fmt.Errorf("app: queue depth: %w", err)
	}
	return entity, fetch, nil
}

// IntentCount is the number of intents of one connection in one state.
type IntentCount struct {
	Connection string
	State      string
	Count      int64
}

// IntentsByState counts intents that are not yet settled, per connection
// and state. Settled intents (applied, failed, superseded) are history, not
// a queue, and would grow without bound.
func (r *Reader) IntentsByState(ctx context.Context) ([]IntentCount, error) {
	rows, err := r.pool.Query(ctx, `
SELECT connection_id, state, count(*) FROM conduit.intents
 WHERE state IN ('planned', 'sending', 'unknown') GROUP BY connection_id, state`)
	if err != nil {
		return nil, fmt.Errorf("app: intents by state: %w", err)
	}
	defer rows.Close()
	var out []IntentCount
	for rows.Next() {
		var c IntentCount
		if err := rows.Scan(&c.Connection, &c.State, &c.Count); err != nil {
			return nil, fmt.Errorf("app: intents by state: %w", err)
		}
		out = append(out, c)
	}
	return out, rows.Err()
}
