package pgstore

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/conduitsync/conduit/internal/store"
)

// ---- entity work queue ----

// claimEntitiesSQL is ARCHITECTURE 8.1. SKIP LOCKED lets concurrent
// claimers partition the due rows without blocking each other; each row
// gets its own nextval, so every lease has a globally unique fence.
const claimEntitiesSQL = `
WITH c AS (
  SELECT entity_id FROM conduit.entity_work
   WHERE due_at <= now() AND (lease_owner IS NULL OR lease_expires_at < now())
   ORDER BY due_at, entity_id
   LIMIT $1
   FOR UPDATE SKIP LOCKED)
UPDATE conduit.entity_work w
   SET lease_owner = $2, lease_expires_at = now() + $3::bigint * interval '1 microsecond',
       fence = nextval('conduit.fence_seq'), updated_at = now()
  FROM c
 WHERE w.entity_id = c.entity_id
RETURNING w.entity_id, w.tenant_id, w.fence, w.lease_expires_at, w.gen, w.due_at`

// ClaimEntities implements store.Store.
func (s *Store) ClaimEntities(ctx context.Context, owner string, limit int, ttl time.Duration) ([]store.Lease, error) {
	if owner == "" {
		return nil, errors.New("pgstore: claim entities: empty owner")
	}
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, claimEntitiesSQL, limit, owner, micros(ttl))
	if err != nil {
		return nil, mapErr("claim entities", err)
	}
	type claimed struct {
		l   store.Lease
		due time.Time
	}
	cs, err := collect(rows, func(r pgx.Row) (claimed, error) {
		var c claimed
		err := r.Scan(&c.l.Entity, &c.l.Tenant, &c.l.Fence, &c.l.ExpiresAt, &c.l.Gen, &c.due)
		c.l.Owner = owner
		c.l.ExpiresAt = c.l.ExpiresAt.UTC()
		return c, err
	})
	if err != nil {
		return nil, mapErr("claim entities", err)
	}
	// UPDATE ... RETURNING does not preserve the CTE's order.
	sort.Slice(cs, func(i, j int) bool {
		if !cs[i].due.Equal(cs[j].due) {
			return cs[i].due.Before(cs[j].due)
		}
		return cs[i].l.Entity.String() < cs[j].l.Entity.String()
	})
	out := make([]store.Lease, len(cs))
	for i, c := range cs {
		out[i] = c.l
	}
	return out, nil
}

// RenewEntity implements store.Store. A lease that expired but was not taken
// over may still be renewed: fencing decides ownership, not the clock.
func (s *Store) RenewEntity(ctx context.Context, l store.Lease, ttl time.Duration) (store.Lease, error) {
	var exp time.Time
	err := s.pool.QueryRow(ctx, `
UPDATE conduit.entity_work
   SET lease_expires_at = now() + $4::bigint * interval '1 microsecond', updated_at = now()
 WHERE entity_id = $1 AND fence = $2 AND lease_owner = $3
RETURNING lease_expires_at`, l.Entity, l.Fence, l.Owner, micros(ttl)).Scan(&exp)
	if errors.Is(err, pgx.ErrNoRows) {
		return l, fenced("renew entity", l)
	}
	if err != nil {
		return l, mapErr("renew entity", err)
	}
	l.ExpiresAt = exp.UTC()
	return l, nil
}

func fenced(op string, l store.Lease) error {
	return fmt.Errorf("pgstore: %s %s (fence %d, owner %s): %w", op, l.Entity, l.Fence, l.Owner, store.ErrFenced)
}

// ReleaseEntity implements store.Store.
func (s *Store) ReleaseEntity(ctx context.Context, l store.Lease, next time.Time) error {
	return s.write(ctx, func(t *txn) error {
		var gen int64
		err := t.tx.QueryRow(ctx, `
SELECT gen FROM conduit.entity_work
 WHERE entity_id = $1 AND fence = $2 AND lease_owner = $3
   FOR UPDATE`, l.Entity, l.Fence, l.Owner).Scan(&gen)
		if errors.Is(err, pgx.ErrNoRows) {
			return fenced("release entity", l)
		}
		if err != nil {
			return mapErr("release entity", err)
		}
		switch {
		case gen != l.Gen:
			// Work arrived during the turn: the entity stays due now, whatever
			// the worker computed from the state it saw.
			_, err = t.tx.Exec(ctx, `
UPDATE conduit.entity_work
   SET lease_owner = NULL, lease_expires_at = NULL, due_at = now(), updated_at = now()
 WHERE entity_id = $1`, l.Entity)
			t.notify = true
		case next.IsZero():
			// The row lock is held, so gen and fence cannot have moved since the
			// SELECT; the predicate documents the condition rather than racing.
			_, err = t.tx.Exec(ctx, `DELETE FROM conduit.entity_work WHERE entity_id = $1 AND gen = $2 AND fence = $3`,
				l.Entity, gen, l.Fence)
		default:
			var dueNow bool
			err = t.tx.QueryRow(ctx, `
UPDATE conduit.entity_work
   SET lease_owner = NULL, lease_expires_at = NULL, due_at = $2, updated_at = now()
 WHERE entity_id = $1
RETURNING due_at <= now()`, l.Entity, next).Scan(&dueNow)
			t.notify = dueNow
		}
		return mapErr("release entity", err)
	})
}

// WithEntity implements store.Store.
func (s *Store) WithEntity(ctx context.Context, l store.Lease, fn func(store.EntityTx) error) error {
	return s.write(ctx, func(t *txn) error {
		var one int
		err := t.tx.QueryRow(ctx, `
SELECT 1 FROM conduit.entity_work
 WHERE entity_id = $1 AND fence = $2 AND lease_owner = $3
   FOR UPDATE`, l.Entity, l.Fence, l.Owner).Scan(&one)
		if errors.Is(err, pgx.ErrNoRows) {
			return fenced("entity transaction", l)
		}
		if err != nil {
			return mapErr("entity transaction", err)
		}
		return fn(&entityTx{txn: t, lease: l})
	})
}

// WithIntake implements store.Store.
func (s *Store) WithIntake(ctx context.Context, fn func(store.IntakeTx) error) error {
	return s.write(ctx, func(t *txn) error { return fn(&intakeTx{txn: t}) })
}

// ---- fetch tasks ----

// ClaimFetches implements store.Store.
func (s *Store) ClaimFetches(ctx context.Context, owner string, limit int, ttl time.Duration) ([]store.FetchTask, error) {
	if owner == "" {
		return nil, errors.New("pgstore: claim fetches: empty owner")
	}
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, `
WITH c AS (
  SELECT connection_id, object_type, external_id FROM conduit.fetch_tasks
   WHERE due_at <= now() AND (lease_owner IS NULL OR lease_expires_at < now())
   ORDER BY due_at, connection_id, object_type, external_id
   LIMIT $1
   FOR UPDATE SKIP LOCKED)
UPDATE conduit.fetch_tasks f
   SET lease_owner = $2, lease_expires_at = now() + $3::bigint * interval '1 microsecond',
       fence = nextval('conduit.fence_seq'), updated_at = now()
  FROM c
 WHERE f.connection_id = c.connection_id AND f.object_type = c.object_type AND f.external_id = c.external_id
RETURNING f.connection_id, f.object_type, f.external_id, f.tenant_id, f.due_at, f.gen, f.fence,
          coalesce(f.lease_owner, ''), f.attempts, f.reason, f.hint_deleted`, limit, owner, micros(ttl))
	if err != nil {
		return nil, mapErr("claim fetches", err)
	}
	out, err := collect(rows, scanFetch)
	if err != nil {
		return nil, mapErr("claim fetches", err)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].DueAt.Equal(out[j].DueAt) {
			return out[i].DueAt.Before(out[j].DueAt)
		}
		return keyLess(out[i].Key, out[j].Key)
	})
	return out, nil
}

func keyLess(a, b store.RecordKey) bool {
	if a.Connection != b.Connection {
		return a.Connection < b.Connection
	}
	if a.ObjectType != b.ObjectType {
		return a.ObjectType < b.ObjectType
	}
	return a.ExternalID < b.ExternalID
}

func fetchFenced(op string, f store.FetchTask) error {
	return fmt.Errorf("pgstore: %s %s (fence %d, owner %s): %w", op, f.Key, f.Fence, f.Owner, store.ErrFenced)
}

// lockFetch locks a fetch task under the caller's lease and returns its
// current gen.
func (t *txn) lockFetch(op string, f store.FetchTask) (int64, error) {
	var gen int64
	err := t.tx.QueryRow(t.ctx, `
SELECT gen FROM conduit.fetch_tasks
 WHERE connection_id = $1 AND object_type = $2 AND external_id = $3 AND fence = $4 AND lease_owner = $5
   FOR UPDATE`, f.Key.Connection, f.Key.ObjectType, f.Key.ExternalID, f.Fence, f.Owner).Scan(&gen)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, fetchFenced(op, f)
	}
	return gen, mapErr(op, err)
}

// rearmFetch makes a leased task due now for a fresh attempt series: it was
// re-hinted while the holder worked, so its current result may be stale.
func (t *txn) rearmFetch(op string, key store.RecordKey) error {
	_, err := t.tx.Exec(t.ctx, `
UPDATE conduit.fetch_tasks
   SET lease_owner = NULL, lease_expires_at = NULL, due_at = now(), attempts = 0, updated_at = now()
 WHERE connection_id = $1 AND object_type = $2 AND external_id = $3`, key.Connection, key.ObjectType, key.ExternalID)
	t.notify = true
	return mapErr(op, err)
}

// RetryFetch implements store.Store.
func (s *Store) RetryFetch(ctx context.Context, f store.FetchTask, at time.Time, cause string) error {
	return s.releaseFetch(ctx, "retry fetch", f, at, cause, 1)
}

// DeferFetch implements store.Store.
func (s *Store) DeferFetch(ctx context.Context, f store.FetchTask, at time.Time, cause string) error {
	return s.releaseFetch(ctx, "defer fetch", f, at, cause, 0)
}

// releaseFetch releases a leased task until at, adding inc to attempts.
func (s *Store) releaseFetch(ctx context.Context, op string, f store.FetchTask, at time.Time, cause string, inc int) error {
	var dueNow bool
	err := s.pool.QueryRow(ctx, `
UPDATE conduit.fetch_tasks
   SET lease_owner = NULL, lease_expires_at = NULL, attempts = attempts + $9, last_error = $6,
       due_at = CASE WHEN gen <> $7 AND now() < $8 THEN now() ELSE $8 END, updated_at = now()
 WHERE connection_id = $1 AND object_type = $2 AND external_id = $3 AND fence = $4 AND lease_owner = $5
RETURNING due_at <= now()`, f.Key.Connection, f.Key.ObjectType, f.Key.ExternalID, f.Fence, f.Owner,
		cause, f.Gen, at, inc).Scan(&dueNow)
	if errors.Is(err, pgx.ErrNoRows) {
		return fetchFenced(op, f)
	}
	if err != nil {
		return mapErr(op, err)
	}
	if dueNow {
		s.notifyNow(ctx)
	}
	return nil
}

// notifyNow signals due work outside a transaction. Best effort: a lost
// notification only delays a waiter until its poll interval.
func (s *Store) notifyNow(ctx context.Context) {
	_, _ = s.pool.Exec(ctx, `SELECT pg_notify($1, '')`, s.channel)
}

// DeadFetch implements store.Store.
func (s *Store) DeadFetch(ctx context.Context, f store.FetchTask, d *store.DeadLetter) error {
	return s.write(ctx, func(t *txn) error {
		gen, err := t.lockFetch("dead fetch", f)
		if err != nil {
			return err
		}
		if gen != f.Gen {
			return t.rearmFetch("dead fetch", f.Key)
		}
		if _, err := t.tx.Exec(ctx, `
DELETE FROM conduit.fetch_tasks WHERE connection_id = $1 AND object_type = $2 AND external_id = $3`,
			f.Key.Connection, f.Key.ObjectType, f.Key.ExternalID); err != nil {
			return mapErr("dead fetch", err)
		}
		if d == nil {
			d = &store.DeadLetter{Kind: store.DeadFetch, Ref: f.Key.String(), Connection: f.Key.Connection,
				Message: "fetch abandoned"}
		}
		if d.Tenant == "" {
			d.Tenant = f.Tenant
		}
		return t.deadLetter(d)
	})
}

// ---- cursors ----

// ClaimCursor implements store.Store. The same owner may re-claim its own
// unexpired lease (a restarted loop of the same process); it gets a new fence.
func (s *Store) ClaimCursor(ctx context.Context, key store.CursorKey, tenant, owner string, ttl time.Duration) (store.CursorLease, error) {
	if owner == "" {
		return store.CursorLease{}, errors.New("pgstore: claim cursor: empty owner")
	}
	if _, err := s.pool.Exec(ctx, `
INSERT INTO conduit.cursors (connection_id, stream, tenant_id) VALUES ($1, $2, $3)
ON CONFLICT (connection_id, stream) DO NOTHING`, key.Connection, key.Stream, tenant); err != nil {
		return store.CursorLease{}, mapErr("claim cursor", err)
	}
	// Under READ COMMITTED a concurrent claimer that waited for the row lock
	// re-evaluates the predicate against the winner's update and gets no row.
	c, err := scanCursor(s.pool.QueryRow(ctx, `
UPDATE conduit.cursors
   SET lease_owner = $3, lease_expires_at = now() + $4::bigint * interval '1 microsecond',
       fence = nextval('conduit.fence_seq'), updated_at = now()
 WHERE connection_id = $1 AND stream = $2
   AND (lease_owner IS NULL OR lease_owner = $3 OR lease_expires_at < now())
RETURNING `+cursorCols, key.Connection, key.Stream, owner, micros(ttl)))
	if errors.Is(err, pgx.ErrNoRows) {
		return store.CursorLease{}, fmt.Errorf("pgstore: claim cursor %s/%s: %w", key.Connection, key.Stream, store.ErrLeaseHeld)
	}
	if err != nil {
		return store.CursorLease{}, mapErr("claim cursor", err)
	}
	return c, nil
}

func cursorFenced(op string, l store.CursorLease) error {
	return fmt.Errorf("pgstore: %s %s/%s (fence %d, owner %s): %w", op, l.Key.Connection, l.Key.Stream, l.Fence,
		l.Owner, store.ErrFenced)
}

// RenewCursor implements store.Store.
func (s *Store) RenewCursor(ctx context.Context, l store.CursorLease, ttl time.Duration) (store.CursorLease, error) {
	c, err := scanCursor(s.pool.QueryRow(ctx, `
UPDATE conduit.cursors
   SET lease_expires_at = now() + $5::bigint * interval '1 microsecond', updated_at = now()
 WHERE connection_id = $1 AND stream = $2 AND fence = $3 AND lease_owner = $4
RETURNING `+cursorCols, l.Key.Connection, l.Key.Stream, l.Fence, l.Owner, micros(ttl)))
	if errors.Is(err, pgx.ErrNoRows) {
		return l, cursorFenced("renew cursor", l)
	}
	if err != nil {
		return l, mapErr("renew cursor", err)
	}
	return c, nil
}

// ReleaseCursor implements store.Store.
func (s *Store) ReleaseCursor(ctx context.Context, l store.CursorLease) error {
	return s.cursorUpdate(ctx, "release cursor", l, `lease_owner = NULL, lease_expires_at = NULL`)
}

// SetCursorStatus implements store.Store.
func (s *Store) SetCursorStatus(ctx context.Context, l store.CursorLease, status store.CursorStatus, detail string) error {
	switch status {
	case store.CursorActive, store.CursorPaused, store.CursorResyncRequired, store.CursorFailed:
	default:
		return fmt.Errorf("pgstore: set cursor status: unknown status %q", status)
	}
	return s.cursorUpdate(ctx, "set cursor status", l, `status = $5, status_detail = $6`, string(status), detail)
}

func (s *Store) cursorUpdate(ctx context.Context, op string, l store.CursorLease, set string, args ...any) error {
	all := append([]any{l.Key.Connection, l.Key.Stream, l.Fence, l.Owner}, args...)
	tag, err := s.pool.Exec(ctx, `
UPDATE conduit.cursors SET `+set+`, updated_at = now()
 WHERE connection_id = $1 AND stream = $2 AND fence = $3 AND lease_owner = $4`, all...)
	if err != nil {
		return mapErr(op, err)
	}
	if tag.RowsAffected() == 0 {
		return cursorFenced(op, l)
	}
	return nil
}

// ---- backlog and wake-up ----

// Backlog implements store.Store. Leased work counts: it is still work the
// tenant has not finished.
func (s *Store) Backlog(ctx context.Context, tenant string) (store.Backlog, error) {
	var b store.Backlog
	err := s.pool.QueryRow(ctx, `
SELECT (SELECT count(*) FROM conduit.entity_work WHERE tenant_id = $1 AND due_at <= now()),
       (SELECT count(*) FROM conduit.fetch_tasks WHERE tenant_id = $1 AND due_at <= now())`, tenant).
		Scan(&b.DueEntities, &b.DueFetches)
	return b, mapErr("backlog", err)
}

// ---- links and reconciliation ----

// ScanLinks implements store.Store. Comparison and ordering both use the
// database collation of external_id, so paging is consistent with the
// primary-key index whatever the collation is.
func (s *Store) ScanLinks(ctx context.Context, connection, objectType, afterID string, limit int) ([]*store.Link, error) {
	rows, err := s.pool.Query(ctx, `
SELECT `+linkCols+` FROM conduit.entity_links
 WHERE connection_id = $1 AND object_type = $2 AND external_id > $3
 ORDER BY external_id
 LIMIT $4`, connection, objectType, afterID, nullLimit(limit))
	if err != nil {
		return nil, mapErr("scan links", err)
	}
	out, err := collect(rows, scanLink)
	return out, mapErr("scan links", err)
}

// StartReconcileRun implements store.Store.
func (s *Store) StartReconcileRun(ctx context.Context, run *store.ReconcileRun) error {
	if run.ID == uuid.Nil {
		run.ID = s.ids.New()
	}
	var started time.Time
	err := s.pool.QueryRow(ctx, `
INSERT INTO conduit.reconcile_runs (id, tenant_id, connection_id, object_type, state)
VALUES ($1, $2, $3, $4, 'running')
RETURNING started_at`, run.ID, run.Tenant, run.Connection, run.ObjectType).Scan(&started)
	if err != nil {
		return mapErr("start reconcile run", err)
	}
	run.State, run.StartedAt = "running", started.UTC()
	return nil
}

// RecordDrift implements store.Store. A repeated finding for the same record
// in one run replaces the earlier one.
func (s *Store) RecordDrift(ctx context.Context, items []store.DriftItem) error {
	if len(items) == 0 {
		return nil
	}
	return s.write(ctx, func(t *txn) error {
		b := &pgx.Batch{}
		for _, it := range items {
			paths := it.Paths
			if paths == nil {
				paths = []string{}
			}
			b.Queue(`
INSERT INTO conduit.drift_items (run_id, connection_id, object_type, external_id, entity_id, kind, paths, repaired)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
ON CONFLICT (run_id, connection_id, object_type, external_id) DO UPDATE
   SET entity_id = excluded.entity_id, kind = excluded.kind, paths = excluded.paths, repaired = excluded.repaired`,
				it.RunID, it.Key.Connection, it.Key.ObjectType, it.Key.ExternalID, it.Entity, string(it.Kind), paths,
				it.Repaired)
		}
		if err := t.tx.SendBatch(ctx, b).Close(); err != nil {
			return mapErr("record drift", err)
		}
		return nil
	})
}

// FinishReconcileRun implements store.Store. A run left in state "running"
// (or with no state) is finished as "failed" when Error is set and "done"
// otherwise.
func (s *Store) FinishReconcileRun(ctx context.Context, run *store.ReconcileRun) error {
	state := finishState(run.State, run.Error)
	var finished time.Time
	err := s.pool.QueryRow(ctx, `
UPDATE conduit.reconcile_runs
   SET state = $2, finished_at = now(), scanned = $3, in_sync = $4, drifted = $5, missing_in_source = $6,
       unlinked = $7, repaired = $8, error = $9
 WHERE id = $1
RETURNING finished_at`, run.ID, state, run.Scanned, run.InSync, run.Drifted, run.MissingInSource, run.Unlinked,
		run.Repaired, run.Error).Scan(&finished)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("pgstore: finish reconcile run %s: %w", run.ID, store.ErrNotFound)
	}
	if err != nil {
		return mapErr("finish reconcile run", err)
	}
	run.State, run.FinishedAt = state, finished.UTC()
	return nil
}

func finishState(state, errText string) string {
	switch state {
	case "done", "failed":
		return state
	}
	if errText != "" {
		return "failed"
	}
	return "done"
}
