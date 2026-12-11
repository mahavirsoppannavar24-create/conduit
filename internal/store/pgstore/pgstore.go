// Package pgstore is the PostgreSQL implementation of store.Store and
// store.Ops, the only durable substrate Conduit uses in production.
//
// Concurrency model:
//
//   - Work queues (entity_work, fetch_tasks, operations) are claimed with
//     FOR UPDATE SKIP LOCKED. Every claim draws a fence from
//     conduit.fence_seq, so a fence identifies one lease forever and queue
//     rows can be deleted when idle without ABA problems.
//   - Lease expiry is judged by the database clock (now()), never by the
//     caller's clock, so replicas with skewed clocks agree.
//   - Every transaction that appends an event for entity E first locks E's
//     entity_work row (an upsert that bumps gen). The worker's fence check in
//     WithEntity locks the same row. Event seq order therefore equals commit
//     order per entity, and a worker holding the row sees every smaller seq
//     (ARCHITECTURE 8.2).
//   - Uniqueness invariants that callers may legitimately hit (one create per
//     lane, lane order, one open conflict per field, link collisions) are
//     detected without aborting the surrounding transaction (ON CONFLICT DO
//     NOTHING or a savepoint), so fn can handle ErrDuplicate or
//     ErrIdentityConflict and still commit its other writes, exactly like the
//     in-memory reference implementation.
//
// JSON values are stored in jsonb columns, which normalise formatting. Values
// are returned in canonical form (mapping.CanonicalizeRaw): callers that store
// canonical JSON, which is every value the engine compares byte-wise (shadows,
// patches, payloads), get identical bytes back.
package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/conduitsync/conduit/internal/ids"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/store/migrations"
)

// DefaultNotifyChannel is the LISTEN/NOTIFY channel used when
// Options.NotifyChannel is empty.
const DefaultNotifyChannel = "conduit_work"

// ErrInvalid reports an operator request that is malformed or does not fit
// the stored state (for example a conflict resolution naming a source that
// is not a candidate). It is never returned for engine-facing methods.
var ErrInvalid = errors.New("pgstore: invalid request")

// ErrSchema reports that the database schema is missing or older than the
// migrations embedded in this binary.
var ErrSchema = errors.New("pgstore: database schema is not at the expected version")

// Options configures a Store.
type Options struct {
	// IDs generates ids for dead letters, runs and operations created
	// without one. Default: UUIDv7.
	IDs ids.Source
	// Logger receives listener connectivity warnings. Default: discard.
	Logger *slog.Logger
	// NotifyChannel is the LISTEN/NOTIFY channel that signals due work.
	// Default DefaultNotifyChannel.
	NotifyChannel string
}

// Store is the PostgreSQL store. It is safe for concurrent use.
type Store struct {
	pool    *pgxpool.Pool
	ids     ids.Source
	log     *slog.Logger
	channel string

	lstOnce sync.Once
	lst     *listener
}

var (
	_ store.Store = (*Store)(nil)
	_ store.Ops   = (*Store)(nil)
)

// Open returns a Store over pool after verifying that the schema is at the
// head of the embedded migrations. It does not apply migrations.
//
// The LISTEN connection used by WaitForWork is opened lazily on the first
// WaitForWork call, so processes that never wait (conduitctl) hold no extra
// connection.
func Open(ctx context.Context, pool *pgxpool.Pool, o Options) (*Store, error) {
	if pool == nil {
		return nil, errors.New("pgstore: nil pool")
	}
	if o.IDs == nil {
		o.IDs = ids.V7()
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	if o.NotifyChannel == "" {
		o.NotifyChannel = DefaultNotifyChannel
	}
	// PostgreSQL truncates identifiers to NAMEDATALEN-1 bytes; a truncated
	// LISTEN name would silently never match pg_notify's full name.
	if len(o.NotifyChannel) > 63 {
		return nil, fmt.Errorf("pgstore: notify channel %q longer than 63 bytes", o.NotifyChannel)
	}
	if err := checkSchema(ctx, pool); err != nil {
		return nil, err
	}
	return &Store{pool: pool, ids: o.IDs, log: o.Logger, channel: o.NotifyChannel}, nil
}

func checkSchema(ctx context.Context, pool *pgxpool.Pool) error {
	ms, err := migrations.All()
	if err != nil {
		return fmt.Errorf("pgstore: embedded migrations: %w", err)
	}
	if len(ms) == 0 {
		return nil
	}
	head := ms[len(ms)-1].Version
	var present bool
	if err := pool.QueryRow(ctx, `SELECT to_regclass('conduit.schema_migrations') IS NOT NULL`).Scan(&present); err != nil {
		return fmt.Errorf("pgstore: check schema: %w", err)
	}
	if !present {
		return fmt.Errorf("%w: schema conduit is not installed (run conduitd migrate)", ErrSchema)
	}
	var applied bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM conduit.schema_migrations WHERE version = $1)`, head).Scan(&applied); err != nil {
		return fmt.Errorf("pgstore: check schema: %w", err)
	}
	if !applied {
		return fmt.Errorf("%w: migration %s is not applied (run conduitd migrate)", ErrSchema, head)
	}
	return nil
}

// Close stops the LISTEN connection, if one was started. The pool is owned
// by the caller and stays open.
func (s *Store) Close() {
	// Guarantee that no listener starts after Close.
	s.lstOnce.Do(func() {})
	if s.lst != nil {
		s.lst.stop()
	}
}

// ---- transactions ----

// querier is the subset of pgx.Tx used by shared helpers.
type querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// txn is one database transaction plus the bookkeeping shared by the
// entity and intake transaction types.
type txn struct {
	s   *Store
	ctx context.Context
	tx  pgx.Tx
	// notify requests a pg_notify on commit: the transaction made work due.
	notify bool
}

func (s *Store) inTx(ctx context.Context, opts pgx.TxOptions, fn func(*txn) error) error {
	tx, err := s.pool.BeginTx(ctx, opts)
	if err != nil {
		return fmt.Errorf("pgstore: begin: %w", err)
	}
	// Rollback after a successful commit is a no-op.
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	t := &txn{s: s, ctx: ctx, tx: tx}
	if err := fn(t); err != nil {
		return err
	}
	if t.notify {
		// Delivered at commit, and only if the transaction commits.
		if _, err := tx.Exec(ctx, `SELECT pg_notify($1, '')`, s.channel); err != nil {
			return fmt.Errorf("pgstore: notify: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("pgstore: commit: %w", err)
	}
	return nil
}

func (s *Store) write(ctx context.Context, fn func(*txn) error) error {
	return s.inTx(ctx, pgx.TxOptions{}, fn)
}

// read runs fn in a read-only repeatable-read transaction, so multi-query
// reads (snapshots, status) are mutually consistent.
func (s *Store) read(ctx context.Context, fn func(*txn) error) error {
	return s.inTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, fn)
}

// guarded runs fn inside a savepoint. A unique violation rolls back to the
// savepoint, leaving the enclosing transaction usable, and is returned as
// store.ErrDuplicate.
func (t *txn) guarded(op string, fn func(q querier) error) error {
	sp, err := t.tx.Begin(t.ctx)
	if err != nil {
		return fmt.Errorf("pgstore: %s: savepoint: %w", op, err)
	}
	if err := fn(sp); err != nil {
		if rbErr := sp.Rollback(t.ctx); rbErr != nil {
			return fmt.Errorf("pgstore: %s: rollback to savepoint: %w (after %w)", op, rbErr, err)
		}
		return mapErr(op, err)
	}
	if err := sp.Commit(t.ctx); err != nil {
		return mapErr(op, err)
	}
	return nil
}

// ---- errors ----

const (
	pgUniqueViolation     = "23505"
	pgForeignKeyViolation = "23503"
)

// mapErr wraps a database error with the operation name and maps integrity
// violations onto the store's error vocabulary.
func mapErr(op string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, store.ErrDuplicate) || errors.Is(err, store.ErrNotFound) ||
		errors.Is(err, store.ErrFenced) || errors.Is(err, store.ErrStale) ||
		errors.Is(err, store.ErrIdentityConflict) || errors.Is(err, store.ErrLeaseHeld) {
		return err
	}
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		switch pe.Code {
		case pgUniqueViolation:
			return fmt.Errorf("pgstore: %s: %w: %s", op, store.ErrDuplicate, pe.ConstraintName)
		case pgForeignKeyViolation:
			return fmt.Errorf("pgstore: %s: %w: %s", op, store.ErrNotFound, pe.ConstraintName)
		}
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("pgstore: %s: %w", op, store.ErrNotFound)
	}
	return fmt.Errorf("pgstore: %s: %w", op, err)
}

// ---- value helpers ----

// micros converts a duration to whole microseconds for interval arithmetic
// in SQL ($n::bigint * interval '1 microsecond').
func micros(d time.Duration) int64 { return d.Microseconds() }

// nullTime maps the zero time to SQL NULL.
func nullTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}

// tz converts a scanned nullable timestamp to UTC, zero for NULL.
func tz(p *time.Time) time.Time {
	if p == nil {
		return time.Time{}
	}
	return p.UTC()
}

// nullInt maps a non-positive limit to SQL NULL (LIMIT NULL is no limit).
func nullLimit(n int) any {
	if n <= 0 {
		return nil
	}
	return n
}

// canonical returns jsonb output in canonical form, nil for SQL NULL.
// Values that cannot be canonicalised are returned as stored.
func canonical(b []byte) json.RawMessage {
	if b == nil {
		return nil
	}
	c, err := mapping.CanonicalizeRaw(b)
	if err != nil {
		return json.RawMessage(append([]byte(nil), b...))
	}
	return c
}

// jsonParam returns raw JSON for a nullable jsonb parameter.
func jsonParam(raw json.RawMessage) any {
	if len(raw) == 0 {
		return nil
	}
	return raw
}

// jsonOrNull returns raw JSON for a NOT NULL jsonb parameter.
func jsonOrNull(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return json.RawMessage("null")
	}
	return raw
}

func marshal(v any) (json.RawMessage, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return b, nil
}
