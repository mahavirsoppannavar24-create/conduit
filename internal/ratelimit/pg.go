package ratelimit

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/conduitsync/conduit/internal/connector"
)

// ErrLockTimeout is returned by Acquire and Feedback when a bucket row stayed
// locked by other processes for longer than Options.LockTimeout. Callers
// treat it as a transient failure (nothing was taken).
var ErrLockTimeout = errors.New("ratelimit: bucket lock timeout")

// PG is a connector.Limiter over conduit.rate_buckets, shared by every
// process using the database. Bucket arithmetic uses database time
// (clock_timestamp()), so processes with skewed clocks agree.
type PG struct {
	pool *pgxpool.Pool
	opts Options

	mu    sync.Mutex
	local map[string]*localTokens
}

// localTokens are tokens taken from the database ahead of demand.
type localTokens struct {
	tokens  float64
	expires time.Time // process clock
}

var _ connector.Limiter = (*PG)(nil)

// NewPG returns a limiter over the conduit schema of pool's database.
func NewPG(pool *pgxpool.Pool, o Options) *PG {
	return &PG{pool: pool, opts: o.withDefaults(), local: map[string]*localTokens{}}
}

// Acquire implements connector.Limiter.
func (p *PG) Acquire(ctx context.Context, keys []string, n int) (time.Duration, error) {
	keys, err := validate(keys, n)
	if err != nil || n == 0 || len(keys) == 0 {
		return 0, err
	}
	if p.takeLocal(keys, float64(n)) {
		return 0, nil
	}
	var (
		wait  time.Duration
		extra map[string]float64
	)
	err = p.tx(ctx, func(tx pgx.Tx) error {
		bs, now, err := p.lock(ctx, tx, keys)
		if err != nil {
			return err
		}
		wait, extra = 0, nil
		for i, b := range bs {
			if err := tooBig(keys[i], n, b.capacity); err != nil {
				return err
			}
			b.advance(now, p.opts.RecoverInterval)
			wait = max(wait, b.wait(now, float64(n), p.opts.RecoverInterval))
		}
		if wait == 0 {
			for i, b := range bs {
				b.tokens -= float64(n)
				if x := p.prefetch(keys[i], b); x > 0 {
					b.tokens -= x
					if extra == nil {
						extra = map[string]float64{}
					}
					extra[keys[i]] = x
				}
			}
		}
		// A refused acquisition still stores the refill, as the architecture
		// specifies, so the arithmetic never re-counts elapsed time.
		return p.store(ctx, tx, keys, bs)
	})
	if err != nil {
		return 0, err
	}
	if len(extra) > 0 {
		p.addLocal(extra)
	}
	return wait, nil
}

// prefetch returns how many whole tokens to pre-acquire for this process
// from b (after n was taken): at most LocalBatch of the capacity minus what
// is still cached, only from an unthrottled, unpaused bucket.
func (p *PG) prefetch(key string, b *bucket) float64 {
	if p.opts.LocalBatch <= 0 || b.factor < 1 || !b.pausedUntil.IsZero() {
		return 0
	}
	p.mu.Lock()
	cached := 0.0
	if l, ok := p.local[key]; ok && time.Now().Before(l.expires) {
		cached = l.tokens
	}
	p.mu.Unlock()
	return math.Floor(math.Min(p.opts.LocalBatch*b.capacity-cached, b.tokens))
}

func (p *PG) takeLocal(keys []string, n float64) bool {
	if p.opts.LocalBatch <= 0 {
		return false
	}
	now := time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, k := range keys {
		l, ok := p.local[k]
		if !ok || !now.Before(l.expires) || l.tokens < n {
			return false
		}
	}
	for _, k := range keys {
		p.local[k].tokens -= n
	}
	return true
}

func (p *PG) addLocal(extra map[string]float64) {
	exp := time.Now().Add(localTTL)
	p.mu.Lock()
	defer p.mu.Unlock()
	for k, x := range extra {
		l, ok := p.local[k]
		if !ok || !time.Now().Before(l.expires) {
			l = &localTokens{}
			p.local[k] = l
		}
		l.tokens += x
		l.expires = exp
	}
}

func (p *PG) dropLocal(key string) {
	p.mu.Lock()
	delete(p.local, key)
	p.mu.Unlock()
}

// Feedback implements connector.Limiter. It also discards this process's
// pre-acquired tokens for the bucket.
func (p *PG) Feedback(ctx context.Context, key string, fb connector.Feedback) error {
	p.dropLocal(key)
	return p.tx(ctx, func(tx pgx.Tx) error {
		bs, now, err := p.lock(ctx, tx, []string{key})
		if err != nil {
			return err
		}
		bs[0].advance(now, p.opts.RecoverInterval)
		bs[0].feedback(now, fb)
		return p.store(ctx, tx, []string{key}, bs)
	})
}

// Ensure implements connector.Limiter. New buckets start full; existing
// buckets get the new capacity and rate, keep their throttle state, and have
// their tokens clamped to the new capacity.
func (p *PG) Ensure(ctx context.Context, specs []connector.BucketSpec) error {
	if len(specs) == 0 {
		return nil
	}
	byKey := map[string]connector.BucketSpec{}
	for _, s := range specs {
		if err := checkSpec(s); err != nil {
			return err
		}
		byKey[s.Key] = s
	}
	keys := make([]string, 0, len(byKey))
	for k := range byKey {
		keys = append(keys, k)
	}
	// Key order: concurrent Ensure and Acquire lock rows in the same order.
	slices.Sort(keys)
	return p.tx(ctx, func(tx pgx.Tx) error {
		b := &pgx.Batch{}
		for _, k := range keys {
			s := byKey[k]
			b.Queue(`
INSERT INTO conduit.rate_buckets AS r (key, capacity, refill_per_sec, tokens) VALUES ($1, $2, $3, $2)
ON CONFLICT (key) DO UPDATE
   SET capacity = excluded.capacity, refill_per_sec = excluded.refill_per_sec,
       tokens = least(r.tokens, excluded.capacity)
 WHERE r.capacity <> excluded.capacity OR r.refill_per_sec <> excluded.refill_per_sec`, s.Key, s.Capacity, s.RatePerSec)
		}
		return tx.SendBatch(ctx, b).Close()
	})
}

func (p *PG) tx(ctx context.Context, fn func(pgx.Tx) error) error {
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		ms := max(1, p.opts.LockTimeout.Milliseconds())
		if _, err := tx.Exec(ctx, fmt.Sprintf("SET LOCAL lock_timeout = %d", ms)); err != nil {
			return err
		}
		return fn(tx)
	})
	var pe *pgconn.PgError
	if errors.As(err, &pe) && pe.Code == "55P03" { // lock_not_available
		return fmt.Errorf("%w (%s): %v", ErrLockTimeout, p.opts.LockTimeout, err)
	}
	return err
}

// lock reads and row-locks the buckets of keys (sorted) in key order and
// returns them with the database's current time.
func (p *PG) lock(ctx context.Context, tx pgx.Tx, keys []string) ([]*bucket, time.Time, error) {
	rows, err := tx.Query(ctx, `
SELECT key, capacity, refill_per_sec, tokens, factor, throttled_at, paused_until, updated_at, clock_timestamp()
  FROM conduit.rate_buckets
 WHERE key = ANY($1)
 ORDER BY key
   FOR UPDATE`, keys)
	if err != nil {
		return nil, time.Time{}, err
	}
	defer rows.Close()
	byKey := map[string]*bucket{}
	var now time.Time
	for rows.Next() {
		var (
			key               string
			b                 bucket
			throttled, paused *time.Time
		)
		if err := rows.Scan(&key, &b.capacity, &b.rate, &b.tokens, &b.factor, &throttled, &paused, &b.updatedAt,
			&now); err != nil {
			return nil, time.Time{}, err
		}
		if throttled != nil {
			b.throttledAt = *throttled
		}
		if paused != nil {
			b.pausedUntil = *paused
		}
		byKey[key] = &b
	}
	if err := rows.Err(); err != nil {
		return nil, time.Time{}, err
	}
	out := make([]*bucket, len(keys))
	for i, k := range keys {
		b, ok := byKey[k]
		if !ok {
			return nil, time.Time{}, fmt.Errorf("%w: %q", ErrUnknownBucket, k)
		}
		out[i] = b
	}
	return out, now, nil
}

func (p *PG) store(ctx context.Context, tx pgx.Tx, keys []string, bs []*bucket) error {
	b := &pgx.Batch{}
	for i, k := range keys {
		x := bs[i]
		b.Queue(`
UPDATE conduit.rate_buckets
   SET tokens = $2, factor = $3, throttled_at = $4, paused_until = $5, updated_at = $6
 WHERE key = $1`, k, x.tokens, x.factor, nullTime(x.throttledAt), nullTime(x.pausedUntil), x.updatedAt)
	}
	return tx.SendBatch(ctx, b).Close()
}

func nullTime(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}
