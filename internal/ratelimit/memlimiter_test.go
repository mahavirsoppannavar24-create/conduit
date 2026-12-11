package ratelimit

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/connector"
)

// Memory is a test-only, single-process connector.Limiter whose buckets
// live in memory. It applies the same bucket arithmetic as PG (advance,
// wait, feedback in ratelimit.go) and reads time from its clock, so the
// arithmetic can be tested deterministically with a fake clock. Production
// code always uses PG, because the limits are shared across replicas.
type Memory struct {
	clk  clock.Clock
	opts Options

	mu      sync.Mutex
	buckets map[string]*bucket
}

var _ connector.Limiter = (*Memory)(nil)

// NewMemory returns an empty in-memory limiter. Options.LocalBatch and
// Options.LockTimeout do not apply.
func NewMemory(clk clock.Clock, o Options) *Memory {
	if clk == nil {
		clk = clock.Real{}
	}
	return &Memory{clk: clk, opts: o.withDefaults(), buckets: map[string]*bucket{}}
}

// Acquire implements connector.Limiter.
func (m *Memory) Acquire(ctx context.Context, keys []string, n int) (time.Duration, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	keys, err := validate(keys, n)
	if err != nil || n == 0 || len(keys) == 0 {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	bs := make([]*bucket, len(keys))
	for i, k := range keys {
		b, ok := m.buckets[k]
		if !ok {
			return 0, fmt.Errorf("%w: %q", ErrUnknownBucket, k)
		}
		if err := tooBig(k, n, b.capacity); err != nil {
			return 0, err
		}
		bs[i] = b
	}
	now := m.clk.Now()
	var wait time.Duration
	for _, b := range bs {
		b.advance(now, m.opts.RecoverInterval)
		wait = max(wait, b.wait(now, float64(n), m.opts.RecoverInterval))
	}
	if wait > 0 {
		return wait, nil
	}
	for _, b := range bs {
		b.tokens -= float64(n)
	}
	return 0, nil
}

// Feedback implements connector.Limiter.
func (m *Memory) Feedback(ctx context.Context, key string, fb connector.Feedback) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.buckets[key]
	if !ok {
		return fmt.Errorf("%w: %q", ErrUnknownBucket, key)
	}
	now := m.clk.Now()
	b.advance(now, m.opts.RecoverInterval)
	b.feedback(now, fb)
	return nil
}

// Ensure implements connector.Limiter. New buckets start full; an existing
// bucket keeps its state with the new capacity and rate (tokens clamped to
// the new capacity).
func (m *Memory) Ensure(ctx context.Context, specs []connector.BucketSpec) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, s := range specs {
		if err := checkSpec(s); err != nil {
			return err
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.clk.Now()
	for _, s := range specs {
		b, ok := m.buckets[s.Key]
		if !ok {
			m.buckets[s.Key] = &bucket{capacity: s.Capacity, rate: s.RatePerSec, tokens: s.Capacity, factor: 1,
				updatedAt: now}
			continue
		}
		b.advance(now, m.opts.RecoverInterval)
		b.capacity, b.rate = s.Capacity, s.RatePerSec
		b.tokens = min(b.tokens, b.capacity*b.factor)
	}
	return nil
}
