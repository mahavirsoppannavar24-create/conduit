package ratelimit

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/testkit"
)

func newPG(t *testing.T, o Options, specs ...connector.BucketSpec) (*PG, *testkit.TestDB) {
	t.Helper()
	db := testkit.NewDB(t)
	p := NewPG(db.Pool, o)
	if err := p.Ensure(context.Background(), specs); err != nil {
		t.Fatal(err)
	}
	return p, db
}

type bucketRow struct {
	capacity, rate, tokens, factor float64
	throttled, paused              bool
}

func readBucket(t *testing.T, db *testkit.TestDB, key string) bucketRow {
	t.Helper()
	var r bucketRow
	err := db.Pool.QueryRow(context.Background(), `
SELECT capacity, refill_per_sec, tokens, factor, throttled_at IS NOT NULL, paused_until IS NOT NULL
  FROM conduit.rate_buckets WHERE key = $1`, key).Scan(&r.capacity, &r.rate, &r.tokens, &r.factor, &r.throttled, &r.paused)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestPGBurstRefillAndErrors(t *testing.T) {
	// A slow rate keeps refill during the test negligible.
	p, db := newPG(t, Options{LocalBatch: -1}, connector.BucketSpec{Key: "a", Capacity: 5, RatePerSec: 0.01})
	ctx := context.Background()
	if got := drain(t, p, "a"); got != 5 {
		t.Fatalf("burst granted %d, want 5", got)
	}
	w := acquire(t, p, 1, "a")
	if w < 90*time.Second || w > 101*time.Second {
		t.Fatalf("empty bucket wait = %v, want about 100s", w)
	}
	if _, err := p.Acquire(ctx, []string{"a", "nope"}, 1); !errors.Is(err, ErrUnknownBucket) {
		t.Fatalf("unknown key: %v", err)
	}
	if _, err := p.Acquire(ctx, []string{"a"}, 6); !errors.Is(err, ErrInvalid) {
		t.Fatalf("n above capacity: %v", err)
	}
	if err := p.Feedback(ctx, "nope", connector.Feedback{Throttled: true}); !errors.Is(err, ErrUnknownBucket) {
		t.Fatalf("feedback unknown key: %v", err)
	}
	if err := p.Ensure(ctx, []connector.BucketSpec{{Key: "x"}}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("invalid spec: %v", err)
	}

	// Refill at a fast rate.
	if err := p.Ensure(ctx, []connector.BucketSpec{{Key: "fast", Capacity: 2, RatePerSec: 20}}); err != nil {
		t.Fatal(err)
	}
	drain(t, p, "fast")
	time.Sleep(150 * time.Millisecond)
	if w := acquire(t, p, 2, "fast"); w != 0 {
		t.Fatalf("refilled bucket refused 2 tokens: wait %v", w)
	}

	// Ensure updates capacity and rate and clamps tokens; new buckets start full.
	if err := p.Ensure(ctx, []connector.BucketSpec{{Key: "b", Capacity: 3, RatePerSec: 0.01},
		{Key: "fast", Capacity: 1, RatePerSec: 0.01}}); err != nil {
		t.Fatal(err)
	}
	if r := readBucket(t, db, "b"); r.tokens != 3 || r.factor != 1 {
		t.Fatalf("new bucket = %+v", r)
	}
	time.Sleep(200 * time.Millisecond)
	if err := p.Ensure(ctx, []connector.BucketSpec{{Key: "fast", Capacity: 1, RatePerSec: 0.01}}); err != nil {
		t.Fatal(err)
	}
	if r := readBucket(t, db, "fast"); r.capacity != 1 || r.rate != 0.01 || r.tokens > 1 {
		t.Fatalf("updated bucket = %+v", r)
	}
}

func TestPGThrottleRemainingAndRecovery(t *testing.T) {
	// A fast refill so the pause, not the refill, bounds the wait.
	p, db := newPG(t, Options{LocalBatch: -1, RecoverInterval: 200 * time.Millisecond},
		connector.BucketSpec{Key: "a", Capacity: 10, RatePerSec: 100})
	ctx := context.Background()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(p.Feedback(ctx, "a", connector.Feedback{Throttled: true, RetryAfter: 2 * time.Second}))
	r := readBucket(t, db, "a")
	if r.factor != 0.5 || r.tokens != 0 || !r.throttled || !r.paused {
		t.Fatalf("throttled bucket = %+v", r)
	}
	if w := acquire(t, p, 1, "a"); w < 1500*time.Millisecond || w > 2*time.Second {
		t.Fatalf("paused wait = %v, want about 2s", w)
	}
	must(p.Feedback(ctx, "a", connector.Feedback{Throttled: true}))
	if r := readBucket(t, db, "a"); r.factor != 0.25 {
		t.Fatalf("second throttle factor = %v", r.factor)
	}
	// Recovery: 0.25 + 0.1 per 200ms. After 2.1s the factor is back at 1,
	// the throttle marker is cleared and the first 2s pause has ended.
	time.Sleep(2100 * time.Millisecond)
	must(p.Feedback(ctx, "a", connector.Feedback{}))
	if r := readBucket(t, db, "a"); r.factor != 1 || r.throttled || r.paused {
		t.Fatalf("recovered bucket = %+v", r)
	}

	must(p.Ensure(ctx, []connector.BucketSpec{{Key: "r", Capacity: 10, RatePerSec: 0.01}}))
	must(p.Feedback(ctx, "r", connector.Feedback{Remaining: f64(2)}))
	if got := drain(t, p, "r"); got != 2 {
		t.Fatalf("granted %d after Remaining=2", got)
	}
	must(p.Ensure(ctx, []connector.BucketSpec{{Key: "z", Capacity: 10, RatePerSec: 100}}))
	must(p.Feedback(ctx, "z", connector.Feedback{Remaining: f64(0), ResetAt: time.Now().Add(30 * time.Second)}))
	if w := acquire(t, p, 1, "z"); w < 25*time.Second || w > 31*time.Second {
		t.Fatalf("wait until reset = %v, want about 30s", w)
	}
}

func TestPGMultiKeyAllOrNothing(t *testing.T) {
	p, db := newPG(t, Options{LocalBatch: -1}, connector.BucketSpec{Key: "burst", Capacity: 10, RatePerSec: 0.01},
		connector.BucketSpec{Key: "search", Capacity: 2, RatePerSec: 0.01})
	if got := drain(t, p, "search", "burst"); got != 2 {
		t.Fatalf("granted %d against both, want 2", got)
	}
	if r := readBucket(t, db, "burst"); r.tokens < 7.99 || r.tokens > 8.01 {
		t.Fatalf("burst tokens after refused multi-key call = %v, want 8", r.tokens)
	}
}

// The row lock wait is bounded by LockTimeout.
func TestPGLockTimeout(t *testing.T) {
	p, db := newPG(t, Options{LocalBatch: -1, LockTimeout: 100 * time.Millisecond},
		connector.BucketSpec{Key: "a", Capacity: 5, RatePerSec: 1})
	ctx := context.Background()
	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT 1 FROM conduit.rate_buckets WHERE key = 'a' FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	_, err = p.Acquire(ctx, []string{"a"}, 1)
	if !errors.Is(err, ErrLockTimeout) {
		t.Fatalf("acquire on a locked bucket: %v", err)
	}
	if el := time.Since(start); el > 5*time.Second {
		t.Fatalf("lock wait took %v", el)
	}
}

// Eight goroutines hammering one bucket never get more than the bucket
// allows: capacity up front plus the refill over the elapsed time, in every
// window. With pre-acquisition the tokens are taken from the database
// before they are used, so the bound holds up to one local batch.
func TestPGConcurrentNeverExceedsCapacity(t *testing.T) {
	for _, tc := range []struct {
		name  string
		batch float64
		slack float64
	}{{"direct", -1, 0}, {"local batch", 0.25, 5}} {
		t.Run(tc.name, func(t *testing.T) {
			const capacity, rate = 20.0, 40.0
			p, _ := newPG(t, Options{LocalBatch: tc.batch}, connector.BucketSpec{Key: "k", Capacity: capacity, RatePerSec: rate})
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			var (
				mu     sync.Mutex
				grants []time.Time
				wg     sync.WaitGroup
				errs   = make(chan error, 8)
			)
			start := time.Now()
			end := start.Add(1500 * time.Millisecond)
			for range 8 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for time.Now().Before(end) {
						w, err := p.Acquire(ctx, []string{"k"}, 1)
						if err != nil {
							errs <- err
							return
						}
						if w > 0 {
							time.Sleep(min(w, 5*time.Millisecond))
							continue
						}
						mu.Lock()
						grants = append(grants, time.Now())
						mu.Unlock()
					}
				}()
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				t.Fatal(err)
			}
			elapsed := time.Since(start).Seconds()
			// A little allowance for clock differences between this process
			// and the database.
			const jitter = 2
			if max := capacity + rate*elapsed + tc.slack + jitter; float64(len(grants)) > max {
				t.Fatalf("%d grants in %.2fs, bound %.1f", len(grants), elapsed, max)
			}
			if len(grants) < int(capacity) {
				t.Fatalf("only %d grants: the limiter starved the callers", len(grants))
			}
			slices.SortFunc(grants, func(a, b time.Time) int { return a.Compare(b) })
			const window = 250 * time.Millisecond
			bound := capacity + rate*window.Seconds() + tc.slack + jitter
			j := 0
			for i := range grants {
				for grants[i].Sub(grants[j]) > window {
					j++
				}
				if n := i - j + 1; float64(n) > bound {
					t.Fatalf("%d grants within %v ending at +%v, bound %.1f", n, window, grants[i].Sub(start), bound)
				}
			}
		})
	}
}

// Pre-acquired tokens serve later calls without a database round trip and
// are dropped by Feedback.
func TestPGLocalBatch(t *testing.T) {
	p, db := newPG(t, Options{}, connector.BucketSpec{Key: "a", Capacity: 50, RatePerSec: 0.01})
	if w := acquire(t, p, 1, "a"); w != 0 {
		t.Fatalf("wait %v", w)
	}
	// Default batch: 10% of 50 = 5 tokens taken ahead.
	if r := readBucket(t, db, "a"); r.tokens < 43.99 || r.tokens > 44.01 {
		t.Fatalf("database tokens after first acquire = %v, want 44", r.tokens)
	}
	for range 5 {
		if w := acquire(t, p, 1, "a"); w != 0 {
			t.Fatalf("local acquire waited %v", w)
		}
	}
	if r := readBucket(t, db, "a"); r.tokens < 43.99 || r.tokens > 44.01 {
		t.Fatalf("local acquisitions touched the database: %v", r.tokens)
	}
	acquire(t, p, 1, "a") // cache empty: database again, refills the batch
	if r := readBucket(t, db, "a"); r.tokens < 37.99 || r.tokens > 38.01 {
		t.Fatalf("database tokens = %v, want 38", r.tokens)
	}
	if err := p.Feedback(context.Background(), "a", connector.Feedback{Throttled: true}); err != nil {
		t.Fatal(err)
	}
	if w := acquire(t, p, 1, "a"); w == 0 {
		t.Fatal("pre-acquired tokens survived a throttle")
	}
}
