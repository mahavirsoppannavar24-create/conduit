package ratelimit

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/testkit"
)

var t0 = time.Date(2026, 1, 5, 9, 0, 0, 0, time.UTC)

func newMem(t *testing.T, specs ...connector.BucketSpec) (*Memory, *testkit.FakeClock) {
	t.Helper()
	clk := testkit.NewFakeClock(t0)
	m := NewMemory(clk, Options{RecoverInterval: 10 * time.Second})
	if err := m.Ensure(context.Background(), specs); err != nil {
		t.Fatal(err)
	}
	return m, clk
}

func acquire(t *testing.T, l connector.Limiter, n int, keys ...string) time.Duration {
	t.Helper()
	w, err := l.Acquire(context.Background(), keys, n)
	if err != nil {
		t.Fatalf("acquire %v: %v", keys, err)
	}
	return w
}

// drain takes single tokens until refused and returns how many were granted.
func drain(t *testing.T, l connector.Limiter, keys ...string) int {
	t.Helper()
	for i := 0; ; i++ {
		if acquire(t, l, 1, keys...) > 0 {
			return i
		}
		if i > 10000 {
			t.Fatal("bucket never empties")
		}
	}
}

func f64(v float64) *float64 { return &v }

func TestMemoryBurstAndRefill(t *testing.T) {
	m, clk := newMem(t, connector.BucketSpec{Key: "a", Capacity: 5, RatePerSec: 2})
	for i := range 5 {
		if w := acquire(t, m, 1, "a"); w != 0 {
			t.Fatalf("burst acquisition %d waited %v", i, w)
		}
	}
	if w := acquire(t, m, 1, "a"); w != 500*time.Millisecond {
		t.Fatalf("empty bucket wait = %v, want 500ms", w)
	}
	if w := acquire(t, m, 2, "a"); w != time.Second {
		t.Fatalf("wait for 2 = %v, want 1s", w)
	}
	clk.Advance(250 * time.Millisecond)
	if w := acquire(t, m, 1, "a"); w != 250*time.Millisecond {
		t.Fatalf("wait after 250ms = %v", w)
	}
	clk.Advance(250 * time.Millisecond)
	if w := acquire(t, m, 1, "a"); w != 0 {
		t.Fatalf("refilled token refused: %v", w)
	}
	// Refill never exceeds capacity.
	clk.Advance(time.Hour)
	if got := drain(t, m, "a"); got != 5 {
		t.Fatalf("after a long idle period %d tokens granted, want capacity 5", got)
	}
	// n == 0 and no keys are no-ops.
	if w := acquire(t, m, 0, "a"); w != 0 {
		t.Fatalf("n=0 waited %v", w)
	}
	if w := acquire(t, m, 3); w != 0 {
		t.Fatalf("no keys waited %v", w)
	}
}

func TestMemoryErrors(t *testing.T) {
	m, _ := newMem(t, connector.BucketSpec{Key: "a", Capacity: 5, RatePerSec: 1})
	ctx := context.Background()
	if _, err := m.Acquire(ctx, []string{"a", "nope"}, 1); !errors.Is(err, ErrUnknownBucket) {
		t.Fatalf("unknown key: %v", err)
	}
	if _, err := m.Acquire(ctx, []string{"a"}, 6); !errors.Is(err, ErrInvalid) {
		t.Fatalf("n above capacity: %v", err)
	}
	if _, err := m.Acquire(ctx, []string{"a"}, -1); !errors.Is(err, ErrInvalid) {
		t.Fatalf("negative n: %v", err)
	}
	if err := m.Feedback(ctx, "nope", connector.Feedback{Throttled: true}); !errors.Is(err, ErrUnknownBucket) {
		t.Fatalf("feedback for unknown key: %v", err)
	}
	for _, bad := range []connector.BucketSpec{{Capacity: 1, RatePerSec: 1}, {Key: "x", RatePerSec: 1},
		{Key: "x", Capacity: 1}, {Key: "x", Capacity: -1, RatePerSec: 1}} {
		if err := m.Ensure(ctx, []connector.BucketSpec{bad}); !errors.Is(err, ErrInvalid) {
			t.Fatalf("Ensure(%+v) = %v", bad, err)
		}
	}
	// The unknown-key error took nothing from "a".
	if got := drain(t, m, "a"); got != 5 {
		t.Fatalf("tokens after failed calls = %d", got)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := m.Acquire(cctx, []string{"a"}, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled acquire: %v", err)
	}
}

// A throttle halves the factor (capacity and rate), empties the bucket and
// pauses it; the factor recovers by 0.1 per RecoverInterval.
func TestMemoryThrottleAndRecovery(t *testing.T) {
	m, clk := newMem(t, connector.BucketSpec{Key: "a", Capacity: 10, RatePerSec: 10})
	ctx := context.Background()
	if err := m.Feedback(ctx, "a", connector.Feedback{Throttled: true, RetryAfter: 3 * time.Second}); err != nil {
		t.Fatal(err)
	}
	if w := acquire(t, m, 1, "a"); w != 3*time.Second {
		t.Fatalf("paused wait = %v, want the 3s Retry-After", w)
	}
	clk.Advance(3 * time.Second)
	// factor 0.5: 3s * 10/s * 0.5 = 15 tokens, capped at 10 * 0.5 = 5.
	if got := drain(t, m, "a"); got != 5 {
		t.Fatalf("granted %d after the pause, want halved capacity 5", got)
	}
	if w := acquire(t, m, 1, "a"); w != 200*time.Millisecond {
		t.Fatalf("wait at halved rate = %v, want 200ms", w)
	}
	// Without Retry-After the pause is one second.
	if err := m.Feedback(ctx, "a", connector.Feedback{Throttled: true}); err != nil {
		t.Fatal(err)
	}
	if w := acquire(t, m, 1, "a"); w != time.Second {
		t.Fatalf("default pause = %v", w)
	}
	// factor 0.25; n above the scaled capacity waits for recovery steps:
	// 4 tokens need factor 0.4, two steps (20s) after the throttle.
	if w := acquire(t, m, 4, "a"); w != 20*time.Second {
		t.Fatalf("wait for 4 tokens at factor 0.25 = %v, want 20s", w)
	}
	// Repeated throttles bottom out at 0.1.
	for range 5 {
		if err := m.Feedback(ctx, "a", connector.Feedback{Throttled: true}); err != nil {
			t.Fatal(err)
		}
	}
	clk.Advance(9 * time.Second) // within the first recovery step: factor 0.1
	if got := drain(t, m, "a"); got != 1 {
		t.Fatalf("granted %d at factor 0.1, want 1", got)
	}
	// 0.1 -> 1.0 takes nine steps.
	clk.Advance(81 * time.Second)
	if got := drain(t, m, "a"); got != 10 {
		t.Fatalf("granted %d after full recovery, want 10", got)
	}
	clk.Advance(time.Second)
	if got := drain(t, m, "a"); got != 10 {
		t.Fatalf("rate after recovery: %d tokens in 1s, want 10", got)
	}
}

func TestMemoryRemainingAndReset(t *testing.T) {
	m, clk := newMem(t, connector.BucketSpec{Key: "a", Capacity: 10, RatePerSec: 1})
	ctx := context.Background()
	if err := m.Feedback(ctx, "a", connector.Feedback{Remaining: f64(3)}); err != nil {
		t.Fatal(err)
	}
	if got := drain(t, m, "a"); got != 3 {
		t.Fatalf("granted %d after Remaining=3", got)
	}
	// Remaining above the local count never adds tokens.
	if err := m.Feedback(ctx, "a", connector.Feedback{Remaining: f64(100)}); err != nil {
		t.Fatal(err)
	}
	if w := acquire(t, m, 1, "a"); w == 0 {
		t.Fatal("Remaining above local tokens added tokens")
	}
	clk.Advance(5 * time.Second)
	if err := m.Feedback(ctx, "a", connector.Feedback{Remaining: f64(0), ResetAt: clk.Now().Add(40 * time.Second)}); err != nil {
		t.Fatal(err)
	}
	if w := acquire(t, m, 1, "a"); w != 40*time.Second {
		t.Fatalf("wait until reset = %v, want 40s", w)
	}
	// A reset in the past does not pause.
	clk.Advance(40 * time.Second)
	if err := m.Feedback(ctx, "a", connector.Feedback{Remaining: f64(0), ResetAt: clk.Now().Add(-time.Second)}); err != nil {
		t.Fatal(err)
	}
	if w := acquire(t, m, 1, "a"); w != time.Second {
		t.Fatalf("wait after past reset = %v, want refill time 1s", w)
	}
}

// Multi-key acquisitions are all-or-nothing.
func TestMemoryMultiKeyAllOrNothing(t *testing.T) {
	m, clk := newMem(t, connector.BucketSpec{Key: "burst", Capacity: 10, RatePerSec: 10},
		connector.BucketSpec{Key: "search", Capacity: 2, RatePerSec: 1})
	if got := drain(t, m, "burst", "search"); got != 2 {
		t.Fatalf("granted %d against both buckets, want 2 (search capacity)", got)
	}
	// The refused third call took nothing from burst.
	if got := drain(t, m, "burst"); got != 8 {
		t.Fatalf("burst tokens left = %d, want 8", got)
	}
	clk.Advance(time.Second)
	if w := acquire(t, m, 1, "search", "burst", "search"); w != 0 {
		t.Fatalf("duplicated keys: %v", w)
	}
	if got := drain(t, m, "search"); got != 0 {
		t.Fatalf("duplicate key charged twice? search left %d", got)
	}
	if got := drain(t, m, "burst"); got != 9 {
		t.Fatalf("burst left %d, want 9", got)
	}
}

func TestMemoryEnsureUpdates(t *testing.T) {
	m, clk := newMem(t, connector.BucketSpec{Key: "a", Capacity: 10, RatePerSec: 1})
	ctx := context.Background()
	if err := m.Feedback(ctx, "a", connector.Feedback{Throttled: true}); err != nil {
		t.Fatal(err)
	}
	if err := m.Ensure(ctx, []connector.BucketSpec{{Key: "a", Capacity: 4, RatePerSec: 4},
		{Key: "b", Capacity: 3, RatePerSec: 1}}); err != nil {
		t.Fatal(err)
	}
	if got := drain(t, m, "b"); got != 3 {
		t.Fatalf("new bucket holds %d, want full 3", got)
	}
	clk.Advance(5 * time.Second)
	// Throttle state survives Ensure: factor 0.5 of the new capacity 4.
	if got := drain(t, m, "a"); got != 2 {
		t.Fatalf("updated bucket granted %d, want 2", got)
	}
}
