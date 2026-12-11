// Package testkit holds test-only scaffolding shared across packages: a
// controllable clock, deterministic id sources, a throwaway PostgreSQL
// database per test, and trivial limiter and token implementations. Nothing
// here is linked into the conduitd or conduitctl binaries.
package testkit

import (
	"context"
	"sort"
	"sync"
	"time"
)

// FakeClock is a manually advanced clock.
//
// In manual mode Sleep blocks until Advance moves time past the sleeper's
// deadline. In auto-advance mode Sleep moves time forward by d and returns
// immediately, which suits single-goroutine simulations.
type FakeClock struct {
	mu      sync.Mutex
	now     time.Time
	auto    bool
	waiters []*waiter
	changed chan struct{}
}

type waiter struct {
	until time.Time
	done  chan struct{}
}

// Epoch is the default start time of fake clocks.
var Epoch = time.Date(2026, 1, 5, 9, 0, 0, 0, time.UTC)

// NewFakeClock returns a manual clock at start (Epoch when zero).
func NewFakeClock(start time.Time) *FakeClock {
	if start.IsZero() {
		start = Epoch
	}
	return &FakeClock{now: start, changed: make(chan struct{})}
}

// SetAutoAdvance switches auto-advance mode.
func (c *FakeClock) SetAutoAdvance(on bool) {
	c.mu.Lock()
	c.auto = on
	c.mu.Unlock()
}

// Now implements clock.Clock.
func (c *FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Sleep implements clock.Clock.
func (c *FakeClock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d <= 0 {
		return nil
	}
	c.mu.Lock()
	if c.auto {
		c.setLocked(c.now.Add(d))
		c.mu.Unlock()
		return nil
	}
	w := &waiter{until: c.now.Add(d), done: make(chan struct{})}
	c.waiters = append(c.waiters, w)
	c.notifyLocked()
	c.mu.Unlock()
	select {
	case <-w.done:
		return nil
	case <-ctx.Done():
		c.mu.Lock()
		for i, x := range c.waiters {
			if x == w {
				c.waiters = append(c.waiters[:i], c.waiters[i+1:]...)
				break
			}
		}
		c.mu.Unlock()
		return ctx.Err()
	}
}

// Advance moves time forward by d and wakes due sleepers.
func (c *FakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.setLocked(c.now.Add(d))
	c.mu.Unlock()
}

// Set moves time to t (never backwards) and wakes due sleepers.
func (c *FakeClock) Set(t time.Time) {
	c.mu.Lock()
	if t.After(c.now) {
		c.setLocked(t)
	}
	c.mu.Unlock()
}

func (c *FakeClock) setLocked(t time.Time) {
	c.now = t
	kept := c.waiters[:0]
	for _, w := range c.waiters {
		if !w.until.After(t) {
			close(w.done)
		} else {
			kept = append(kept, w)
		}
	}
	c.waiters = kept
	c.notifyLocked()
}

func (c *FakeClock) notifyLocked() {
	close(c.changed)
	c.changed = make(chan struct{})
}

// Sleepers returns the number of goroutines blocked in Sleep.
func (c *FakeClock) Sleepers() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.waiters)
}

// NextWake returns the earliest sleeper deadline.
func (c *FakeClock) NextWake() (time.Time, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.waiters) == 0 {
		return time.Time{}, false
	}
	ws := make([]time.Time, len(c.waiters))
	for i, w := range c.waiters {
		ws[i] = w.until
	}
	sort.Slice(ws, func(i, j int) bool { return ws[i].Before(ws[j]) })
	return ws[0], true
}

// WaitForSleepers blocks until at least n goroutines are sleeping or ctx ends.
func (c *FakeClock) WaitForSleepers(ctx context.Context, n int) error {
	for {
		c.mu.Lock()
		if len(c.waiters) >= n {
			c.mu.Unlock()
			return nil
		}
		ch := c.changed
		c.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
