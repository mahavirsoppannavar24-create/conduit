// Package clock abstracts wall-clock time so that leases, backoff and
// scheduling can be driven deterministically in tests and simulation.
//
// Production code must obtain time only through a Clock. Lease expiry that
// several processes must agree on is judged by the database clock, not by
// this interface (see internal/store).
package clock

import (
	"context"
	"time"
)

// Clock is the source of time for engine components.
type Clock interface {
	// Now returns the current time.
	Now() time.Time
	// Sleep blocks until d has elapsed or ctx is done. It returns ctx.Err()
	// when the context ends first.
	Sleep(ctx context.Context, d time.Duration) error
}

// Real is the system clock.
type Real struct{}

// Now implements Clock.
func (Real) Now() time.Time { return time.Now() }

// Sleep implements Clock.
func (Real) Sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
