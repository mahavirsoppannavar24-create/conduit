// Package capture runs the capture side of the engine: fetch workers that
// turn coalesced hints into authoritative snapshots, incremental pollers,
// the logical-replication (CDC) runner, and the backpressure gate that pauses
// ingestion when entity work accumulates.
//
// Every runner commits what it captured together with the evidence of
// capture in one transaction: fetch completion, cursor position, or CDC
// position. A crash between reading from a source and that commit leaves the
// old position in place, so the next holder reads the same changes again and
// intake discards what it already has (by version and content).
package capture

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/store"
)

// jitter is a goroutine-safe wrapper around an injected random source. The
// source is injected so simulations reproduce retry schedules from a seed.
type jitter struct {
	mu sync.Mutex
	r  *rand.Rand
}

func newJitter(r *rand.Rand, clk clock.Clock) *jitter {
	if r == nil {
		seed := uint64(clk.Now().UnixNano())
		r = rand.New(rand.NewPCG(seed, seed^0x6a09e667f3bcc909))
	}
	return &jitter{r: r}
}

// backoff returns min(max, base*2^(attempt-1)) scaled by a uniform factor in
// [0.8, 1.2], and never less than retryAfter (the provider's requested wait).
func (j *jitter) backoff(attempt int, base, max, retryAfter time.Duration) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	if base <= 0 {
		base = time.Second
	}
	d := base
	for i := 1; i < attempt && d < max; i++ {
		d *= 2
	}
	if max > 0 && d > max {
		d = max
	}
	j.mu.Lock()
	f := 0.8 + 0.4*j.r.Float64()
	j.mu.Unlock()
	d = time.Duration(float64(d) * f)
	if retryAfter > d {
		d = retryAfter
	}
	return d
}

// OperationRequester submits long-running operations (reconciliation) to
// the operations queue. The composition wires it to store.Ops.
type OperationRequester interface {
	RequestOperation(ctx context.Context, op *store.Operation) error
}

// writeDeadLetter records d in its own capture transaction.
func writeDeadLetter(ctx context.Context, st store.Store, d *store.DeadLetter) error {
	return st.WithIntake(ctx, func(tx store.IntakeTx) error { return tx.DeadLetter(d) })
}

// releaseTimeout bounds best-effort lease releases during shutdown.
const releaseTimeout = 5 * time.Second

func logger(l *slog.Logger) *slog.Logger {
	if l == nil {
		return slog.New(slog.DiscardHandler)
	}
	return l
}

func requestTimeout(f func(string) time.Duration, conn string) time.Duration {
	if f != nil {
		if d := f(conn); d > 0 {
			return d
		}
	}
	return 30 * time.Second
}

// retryableRead reports whether a read error may succeed on retry without
// operator action. Reads are never "uncertain" in the write sense: an
// unclassified or uncertain read failure is retried.
func retryableRead(err error) bool {
	switch connector.ClassOf(err) {
	case connector.ClassRetryable, connector.ClassUncertain:
		return true
	}
	return false
}
