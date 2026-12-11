// Package ratelimit implements connector.Limiter: token buckets with AIMD
// throttling shared by every process of a deployment (PG, over
// conduit.rate_buckets) or within one process (Memory, for tests and
// single-process tools).
//
// A bucket holds up to capacity tokens and refills at refill_per_sec. Both
// are scaled by an AIMD factor in [0.1, 1]: a throttle signal halves the
// factor, empties the bucket and pauses it; the factor then recovers by 0.1
// per RecoverInterval since the last throttle. Acquire takes n tokens from
// every requested bucket atomically or from none, and reports how long to
// wait otherwise. PG and Memory share the bucket arithmetic, so they behave
// identically apart from where the state lives and the optional per-process
// pre-acquisition of PG (Options.LocalBatch).
package ratelimit

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/conduitsync/conduit/internal/connector"
)

// Defaults for zero Options fields.
const (
	DefaultRecoverInterval = 30 * time.Second
	DefaultLockTimeout     = 2 * time.Second
	// DefaultLocalBatch is the fraction of a bucket's capacity PG may
	// pre-acquire per process.
	DefaultLocalBatch = 0.1

	// localTTL bounds how long pre-acquired tokens may be used.
	localTTL = time.Second

	minFactor    = 0.1
	recoverStep  = 0.1
	minPause     = time.Second
	minPositive  = time.Millisecond
	tokenEpsilon = 1e-9
)

var (
	// ErrUnknownBucket is returned by Acquire and Feedback for a key that
	// Ensure never created.
	ErrUnknownBucket = errors.New("ratelimit: unknown bucket")
	// ErrInvalid reports an invalid argument (n larger than a bucket's
	// capacity, a negative n, an invalid bucket spec).
	ErrInvalid = errors.New("ratelimit: invalid argument")
)

// Options configure a limiter.
type Options struct {
	// LocalBatch is the fraction of a bucket's capacity a PG limiter may
	// take ahead of demand and serve from process memory for up to one
	// second, saving a database round trip per request. Zero means
	// DefaultLocalBatch; a negative value disables pre-acquisition. Tokens
	// are only pre-acquired while the bucket is unthrottled, and Feedback
	// discards them. Memory ignores it.
	LocalBatch float64
	// RecoverInterval is the time per additive recovery step (+0.1) of the
	// throttle factor. Zero means DefaultRecoverInterval.
	RecoverInterval time.Duration
	// LockTimeout bounds the wait for bucket row locks (PG only); an Acquire
	// that times out returns an error. Zero means DefaultLockTimeout.
	LockTimeout time.Duration
}

func (o Options) withDefaults() Options {
	if o.LocalBatch == 0 {
		o.LocalBatch = DefaultLocalBatch
	}
	if o.LocalBatch < 0 {
		o.LocalBatch = 0
	}
	if o.LocalBatch > 1 {
		o.LocalBatch = 1
	}
	if o.RecoverInterval <= 0 {
		o.RecoverInterval = DefaultRecoverInterval
	}
	if o.LockTimeout <= 0 {
		o.LockTimeout = DefaultLockTimeout
	}
	return o
}

// bucket is the stored state of one bucket. Zero times stand for NULL.
type bucket struct {
	capacity    float64
	rate        float64
	tokens      float64
	factor      float64
	throttledAt time.Time
	pausedUntil time.Time
	updatedAt   time.Time
}

// advance brings b to now: the factor recovers by whole RecoverInterval
// steps (throttledAt moves forward by the steps taken, so no step is
// counted twice), tokens refill at the scaled rate up to the scaled
// capacity, and an elapsed pause is cleared.
func (b *bucket) advance(now time.Time, recoverEvery time.Duration) {
	if b.factor <= 0 || b.factor > 1 {
		b.factor = 1
	}
	if !b.throttledAt.IsZero() {
		if steps := math.Floor(float64(now.Sub(b.throttledAt)) / float64(recoverEvery)); steps > 0 {
			b.factor = math.Min(1, b.factor+recoverStep*steps)
			b.throttledAt = b.throttledAt.Add(time.Duration(steps) * recoverEvery)
		}
		if b.factor >= 1-tokenEpsilon {
			b.factor, b.throttledAt = 1, time.Time{}
		}
	}
	if elapsed := now.Sub(b.updatedAt); elapsed > 0 && !b.updatedAt.IsZero() {
		b.tokens += elapsed.Seconds() * b.rate * b.factor
	}
	b.tokens = math.Max(0, math.Min(b.tokens, b.capacity*b.factor))
	if !b.pausedUntil.IsZero() && !b.pausedUntil.After(now) {
		b.pausedUntil = time.Time{}
	}
	b.updatedAt = now
}

// wait returns how long after now n tokens may be available; zero means
// they are available now. b must be advanced to now.
func (b *bucket) wait(now time.Time, n float64, recoverEvery time.Duration) time.Duration {
	var w time.Duration
	if b.pausedUntil.After(now) {
		w = b.pausedUntil.Sub(now)
	}
	if need := n - b.tokens; need > tokenEpsilon {
		w = max(w, seconds(need/(b.rate*b.factor)))
	}
	if n > b.capacity*b.factor+tokenEpsilon && !b.throttledAt.IsZero() {
		// The scaled capacity cannot hold n until the factor recovers far
		// enough: wait for the recovery step that allows it.
		steps := math.Ceil((n/b.capacity-b.factor)/recoverStep - tokenEpsilon)
		w = max(w, b.throttledAt.Add(time.Duration(steps)*recoverEvery).Sub(now))
	}
	return ceilMillis(w)
}

// ceilMillis rounds a positive wait up to whole milliseconds, so a caller
// sleeping the returned duration never wakes early.
func ceilMillis(w time.Duration) time.Duration {
	if w <= 0 {
		return 0
	}
	if w > time.Duration(math.MaxInt64)-minPositive {
		return w
	}
	return (w + minPositive - 1) / minPositive * minPositive
}

func seconds(s float64) time.Duration {
	if s > float64(math.MaxInt64)/float64(time.Second) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(math.Ceil(s * float64(time.Second)))
}

// feedback applies provider signals to b, which must be advanced to now.
func (b *bucket) feedback(now time.Time, fb connector.Feedback) {
	if fb.Throttled {
		b.factor = math.Max(minFactor, b.factor/2)
		b.tokens = 0
		b.throttledAt = now
		pause := max(fb.RetryAfter, minPause)
		b.pausedUntil = later(b.pausedUntil, now.Add(pause))
	}
	if fb.Remaining != nil {
		b.tokens = math.Max(0, math.Min(b.tokens, *fb.Remaining))
		if *fb.Remaining <= 0 && fb.ResetAt.After(now) {
			b.pausedUntil = later(b.pausedUntil, fb.ResetAt)
		}
	}
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// validate checks an Acquire request and returns the sorted, de-duplicated
// keys.
func validate(keys []string, n int) ([]string, error) {
	if n < 0 {
		return nil, fmt.Errorf("%w: acquire %d tokens", ErrInvalid, n)
	}
	out := slices.Clone(keys)
	slices.Sort(out)
	return slices.Compact(out), nil
}

func checkSpec(s connector.BucketSpec) error {
	if s.Key == "" || !(s.Capacity > 0) || !(s.RatePerSec > 0) || math.IsInf(s.Capacity, 0) || math.IsInf(s.RatePerSec, 0) {
		return fmt.Errorf("%w: bucket spec %+v needs a key and positive finite capacity and rate", ErrInvalid, s)
	}
	return nil
}

// tooBig reports an n that no bucket state can ever grant.
func tooBig(key string, n int, capacity float64) error {
	if float64(n) > capacity+tokenEpsilon {
		return fmt.Errorf("%w: acquire %d tokens from bucket %q of capacity %g", ErrInvalid, n, key, capacity)
	}
	return nil
}
