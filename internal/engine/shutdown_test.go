package engine

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/testkit/fakesys"
)

// blockingApply makes the target's Apply announce itself and then wait for
// release (or for its context to end, returning the context error as a real
// HTTP connector would). ctxErr reports whether the request's context had
// ended when it returned.
type blockingApply struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
	mu      sync.Mutex
	ctxErr  error
}

func newBlockingApply(e *env) *blockingApply {
	b := &blockingApply{started: make(chan struct{}), release: make(chan struct{})}
	e.tgtConn.setBeforeApply(func(ctx context.Context, _ connector.WriteRequest) error {
		b.once.Do(func() { close(b.started) })
		select {
		case <-b.release:
		case <-ctx.Done():
		}
		b.mu.Lock()
		b.ctxErr = ctx.Err()
		b.mu.Unlock()
		if err := ctx.Err(); err != nil {
			return &connector.Error{Class: connector.ClassUncertain, Connection: "tgt", Op: "apply", Message: "request interrupted", Sent: true, Err: err}
		}
		return nil
	})
	return b
}

func (b *blockingApply) err() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.ctxErr
}

func waitOrFail(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func released(e *env, owner string) bool {
	for _, c := range e.spy.callsSince(owner, 0) {
		if c.method == "ReleaseEntity" && c.reached && c.err == nil {
			return true
		}
	}
	return false
}

// TestRunShutdownLetsInFlightApplyFinish: a shutdown that arrives while a
// create is in flight does not cut the request. Run waits for it, records
// APPLIED (not UNKNOWN), and releases the lease. The lookup-only mode is the
// one where an UNKNOWN create is most expensive to resolve.
func TestRunShutdownLetsInFlightApplyFinish(t *testing.T) {
	e := newEnv(t, envOpts{mode: connector.CreateLookup})
	id := e.seed("Acme", "acme.test")
	var states stateLog
	w := e.worker("R", states.hook)
	b := newBlockingApply(e)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	waitOrFail(t, b.started, "the create to be sent")

	cancel()
	select {
	case err := <-done:
		t.Fatalf("Run returned %v while a request was in flight", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(b.release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after the request finished")
	}

	if err := b.err(); err != nil {
		t.Fatalf("shutdown cancelled the in-flight request: %v", err)
	}
	in := e.lastIntent(id)
	if in.Kind != store.IntentCreate || in.State != store.IntentApplied || in.Attempts != 1 {
		t.Fatalf("create %s after %d attempts, want APPLIED after 1", in.State, in.Attempts)
	}
	for _, s := range states.get() {
		if s == store.IntentUnknown {
			t.Fatalf("intent passed through UNKNOWN: %v", states.get())
		}
	}
	if n := countCalls(e.tgt, fakesys.OpApply); n != 1 {
		t.Fatalf("%d apply calls, want 1", n)
	}
	if l := e.linkOf(id, "tgt", tgtObject); l == nil {
		t.Fatal("created record not linked")
	}
	if !released(e, "R") {
		t.Fatal("lease not released")
	}
	// The draining worker left re-planning after the settlement to the next
	// holder; that holder finds nothing more to do.
	e.tgtConn.setBeforeApply(nil)
	e.drive(e.worker("B", nil))
	e.assertConverged(id)
}

// TestRunShutdownStartsNoNewRequest: once Run's context has ended, a turn
// that has not sent yet does not send. The intent stays PLANNED and the
// entity is released due now for the next holder.
func TestRunShutdownStartsNoNewRequest(t *testing.T) {
	e := newEnv(t, envOpts{})
	id := e.seed("Acme", "acme.test")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := e.worker("R", func(p HookPoint, _ store.Lease, _ *store.Intent) error {
		if p == HookAfterFold {
			cancel() // shutdown between planning and sending
		}
		return nil
	})
	if err := w.Run(ctx); err != nil {
		t.Fatalf("run: %v", err)
	}
	if n := countCalls(e.tgt, fakesys.OpApply); n != 0 {
		t.Fatalf("%d requests sent after shutdown began", n)
	}
	if in := e.lastIntent(id); in.State != store.IntentPlanned || in.Attempts != 0 {
		t.Fatalf("intent %s after %d attempts, want PLANNED and unsent", in.State, in.Attempts)
	}
	if ls, _ := e.mem.ClaimEntities(e.ctx, "B", 1, testTTL); len(ls) != 1 {
		t.Fatal("entity not released due now")
	}
}

// TestRunDrainTimeoutInterruptsAndRecordsUnknown: a request that outlives
// DrainTimeout is interrupted; its outcome is recorded UNKNOWN (never failed,
// never left SENDING) and the lease is released, so the next holder does not
// wait for the lease to expire.
func TestRunDrainTimeoutInterruptsAndRecordsUnknown(t *testing.T) {
	e := newEnv(t, envOpts{mode: connector.CreateRequestID})
	id := e.seed("Acme", "acme.test")
	w := e.worker("R", nil, func(o *Options) { o.DrainTimeout = 5 * time.Second })
	b := newBlockingApply(e)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	waitOrFail(t, b.started, "the create to be sent")
	cancel()

	// The drain deadline runs on the worker's clock. Advancing in small
	// steps reaches it without overtaking the lease's renewal interval.
	deadline := time.Now().Add(10 * time.Second)
	var runErr error
wait:
	for {
		select {
		case runErr = <-done:
			break wait
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("Run did not return after the drain timeout")
		}
		e.clk.Advance(500 * time.Millisecond)
		time.Sleep(2 * time.Millisecond)
	}
	if runErr != nil {
		t.Fatalf("run: %v", runErr)
	}
	if err := b.err(); !errors.Is(err, context.Canceled) {
		t.Fatalf("request context error %v, want cancellation at the drain deadline", err)
	}
	in := e.lastIntent(id)
	if in.State != store.IntentUnknown {
		t.Fatalf("interrupted create is %s, want UNKNOWN", in.State)
	}
	if !released(e, "R") {
		t.Fatal("lease not released after the drain timeout")
	}
}

// TestNewDrainTimeoutDefaultAndValidation: a negative drain timeout is
// rejected; zero means the default.
func TestNewDrainTimeoutDefaultAndValidation(t *testing.T) {
	e := newEnv(t, envOpts{})
	o := e.options("A", nil)
	o.DrainTimeout = -time.Second
	if _, err := New(o); err == nil {
		t.Fatal("negative drain timeout accepted")
	}
	if w := e.worker("A", nil); w.o.DrainTimeout != defaultDrainTimeout {
		t.Fatalf("drain timeout %s, want default %s", w.o.DrainTimeout, defaultDrainTimeout)
	}
}

// ---- apply lag ----

func applyLag(t *testing.T, w *Worker) (count uint64, sum float64) {
	t.Helper()
	var d dto.Metric
	if err := w.m.EventApplyLagSec.Write(&d); err != nil {
		t.Fatal(err)
	}
	return d.GetHistogram().GetSampleCount(), d.GetHistogram().GetSampleSum()
}

// appliedEvents counts stored events at or below their entity's AppliedSeq.
func appliedEvents(e *env) int {
	applied := map[store.EntityID]int64{}
	for _, ent := range e.mem.AllEntities() {
		applied[ent.ID] = ent.AppliedSeq
	}
	n := 0
	for _, ev := range e.mem.AllEvents() {
		if ev.Seq <= applied[ev.Entity] {
			n++
		}
	}
	return n
}

// TestEventApplyLagObservedPerAppliedEvent: conduit_event_apply_lag_seconds
// gets one sample per event whose application committed, measuring capture
// to commit on the worker's clock, and none for a fold that did not commit.
func TestEventApplyLagObservedPerAppliedEvent(t *testing.T) {
	e := newEnv(t, envOpts{})
	id := e.seed("Acme", "acme.test")
	w := e.worker("A", nil)

	// A fold that rolls back applies nothing and reports nothing.
	e.spy.killDuringNextTx("A")
	if err := w.Turn(e.ctx, claimOne(e, "A")); err == nil {
		t.Fatal("turn on a killed store succeeded")
	}
	if n, _ := applyLag(t, w); n != 0 {
		t.Fatalf("%d lag samples after a rolled-back fold", n)
	}
	if got := appliedEvents(e); got != 0 {
		t.Fatalf("%d events applied by a rolled-back fold", got)
	}

	// The killed holder's lease expires; another worker applies the event
	// 7 s after its capture plus the lease TTL.
	e.clk.Advance(testTTL + 7*time.Second)
	b := e.worker("B", nil)
	if err := b.Turn(e.ctx, claimOne(e, "B")); err != nil {
		t.Fatal(err)
	}
	// The turn also applies the verification observation it appended after
	// the create, at the same (fake) instant: lag zero.
	n, sum := applyLag(t, b)
	if int(n) != appliedEvents(e) || n < 1 {
		t.Fatalf("%d lag samples, %d applied events", n, appliedEvents(e))
	}
	if want := (testTTL + 7*time.Second).Seconds(); sum != want {
		t.Fatalf("summed lag %v s, want %v s (the seed event's)", sum, want)
	}

	// Further source edits and the engine's own verification events: the
	// sample count tracks the applied events exactly.
	e.crmEdit(id, "name", "Acme Corp")
	e.crmEdit(id, "domain", "acme.example")
	e.clk.Advance(3 * time.Second)
	e.drive(b)
	if n, _ := applyLag(t, b); int(n) != appliedEvents(e) {
		t.Fatalf("%d lag samples, %d applied events", n, appliedEvents(e))
	}
	if got := appliedEvents(e); got < 3 {
		t.Fatalf("only %d events applied", got)
	}
}
