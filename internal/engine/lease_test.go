package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/testkit/fakesys"
)

var errTransient = errors.New("test: database unreachable")

func waitCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func claimOne(e *env, owner string) store.Lease {
	e.t.Helper()
	ls, err := e.spy.ClaimEntities(e.ctx, owner, 1, testTTL)
	if err != nil || len(ls) != 1 {
		e.t.Fatalf("claim by %s: %v, %d leases", owner, err, len(ls))
	}
	return ls[0]
}

// assertNoWritesAfter checks that owner made no store call that reached the
// store and succeeded after mark: every call was either refused before the
// store (injected) or rejected by the fence check.
func assertNoWritesAfter(t *testing.T, e *env, owner string, mark int) []spyCall {
	t.Helper()
	calls := e.spy.callsSince(owner, mark)
	for _, c := range calls {
		if c.reached && !errors.Is(c.err, store.ErrFenced) {
			t.Fatalf("%s called %s after losing its lease (err %v)", owner, c.method, c.err)
		}
		if c.method == "ReleaseEntity" {
			t.Fatalf("%s attempted to release a lease it lost", owner)
		}
	}
	return calls
}

// TestLeaseRenewedDuringLongTurn: a request outlasting the lease TTL keeps
// the lease through background renewal, so no other worker can claim.
func TestLeaseRenewedDuringLongTurn(t *testing.T) {
	e := newEnv(t, envOpts{})
	id := e.seed("Acme", "acme.test")
	ctx := waitCtx(t)
	e.tgtConn.setBeforeApply(func(context.Context, connector.WriteRequest) error {
		for i := 0; i < 4; i++ {
			if err := e.clk.WaitForSleepers(ctx, 1); err != nil {
				return err
			}
			e.clk.Advance(testTTL/3 + time.Second)
			select {
			case <-e.spy.renewed:
			case <-ctx.Done():
				return errors.New("no renewal")
			}
		}
		if ls, err := e.mem.ClaimEntities(ctx, "B", 10, testTTL); err != nil || len(ls) != 0 {
			return fmt.Errorf("lease lost during the request: %v, %d leases", err, len(ls))
		}
		return nil
	})
	l := claimOne(e, "A")
	if err := e.worker("A", nil).Turn(e.ctx, l); err != nil {
		t.Fatal(err)
	}
	e.tgtConn.setBeforeApply(nil)
	if in := e.lastIntent(id); in.State != store.IntentApplied {
		t.Fatalf("%s: %s", in.State, in.LastError)
	}
	e.drive(e.worker("A", nil))
	e.assertConverged(id)
}

// TestTakeoverFencesOutcomeWithoutWrites: A's lease expires while its
// request is in flight (renewals fail), B claims, A's request is applied.
// A must not record the outcome or release; B recovers through verification.
func TestTakeoverFencesOutcomeWithoutWrites(t *testing.T) {
	e := newEnv(t, envOpts{mode: connector.CreateUpsert})
	id := e.seed("Acme", "acme.test")
	var mark int
	var bLease store.Lease
	e.tgtConn.setBeforeApply(func(context.Context, connector.WriteRequest) error {
		e.spy.setRenewErr("A", errTransient)
		e.clk.Advance(testTTL + time.Second)
		bLease = claimOne(e, "B")
		mark = e.spy.mark()
		return nil
	})
	err := e.worker("A", nil).Turn(e.ctx, claimOne(e, "A"))
	if !errors.Is(err, store.ErrFenced) {
		t.Fatalf("turn: %v", err)
	}
	e.tgtConn.setBeforeApply(nil)
	calls := assertNoWritesAfter(t, e, "A", mark)
	fencedTx := 0
	for _, c := range calls {
		if c.method == "WithEntity" && c.reached {
			fencedTx++
		}
	}
	if fencedTx != 1 {
		t.Fatalf("expected exactly one fenced outcome transaction, calls %+v", calls)
	}
	if in := e.lastIntent(id); in.State != store.IntentSending {
		t.Fatalf("intent %s; the fenced outcome must not commit", in.State)
	}
	if len(e.tgt.Live(tgtObject)) != 1 {
		t.Fatal("request was not applied")
	}
	b := e.worker("B", nil)
	if err := b.Turn(e.ctx, bLease); err != nil {
		t.Fatal(err)
	}
	e.drive(b)
	e.assertConverged(id)
	if n := countCalls(e.tgt, fakesys.OpApply); n != 1 {
		t.Fatalf("%d creates; recovery must verify, not resend", n)
	}
}

// TestRenewalFencedCancelsInFlightRequest: a renewal that finds the lease
// taken over cancels the turn's context, interrupting the request; the turn
// then stops without any further store call.
func TestRenewalFencedCancelsInFlightRequest(t *testing.T) {
	e := newEnv(t, envOpts{mode: connector.CreateRequestID})
	id := e.seed("Acme", "acme.test")
	ctx := waitCtx(t)
	entered := make(chan struct{})
	var cause error
	e.tgtConn.setBeforeApply(func(actx context.Context, _ connector.WriteRequest) error {
		close(entered)
		<-actx.Done()
		cause = context.Cause(actx)
		return actx.Err()
	})
	done := make(chan error, 1)
	go func() { done <- e.worker("A", nil).Turn(e.ctx, claimOne(e, "A")) }()
	<-entered
	if err := e.clk.WaitForSleepers(ctx, 1); err != nil {
		t.Fatal(err)
	}
	e.spy.setRenewErr("A", errTransient)
	e.clk.Advance(testTTL + time.Second)
	bLease := claimOne(e, "B")
	mark := e.spy.mark()
	if err := e.clk.WaitForSleepers(ctx, 1); err != nil { // the failed renewal went back to sleep
		t.Fatal(err)
	}
	e.spy.setRenewErr("A", nil)
	e.clk.Advance(testTTL/3 + time.Second)
	select {
	case err := <-done:
		if !errors.Is(err, store.ErrFenced) {
			t.Fatalf("turn: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("turn did not stop after its lease was taken over")
	}
	if !errors.Is(cause, store.ErrFenced) {
		t.Fatalf("request context cause %v", cause)
	}
	calls := assertNoWritesAfter(t, e, "A", mark)
	for _, c := range calls {
		if c.method == "WithEntity" {
			t.Fatalf("fenced turn opened a transaction: %+v", calls)
		}
	}
	e.tgtConn.setBeforeApply(nil)
	b := e.worker("B", nil)
	if err := b.Turn(e.ctx, bLease); err != nil {
		t.Fatal(err)
	}
	e.drive(b)
	e.assertConverged(id)
}

// TestLeaseTooShortEndsTurnWithoutSending: when the remaining lease cannot
// cover RequestTimeout + RenewMargin and renewal fails, nothing is sent and
// the entity is released due now.
func TestLeaseTooShortEndsTurnWithoutSending(t *testing.T) {
	e := newEnv(t, envOpts{})
	id := e.seed("Acme", "acme.test")
	w := e.worker("A", func(p HookPoint, _ store.Lease, _ *store.Intent) error {
		if p == HookAfterFold {
			e.spy.setRenewErr("A", errTransient)
			e.clk.Advance(testTTL - testTimeout - testMargin + time.Second)
		}
		return nil
	})
	if err := w.Turn(e.ctx, claimOne(e, "A")); err != nil {
		t.Fatal(err)
	}
	if n := countCalls(e.tgt, fakesys.OpApply); n != 0 {
		t.Fatalf("sent %d requests without enough lease", n)
	}
	if in := e.lastIntent(id); in.State != store.IntentPlanned || in.Attempts != 0 {
		t.Fatalf("%s attempts %d", in.State, in.Attempts)
	}
	if ls, _ := e.mem.ClaimEntities(e.ctx, "B", 1, testTTL); len(ls) != 1 {
		t.Fatal("entity not released due now")
	}
}

// TestRunConcurrentTurns runs the claim loop with real concurrency and the
// race detector: every entity gets exactly one record and the number of
// leases held at once never exceeds Workers.Entity.
func TestRunConcurrentTurns(t *testing.T) {
	e := newEnv(t, envOpts{mode: connector.CreateRequestID})
	const n = 24
	for i := 0; i < n; i++ {
		e.seed(fmt.Sprintf("Acme %02d", i), fmt.Sprintf("acme%02d.test", i))
	}
	e.tgt.SetFault(failApply(connector.WriteCreate, 5, true, classErr(connector.ClassUncertain, "response lost")))
	w := e.worker("R", nil, func(o *Options) {
		o.Workers.Entity, o.Workers.ClaimBatch, o.Workers.LaneParallelism = 3, 2, 4
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if ents, _ := e.mem.PendingWork(); ents == 0 && len(e.tgt.Live(tgtObject)) == n {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("not converged: %s, %d records", e.mem, len(e.tgt.Live(tgtObject)))
		}
		// Uncertain outcomes wait for the settle delay on the fake clock.
		e.clk.Advance(time.Second)
		time.Sleep(2 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run: %v", err)
	}
	for _, in := range e.mem.AllIntents() {
		if in.State != store.IntentApplied {
			t.Fatalf("intent %s %s", in.ID, in.State)
		}
	}
	e.spy.mu.Lock()
	peak := e.spy.peak["R"]
	e.spy.mu.Unlock()
	if peak > 3 || peak == 0 {
		t.Fatalf("peak concurrent leases %d, limit 3", peak)
	}
}

// TestRunStopsOnCrash: a hook crash inside Run abandons the claim loop.
func TestRunStopsOnCrash(t *testing.T) {
	e := newEnv(t, envOpts{})
	e.seed("Acme", "acme.test")
	w := e.worker("R", func(p HookPoint, _ store.Lease, _ *store.Intent) error {
		if p == HookAfterMarkSending {
			return errCrash
		}
		return nil
	})
	done := make(chan error, 1)
	go func() { done <- w.Run(context.Background()) }()
	select {
	case err := <-done:
		if !errors.Is(err, ErrCrashed) {
			t.Fatalf("run: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run did not stop")
	}
}

func TestNewValidatesOptions(t *testing.T) {
	e := newEnv(t, envOpts{})
	if _, err := New(Options{}); err == nil || !strings.Contains(err.Error(), "Store") || !strings.Contains(err.Error(), "RequestTimeout") {
		t.Fatalf("missing options: %v", err)
	}
	o := e.options("A", nil)
	o.Workers.RenewMargin = config.Duration{D: testTTL}
	if _, err := New(o); err == nil {
		t.Fatal("renew margin >= lease ttl accepted")
	}
	o = e.options("A", nil)
	o.Workers = config.Workers{}
	o.Intents = config.Intents{}
	w, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	if w.o.Workers.LeaseTTL.D != defaultLeaseTTL || w.o.Intents.MaxAttempts != defaultMaxAttempts {
		t.Fatalf("defaults not applied: %+v %+v", w.o.Workers, w.o.Intents)
	}
}

func TestBackoffBoundsAndJitter(t *testing.T) {
	w := newEnv(t, envOpts{}).worker("A", nil)
	for a := 1; a <= 30; a++ {
		nominal := min(time.Second<<min(a-1, 20), 15*time.Minute)
		for i := 0; i < 50; i++ {
			d := w.backoff(a)
			if d < nominal*8/10 || d > nominal*12/10 {
				t.Fatalf("backoff(%d) = %v outside [0.8, 1.2] x %v", a, d, nominal)
			}
		}
	}
}
