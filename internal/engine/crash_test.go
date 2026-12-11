package engine

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/testkit/fakesys"
)

// createModes are the target create mechanisms. The lookup-only mode runs
// with lookup lag equal to the settle delay: the boundary of the documented
// guarantee (MaxLag <= SettleDelay in the TLA+ model).
var createModes = []envOpts{
	{mode: connector.CreateUpsert},
	{mode: connector.CreateRequestID},
	{mode: connector.CreateLookup, lookupLag: testSettle},
}

var errCrash = errors.New("injected crash")

// runUntilCrash steps w (advancing the clock when idle) until a hook
// crashes it; it fails the test if the entity quiesces first.
func runUntilCrash(e *env, w *Worker) {
	e.t.Helper()
	for i := 0; i < 100; i++ {
		e.drainFetches()
		n, err := w.Step(e.ctx)
		if errors.Is(err, ErrCrashed) {
			return
		}
		if err != nil {
			e.t.Fatalf("step: %v", err)
		}
		if n > 0 {
			continue
		}
		next, ok := e.mem.NextDue()
		if ents, _ := e.mem.PendingWork(); !ok || ents == 0 {
			e.t.Fatal("hook point never reached")
		}
		if next.After(e.clk.Now()) {
			e.clk.Set(next)
		} else {
			e.clk.Advance(time.Second)
		}
	}
	e.t.Fatal("no crash after 100 steps")
}

// TestCrashAtEveryHookPoint is the crash table of ARCHITECTURE 11.5 for the
// engine rows: worker A dies at a hook point (with and without the
// provider's response being lost), its lease expires, worker B finishes.
// Whatever A committed, the end state is one target record, an APPLIED
// create, a link with a correct shadow and nothing pending.
func TestCrashAtEveryHookPoint(t *testing.T) {
	for _, mo := range createModes {
		for _, point := range AllHookPoints() {
			for _, lost := range []bool{false, true} {
				if point == HookAfterVerifyRead && !lost {
					continue // verification only happens after an uncertain outcome
				}
				name := fmt.Sprintf("%s/%s/lost_response=%v", mo.mode, point, lost)
				t.Run(name, func(t *testing.T) {
					e := newEnv(t, mo)
					id := e.seed("Acme", "acme.test")
					if lost {
						e.tgt.SetFault(failApply(connector.WriteCreate, 1, true, classErr(connector.ClassUncertain, "response lost")))
					}
					crashed := false
					a := e.worker("A", func(p HookPoint, _ store.Lease, _ *store.Intent) error {
						if !crashed && p == point {
							crashed = true
							return errCrash
						}
						return nil
					})
					runUntilCrash(e, a)
					mark := e.spy.mark()
					e.clk.Advance(testTTL + time.Second)
					e.drive(e.worker("B", nil))
					e.assertConverged(id)
					if calls := e.spy.callsSince("A", mark); len(calls) != 0 {
						t.Fatalf("crashed worker kept calling the store: %+v", calls)
					}
					if n := countCalls(e.tgt, fakesys.OpApply); n > 2 {
						t.Fatalf("%d create requests", n)
					}
				})
			}
		}
	}
}

// TestCrashDuringFoldBeforeCommit is row 1 of the crash table: the fold's
// writes roll back and the next holder folds again.
func TestCrashDuringFoldBeforeCommit(t *testing.T) {
	for _, mo := range createModes {
		t.Run(string(mo.mode), func(t *testing.T) {
			e := newEnv(t, mo)
			id := e.seed("Acme", "acme.test")
			e.spy.killDuringNextTx("A")
			if _, err := e.worker("A", nil).Step(e.ctx); !errors.Is(err, errKilled) {
				t.Fatalf("step: %v", err)
			}
			if n := len(e.mem.AllIntents()); n != 0 {
				t.Fatalf("%d intents survived a rolled-back fold", n)
			}
			for _, ent := range e.mem.AllEntities() {
				if ent.AppliedSeq != 0 || ent.Version != 0 {
					t.Fatalf("entity state survived a rolled-back fold: %+v", ent)
				}
			}
			e.clk.Advance(testTTL + time.Second)
			e.drive(e.worker("B", nil))
			e.assertConverged(id)
		})
	}
}

// TestRandomCrashSchedules runs seeded schedules of worker crashes at random
// hook points, lost responses, transient failures, failed lookups and
// identity-marker links arriving through intake at random moments. After
// every crash the lease expires and a fresh worker continues. With the
// provider eventually healthy, the end state must be the converged one.
func TestRandomCrashSchedules(t *testing.T) {
	seeds := 150
	if testing.Short() {
		seeds = 30
	}
	for _, mo := range createModes {
		for seed := 1; seed <= seeds; seed++ {
			t.Run(fmt.Sprintf("%s/seed=%d", mo.mode, seed), func(t *testing.T) {
				randomSchedule(t, mo, uint64(seed))
			})
		}
	}
}

func randomSchedule(t *testing.T, mo envOpts, seed uint64) {
	e := newEnv(t, mo)
	rng := rand.New(rand.NewPCG(seed, 99))
	var mu sync.Mutex
	roll := func(p float64) bool {
		mu.Lock()
		defer mu.Unlock()
		return rng.Float64() < p
	}
	id := e.seed("Acme", "acme.test")
	faulty := true
	e.tgt.SetFault(func(op fakesys.Op, _ string, req *connector.WriteRequest) *fakesys.Fault {
		if !faulty {
			return nil
		}
		switch op {
		case fakesys.OpApply:
			switch {
			case roll(0.3):
				return &fakesys.Fault{Applied: true, Err: classErr(connector.ClassUncertain, "response lost")}
			case roll(0.15):
				return &fakesys.Fault{Err: errors.New("connection reset")}
			case roll(0.15):
				return &fakesys.Fault{Err: classErr(connector.ClassRetryable, "429")}
			}
		case fakesys.OpLookup, fakesys.OpFetch:
			if roll(0.25) {
				return &fakesys.Fault{Err: classErr(connector.ClassRetryable, "read failed")}
			}
		}
		return nil
	})
	edited := false
	var trace []string
	defer func() {
		if t.Failed() {
			t.Logf("seed %d trace: %s", seed, strings.Join(trace, "; "))
		}
	}()
	for gen := 0; gen < 8; gen++ {
		crashed := false
		w := e.worker(fmt.Sprintf("w%d", gen), func(p HookPoint, _ store.Lease, _ *store.Intent) error {
			if !crashed && gen < 6 && roll(0.2) {
				crashed = true
				trace = append(trace, fmt.Sprintf("w%d crash at %s", gen, p))
				return errCrash
			}
			return nil
		}, func(o *Options) { o.Intents.MaxAttempts = 50 })
		for i := 0; i < 60 && !crashed; i++ {
			e.drainFetches()
			if !edited && roll(0.1) {
				// A concurrent source edit forces an update after the create.
				e.crmEdit(id, "domain", "acme.example")
				edited = true
			}
			if e.linkOf(id, "tgt", tgtObject) == nil && roll(0.15) {
				// A webhook delivers our created record; intake links it by marker.
				for _, r := range e.tgt.Live(tgtObject) {
					if r.Data["conduit_id"] == id.String() {
						e.intakeLinkByMarker(id, r)
						trace = append(trace, "intake linked "+r.ID)
						break
					}
				}
			}
			n, err := w.Step(e.ctx)
			if errors.Is(err, ErrCrashed) {
				break
			}
			if err != nil {
				t.Fatalf("step: %v (trace %v)", err, trace)
			}
			if n == 0 {
				next, ok := e.mem.NextDue()
				if ents, _ := e.mem.PendingWork(); !ok || ents == 0 {
					break
				}
				if next.After(e.clk.Now()) {
					e.clk.Set(next)
				} else {
					e.clk.Advance(time.Second)
				}
			}
		}
		if crashed {
			e.clk.Advance(testTTL + time.Second)
		}
	}
	faulty = false
	e.drive(e.worker("final", nil, func(o *Options) { o.Intents.MaxAttempts = 50 }))
	if edited {
		rec := e.tgt.Live(tgtObject)
		if len(rec) != 1 || rec[0].Data["domain"] != "acme.example" {
			t.Fatalf("edit not propagated: %+v (trace %v)", rec, trace)
		}
		// Restore the expected baseline content for the shared assertion.
		e.crmEdit(id, "domain", "acme.test")
		e.drive(e.worker("final2", nil))
	}
	e.assertConverged(id)
}

// TestLookupOnlyDuplicateBeyondSettleIsDetected documents the residual
// window of lookup-only creates (ARCHITECTURE 13, TLA+ IntentProtocolLag):
// when the provider's lookup lags longer than the settle delay plus the
// spacing of two lookups, the resend creates a second record. The engine
// cannot prevent it, but it must detect it: when intake links the first
// record by its marker before the second create's outcome is recorded, the
// outcome is APPLIED with an identity dead letter naming both records.
func TestLookupOnlyDuplicateBeyondSettleIsDetected(t *testing.T) {
	e := newEnv(t, envOpts{mode: connector.CreateLookup, lookupLag: 5 * testSettle})
	id := e.seed("Acme", "acme.test")
	e.tgt.SetFault(failApply(connector.WriteCreate, 1, true, classErr(connector.ClassUncertain, "response lost")))
	var first string
	linked := false
	w := e.worker("w1", func(p HookPoint, _ store.Lease, in *store.Intent) error {
		if p == HookAfterSend && in.Attempts == 2 && !linked {
			linked = true
			for _, r := range e.tgt.Live(tgtObject) {
				if r.ID == first {
					e.intakeLinkByMarker(id, r)
				}
			}
		}
		return nil
	})
	e.step(w)
	first = e.tgt.Live(tgtObject)[0].ID
	e.clk.Advance(testSettle)
	e.step(w)
	if in := e.lastIntent(id); in.LastClass != lastClassVerifyMiss {
		t.Fatalf("first lookup: %s", in.LastClass)
	}
	e.clk.Advance(testSettle)
	e.step(w)
	live := e.tgt.Live(tgtObject)
	if len(live) != 2 {
		t.Fatalf("expected the documented duplicate, target holds %d", len(live))
	}
	in := e.lastIntent(id)
	if in.State != store.IntentApplied || in.Attempts != 2 {
		t.Fatalf("create %s attempts %d", in.State, in.Attempts)
	}
	dls := e.deadLetters(store.DeadIdentity)
	if len(dls) != 1 || dls[0].Class != "duplicate_record" || !strings.Contains(dls[0].Message, first) ||
		!strings.Contains(dls[0].Message, in.ResultExternalID) || in.ResultExternalID == first {
		t.Fatalf("dead letters %+v, result %s", dls, in.ResultExternalID)
	}
	if l := e.linkOf(id, "tgt", tgtObject); l.Key.ExternalID != first {
		t.Fatalf("link points at %s, want the first record %s", l.Key.ExternalID, first)
	}
	e.drive(w)
	if n := countCalls(e.tgt, fakesys.OpApply); n != 2 {
		t.Fatalf("%d creates", n)
	}
}

// TestLookupOnlyDoubleLookupCoversLagUpToTwoSettles: a lag beyond one
// settle delay but within two is covered by the second lookup.
func TestLookupOnlyDoubleLookupCoversLagUpToTwoSettles(t *testing.T) {
	e := newEnv(t, envOpts{mode: connector.CreateLookup, lookupLag: testSettle + testSettle/2})
	id := e.seed("Acme", "acme.test")
	e.tgt.SetFault(failApply(connector.WriteCreate, 1, true, classErr(connector.ClassUncertain, "response lost")))
	w := e.worker("w1", nil)
	e.drive(w)
	e.assertConverged(id)
	if n := countCalls(e.tgt, fakesys.OpApply); n != 1 {
		t.Fatalf("%d creates", n)
	}
}

// TestCreatedRecordLinkedToOtherEntity: verification finds our record, but
// it is already linked to a different entity (an operator linked it). The
// create is APPLIED (it happened) and an identity dead letter is recorded.
func TestCreatedRecordLinkedToOtherEntity(t *testing.T) {
	e := newEnv(t, envOpts{mode: connector.CreateUpsert})
	id := e.seed("Acme", "acme.test")
	e.tgt.SetFault(failApply(connector.WriteCreate, 1, true, classErr(connector.ClassUncertain, "response lost")))
	w := e.worker("w1", nil)
	e.step(w)
	rec := e.tgt.Live(tgtObject)[0]
	other := e.seed("Other", "other.test")
	e.intakeLinkByMarker(other, rec) // wrong entity, as a manual link could do
	e.clk.Advance(testSettle)
	e.drive(w)
	var mine *store.Intent
	for _, in := range e.laneIntents(id) {
		if in.Kind == store.IntentCreate {
			mine = in
		}
	}
	if mine.State != store.IntentApplied || mine.ResultExternalID != rec.ID {
		t.Fatalf("%+v", mine)
	}
	dls := e.deadLetters(store.DeadIdentity)
	if len(dls) != 1 || dls[0].Class != "identity_conflict" || *dls[0].Entity != id {
		t.Fatalf("%+v", dls)
	}
	var m dto.Metric
	if err := w.m.IdentityConflicts.WithLabelValues("tgt", tgtObject).Write(&m); err != nil || m.GetCounter().GetValue() != 1 {
		t.Fatalf("identity conflict metric %v %v", m.GetCounter().GetValue(), err)
	}
}
