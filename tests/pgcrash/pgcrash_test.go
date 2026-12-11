// Package pgcrash runs the engine against PostgreSQL with injected process
// crashes. The target and source systems are simulations (fakesys); the
// store, engine, reducer, intake and fetcher are the real ones. Lease expiry
// is judged by the database clock, so leases are short (300ms) and the
// tests sleep in real time.
package pgcrash

import (
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/engine"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/testkit/fakesys"
	"github.com/conduitsync/conduit/tests/internal/pgharness"
)

var (
	flagIterations = flag.Int("pgcrash.iterations", 4, "edit rounds per create mode in TestConcurrentWorkersWithCrashes")
	flagEntities   = flag.Int("pgcrash.entities", 12, "entities per create mode in TestConcurrentWorkersWithCrashes")
)

var errCrash = errors.New("pgcrash: injected crash")

type modeCase struct {
	mode connector.CreateIdempotency
	lag  bool // lookup visibility lag equal to the settle delay
}

// The lookup-only mode runs with lookup lag equal to the settle delay: the
// boundary of the documented guarantee.
var modes = []modeCase{
	{mode: connector.CreateUpsert},
	{mode: connector.CreateRequestID},
	{mode: connector.CreateLookup, lag: true},
}

func newEnv(t *testing.T, mc modeCase) *pgharness.Env {
	o := pgharness.Options{Mode: mc.mode, Timing: pgharness.ShortTiming()}
	if mc.lag {
		o.LookupLag = o.Timing.Settle
	}
	return pgharness.New(t, o)
}

// lostResponse makes the first n create requests apply and then lose the
// response (the provider holds the record, the caller sees Uncertain).
func lostResponse(n int) fakesys.FaultFunc {
	var mu sync.Mutex
	return func(op fakesys.Op, _ string, req *connector.WriteRequest) *fakesys.Fault {
		if op != fakesys.OpApply || req == nil || req.Kind != connector.WriteCreate {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		if n == 0 {
			return nil
		}
		n--
		return &fakesys.Fault{Applied: true, Err: &connector.Error{Class: connector.ClassUncertain, Connection: "tgt",
			Op: "create", Sent: true, Message: "simulated lost response"}}
	}
}

// runUntilCrash steps w until its hook aborts a turn.
func runUntilCrash(t *testing.T, e *pgharness.Env, w *engine.Worker) {
	t.Helper()
	f := e.Fetcher("fetch-a")
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := f.Step(e.Ctx); err != nil && !pgharness.Transient(err) {
			t.Fatalf("fetch step: %v", err)
		}
		n, err := w.Step(e.Ctx)
		if errors.Is(err, engine.ErrCrashed) {
			return
		}
		if pgharness.Transient(err) {
			continue
		}
		if err != nil {
			t.Fatalf("step: %v", err)
		}
		if n == 0 {
			p, err := e.Pending()
			if err != nil {
				t.Fatal(err)
			}
			if p.Zero() {
				t.Fatal("hook point never reached: the entity quiesced first")
			}
			time.Sleep(e.Timing.IdlePoll)
		}
	}
	t.Fatal("no crash within 15s")
}

// TestCrashAtEveryHookPoint: for every hook point and every create mode,
// worker A dies at the hook point (with and without the create's response
// being lost), its lease expires in the database, worker B finishes. The
// effect must be exactly once: one target record, one APPLIED create, a
// link with the record's values, nothing pending.
func TestCrashAtEveryHookPoint(t *testing.T) {
	for _, mc := range modes {
		for _, point := range engine.AllHookPoints() {
			for _, lost := range []bool{false, true} {
				if point == engine.HookAfterVerifyRead && !lost {
					continue // verification only follows an uncertain outcome
				}
				t.Run(fmt.Sprintf("%s/%s/lost_response=%v", mc.mode, point, lost), func(t *testing.T) {
					t.Parallel()
					e := newEnv(t, mc)
					if lost {
						e.Tgt.SetFault(lostResponse(1))
					}
					id := e.Seed("Acme", "acme.test")
					var crashed atomic.Bool
					a := e.Worker("A", func(p engine.HookPoint, _ store.Lease, _ *store.Intent) error {
						if p == point && crashed.CompareAndSwap(false, true) {
							return errCrash
						}
						return nil
					})
					runUntilCrash(t, e, a)
					// A's lease is still held; wait for the database to see it
					// expire.
					time.Sleep(e.Timing.LeaseTTL + 50*time.Millisecond)
					if err := e.Drive(e.Worker("B", nil), e.Fetcher("fetch-b"), 20*time.Second); err != nil {
						t.Fatal(err)
					}
					if err := e.Check([]store.EntityID{id}); err != nil {
						t.Fatal(err)
					}
					if n := e.CreateCalls(); n > 2 {
						t.Fatalf("%d create requests for one entity", n)
					}
				})
			}
		}
	}
}

// TestConcurrentWorkersWithCrashes: several workers contend for the same
// entities while source edits keep arriving; workers crash at random hook
// points (a fresh worker replaces each), creates and updates randomly lose
// their responses or fail transiently. After the chaos stops and the
// system quiesces, every entity has exactly one target record holding its
// canonical values.
func TestConcurrentWorkersWithCrashes(t *testing.T) {
	for _, mc := range modes {
		t.Run(string(mc.mode), func(t *testing.T) {
			t.Parallel()
			runContention(t, newEnv(t, mc), *flagEntities, *flagIterations)
		})
	}
}

func runContention(t *testing.T, e *pgharness.Env, entities, iterations int) {
	var (
		mu     sync.Mutex
		rng    = rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 3))
		chaos  atomic.Bool
		crashN atomic.Int64
	)
	roll := func() float64 {
		mu.Lock()
		defer mu.Unlock()
		return rng.Float64()
	}
	chaos.Store(true)
	e.Tgt.SetFault(func(op fakesys.Op, _ string, req *connector.WriteRequest) *fakesys.Fault {
		if !chaos.Load() || op != fakesys.OpApply || req == nil {
			return nil
		}
		switch r := roll(); {
		case r < 0.10:
			return &fakesys.Fault{Applied: true, Err: &connector.Error{Class: connector.ClassUncertain, Connection: "tgt",
				Op: string(req.Kind), Sent: true, Message: "simulated lost response"}}
		case r < 0.15:
			return &fakesys.Fault{Err: &connector.Error{Class: connector.ClassRetryable, Connection: "tgt",
				Op: string(req.Kind), Sent: true, Message: "simulated 503"}}
		}
		return nil
	})
	hook := func(engine.HookPoint, store.Lease, *store.Intent) error {
		if chaos.Load() && roll() < 0.04 {
			crashN.Add(1)
			return errCrash
		}
		return nil
	}

	ids := make([]store.EntityID, entities)
	for i := range ids {
		ids[i] = e.Seed(fmt.Sprintf("Client-%d", i), fmt.Sprintf("c%d.test", i))
	}

	stop := make(chan struct{})
	errc := make(chan error, 8)
	var wg sync.WaitGroup
	const workers = 4
	var gen atomic.Int64
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := e.Worker(fmt.Sprintf("w%d", gen.Add(1)), hook)
			f := e.Fetcher(fmt.Sprintf("f%d", gen.Add(1)))
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := f.Step(e.Ctx); err != nil && !pgharness.Transient(err) {
					errc <- fmt.Errorf("fetch step: %w", err)
					return
				}
				n, err := w.Step(e.Ctx)
				if errors.Is(err, engine.ErrCrashed) {
					// The process dies with its leases held; a new one
					// (new owner) takes its place.
					w = e.Worker(fmt.Sprintf("w%d", gen.Add(1)), hook)
					continue
				}
				if pgharness.Transient(err) {
					continue
				}
				if err != nil {
					errc <- fmt.Errorf("engine step: %w", err)
					return
				}
				if n == 0 {
					time.Sleep(e.Timing.IdlePoll)
				}
			}
		}()
	}

	for it := 0; it < iterations; it++ {
		for i, id := range ids {
			if roll() < 0.5 {
				if err := e.EditCRM(id, "domain", fmt.Sprintf("c%d-r%d.test", i, it)); err != nil {
					t.Fatal(err)
				}
			}
			if roll() < 0.3 {
				if err := e.EditCRM(id, "name", fmt.Sprintf("Client-%d-r%d", i, it)); err != nil {
					t.Fatal(err)
				}
			}
		}
		time.Sleep(time.Duration(100+int(roll()*300)) * time.Millisecond)
	}
	chaos.Store(false)

	deadline := time.Now().Add(60 * time.Second)
	for {
		select {
		case err := <-errc:
			close(stop)
			wg.Wait()
			t.Fatal(err)
		default:
		}
		p, err := e.Pending()
		if err != nil {
			t.Fatal(err)
		}
		if p.Zero() {
			break
		}
		if time.Now().After(deadline) {
			close(stop)
			wg.Wait()
			t.Fatalf("no quiescence within 60s: %+v", p)
		}
		time.Sleep(50 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	if err := e.Check(ids); err != nil {
		t.Fatal(err)
	}
	// The canonical state is the source's last word (name and domain are
	// inbound-only from the CRM).
	for _, id := range ids {
		snap, err := e.Store.Entity(e.Ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		for _, l := range snap.Links {
			if l.Key.Connection != "crm" {
				continue
			}
			rec, ok := e.CRM.Get(pgharness.CRMObject, l.Key.ExternalID)
			if !ok {
				t.Fatalf("crm record %s missing", l.Key.ExternalID)
			}
			for _, f := range []string{"name", "domain"} {
				if got, want := string(snap.Entity.Fields[f]), fmt.Sprintf("%q", rec.Data[f]); got != want {
					t.Errorf("entity %s: canonical %s = %s, crm holds %s", id, f, got, want)
				}
			}
		}
	}
	t.Logf("simulation: %d entities (%d live target records), %d edit rounds, %d injected crashes, %d create requests",
		entities, len(e.Tgt.Live(pgharness.TgtObject)), iterations, crashN.Load(), e.CreateCalls())
}
