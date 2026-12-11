package sim

import (
	"flag"
	"fmt"
	"strings"
	"sync"
	"testing"
)

var (
	flagSeeds   = flag.Int("sim.seeds", 300, "number of seeds TestSimulation runs per profile (the lag profile runs a third, at least 50)")
	flagSeed    = flag.Uint64("sim.seed", 0, "run only this seed (reproduction)")
	flagProfile = flag.String("sim.profile", "", "run only this profile: default or lag (empty runs both)")
	flagSteps   = flag.Int("sim.steps", 0, "length of the chaos phase in actions (0: 400); lower it to shrink a failing seed")
	flagVerbose = flag.Bool("sim.verbose", false, "log the full trace of every run")
)

const defaultSteps = 400

// TestSimulation runs seeded schedules of the simulated deployment through
// chaos (user edits, notification faults, crashes, write faults, clock
// jumps), quiescence and the invariant checks.
func TestSimulation(t *testing.T) {
	profs := []string{"default", "lag"}
	if *flagProfile != "" {
		if _, ok := profiles[*flagProfile]; !ok {
			t.Fatalf("unknown -sim.profile %q (default or lag)", *flagProfile)
		}
		profs = []string{*flagProfile}
	}
	steps := *flagSteps
	if steps <= 0 {
		steps = defaultSteps
	}
	for _, name := range profs {
		prof := profiles[name]
		seeds := seedList(name)
		t.Run(name, func(t *testing.T) {
			var agg aggregate
			for _, seed := range seeds {
				t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
					t.Parallel()
					st := runSeed(t, options{seed: seed, profile: prof, steps: steps, verbose: *flagVerbose, logf: t.Logf})
					agg.add(st)
				})
			}
			// In the lag profile the residual duplicate-create window opens
			// only when a random schedule loses a create's response in the
			// lookup-only system, in a few percent of seeds; whether the
			// first seeds do depends on the exact trace, so it is not
			// asserted here. TestSimulationLagWindow opens the window on
			// purpose and asserts that it is exercised and detected.
			t.Cleanup(func() {
				t.Logf("simulation profile=%s seeds=%d steps=%d: %s", name, len(seeds), steps, agg.String())
			})
		})
	}
}

// lagWindowSeeds is the number of seeds TestSimulationLagWindow runs. With
// every lookup-only create losing its response, a seed produces a duplicate
// create with a probability of about 27% (measured: 11 of the first 40
// seeds), so the chance that 40 seeds produce none is below 1e-5.
const lagWindowSeeds = 40

// TestSimulationLagWindow runs the lag profile with every create in the
// lookup-only system applied and its response lost. That is the
// precondition of the documented residual window (lookup visibility lag
// beyond the double lookup, IntentProtocolLag.cfg): verification may miss
// the record and the create is sent again. The test requires that the
// window is actually exercised and that every duplicate it produces is
// detected (identity dead letter or ambiguous unmatched record), never
// silent; all other invariants hold as in TestSimulation.
func TestSimulationLagWindow(t *testing.T) {
	if *flagProfile == "default" {
		t.Skip("-sim.profile=default")
	}
	steps := *flagSteps
	if steps <= 0 {
		steps = defaultSteps
	}
	seeds := []uint64{*flagSeed}
	if *flagSeed == 0 {
		seeds = seeds[:0]
		for i := range lagWindowSeeds {
			seeds = append(seeds, uint64(i+1))
		}
	}
	var agg aggregate
	t.Run("lag", func(t *testing.T) {
		for _, seed := range seeds {
			t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
				t.Parallel()
				agg.add(runSeed(t, options{seed: seed, profile: profiles["lag"], steps: steps,
					loseTaskCreates: true, verbose: *flagVerbose, logf: t.Logf}))
			})
		}
	})
	t.Logf("simulation profile=lag lose_task_creates seeds=%d steps=%d: %s", len(seeds), steps, agg.String())
	if len(seeds) == lagWindowSeeds && agg.duplicates == 0 && !t.Failed() {
		t.Errorf("no duplicate create over %d seeds with lost lookup-only create responses: the residual window was not exercised", len(seeds))
	}
}

func seedList(profile string) []uint64 {
	if *flagSeed != 0 {
		return []uint64{*flagSeed}
	}
	n := *flagSeeds
	if profile == "lag" {
		n = max(n/3, 50)
	}
	out := make([]uint64, n)
	for i := range out {
		out[i] = uint64(i + 1)
	}
	return out
}

// runSeed runs one seed and reports violations with a one-line repro.
func runSeed(t *testing.T, o options) stats {
	t.Helper()
	w, err := newWorld(o)
	if err != nil {
		t.Fatal(err)
	}
	var violations []violation
	func() {
		defer func() {
			if r := recover(); r != nil {
				violations = append(violations, violation{msg: fmt.Sprintf("panic: %v", r)})
			}
		}()
		violations = w.run()
	}()
	var failing []string
	for _, v := range violations {
		failing = append(failing, v.msg)
	}
	if len(failing) > 0 {
		if !o.verbose {
			from := max(0, len(w.trace)-250)
			t.Logf("last %d trace lines:\n%s", len(w.trace)-from, strings.Join(w.trace[from:], "\n"))
		}
		top, _, _ := strings.Cut(t.Name(), "/")
		t.Errorf("seed %d profile %s: %d invariant violations:\n  %s\nrepro: go test -run '^%s$' ./internal/sim/ -args -sim.seed=%d -sim.profile=%s -sim.steps=%d -sim.verbose",
			o.seed, o.profile.name, len(failing), strings.Join(failing, "\n  "), top, o.seed, o.profile.name, o.steps)
	}
	return w.stats
}

// TestSimulationDeterministic runs seeds twice and requires identical
// traces and final states: a failing seed must reproduce exactly.
func TestSimulationDeterministic(t *testing.T) {
	for _, seed := range []uint64{3, 17, 101} {
		for _, name := range []string{"default", "lag"} {
			o := options{seed: seed, profile: profiles[name], steps: 250}
			var digests [2]string
			for i := range digests {
				w, err := newWorld(o)
				if err != nil {
					t.Fatal(err)
				}
				w.run()
				digests[i] = w.digest()
			}
			if digests[0] != digests[1] {
				t.Fatalf("seed %d profile %s is not deterministic: %s vs %s", seed, name, digests[0], digests[1])
			}
		}
	}
}

// aggregate sums run statistics across parallel seeds.
type aggregate struct {
	mu sync.Mutex
	stats
	runs int
}

func (a *aggregate) add(s stats) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.runs++
	a.entities += s.entities
	a.intents += s.intents
	a.crashes += s.crashes
	a.faultsLost += s.faultsLost
	a.faultsThrottle += s.faultsThrottle
	a.faultsServer += s.faultsServer
	a.faultsRead += s.faultsRead
	a.notesDelivered += s.notesDelivered
	a.notesDropped += s.notesDropped
	a.notesDuped += s.notesDuped
	a.conflicts += s.conflicts
	a.duplicates += s.duplicates
	a.detectedDups += s.detectedDups
	a.credentialLost += s.credentialLost
	a.noCredFaults += s.noCredFaults
	a.quiesceRounds += s.quiesceRounds
}

func (a *aggregate) String() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return fmt.Sprintf("runs=%d %s", a.runs, a.stats.String())
}
