// Package bench measures engine throughput on the PostgreSQL store with
// simulated systems (fakesys). The figures describe a simulation: the
// target answers in memory with no network latency, so they bound the
// store and engine cost, not a deployment's throughput against real
// providers.
//
// Runner (prints a table):
//
//	go test -count=1 -run TestThroughputRunner ./tests/bench/ -v -args -bench.entities=500 -bench.workers=1,2,4,8
//
// Benchmarks:
//
//	go test -count=1 -run '^$' -bench . ./tests/bench/
package bench

import (
	"errors"
	"flag"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/tests/internal/pgharness"
)

var (
	flagEntities = flag.Int("bench.entities", 60, "entities per runner measurement")
	flagWorkers  = flag.String("bench.workers", "1,2,4", "comma-separated engine worker counts the runner measures")
	flagRounds   = flag.Int("bench.rounds", 1, "update rounds after the creates (each edits every entity once)")
)

func timing() pgharness.Timing {
	return pgharness.Timing{
		LeaseTTL: 10 * time.Second, RenewMargin: 2 * time.Second, RequestTimeout: 5 * time.Second,
		Settle: 100 * time.Millisecond, BackoffBase: 20 * time.Millisecond, BackoffMax: time.Second,
		IdlePoll: 2 * time.Millisecond,
	}
}

// result is one measurement.
type result struct {
	workers, entities int
	turns             int64
	intents           int64
	elapsed           time.Duration
}

func (r result) turnsPerSec() float64   { return float64(r.turns) / r.elapsed.Seconds() }
func (r result) intentsPerSec() float64 { return float64(r.intents) / r.elapsed.Seconds() }

// measure seeds entities (each needs a create in the target), runs the
// given number of engine workers until quiescence, then runs update rounds
// the same way. It reports the entity turns and applied intents over the
// time the workers ran (seeding excluded). A benchmark passes its timer
// controls so that b.N is calibrated on the measured phases only.
func measure(tb testing.TB, workers, entities, rounds int) result {
	tb.Helper()
	timer := func(bool) {}
	if b, ok := tb.(*testing.B); ok {
		timer = func(on bool) {
			if on {
				b.StartTimer()
			} else {
				b.StopTimer()
			}
		}
	}
	timer(false)
	defer timer(false)
	e := pgharness.New(tb, pgharness.Options{Mode: connector.CreateUpsert, Timing: timing()})
	ids := make([]store.EntityID, entities)
	for i := range ids {
		ids[i] = e.Seed(fmt.Sprintf("Bench-%d", i), fmt.Sprintf("b%d.test", i))
	}
	res := result{workers: workers, entities: entities}
	for round := 0; round <= rounds; round++ {
		if round > 0 {
			for i, id := range ids {
				if err := e.EditCRM(id, "domain", fmt.Sprintf("b%d-r%d.test", i, round)); err != nil {
					tb.Fatal(err)
				}
			}
		}
		timer(true)
		turns, elapsed, err := run(e, workers)
		timer(false)
		if err != nil {
			tb.Fatal(err)
		}
		res.turns += turns
		res.elapsed += elapsed
	}
	if err := e.Check(ids); err != nil {
		tb.Fatal(err)
	}
	if err := e.DB.Pool.QueryRow(e.Ctx, `SELECT count(*) FROM conduit.intents WHERE state = 'applied'`).Scan(&res.intents); err != nil {
		tb.Fatal(err)
	}
	return res
}

// run steps workers concurrently until nothing is pending.
func run(e *pgharness.Env, workers int) (int64, time.Duration, error) {
	var (
		turns atomic.Int64
		stop  atomic.Bool
		wg    sync.WaitGroup
		errMu sync.Mutex
		first error
	)
	setErr := func(err error) {
		errMu.Lock()
		if first == nil {
			first = err
		}
		errMu.Unlock()
		stop.Store(true)
	}
	start := time.Now()
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			w := e.Worker(fmt.Sprintf("bench-%d", i), nil)
			for !stop.Load() {
				n, err := w.Step(e.Ctx)
				if err != nil {
					setErr(err)
					return
				}
				turns.Add(int64(n))
				if n == 0 {
					time.Sleep(e.Timing.IdlePoll)
				}
			}
		}(i)
	}
	deadline := start.Add(5 * time.Minute)
	for {
		p, err := e.Pending()
		if err != nil {
			setErr(err)
			break
		}
		if p.Zero() || stop.Load() {
			break
		}
		if time.Now().After(deadline) {
			setErr(errors.New("no quiescence within 5 minutes"))
			break
		}
		time.Sleep(time.Millisecond)
	}
	elapsed := time.Since(start)
	stop.Store(true)
	wg.Wait()
	return turns.Load(), elapsed, first
}

func workerCounts(tb testing.TB) []int {
	var out []int
	for _, s := range strings.Split(*flagWorkers, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil || n < 1 {
			tb.Fatalf("bad -bench.workers entry %q", s)
		}
		out = append(out, n)
	}
	return out
}

// TestThroughputRunner prints entity turns and applied intents per second
// at each worker count. The numbers come from a simulation (in-memory
// simulated target) and include PostgreSQL round trips only.
func TestThroughputRunner(t *testing.T) {
	var rows []string
	for _, w := range workerCounts(t) {
		r := measure(t, w, *flagEntities, *flagRounds)
		rows = append(rows, fmt.Sprintf("simulation  workers=%-2d entities=%-5d turns=%-6d intents=%-6d elapsed=%-9s turns/s=%-8.1f intents/s=%.1f",
			r.workers, r.entities, r.turns, r.intents, r.elapsed.Round(time.Millisecond), r.turnsPerSec(), r.intentsPerSec()))
	}
	t.Logf("engine throughput on pgstore with simulated systems (fakesys); each worker is one engine process with Entity=4 turn goroutines; %d update round(s):\n%s", *flagRounds, strings.Join(rows, "\n"))
}

// BenchmarkEngine reports turns/s and intents/s per worker count; b.N is
// the number of entities, and ns/op is engine time per entity (one create
// and one update round; seeding and database setup are not timed).
func BenchmarkEngine(b *testing.B) {
	for _, w := range []int{1, 2, 4, 8} {
		b.Run(fmt.Sprintf("simulation/workers=%d", w), func(b *testing.B) {
			r := measure(b, w, max(b.N, 10), 1)
			b.ReportMetric(r.turnsPerSec(), "turns/s")
			b.ReportMetric(r.intentsPerSec(), "intents/s")
		})
	}
}
