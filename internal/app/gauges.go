package app

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/telemetry"
)

// gaugeRefresher keeps the gauges that describe database state current.
// Counters and histograms are updated where events happen; these gauges
// (queue depth, unsettled intents, open conflicts, dead letters) have no
// single place that sees every change, so they are sampled. Series that
// disappear (a pipeline with no conflicts any more) are reset to zero
// rather than left at their last value.
type gaugeRefresher struct {
	reader *Reader
	m      *telemetry.Metrics
	every  time.Duration
	clk    clock.Clock
	log    *slog.Logger

	conflicts map[string]bool
	dead      map[string]bool
	intents   map[IntentCount]bool
}

func (g *gaugeRefresher) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		if err := g.refresh(ctx); err != nil && ctx.Err() == nil {
			g.log.Warn("metrics refresh failed", "error", err)
		}
		if g.clk.Sleep(ctx, g.every) != nil {
			return nil
		}
	}
	return nil
}

func (g *gaugeRefresher) refresh(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var errs []error

	if e, f, err := g.reader.QueueDue(ctx); err != nil {
		errs = append(errs, err)
	} else {
		g.m.QueueDue.WithLabelValues("entity").Set(float64(e))
		g.m.QueueDue.WithLabelValues("fetch").Set(float64(f))
	}

	if cs, err := g.reader.OpenConflictsByPipeline(ctx); err != nil {
		errs = append(errs, err)
	} else {
		g.conflicts = setCounts(g.m.ConflictsOpen.WithLabelValues, cs, g.conflicts)
	}

	if ds, err := g.reader.DeadLettersByKind(ctx); err != nil {
		errs = append(errs, err)
	} else {
		g.dead = setCounts(g.m.DeadLetters.WithLabelValues, ds, g.dead)
	}

	if ics, err := g.reader.IntentsByState(ctx); err != nil {
		errs = append(errs, err)
	} else {
		seen := map[IntentCount]bool{}
		for _, c := range ics {
			g.m.IntentsByState.WithLabelValues(c.Connection, c.State).Set(float64(c.Count))
			seen[IntentCount{Connection: c.Connection, State: c.State}] = true
		}
		for k := range g.intents {
			if !seen[k] {
				g.m.IntentsByState.WithLabelValues(k.Connection, k.State).Set(0)
			}
		}
		g.intents = seen
	}
	return errors.Join(errs...)
}

// setCounts sets one gauge series per key, zeroes the keys of the previous
// sample that are gone, and returns the new key set.
func setCounts(series func(...string) prometheus.Gauge, now map[string]int64, prev map[string]bool) map[string]bool {
	seen := make(map[string]bool, len(now))
	for k, n := range now {
		series(k).Set(float64(n))
		seen[k] = true
	}
	for k := range prev {
		if !seen[k] {
			series(k).Set(0)
		}
	}
	return seen
}
