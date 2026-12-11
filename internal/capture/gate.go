package capture

import (
	"context"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/telemetry"
)

// GateRefreshInterval is how often Run refreshes tenant backlogs.
const GateRefreshInterval = time.Second

// Gate decides, per tenant, whether ingestion should pause. It is fed by
// Store.Backlog and applies hysteresis to the poller/CDC pause so that a
// backlog hovering around one threshold does not make sources flap:
//
//   - due entity work >= HighWatermark: pollers, CDC runners and fetchers
//     pause, and webhook deliveries that carry snapshots (which would write
//     entity work directly) are answered 503; all resume when it falls to
//     LowWatermark or below.
//   - due fetch tasks >= IngressRejectAt: webhook ingress answers 503.
//
// The two thresholds chain for hint-only webhooks: while fetchers are paused,
// hints accumulate as due fetch tasks (one per record, coalesced), which
// costs little and spends no provider quota, until IngressRejectAt makes the
// providers hold further deliveries.
//
// Until a tenant's backlog has been read once, nothing is paused. A failed
// refresh keeps the previous decision; ingress fails on its own when the
// store is unavailable.
type Gate struct {
	st  store.Store
	bp  config.Backpressure
	clk clock.Clock
	m   *telemetry.Metrics

	mu      sync.RWMutex
	log     *slog.Logger
	tenants map[string]*gateState
}

type gateState struct {
	paused    bool
	reject    bool
	backlog   store.Backlog
	refreshed time.Time
}

// NewGate returns a gate over st's backlog.
func NewGate(st store.Store, bp config.Backpressure, clk clock.Clock, m *telemetry.Metrics) *Gate {
	if m == nil {
		m = telemetry.NewTestMetrics()
	}
	return &Gate{st: st, bp: bp, clk: clk, m: m, log: logger(nil), tenants: map[string]*gateState{}}
}

// SetLogger sets the logger used for refresh failures.
func (g *Gate) SetLogger(l *slog.Logger) {
	g.mu.Lock()
	g.log = logger(l)
	g.mu.Unlock()
}

// Track registers tenants for refreshing. Paused and RejectIngress register
// unknown tenants implicitly.
func (g *Gate) Track(tenants ...string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, t := range tenants {
		if _, ok := g.tenants[t]; !ok {
			g.tenants[t] = &gateState{}
		}
	}
}

func (g *Gate) state(tenant string) gateState {
	g.mu.RLock()
	s, ok := g.tenants[tenant]
	var out gateState
	if ok {
		out = *s
	}
	g.mu.RUnlock()
	if !ok {
		g.Track(tenant)
	}
	return out
}

// Paused reports whether the tenant's direct capture must pause: pollers,
// CDC runners, fetchers, and webhook deliveries that carry snapshots.
func (g *Gate) Paused(tenant string) bool { return g.state(tenant).paused }

// RejectIngress reports whether webhook ingress of tenant must answer 503.
func (g *Gate) RejectIngress(tenant string) bool { return g.state(tenant).reject }

// fetchWorkAvailable reports whether a fetch claim may find work the
// fetcher is allowed to do. With no tenant paused it is always true: a claim
// then leases nothing that must be left alone, and the fetcher relies on
// store notifications rather than on backlog reads that are up to one
// refresh interval old (a webhook hint enqueued just after a refresh must be
// fetched at once, not after the next refresh). While some tenant is paused
// it is true only if an unpaused tenant has due fetch tasks in its last
// backlog read or has not been read yet: when every tenant with due fetches
// is paused, claiming would only lease tasks that must be left alone. With
// no tenant known it returns true.
func (g *Gate) fetchWorkAvailable() bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	anyPaused := false
	for _, s := range g.tenants {
		if s.paused {
			anyPaused = true
			break
		}
	}
	if !anyPaused {
		return true
	}
	for _, s := range g.tenants {
		if !s.paused && (s.refreshed.IsZero() || s.backlog.DueFetches > 0) {
			return true
		}
	}
	return false
}

// Backlog returns the last backlog read for tenant and when it was read.
func (g *Gate) Backlog(tenant string) (store.Backlog, time.Time) {
	s := g.state(tenant)
	return s.backlog, s.refreshed
}

// Refresh reads the backlog of every tracked tenant once. It returns the
// first error; tenants whose read failed keep their previous decision.
func (g *Gate) Refresh(ctx context.Context) error {
	g.mu.RLock()
	names := make([]string, 0, len(g.tenants))
	for t := range g.tenants {
		names = append(names, t)
	}
	log := g.log
	g.mu.RUnlock()
	sort.Strings(names)
	var first error
	for _, t := range names {
		b, err := g.st.Backlog(ctx, t)
		if err != nil {
			if first == nil {
				first = err
			}
			log.Warn("backpressure: backlog read failed; keeping previous decision",
				telemetry.AttrTenant, t, "error", err)
			continue
		}
		g.apply(t, b)
	}
	return first
}

func (g *Gate) apply(tenant string, b store.Backlog) {
	g.mu.Lock()
	s := g.tenants[tenant]
	if s == nil {
		s = &gateState{}
		g.tenants[tenant] = s
	}
	was := s.paused
	switch {
	case g.bp.HighWatermark > 0 && b.DueEntities >= g.bp.HighWatermark:
		s.paused = true
	case b.DueEntities <= g.bp.LowWatermark || g.bp.HighWatermark <= 0:
		s.paused = false
	}
	s.reject = g.bp.IngressRejectAt > 0 && b.DueFetches >= g.bp.IngressRejectAt
	s.backlog, s.refreshed = b, g.clk.Now()
	paused, log := s.paused, g.log
	g.mu.Unlock()

	v := 0.0
	if paused {
		v = 1
	}
	g.m.BackpressureOn.WithLabelValues(tenant).Set(v)
	if paused != was {
		log.Info("backpressure state changed", telemetry.AttrTenant, tenant, "paused", paused,
			"due_entities", b.DueEntities, "due_fetches", b.DueFetches)
	}
}

// Run refreshes every GateRefreshInterval until ctx ends.
func (g *Gate) Run(ctx context.Context) error {
	for {
		_ = g.Refresh(ctx)
		if err := g.clk.Sleep(ctx, GateRefreshInterval); err != nil {
			return nil
		}
	}
}

// waitWhilePaused blocks while tenant is paused, re-checking every
// GateRefreshInterval. It returns ctx.Err() when ctx ends.
func (g *Gate) waitWhilePaused(ctx context.Context, clk clock.Clock, tenant string) error {
	for g.Paused(tenant) {
		if err := clk.Sleep(ctx, GateRefreshInterval); err != nil {
			return err
		}
	}
	return ctx.Err()
}
