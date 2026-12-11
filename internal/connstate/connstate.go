// Package connstate decides, for every component of one process, whether a
// connection's work is parked because the connection has no usable
// credential.
//
// The durable record is the connection state in PostgreSQL: an OAuth
// connection without a usable credential is reauth_required, with a detail
// that says what the operator has to do (internal/oauth writes it, in the
// same transaction that discovers the problem, and storing a credential
// makes the connection active again in the transaction that stores it).
// A Tracker caches that state per process, refreshed every RefreshInterval
// like the backpressure gate, and learns of new problems immediately from
// the errors components report (Report). Components ask Parked before they
// contact a provider; parked work is deferred, never failed, dead-lettered
// or counted as an attempt.
//
// Connections whose credential is not stored in the database (auth.type
// token with an unset variable) are parked by Report only and stay parked
// until the process restarts with the secret set.
//
// A stale cache costs at most one more token lookup (which fails before any
// request is sent and parks the connection again) or one more deferral of
// Recheck; no work is lost either way.
package connstate

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/telemetry"
)

// DefaultRecheck is how long parked work is first deferred before a
// component looks at it again (Tracker.Defer), and how often pollers and
// change streams look at the tracker while parked.
const DefaultRecheck = time.Minute

// DefaultMaxDefer caps the deferral of parked work (Tracker.Defer). The
// deferral grows with the time a connection has been parked, so a backlog
// that waits days for an operator is not re-claimed and re-written every
// minute; recovery does not wait for it, because the process that observes
// the resume makes the deferred work due at once (Options.OnResume).
const DefaultMaxDefer = 15 * time.Minute

// RefreshInterval is how often Run reloads the durable connection states.
const RefreshInterval = 2 * time.Second

// Options configures a Tracker.
type Options struct {
	// Load returns the connections that are durably parked
	// (reauth_required), mapped to their state detail. Nil disables
	// refreshing: only Report parks connections.
	Load func(ctx context.Context) (map[string]string, error)
	// Durable lists the connections whose credential is kept in the
	// database (the OAuth connections of this configuration). Only these
	// are parked from Load: Load reports every reauth_required row, which
	// may include rows of connections that no longer keep a credential
	// there (switched to auth.type token, removed from the configuration,
	// an id reused by a PostgreSQL connection), and a row nothing can clear
	// must never park a connection. A connection not listed is parked by
	// Report only and is never released by a refresh. An empty list means
	// that no connection is parked from Load.
	Durable []string
	// Probe, when set, asks conn's credential source for a token without
	// contacting the provider's API (connector.TokenSource.Token). Check
	// uses it before work that would otherwise record a failure when the
	// cached state is stale. Connections without a token source return nil.
	Probe func(ctx context.Context, conn string) error
	// Clock drives Run (default clock.Real).
	Clock   clock.Clock
	Logger  *slog.Logger
	Metrics *telemetry.Metrics
	// RefreshInterval overrides RefreshInterval (tests).
	RefreshInterval time.Duration
	// Recheck overrides DefaultRecheck (tests).
	Recheck time.Duration
	// MaxDefer overrides DefaultMaxDefer. It is raised to Recheck when
	// smaller.
	MaxDefer time.Duration
	// OnResume, when set, is called (outside the tracker's lock) for each
	// connection that left the parked state, after the INFO line. conduitd
	// uses it to make the connection's deferred work due at once.
	OnResume func(ctx context.Context, connection string)
}

type entry struct {
	detail  string
	since   time.Time
	gen     uint64
	durable bool
}

// Tracker is the per-process view of parked connections. A nil *Tracker is
// valid: it parks nothing, and Report still classifies errors.
type Tracker struct {
	o       Options
	log     *slog.Logger
	clk     clock.Clock
	durable map[string]bool

	mu      sync.Mutex
	parked  map[string]entry
	gen     uint64
	loadErr bool
	kick    chan struct{}
}

// New returns a Tracker. It parks nothing until Refresh or Report.
func New(o Options) *Tracker {
	t := &Tracker{o: o, log: o.Logger, clk: o.Clock, durable: map[string]bool{}, parked: map[string]entry{}, kick: make(chan struct{}, 1)}
	if t.log == nil {
		t.log = slog.New(slog.DiscardHandler)
	}
	if t.clk == nil {
		t.clk = clock.Real{}
	}
	if t.o.RefreshInterval <= 0 {
		t.o.RefreshInterval = RefreshInterval
	}
	if t.o.Recheck <= 0 {
		t.o.Recheck = DefaultRecheck
	}
	if t.o.MaxDefer <= 0 {
		t.o.MaxDefer = DefaultMaxDefer
	}
	t.o.MaxDefer = max(t.o.MaxDefer, t.o.Recheck)
	for _, c := range o.Durable {
		t.durable[c] = true
		if o.Metrics != nil {
			o.Metrics.AuthorizationRequired.WithLabelValues(c).Set(0)
		}
	}
	return t
}

// Recheck is how often pollers and change streams of a parked connection
// look at the tracker again, and the shortest deferral of parked work. A
// nil Tracker returns DefaultRecheck.
func (t *Tracker) Recheck() time.Duration {
	if t == nil {
		return DefaultRecheck
	}
	return t.o.Recheck
}

// Defer is how long a component defers a queued item (an intent, a fetch
// task) of conn while conn is parked: Recheck at first, then as long as
// the connection has been parked so far, at most MaxDefer. Each item is
// claimed and written back once per deferral, so the cost of a parked
// backlog falls off the longer the wait for an operator lasts. A nil
// Tracker, or a connection that is not parked, returns Recheck.
func (t *Tracker) Defer(conn string) time.Duration {
	if t == nil {
		return DefaultRecheck
	}
	t.mu.Lock()
	e, ok := t.parked[conn]
	t.mu.Unlock()
	if !ok {
		return t.o.Recheck
	}
	return min(max(t.clk.Now().Sub(e.since), t.o.Recheck), t.o.MaxDefer)
}

// Parked reports whether conn's work is parked, with the reason.
func (t *Tracker) Parked(conn string) (string, bool) {
	if t == nil {
		return "", false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	e, ok := t.parked[conn]
	return e.detail, ok
}

// Check is Parked for work that records its outcome as a failure when it
// starts and its first provider call then fails for lack of a credential (a
// reconciliation run). When conn is not parked in the cached state, which
// may be up to RefreshInterval old, Check asks Options.Probe for a token:
// a lookup that fails as AuthorizationRequired parks conn (Report) and is
// returned as parked. Any other probe error is ignored here; the work runs
// and meets it with its own retry policy.
func (t *Tracker) Check(ctx context.Context, conn string) (string, bool) {
	if detail, parked := t.Parked(conn); parked || t == nil || t.o.Probe == nil {
		return detail, parked
	}
	err := t.o.Probe(ctx, conn)
	if !t.Report(conn, err) {
		return "", false
	}
	if detail, parked := t.Parked(conn); parked {
		return detail, true
	}
	return reason(err), true
}

// Report inspects an error a component got from conn. When the error says
// that the connection has no usable credential (connector
// IsAuthorizationRequired) the connection is parked at once and Report
// returns true: the caller defers its work instead of treating the error as
// a failure. Other errors return false and change nothing.
func (t *Tracker) Report(conn string, err error) bool {
	if !connector.IsAuthorizationRequired(err) {
		return false
	}
	if t == nil {
		return true
	}
	t.mu.Lock()
	t.gen++
	if e, ok := t.parked[conn]; ok {
		e.gen = t.gen
		t.parked[conn] = e
		t.mu.Unlock()
		return true
	}
	t.enterLocked(conn, reason(err), t.durable[conn])
	t.mu.Unlock()
	return true
}

// reason is the operator-facing text of an authorization error: the
// innermost message that marks it.
func reason(err error) string {
	for err != nil {
		var ce *connector.Error
		if !errors.As(err, &ce) {
			break
		}
		if ce.AuthorizationRequired {
			if ce.Message != "" {
				if ce.Err != nil {
					return ce.Message + ": " + ce.Err.Error()
				}
				return ce.Message
			}
			return ce.Error()
		}
		err = ce.Err
	}
	return "no usable credential"
}

// enterLocked parks conn; t.mu is held.
func (t *Tracker) enterLocked(conn, detail string, durable bool) {
	t.parked[conn] = entry{detail: detail, since: t.clk.Now(), gen: t.gen, durable: durable}
	if t.o.Metrics != nil {
		t.o.Metrics.AuthorizationRequired.WithLabelValues(conn).Set(1)
	}
	t.log.Warn("connection requires authorization; its polling, fetches, writes and reconciliation are paused until a credential is stored",
		telemetry.AttrConnection, conn, "reason", detail, "action", Action(conn, durable))
}

// Action is the operator instruction for a parked connection.
func Action(conn string, durable bool) string {
	if !durable {
		return "set the secret configured as auth.token and restart conduitd"
	}
	return fmt.Sprintf("authorize with `conduitctl auth url --connection %s` (then open the URL) or store a token with `conduitctl auth import-token --connection %s --file <token.json>`", conn, conn)
}

// Refresh reloads the durable states. Connections that became
// reauth_required are parked; durable connections that are no longer
// reauth_required (a credential was stored, in this process or another)
// resume, unless a Report newer than the start of this load parked them
// again.
func (t *Tracker) Refresh(ctx context.Context) error {
	if t == nil || t.o.Load == nil {
		return nil
	}
	t.mu.Lock()
	start := t.gen
	t.mu.Unlock()
	states, err := t.o.Load(ctx)
	t.mu.Lock()
	if err != nil {
		first := !t.loadErr
		t.loadErr = true
		t.mu.Unlock()
		if first && ctx.Err() == nil {
			t.log.Warn("connection states could not be read; keeping the previous decision", "error", err)
		}
		return err
	}
	t.loadErr = false
	for _, conn := range sortedKeys(states) {
		if !t.durable[conn] {
			continue
		}
		if e, ok := t.parked[conn]; ok {
			e.detail = states[conn]
			t.parked[conn] = e
			continue
		}
		t.enterLocked(conn, states[conn], true)
	}
	var resumed []string
	for conn, e := range t.parked {
		if _, still := states[conn]; still || !e.durable || e.gen > start {
			continue
		}
		delete(t.parked, conn)
		if t.o.Metrics != nil {
			t.o.Metrics.AuthorizationRequired.WithLabelValues(conn).Set(0)
		}
		resumed = append(resumed, conn)
	}
	t.mu.Unlock()
	sort.Strings(resumed)
	for _, conn := range resumed {
		t.log.Info("connection authorized; resuming its work", telemetry.AttrConnection, conn)
		if t.o.OnResume != nil {
			t.o.OnResume(ctx, conn)
		}
	}
	return nil
}

// Kick makes Run refresh now (a credential was stored in this process).
func (t *Tracker) Kick() {
	if t == nil {
		return
	}
	select {
	case t.kick <- struct{}{}:
	default:
	}
}

// Run refreshes every RefreshInterval, or at once after Kick, until ctx
// ends.
func (t *Tracker) Run(ctx context.Context) error {
	if t == nil {
		return nil
	}
	for {
		_ = t.Refresh(ctx)
		wait, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = t.clk.Sleep(wait, t.o.RefreshInterval)
		}()
		select {
		case <-done:
		case <-t.kick:
		}
		cancel()
		<-done
		if ctx.Err() != nil {
			return nil
		}
	}
}

// Parked connection, for status output.
type Parked struct {
	Connection string    `json:"connection"`
	Reason     string    `json:"reason"`
	Action     string    `json:"action"`
	Since      time.Time `json:"since"`
}

// Snapshot lists the parked connections, sorted by id.
func (t *Tracker) Snapshot() []Parked {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]Parked, 0, len(t.parked))
	for conn, e := range t.parked {
		out = append(out, Parked{Connection: conn, Reason: e.detail, Action: Action(conn, e.durable), Since: e.since})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Connection < out[j].Connection })
	return out
}

func sortedKeys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
