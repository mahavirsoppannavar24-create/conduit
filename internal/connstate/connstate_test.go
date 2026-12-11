package connstate_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connstate"
	"github.com/conduitsync/conduit/internal/telemetry"
	"github.com/conduitsync/conduit/internal/testkit"
)

type logBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuf) count(level, msg string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, line := range strings.Split(l.b.String(), "\n") {
		if strings.Contains(line, "level="+level) && strings.Contains(line, msg) {
			n++
		}
	}
	return n
}

func gauge(t *testing.T, m *telemetry.Metrics, conn string) float64 {
	t.Helper()
	var mm dto.Metric
	if err := m.AuthorizationRequired.WithLabelValues(conn).Write(&mm); err != nil {
		t.Fatal(err)
	}
	return mm.GetGauge().GetValue()
}

var parkedErr = &connector.Error{Class: connector.ClassRetryable, Connection: "books", Op: "query",
	Err: &connector.Error{Class: connector.ClassAuth, Connection: "books", Op: "oauth_token", Message: "no credential stored", AuthorizationRequired: true}}

type states struct {
	mu sync.Mutex
	m  map[string]string
	// during, when set, runs inside Load after the states were read.
	during func()
}

func (s *states) set(conn, detail string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if detail == "" {
		delete(s.m, conn)
	} else {
		s.m[conn] = detail
	}
}

func (s *states) load(context.Context) (map[string]string, error) {
	s.mu.Lock()
	out := map[string]string{}
	for k, v := range s.m {
		out[k] = v
	}
	f := s.during
	s.during = nil
	s.mu.Unlock()
	if f != nil {
		f()
	}
	return out, nil
}

func newTracker(st *states) (*connstate.Tracker, *logBuf, *telemetry.Metrics, *[]string) {
	logs := &logBuf{}
	m := telemetry.NewTestMetrics()
	var resumed []string
	tr := connstate.New(connstate.Options{
		Load: st.load, Durable: []string{"books", "crm"}, Clock: testkit.NewFakeClock(testkit.Epoch),
		Logger: slog.New(slog.NewTextHandler(logs, nil)), Metrics: m,
		OnResume: func(_ context.Context, c string) { resumed = append(resumed, c) },
	})
	return tr, logs, m, &resumed
}

const enterMsg = "connection requires authorization"
const leaveMsg = "connection authorized; resuming its work"

// One WARN when a connection is parked, however often it is reported or
// reloaded; one INFO when it resumes; the gauge follows.
func TestEnterAndLeaveAreAnnouncedOnce(t *testing.T) {
	ctx := context.Background()
	st := &states{m: map[string]string{}}
	tr, logs, m, resumed := newTracker(st)
	if _, ok := tr.Parked("books"); ok {
		t.Fatal("parked before anything happened")
	}
	if gauge(t, m, "books") != 0 || gauge(t, m, "crm") != 0 {
		t.Fatal("gauge not initialised to 0 for durable connections")
	}
	if tr.Report("books", errors.New("connection reset")) {
		t.Fatal("an ordinary error parked the connection")
	}
	for i := 0; i < 5; i++ {
		if !tr.Report("books", parkedErr) {
			t.Fatal("authorization error not recognised")
		}
	}
	st.set("books", "no credential stored; authorize the connection")
	for i := 0; i < 5; i++ {
		if err := tr.Refresh(ctx); err != nil {
			t.Fatal(err)
		}
	}
	detail, ok := tr.Parked("books")
	if !ok || detail != "no credential stored; authorize the connection" {
		t.Fatalf("Parked = %q %v", detail, ok)
	}
	if n := logs.count("WARN", enterMsg); n != 1 {
		t.Fatalf("%d WARN lines on entering, want 1:\n%s", n, logs.b.String())
	}
	if gauge(t, m, "books") != 1 {
		t.Fatal("gauge not 1 while parked")
	}
	st.set("books", "")
	for i := 0; i < 3; i++ {
		if err := tr.Refresh(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if _, ok := tr.Parked("books"); ok {
		t.Fatal("still parked after the credential was stored")
	}
	if n := logs.count("INFO", leaveMsg); n != 1 {
		t.Fatalf("%d INFO lines on leaving, want 1", n)
	}
	if gauge(t, m, "books") != 0 || len(*resumed) != 1 || (*resumed)[0] != "books" {
		t.Fatalf("gauge %v resumed %v", gauge(t, m, "books"), *resumed)
	}
	if n := logs.count("WARN", enterMsg); n != 1 {
		t.Fatalf("leaving logged another WARN (%d)", n)
	}
}

// A refresh whose read started before a Report must not release the
// connection that the Report parked (the durable write may have committed
// after the read's snapshot).
func TestReportDuringLoadIsNotReleased(t *testing.T) {
	ctx := context.Background()
	st := &states{m: map[string]string{}}
	tr, logs, _, _ := newTracker(st)
	st.during = func() { tr.Report("crm", parkedErr) }
	if err := tr.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := tr.Parked("crm"); !ok {
		t.Fatal("a stale load released a connection parked during the load")
	}
	if n := logs.count("INFO", leaveMsg); n != 0 {
		t.Fatalf("logged a resume for a connection that never resumed")
	}
	// The next load, which starts after the report, decides.
	if err := tr.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := tr.Parked("crm"); ok {
		t.Fatal("a durable connection that is active in the database stays parked")
	}
}

// Connections whose credential is not in the database (auth.type token)
// are parked by Report and stay parked: no refresh releases them.
func TestNonDurableConnectionsStayParked(t *testing.T) {
	ctx := context.Background()
	st := &states{m: map[string]string{}}
	tr, logs, _, _ := newTracker(st)
	tokenErr := &connector.Error{Class: connector.ClassUnavailable, Op: "static_token", Message: "auth.token env:TASKS_TOKEN",
		AuthorizationRequired: true, Err: errors.New("environment variable TASKS_TOKEN is not set")}
	if !tr.Report("tasks", tokenErr) {
		t.Fatal("static token error not recognised")
	}
	for i := 0; i < 3; i++ {
		_ = tr.Refresh(ctx)
	}
	detail, ok := tr.Parked("tasks")
	if !ok || !strings.Contains(detail, "TASKS_TOKEN is not set") {
		t.Fatalf("Parked = %q %v", detail, ok)
	}
	snap := tr.Snapshot()
	if len(snap) != 1 || !strings.Contains(snap[0].Action, "restart") {
		t.Fatalf("snapshot %+v", snap)
	}
	if n := logs.count("WARN", enterMsg); n != 1 {
		t.Fatalf("%d WARN lines, want 1", n)
	}
}

// A nil tracker parks nothing but still classifies errors, so components
// built without one never treat a missing credential as a failure.
func TestNilTracker(t *testing.T) {
	var tr *connstate.Tracker
	if _, ok := tr.Parked("books"); ok {
		t.Fatal("nil tracker parked")
	}
	if !tr.Report("books", parkedErr) || tr.Report("books", errors.New("x")) {
		t.Fatal("nil tracker misclassified")
	}
	if tr.Refresh(context.Background()) != nil || tr.Snapshot() != nil {
		t.Fatal("nil tracker refresh/snapshot")
	}
	tr.Kick()
}

// Load reports every reauth_required row in the database, including rows of
// connections that do not keep a credential there in this configuration (a
// connection switched from OAuth to a static token, a PostgreSQL connection
// whose id once named an OAuth connection, a row no longer configured).
// Only the connections listed in Durable are parked from it; an empty list
// parks none.
func TestOnlyDurableConnectionsAreParkedFromLoad(t *testing.T) {
	ctx := context.Background()
	for _, durable := range [][]string{nil, {"books"}} {
		st := &states{m: map[string]string{"crm": "no credential stored", "ops": "stale", "books": "no credential stored"}}
		logs := &logBuf{}
		m := telemetry.NewTestMetrics()
		tr := connstate.New(connstate.Options{Load: st.load, Durable: durable, Clock: testkit.NewFakeClock(testkit.Epoch),
			Logger: slog.New(slog.NewTextHandler(logs, nil)), Metrics: m})
		if err := tr.Refresh(ctx); err != nil {
			t.Fatal(err)
		}
		for _, c := range []string{"crm", "ops"} {
			if _, ok := tr.Parked(c); ok {
				t.Fatalf("durable %v: %s parked from a row although its credential is not stored in the database", durable, c)
			}
		}
		_, booksParked := tr.Parked("books")
		if booksParked != (len(durable) == 1) {
			t.Fatalf("durable %v: books parked = %v", durable, booksParked)
		}
		want := 0
		if booksParked {
			want = 1
		}
		if n := logs.count("WARN", enterMsg); n != want {
			t.Fatalf("durable %v: %d WARN lines, want %d", durable, n, want)
		}
		if snap := tr.Snapshot(); len(snap) != want {
			t.Fatalf("durable %v: snapshot %+v", durable, snap)
		}
	}
}

// The deferral of parked work grows with the time the connection has been
// parked, from Recheck up to MaxDefer, and is Recheck again once resumed.
func TestDeferGrowsWhileParked(t *testing.T) {
	clk := testkit.NewFakeClock(testkit.Epoch)
	tr := connstate.New(connstate.Options{Clock: clk, Recheck: time.Minute, MaxDefer: 10 * time.Minute})
	if d := tr.Defer("books"); d != time.Minute {
		t.Fatalf("not parked: Defer = %s", d)
	}
	tr.Report("books", parkedErr)
	for _, c := range []struct {
		after time.Duration
		want  time.Duration
	}{{0, time.Minute}, {30 * time.Second, time.Minute}, {4 * time.Minute, 4*time.Minute + 30*time.Second}, {time.Hour, 10 * time.Minute}} {
		clk.Advance(c.after)
		if d := tr.Defer("books"); d != c.want {
			t.Fatalf("after %s more: Defer = %s, want %s", c.after, d, c.want)
		}
	}
	var nilTr *connstate.Tracker
	if nilTr.Defer("books") != connstate.DefaultRecheck {
		t.Fatal("nil tracker Defer")
	}
}

// Check consults the credential source when the cached state says the
// connection is not parked: an authorization failure parks it at once (a
// stale cache must not let a reconciliation start and then be recorded as
// failed); any other error is left to the work's own retry policy.
func TestCheckProbesTheCredential(t *testing.T) {
	ctx := context.Background()
	var probeErr error
	probes := 0
	logs := &logBuf{}
	tr := connstate.New(connstate.Options{Durable: []string{"books"}, Clock: testkit.NewFakeClock(testkit.Epoch),
		Logger: slog.New(slog.NewTextHandler(logs, nil)),
		Probe:  func(context.Context, string) error { probes++; return probeErr }})
	if _, parked := tr.Check(ctx, "books"); parked || probes != 1 {
		t.Fatalf("usable credential: parked %v probes %d", parked, probes)
	}
	probeErr = &connector.Error{Class: connector.ClassRetryable, Op: "oauth_token", Message: "token endpoint returned 503"}
	if _, parked := tr.Check(ctx, "books"); parked {
		t.Fatal("a transient token failure parked the connection")
	}
	probeErr = parkedErr
	reason, parked := tr.Check(ctx, "books")
	if !parked || !strings.Contains(reason, "no credential stored") {
		t.Fatalf("Check = %q %v", reason, parked)
	}
	if _, ok := tr.Parked("books"); !ok {
		t.Fatal("the probe's authorization failure did not park the connection")
	}
	n := probes
	if _, parked := tr.Check(ctx, "books"); !parked || probes != n {
		t.Fatalf("parked connection probed again (%d probes)", probes-n)
	}
	if c := logs.count("WARN", enterMsg); c != 1 {
		t.Fatalf("%d WARN lines, want 1", c)
	}
	var nilTr *connstate.Tracker
	if _, parked := nilTr.Check(ctx, "books"); parked {
		t.Fatal("nil tracker Check parked")
	}
}
