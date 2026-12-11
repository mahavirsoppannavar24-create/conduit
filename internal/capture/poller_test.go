package capture_test

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/conduitsync/conduit/internal/capture"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/testkit/fakesys"
)

const pollTTL = time.Minute

// scriptedPoller wraps the simulated system's poller with hooks.
type scriptedPoller struct {
	*fakesys.System
	mu    sync.Mutex
	poll  func(ctx context.Context, stream string, cursor json.RawMessage) (connector.PollPage, error)
	after func(page connector.PollPage)
	calls int
}

func (s *scriptedPoller) Poll(ctx context.Context, stream string, cursor json.RawMessage) (connector.PollPage, error) {
	s.mu.Lock()
	s.calls++
	poll, after := s.poll, s.after
	s.mu.Unlock()
	if poll != nil {
		return poll(ctx, stream, cursor)
	}
	page, err := s.System.Poll(ctx, stream, cursor)
	if err == nil && after != nil {
		after(page)
	}
	return page, err
}

func (s *scriptedPoller) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func (e *env) poller(c connector.Connector, owner string, gate *capture.Gate, ops capture.OperationRequester, objectTypes ...string) *capture.Poller {
	return capture.NewPoller(capture.PollerOptions{
		Store: e.st, Intake: e.in, Connector: c, Connection: e.sysConnection(), Stream: "widget",
		Gate: gate, Ops: ops, Clock: e.clk, Owner: owner, LeaseTTL: pollTTL, Metrics: e.m,
		ObjectTypes: objectTypes, Rand: rand.New(rand.NewPCG(3, 4)), IDs: e.ids,
	})
}

func (e *env) cursor() store.CursorLease {
	c, _ := e.st.Cursor(store.CursorKey{Connection: "sys", Stream: "widget"})
	return c
}

func (e *env) putWidgets(n int) {
	for i := 1; i <= n; i++ {
		id := fmt.Sprintf("w%d", i)
		e.sys.Put("widget", id, map[string]any{"name": id, "code": id})
	}
}

func pollStep(t *testing.T, p *capture.Poller) capture.StepResult {
	t.Helper()
	res, err := p.Step(context.Background())
	if err != nil {
		t.Fatalf("poll step (%s): %v", res.State, err)
	}
	return res
}

func TestPollerCommitsPositionWithEvents(t *testing.T) {
	e := newEnv(t)
	e.putWidgets(5)
	p := e.poller(e.sys, "node-a", nil, nil)

	res := pollStep(t, p)
	if res.State != "polled" || res.Records != 2 || !res.More || res.Wait != 0 {
		t.Fatalf("step 1 = %+v", res)
	}
	if got := string(e.cursor().Position); got != "2" || len(e.st.AllEvents()) != 2 {
		t.Fatalf("after page 1: cursor %s, %d events", got, len(e.st.AllEvents()))
	}
	pollStep(t, p)
	res = pollStep(t, p)
	if res.Records != 1 || res.More || res.Wait != time.Minute {
		t.Fatalf("last page = %+v", res)
	}
	if got := string(e.cursor().Position); got != "5" || len(e.st.AllEvents()) != 5 {
		t.Fatalf("final: cursor %s, %d events", got, len(e.st.AllEvents()))
	}
	for _, ev := range e.st.AllEvents() {
		if ev.Origin != store.OriginPoll {
			t.Fatalf("origin = %s", ev.Origin)
		}
	}
	// An empty final page means the reader is caught up.
	if res := pollStep(t, p); res.Records != 0 || metricValue(e.m.CursorLagSeconds.WithLabelValues("sys", "widget")) != 0 {
		t.Fatalf("idle step = %+v", res)
	}
}

// A crash (or failure) between reading a page and committing it leaves the
// old position: the page is read again and nothing is lost or duplicated.
func TestPollerFailedCommitRereadsPage(t *testing.T) {
	e := newEnv(t)
	e.putWidgets(3)
	p := e.poller(e.sys, "node-a", nil, nil)
	fail := true
	e.st.set(func(s *testStore) {
		s.failAdvance = func() error {
			if fail {
				fail = false
				return errInjected
			}
			return nil
		}
	})
	res, err := p.Step(context.Background())
	if err == nil || res.State != "error" || res.Wait <= 0 {
		t.Fatalf("failed commit: res %+v err %v", res, err)
	}
	if len(e.st.AllEvents()) != 0 || string(e.cursor().Position) != "null" {
		t.Fatalf("partial commit: %d events, cursor %s", len(e.st.AllEvents()), e.cursor().Position)
	}
	for i := 0; i < 3; i++ {
		pollStep(t, p)
	}
	if n := len(e.st.AllEvents()); n != 3 {
		t.Fatalf("%d events, want 3", n)
	}
}

func TestPollerTakeoverAfterCrashContinuesWithoutLossOrDuplicates(t *testing.T) {
	e := newEnv(t)
	e.putWidgets(5)
	a := e.poller(e.sys, "node-a", nil, nil)
	pollStep(t, a) // commits w1, w2; then node-a "crashes" without releasing

	b := e.poller(e.sys, "node-b", nil, nil)
	if res := pollStep(t, b); res.State != "lease_held" || res.Wait != time.Minute {
		t.Fatalf("second replica = %+v", res)
	}
	e.clk.Advance(pollTTL + time.Second)
	for {
		res := pollStep(t, b)
		if !res.More {
			break
		}
	}
	if n := len(e.st.AllEvents()); n != 5 {
		t.Fatalf("%d events, want 5", n)
	}
	// The crashed replica wakes up: its lease was taken over, so it
	// neither commits nor advances the cursor.
	e.sys.Put("widget", "w9", map[string]any{"name": "late", "code": "late"})
	if res := pollStep(t, a); res.State != "fenced" {
		t.Fatalf("stale replica = %+v", res)
	}
	if n := len(e.st.AllEvents()); n != 5 {
		t.Fatalf("stale replica wrote events: %d", n)
	}
}

func TestPollerOverlappingPagesAreDeduplicatedByIntake(t *testing.T) {
	e := newEnv(t)
	e.putWidgets(4)
	sp := &scriptedPoller{System: e.sys}
	var prev []connector.Record
	sp.poll = func(ctx context.Context, stream string, cursor json.RawMessage) (connector.PollPage, error) {
		page, err := e.sys.Poll(ctx, stream, cursor)
		if err != nil {
			return page, err
		}
		// Re-emit the previous page, as an overlapping time window does.
		recs := append(append([]connector.Record(nil), prev...), page.Records...)
		prev = page.Records
		page.Records = recs
		return page, nil
	}
	p := e.poller(sp, "node-a", nil, nil)
	for i := 0; i < 3; i++ {
		pollStep(t, p)
	}
	if n := len(e.st.AllEvents()); n != 4 {
		t.Fatalf("%d events, want 4", n)
	}
}

func TestPollerPausesUnderBackpressureAndResumes(t *testing.T) {
	e := newEnv(t)
	gate := capture.NewGate(e.st, config.Backpressure{HighWatermark: 3, LowWatermark: 1, IngressRejectAt: 100}, e.clk, e.m)
	e.putWidgets(3)
	sp := &scriptedPoller{System: e.sys}
	p := e.poller(sp, "node-a", gate, nil)
	pollStep(t, p) // two entities -> two due work rows
	pollStep(t, p) // three
	ctx := context.Background()
	if err := gate.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if !gate.Paused(tenant) || metricValue(e.m.BackpressureOn.WithLabelValues(tenant)) != 1 {
		t.Fatal("gate not paused at the high watermark")
	}
	calls := sp.callCount()
	if res := pollStep(t, p); res.State != "paused" || res.Wait != capture.GateRefreshInterval {
		t.Fatalf("paused step = %+v", res)
	}
	if sp.callCount() != calls {
		t.Fatal("paused poller called the source")
	}

	drain := func(n int) {
		leases, err := e.st.ClaimEntities(ctx, "worker", n, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		for _, l := range leases {
			if err := e.st.ReleaseEntity(ctx, l, time.Time{}); err != nil {
				t.Fatal(err)
			}
		}
	}
	drain(1) // 2 due: between the watermarks, still paused (hysteresis)
	_ = gate.Refresh(ctx)
	if !gate.Paused(tenant) {
		t.Fatal("resumed above the low watermark")
	}
	drain(1) // 1 due: at the low watermark
	_ = gate.Refresh(ctx)
	if gate.Paused(tenant) {
		t.Fatal("still paused at the low watermark")
	}
	if res := pollStep(t, p); res.State != "polled" {
		t.Fatalf("resumed step = %+v", res)
	}
	if sp.callCount() != calls+1 {
		t.Fatal("source not polled after resume")
	}
}

func TestPollerResyncRequired(t *testing.T) {
	e := newEnv(t)
	sp := &scriptedPoller{System: e.sys}
	sp.poll = func(context.Context, string, json.RawMessage) (connector.PollPage, error) {
		return connector.PollPage{}, fmt.Errorf("change window exceeded: %w", connector.ErrResyncRequired)
	}
	ops := &recordingOps{}
	p := e.poller(sp, "node-a", nil, ops, "widget", "gadget", "unmapped")
	res, err := p.Step(context.Background())
	if err != nil || res.State != "resync_required" {
		t.Fatalf("res %+v err %v", res, err)
	}
	c := e.cursor()
	if c.Status != store.CursorResyncRequired || c.StatusDetail == "" || c.Owner != "" {
		t.Fatalf("cursor = %+v (status set, lease released)", c)
	}
	dl := e.st.intakeDead()
	if len(dl) != 1 || dl[0].Kind != store.DeadCursor || dl[0].Ref != "sys/widget" || dl[0].Class != "resync_required" {
		t.Fatalf("dead letters = %+v", dl)
	}
	got := ops.all()
	if len(got) != 2 {
		t.Fatalf("operations = %+v, want one per mapped object type", got)
	}
	for i, ot := range []string{"widget", "gadget"} {
		var args capture.ReconcileArgs
		if err := json.Unmarshal(got[i].Args, &args); err != nil {
			t.Fatal(err)
		}
		if got[i].Kind != store.OpReconcile || args.Tenant != tenant || args.Connection != "sys" || args.ObjectType != ot {
			t.Fatalf("operation %d = %+v %+v", i, got[i], args)
		}
	}
	// While the cursor waits for reconciliation the source is not polled.
	calls := sp.callCount()
	if res := pollStep(t, p); res.State != "inactive" || sp.callCount() != calls {
		t.Fatalf("inactive step = %+v", res)
	}
	if len(ops.all()) != 2 {
		t.Fatal("reconciliation requested again")
	}
}

func TestPollerSourceErrorBacksOff(t *testing.T) {
	e := newEnv(t)
	sp := &scriptedPoller{System: e.sys}
	sp.poll = func(context.Context, string, json.RawMessage) (connector.PollPage, error) {
		return connector.PollPage{}, &connector.Error{Class: connector.ClassRetryable}
	}
	p := e.poller(sp, "node-a", nil, nil)
	var waits []time.Duration
	for i := 0; i < 4; i++ {
		res, err := p.Step(context.Background())
		if err == nil || res.State != "error" {
			t.Fatalf("res %+v err %v", res, err)
		}
		waits = append(waits, res.Wait)
	}
	// Base interval/4 = 15 s, doubling, jitter within [0.8, 1.2].
	for i, w := range waits {
		base := (15 * time.Second) << i
		if w < base*8/10 || w > base*12/10 {
			t.Fatalf("wait %d = %v, want about %v", i, w, base)
		}
	}
	if string(e.cursor().Position) != "null" {
		t.Fatal("cursor advanced on error")
	}
}

func TestPollerLeaseLostDuringPollCommitsNothing(t *testing.T) {
	e := newEnv(t)
	e.putWidgets(2)
	sp := &scriptedPoller{System: e.sys}
	sp.after = func(connector.PollPage) {
		e.clk.Advance(pollTTL + time.Second)
		if _, err := e.st.ClaimCursor(context.Background(), store.CursorKey{Connection: "sys", Stream: "widget"}, tenant, "node-b", pollTTL); err != nil {
			t.Error(err)
		}
	}
	p := e.poller(sp, "node-a", nil, nil)
	if res := pollStep(t, p); res.State != "fenced" {
		t.Fatalf("res = %+v", res)
	}
	if len(e.st.AllEvents()) != 0 || string(e.cursor().Position) != "null" || e.cursor().Owner != "node-b" {
		t.Fatalf("fenced commit leaked: events %d cursor %+v", len(e.st.AllEvents()), e.cursor())
	}
	if v := metricValue(e.m.FencedCommits.WithLabelValues("poll")); v != 1 {
		t.Fatalf("fenced metric = %v", v)
	}
}

func TestPollerRunReleasesCursorOnShutdown(t *testing.T) {
	e := newEnv(t)
	e.putWidgets(3)
	p := e.poller(e.sys, "node-a", nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()
	deadline := time.Now().Add(5 * time.Second)
	for len(e.st.AllEvents()) < 3 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	// Run is now sleeping for the poll interval on the fake clock.
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if n := len(e.st.AllEvents()); n != 3 {
		t.Fatalf("%d events", n)
	}
	if c := e.cursor(); c.Owner != "" || string(c.Position) != "3" {
		t.Fatalf("cursor after shutdown = %+v", c)
	}
}
