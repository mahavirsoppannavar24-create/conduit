package capture_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/conduitsync/conduit/internal/capture"
	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/store"
)

// cdcTTL is long against real time so background renewals never fire in
// these tests; takeovers are simulated by advancing the store's fake clock.
const cdcTTL = time.Hour

// scriptedCDC is a test change stream: each RunCDC call runs the script with
// the 1-based call number.
type scriptedCDC struct {
	mu     sync.Mutex
	starts []json.RawMessage
	acked  []string
	script func(call int, ctx context.Context, pos json.RawMessage, sink connector.CDCSink) error
}

func (s *scriptedCDC) ID() string                           { return "sys" }
func (s *scriptedCDC) Kind() string                         { return "simulated-cdc" }
func (s *scriptedCDC) Capabilities() connector.Capabilities { return connector.Capabilities{CDC: true} }

func (s *scriptedCDC) RunCDC(ctx context.Context, pos json.RawMessage, sink connector.CDCSink) error {
	s.mu.Lock()
	s.starts = append(s.starts, append(json.RawMessage(nil), pos...))
	n := len(s.starts)
	s.mu.Unlock()
	return s.script(n, ctx, pos, sink)
}

// commit commits and records the acknowledgement the way a source does:
// only after Commit returned nil.
func (s *scriptedCDC) commit(ctx context.Context, sink connector.CDCSink, pos string, recs ...connector.Record) error {
	if err := sink.Commit(ctx, recs, json.RawMessage(pos)); err != nil {
		return err
	}
	s.mu.Lock()
	s.acked = append(s.acked, pos)
	s.mu.Unlock()
	return nil
}

func (s *scriptedCDC) startPositions() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.starts))
	for i, p := range s.starts {
		out[i] = string(p)
	}
	return out
}

func (s *scriptedCDC) ackCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.acked)
}

func widgetRec(id string, version int64) connector.Record {
	return connector.Record{ObjectType: "widget", ID: id, Version: version, Data: map[string]any{"name": id, "code": id}}
}

func (e *env) cdc(src connector.Connector, owner string, gate *capture.Gate, ops capture.OperationRequester) *capture.CDC {
	return capture.NewCDC(capture.CDCOptions{
		Store: e.st, Intake: e.in, Connector: src, Connection: config.Connection{ID: "sys", Tenant: tenant},
		Gate: gate, Ops: ops, Clock: clock.Real{}, Owner: owner, LeaseTTL: cdcTTL, Metrics: e.m,
		RetryInterval: 10 * time.Millisecond, IDs: e.ids,
	})
}

func runAsync(t *testing.T, c *capture.CDC) (cancel func()) {
	t.Helper()
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	return func() {
		stop()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("cdc run: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("cdc runner did not stop")
		}
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func (e *env) cdcCursor() store.CursorLease {
	c, _ := e.st.Cursor(store.CursorKey{Connection: "sys", Stream: capture.CDCStream})
	return c
}

// A sink commit stores every record of the batch and the position, or
// nothing; the source acknowledges only committed positions and the stream
// restarts from the committed position.
func TestCDCCommitIsAtomic(t *testing.T) {
	e := newEnv(t)
	failed := false
	e.st.set(func(s *testStore) {
		s.failAppend = func(n int) error {
			if n == 2 && !failed {
				failed = true
				return errInjected
			}
			return nil
		}
	})
	eventsAtRestart := -1
	src := &scriptedCDC{}
	src.script = func(call int, ctx context.Context, _ json.RawMessage, sink connector.CDCSink) error {
		if call == 2 {
			eventsAtRestart = len(e.st.AllEvents())
		}
		if err := src.commit(ctx, sink, `{"lsn":"0/10"}`, widgetRec("w1", 10), widgetRec("w2", 10)); err != nil {
			return err
		}
		<-ctx.Done()
		return nil
	}
	stop := runAsync(t, e.cdc(src, "node-a", nil, nil))
	waitFor(t, "two committed events", func() bool { return len(e.st.AllEvents()) == 2 })
	stop()

	if eventsAtRestart != 0 {
		t.Fatalf("failed commit left %d events", eventsAtRestart)
	}
	if got := src.startPositions(); len(got) != 2 || got[0] != "" || got[1] != "" {
		t.Fatalf("start positions = %q (the failed commit must not advance)", got)
	}
	if src.ackCount() != 1 || string(e.cdcCursor().Position) != `{"lsn":"0/10"}` {
		t.Fatalf("acked %d, cursor %s", src.ackCount(), e.cdcCursor().Position)
	}
	for _, ev := range e.st.AllEvents() {
		if ev.Origin != store.OriginCDC {
			t.Fatalf("origin = %s", ev.Origin)
		}
	}
}

func TestCDCFencedSinkStopsSource(t *testing.T) {
	e := newEnv(t)
	var commitErr error
	stopped := make(chan struct{})
	src := &scriptedCDC{}
	src.script = func(call int, ctx context.Context, _ json.RawMessage, sink connector.CDCSink) error {
		if call > 1 {
			<-ctx.Done()
			return nil
		}
		if err := src.commit(ctx, sink, `1`, widgetRec("w1", 1)); err != nil {
			return err
		}
		// Another replica takes the cursor over after our lease expired.
		e.clk.Advance(2 * cdcTTL)
		if _, err := e.st.ClaimCursor(context.Background(), store.CursorKey{Connection: "sys", Stream: capture.CDCStream}, tenant, "node-b", cdcTTL); err != nil {
			return err
		}
		commitErr = src.commit(ctx, sink, `2`, widgetRec("w2", 2))
		select {
		case <-ctx.Done():
			close(stopped)
		case <-time.After(5 * time.Second):
		}
		return commitErr
	}
	stop := runAsync(t, e.cdc(src, "node-a", nil, nil))
	select {
	case <-stopped:
	case <-time.After(6 * time.Second):
		t.Fatal("source was not cancelled after a fenced commit")
	}
	time.Sleep(50 * time.Millisecond) // the runner retries the claim and finds it held
	stop()

	if !errors.Is(commitErr, store.ErrFenced) {
		t.Fatalf("commit error = %v, want ErrFenced", commitErr)
	}
	if n := len(e.st.AllEvents()); n != 1 {
		t.Fatalf("%d events, want only the first batch", n)
	}
	c := e.cdcCursor()
	if string(c.Position) != "1" || c.Owner != "node-b" {
		t.Fatalf("cursor = %+v", c)
	}
	if got := src.startPositions(); len(got) != 1 {
		t.Fatalf("stream restarted without the lease: %q", got)
	}
	if v := metricValue(e.m.FencedCommits.WithLabelValues("cdc")); v != 1 {
		t.Fatalf("fenced metric = %v", v)
	}
}

func TestCDCRestartResumesFromCommittedPosition(t *testing.T) {
	e := newEnv(t)
	src := &scriptedCDC{}
	src.script = func(call int, ctx context.Context, _ json.RawMessage, sink connector.CDCSink) error {
		if call == 1 {
			if err := src.commit(ctx, sink, `7`, widgetRec("w1", 7)); err != nil {
				return err
			}
		}
		<-ctx.Done()
		return nil
	}
	stop := runAsync(t, e.cdc(src, "node-a", nil, nil))
	waitFor(t, "first commit", func() bool { return len(e.st.AllEvents()) == 1 })
	stop()
	if c := e.cdcCursor(); c.Owner != "" {
		t.Fatalf("cursor not released: %+v", c)
	}
	stop = runAsync(t, e.cdc(src, "node-b", nil, nil))
	waitFor(t, "second start", func() bool { return len(src.startPositions()) == 2 })
	stop()
	if got := src.startPositions(); got[1] != "7" {
		t.Fatalf("restart position = %q, want 7", got[1])
	}
}

func TestCDCGatePausesAndResumesStream(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	gate := capture.NewGate(e.st, config.Backpressure{HighWatermark: 1, LowWatermark: 0, IngressRejectAt: 100}, e.clk, e.m)
	gate.Track(tenant)
	backlog := func() {
		err := e.st.WithIntake(ctx, func(tx store.IntakeTx) error {
			_, err := e.in.Observe(tx, "sys", widgetRec(fmt.Sprintf("b%d", time.Now().UnixNano()), 1), store.OriginPoll, "test")
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := gate.Refresh(ctx); err != nil {
			t.Fatal(err)
		}
	}
	drain := func() {
		leases, err := e.st.ClaimEntities(ctx, "worker", 100, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		for _, l := range leases {
			if err := e.st.ReleaseEntity(ctx, l, time.Time{}); err != nil {
				t.Fatal(err)
			}
		}
		if err := gate.Refresh(ctx); err != nil {
			t.Fatal(err)
		}
	}
	backlog()
	if !gate.Paused(tenant) {
		t.Fatal("gate not paused")
	}
	cancelled := make(chan error, 4)
	src := &scriptedCDC{}
	src.script = func(call int, ctx context.Context, _ json.RawMessage, sink connector.CDCSink) error {
		if call == 1 {
			if err := src.commit(ctx, sink, `5`, widgetRec("w1", 5)); err != nil {
				return err
			}
		}
		<-ctx.Done()
		cancelled <- context.Cause(ctx)
		return nil
	}
	stop := runAsync(t, e.cdc(src, "node-a", gate, nil))
	defer stop()
	time.Sleep(200 * time.Millisecond)
	if n := len(src.startPositions()); n != 0 {
		t.Fatalf("stream started while paused (%d)", n)
	}
	drain()
	waitFor(t, "stream start after resume", func() bool { return len(src.startPositions()) == 1 && src.ackCount() == 1 })

	backlog() // pause while streaming: the stream is cancelled
	select {
	case cause := <-cancelled:
		if cause == nil {
			t.Fatal("stream cancelled without cause")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stream not stopped by backpressure")
	}
	drain()
	waitFor(t, "stream restart", func() bool { return len(src.startPositions()) == 2 })
	if got := src.startPositions(); got[0] != "" || got[1] != "5" {
		t.Fatalf("start positions = %q", got)
	}
}

func TestCDCResyncRequired(t *testing.T) {
	e := newEnv(t)
	src := &scriptedCDC{}
	src.script = func(int, context.Context, json.RawMessage, connector.CDCSink) error {
		return fmt.Errorf("replication slot missing: %w", connector.ErrResyncRequired)
	}
	ops := &recordingOps{}
	stop := runAsync(t, e.cdc(src, "node-a", nil, ops))
	waitFor(t, "reconcile requests", func() bool { return len(ops.all()) == 2 })
	time.Sleep(50 * time.Millisecond)
	stop()
	c := e.cdcCursor()
	if c.Status != store.CursorResyncRequired || c.Owner != "" {
		t.Fatalf("cursor = %+v", c)
	}
	if n := len(src.startPositions()); n != 1 {
		t.Fatalf("stream restarted %d times while resync is required", n-1)
	}
	dl := e.st.intakeDead()
	if len(dl) != 1 || dl[0].Kind != store.DeadCursor || dl[0].Ref != "sys/cdc" {
		t.Fatalf("dead letters = %+v", dl)
	}
	var types []string
	for _, op := range ops.all() {
		var a capture.ReconcileArgs
		_ = json.Unmarshal(op.Args, &a)
		types = append(types, a.ObjectType)
	}
	if fmt.Sprint(types) != "[widget gadget]" {
		t.Fatalf("reconcile requested for %v", types)
	}
}

func TestCDCWithoutSourceIsUnavailable(t *testing.T) {
	e := newEnv(t)
	err := e.cdc(webhookOnly{}, "node-a", nil, nil).Run(context.Background())
	if connector.ClassOf(err) != connector.ClassUnavailable {
		t.Fatalf("err = %v", err)
	}
}
