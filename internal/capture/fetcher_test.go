package capture_test

import (
	"context"
	"math/rand/v2"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/conduitsync/conduit/internal/capture"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/intake"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/testkit/fakesys"
)

// hookedFetcher wraps the simulated system to control batch size, record
// calls, replace Fetch, or run code after a read was served.
type hookedFetcher struct {
	*fakesys.System
	batch int
	mu    sync.Mutex
	calls [][]string
	fetch func(ctx context.Context, objectType string, ids []string) ([]connector.Record, error)
	after func(ids []string)
}

func (h *hookedFetcher) MaxFetchBatch() int {
	if h.batch > 0 {
		return h.batch
	}
	return h.System.MaxFetchBatch()
}

func (h *hookedFetcher) Fetch(ctx context.Context, objectType string, ids []string) ([]connector.Record, error) {
	h.mu.Lock()
	h.calls = append(h.calls, append([]string(nil), ids...))
	fetch, after := h.fetch, h.after
	h.mu.Unlock()
	if fetch != nil {
		return fetch(ctx, objectType, ids)
	}
	recs, err := h.System.Fetch(ctx, objectType, ids)
	if after != nil {
		after(ids)
	}
	return recs, err
}

func (h *hookedFetcher) setFetch(f func(ctx context.Context, objectType string, ids []string) ([]connector.Record, error)) {
	h.mu.Lock()
	h.fetch = f
	h.mu.Unlock()
}

func (h *hookedFetcher) callLog() [][]string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([][]string(nil), h.calls...)
}

const fetchTTL = time.Minute

func (e *env) fetcher(conns connector.Set) *capture.Fetcher {
	return capture.NewFetcher(capture.FetcherOptions{
		Store: e.st, Intake: e.in, Connectors: conns, Clock: e.clk, Owner: "node-a",
		LeaseTTL: fetchTTL, Metrics: e.m, IDs: e.ids, Rand: rand.New(rand.NewPCG(1, 2)),
		RequestTimeout: func(string) time.Duration { return 5 * time.Second },
	})
}

func (e *env) step(f *capture.Fetcher) int {
	e.t.Helper()
	n, err := f.Step(context.Background())
	if err != nil {
		e.t.Fatalf("fetch step: %v", err)
	}
	return n
}

func TestFetcherCoalescesGroupsAndChunks(t *testing.T) {
	e := newEnv(t)
	hf := &hookedFetcher{System: e.sys, batch: 2}
	for _, id := range []string{"w1", "w2", "w3", "w4", "w5"} {
		e.sys.Put("widget", id, map[string]any{"name": "N " + id, "code": "C-" + id})
	}
	e.sys.Put("gadget", "g1", map[string]any{"name": "G"})
	for i := 0; i < 3; i++ {
		e.enqueue("sys", "widget", "w1", capture.ReasonWebhook, false)
	}
	for _, id := range []string{"w2", "w3", "w4", "w5"} {
		e.enqueue("sys", "widget", id, capture.ReasonWebhook, false)
	}
	e.enqueue("sys", "gadget", "g1", capture.ReasonWebhook, false)
	if n := e.pendingFetches(); n != 6 {
		t.Fatalf("%d fetch tasks, want 6 (three hints for w1 coalesce)", n)
	}

	f := e.fetcher(connector.Set{"sys": hf})
	if n := e.step(f); n != 6 {
		t.Fatalf("claimed %d", n)
	}
	want := [][]string{{"g1"}, {"w1", "w2"}, {"w3", "w4"}, {"w5"}}
	if got := hf.callLog(); !reflect.DeepEqual(got, want) {
		t.Fatalf("fetch calls = %v, want %v", got, want)
	}
	for _, id := range []string{"w1", "w2", "w3", "w4", "w5"} {
		evs := e.eventsFor("sys", "widget", id)
		if len(evs) != 1 || evs[0].Origin != store.OriginWebhook || evs[0].Causation != "fetch:webhook" {
			t.Fatalf("%s events = %+v", id, evs)
		}
	}
	if n := e.pendingFetches(); n != 0 {
		t.Fatalf("%d tasks left", n)
	}
}

// A change that happens after the provider served our read must not be
// lost: its hint re-arms the task, which runs again.
func TestFetcherReArmsWhenHintArrivesDuringFetch(t *testing.T) {
	e := newEnv(t)
	hf := &hookedFetcher{System: e.sys}
	e.sys.Put("widget", "w1", map[string]any{"name": "v1", "code": "C1"})
	e.enqueue("sys", "widget", "w1", capture.ReasonWebhook, false)
	once := sync.Once{}
	hf.after = func([]string) {
		once.Do(func() {
			e.sys.Put("widget", "w1", map[string]any{"name": "v2", "code": "C1"})
			e.enqueue("sys", "widget", "w1", capture.ReasonWebhook, false)
		})
	}
	f := e.fetcher(connector.Set{"sys": hf})
	e.step(f)
	if n := e.pendingFetches(); n != 1 {
		t.Fatalf("task not re-armed: %d pending", n)
	}
	if n := e.step(f); n != 1 {
		t.Fatalf("re-armed task not due immediately (claimed %d)", n)
	}
	evs := e.eventsFor("sys", "widget", "w1")
	if len(evs) != 2 || evs[0].Version != 1 || evs[1].Version != 2 {
		t.Fatalf("events = %+v", evs)
	}
	if n := e.pendingFetches(); n != 0 {
		t.Fatalf("%d tasks left", n)
	}
}

func claimAttempts(t *testing.T, e *env) []store.FetchTask {
	t.Helper()
	ts, err := e.st.ClaimFetches(context.Background(), "peek", 100, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	return ts
}

func TestFetcherTransientErrorsBackOff(t *testing.T) {
	cases := []struct {
		name       string
		err        error
		notBefore  time.Duration
		dueBy      time.Duration
		retryAfter bool
	}{
		{"retryable with Retry-After", &connector.Error{Class: connector.ClassRetryable, RetryAfter: 5 * time.Minute}, 4*time.Minute + 59*time.Second, 5 * time.Minute, true},
		{"uncertain read", context.DeadlineExceeded, 1500 * time.Millisecond, 2500 * time.Millisecond, false},
		{"retryable", &connector.Error{Class: connector.ClassRetryable}, 1500 * time.Millisecond, 2500 * time.Millisecond, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			hf := &hookedFetcher{System: e.sys}
			e.sys.Put("widget", "w1", map[string]any{"name": "n", "code": "c"})
			e.enqueue("sys", "widget", "w1", capture.ReasonWebhook, false)
			hf.setFetch(func(context.Context, string, []string) ([]connector.Record, error) { return nil, tc.err })
			f := e.fetcher(connector.Set{"sys": hf})
			e.step(f)
			hf.setFetch(nil)
			if len(e.st.AllEvents()) != 0 {
				t.Fatal("event written for a failed fetch")
			}
			e.clk.Advance(tc.notBefore)
			if n := e.step(f); n != 0 {
				t.Fatalf("task retried after %v", tc.notBefore)
			}
			e.clk.Advance(tc.dueBy - tc.notBefore)
			if n := e.step(f); n != 1 {
				t.Fatalf("task not retried by %v", tc.dueBy)
			}
			if len(e.eventsFor("sys", "widget", "w1")) != 1 {
				t.Fatal("retried fetch did not capture the record")
			}
		})
	}
}

func TestFetcherTransientErrorsNeverDeadLetter(t *testing.T) {
	e := newEnv(t)
	hf := &hookedFetcher{System: e.sys}
	e.enqueue("sys", "widget", "w1", capture.ReasonWebhook, false)
	hf.setFetch(func(context.Context, string, []string) ([]connector.Record, error) {
		return nil, &connector.Error{Class: connector.ClassRetryable}
	})
	f := e.fetcher(connector.Set{"sys": hf})
	for i := 0; i < capture.FetchMaxAttempts+4; i++ {
		e.step(f)
		e.clk.Advance(13 * time.Minute)
	}
	if n := len(e.st.DeadLetters()); n != 0 {
		t.Fatalf("%d dead letters for a transient failure", n)
	}
	if n := e.pendingFetches(); n != 1 {
		t.Fatalf("%d tasks", n)
	}
}

func TestFetcherPermanentErrorsDeadLetterAfterMaxAttempts(t *testing.T) {
	for _, class := range []connector.Class{connector.ClassAuth, connector.ClassRejected, connector.ClassUnavailable} {
		t.Run(class.String(), func(t *testing.T) {
			e := newEnv(t)
			hf := &hookedFetcher{System: e.sys}
			e.enqueue("sys", "widget", "w1", capture.ReasonWebhook, false)
			hf.setFetch(func(context.Context, string, []string) ([]connector.Record, error) {
				return nil, &connector.Error{Class: class, Connection: "sys", Op: "fetch", Message: "refused"}
			})
			f := e.fetcher(connector.Set{"sys": hf})
			for i := 1; i <= capture.FetchMaxAttempts; i++ {
				if n := e.step(f); n != 1 {
					t.Fatalf("attempt %d: claimed %d", i, n)
				}
				if i < capture.FetchMaxAttempts && len(e.st.DeadLetters()) != 0 {
					t.Fatalf("dead-lettered after %d attempts", i)
				}
				e.clk.Advance(13 * time.Minute) // beyond max backoff with jitter
			}
			dl := e.st.DeadLetters()
			if len(dl) != 1 || dl[0].Kind != store.DeadFetch || dl[0].Class != class.String() ||
				dl[0].Ref != "sys/widget/w1" || dl[0].Tenant != tenant || dl[0].Connection != "sys" {
				t.Fatalf("dead letters = %+v", dl)
			}
			if n := e.pendingFetches(); n != 0 {
				t.Fatalf("%d tasks left", n)
			}
		})
	}
}

func TestFetcherNotFoundObservesTombstone(t *testing.T) {
	e := newEnv(t)
	hf := &hookedFetcher{System: e.sys}
	e.sys.Put("widget", "w1", map[string]any{"name": "n", "code": "c"})
	e.enqueue("sys", "widget", "w1", capture.ReasonWebhook, false)
	f := e.fetcher(connector.Set{"sys": hf})
	e.step(f)

	hf.setFetch(func(context.Context, string, []string) ([]connector.Record, error) {
		return nil, &connector.Error{Class: connector.ClassNotFound, Status: 404}
	})
	e.enqueue("sys", "widget", "w1", capture.ReasonWebhook, true)
	e.step(f)
	evs := e.eventsFor("sys", "widget", "w1")
	if len(evs) != 2 || evs[1].Kind != store.EventDeleted {
		t.Fatalf("events = %+v", evs)
	}
	if n := e.pendingFetches(); n != 0 {
		t.Fatalf("%d tasks left", n)
	}
}

func TestFetcherIsolatesCallLevelNotFound(t *testing.T) {
	e := newEnv(t)
	hf := &hookedFetcher{System: e.sys}
	for _, id := range []string{"w1", "w2"} {
		e.sys.Put("widget", id, map[string]any{"name": id, "code": id})
		e.enqueue("sys", "widget", id, capture.ReasonWebhook, false)
	}
	f := e.fetcher(connector.Set{"sys": hf})
	e.step(f)
	for _, id := range []string{"w1", "w2"} {
		if _, err := e.sys.Set("widget", id, "name", id+"-v2"); err != nil {
			t.Fatal(err)
		}
		e.enqueue("sys", "widget", id, capture.ReasonWebhook, false)
	}
	hf.setFetch(func(ctx context.Context, ot string, ids []string) ([]connector.Record, error) {
		if len(ids) > 1 {
			return nil, &connector.Error{Class: connector.ClassNotFound}
		}
		return e.sys.Fetch(ctx, ot, ids)
	})
	e.step(f)
	calls := hf.callLog()[1:]
	if want := [][]string{{"w1", "w2"}, {"w1"}, {"w2"}}; !reflect.DeepEqual(calls, want) {
		t.Fatalf("calls = %v, want %v", calls, want)
	}
	for _, id := range []string{"w1", "w2"} {
		evs := e.eventsFor("sys", "widget", id)
		if len(evs) != 2 || evs[1].Kind != store.EventObserved {
			t.Fatalf("%s events = %+v", id, evs)
		}
	}
}

func TestFetcherMissingRecordIsNotTreatedAsDeletion(t *testing.T) {
	e := newEnv(t)
	hf := &hookedFetcher{System: e.sys}
	e.enqueue("sys", "widget", "w1", capture.ReasonWebhook, false)
	hf.setFetch(func(context.Context, string, []string) ([]connector.Record, error) { return nil, nil })
	e.step(e.fetcher(connector.Set{"sys": hf}))
	if n := len(e.st.AllEvents()); n != 0 {
		t.Fatalf("%d events", n)
	}
	e.clk.Advance(3 * time.Second)
	ts := claimAttempts(t, e)
	if len(ts) != 1 || ts[0].Attempts != 1 {
		t.Fatalf("tasks = %+v", ts)
	}
}

func TestFetcherDeadLettersWhenConnectorCannotFetch(t *testing.T) {
	e := newEnv(t)
	e.enqueue("hook", "ticket", "t1", capture.ReasonWebhook, false)
	e.enqueue("ghost", "thing", "x1", capture.ReasonWebhook, false)
	f := e.fetcher(connector.Set{"sys": e.sys, "hook": webhookOnly{}})
	e.step(f)
	dl := e.st.DeadLetters()
	if len(dl) != 2 {
		t.Fatalf("dead letters = %+v", dl)
	}
	for _, d := range dl {
		if d.Kind != store.DeadFetch || d.Class != "unavailable" || d.Message == "" {
			t.Fatalf("dead letter = %+v", d)
		}
	}
	if n := e.pendingFetches(); n != 0 {
		t.Fatalf("%d tasks left", n)
	}
}

func TestFetcherOriginFollowsReason(t *testing.T) {
	e := newEnv(t)
	reasons := map[string]store.Origin{
		"w1": store.OriginWebhook, "w2": store.OriginVerify, "w3": store.OriginReconcile, "w4": store.OriginPoll,
	}
	names := map[string]string{"w1": capture.ReasonWebhook, "w2": capture.ReasonVerify, "w3": capture.ReasonReconcile, "w4": intake.ReasonDeferredIdentity}
	for id, reason := range names {
		e.sys.Put("widget", id, map[string]any{"name": id, "code": id})
		e.enqueue("sys", "widget", id, reason, false)
	}
	e.step(e.fetcher(connector.Set{"sys": e.sys}))
	for id, want := range reasons {
		evs := e.eventsFor("sys", "widget", id)
		if len(evs) != 1 || evs[0].Origin != want {
			t.Fatalf("%s events = %+v, want origin %s", id, evs, want)
		}
	}
}

// A worker whose lease expired and was taken over commits nothing: the new
// holder fetches again.
func TestFetcherFencedCommitWritesNothing(t *testing.T) {
	e := newEnv(t)
	hf := &hookedFetcher{System: e.sys}
	e.sys.Put("widget", "w1", map[string]any{"name": "n", "code": "c"})
	e.enqueue("sys", "widget", "w1", capture.ReasonWebhook, false)
	var stolen []store.FetchTask
	hf.after = func([]string) {
		e.clk.Advance(fetchTTL + time.Second)
		ts, err := e.st.ClaimFetches(context.Background(), "node-b", 10, fetchTTL)
		if err != nil {
			t.Error(err)
		}
		stolen = ts
	}
	e.step(e.fetcher(connector.Set{"sys": hf}))
	if len(stolen) != 1 {
		t.Fatalf("takeover claimed %d tasks", len(stolen))
	}
	if n := len(e.st.AllEvents()); n != 0 {
		t.Fatalf("fenced worker wrote %d events", n)
	}
	if v := metricValue(e.m.FencedCommits.WithLabelValues("fetch")); v != 1 {
		t.Fatalf("fenced metric = %v", v)
	}
	if n := e.pendingFetches(); n != 1 {
		t.Fatalf("task of the new holder lost: %d", n)
	}
}

func TestFetcherCommitFailureRollsBackAndRetries(t *testing.T) {
	e := newEnv(t)
	e.sys.Put("widget", "w1", map[string]any{"name": "n", "code": "c"})
	e.enqueue("sys", "widget", "w1", capture.ReasonWebhook, false)
	e.st.set(func(s *testStore) { s.failCommit = func() error { return errInjected } })
	f := e.fetcher(connector.Set{"sys": e.sys})
	e.step(f)
	if n := len(e.st.AllEvents()); n != 0 || len(e.st.AllEntities()) != 0 {
		t.Fatalf("failed commit left %d events", n)
	}
	e.st.set(func(s *testStore) { s.failCommit = nil })
	e.clk.Advance(3 * time.Second)
	if n := e.step(f); n != 1 {
		t.Fatalf("retry claimed %d", n)
	}
	if n := len(e.eventsFor("sys", "widget", "w1")); n != 1 {
		t.Fatalf("%d events after retry", n)
	}
}

func TestFetcherRunWorkers(t *testing.T) {
	e := newEnv(t)
	for i := 0; i < 40; i++ {
		id := "w" + string(rune('a'+i%26)) + string(rune('a'+i/26))
		e.sys.Put("widget", id, map[string]any{"name": id, "code": id})
		e.enqueue("sys", "widget", id, capture.ReasonWebhook, false)
	}
	f := capture.NewFetcher(capture.FetcherOptions{
		Store: e.st, Intake: e.in, Connectors: connector.Set{"sys": e.sys}, Clock: e.clk, Owner: "node-a",
		Workers: 3, LeaseTTL: fetchTTL, Metrics: e.m, IDs: e.ids, ClaimLimit: 4, IdlePoll: 10 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = f.Run(ctx)
	}()
	deadline := time.Now().Add(10 * time.Second)
	for e.pendingFetches() > 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	if n := e.pendingFetches(); n != 0 {
		t.Fatalf("%d tasks left", n)
	}
	if n := len(e.st.AllEvents()); n != 40 {
		t.Fatalf("%d events, want 40", n)
	}
}
