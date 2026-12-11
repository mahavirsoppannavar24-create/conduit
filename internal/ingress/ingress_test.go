package ingress_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/conduitsync/conduit/internal/canon"
	"github.com/conduitsync/conduit/internal/capture"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/ingress"
	"github.com/conduitsync/conduit/internal/intake"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/telemetry"
	"github.com/conduitsync/conduit/internal/testkit"
	"github.com/conduitsync/conduit/internal/testkit/memstore"
)

const (
	tenant = "example-tenant"
	secret = "test-signing-secret"
)

const testSchema = `
apiVersion: conduit/v1
kind: CanonicalSchema
version: 1
entities:
  ticket:
    fields:
      title: {type: string}
`

const testPipeline = `
apiVersion: conduit/v1
kind: Pipeline
name: tickets
tenant: example-tenant
version: 1
entity: ticket
members:
  - connection: desk
    object: ticket
    origin: true
    fields:
      - {field: title, path: title}
`

// signedReceiver is a test webhook connector: the body is signed with
// HMAC-SHA256 in X-Test-Signature, and carries a list of events.
type signedReceiver struct {
	mu       sync.Mutex
	urls     []string
	webhooks bool
}

func (*signedReceiver) ID() string   { return "desk" }
func (*signedReceiver) Kind() string { return "test-desk" }
func (s *signedReceiver) Capabilities() connector.Capabilities {
	return connector.Capabilities{Webhooks: s.webhooks, Fetch: true}
}

func sign(body []byte) string {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write(body)
	return hex.EncodeToString(m.Sum(nil))
}

func (s *signedReceiver) VerifyWebhook(r *http.Request, publicURL string, body []byte) error {
	s.mu.Lock()
	s.urls = append(s.urls, publicURL)
	s.mu.Unlock()
	got, err := hex.DecodeString(r.Header.Get("X-Test-Signature"))
	if err != nil {
		return errors.New("signature not hex")
	}
	m := hmac.New(sha256.New, []byte(secret))
	m.Write(body)
	if !hmac.Equal(got, m.Sum(nil)) {
		return errors.New("signature mismatch")
	}
	return nil
}

type wireEvent struct {
	Type     string         `json:"type"`
	ID       string         `json:"id"`
	EventID  string         `json:"event_id,omitempty"`
	Deleted  bool           `json:"deleted,omitempty"`
	Snapshot map[string]any `json:"snapshot,omitempty"`
	Version  int64          `json:"version,omitempty"`
}

func (s *signedReceiver) ParseWebhook(_ *http.Request, body []byte) ([]connector.Hint, error) {
	var p struct {
		Events []wireEvent `json:"events"`
	}
	if err := json.Unmarshal(body, &p); err != nil {
		return nil, err
	}
	var hints []connector.Hint
	for _, e := range p.Events {
		h := connector.Hint{ObjectType: e.Type, ID: e.ID, DedupeKey: e.EventID, Deleted: e.Deleted}
		if e.Snapshot != nil {
			h.Snapshot = &connector.Record{ObjectType: e.Type, ID: e.ID, Version: e.Version, Data: e.Snapshot}
		}
		hints = append(hints, h)
	}
	return hints, nil
}

// faultyStore fails capture transactions on demand: before fn (store
// unavailable) or after fn succeeded (commit failure).
type faultyStore struct {
	*memstore.Store
	mu          sync.Mutex
	failBegin   error
	failCommit  error
	transaction int
}

func (f *faultyStore) WithIntake(ctx context.Context, fn func(store.IntakeTx) error) error {
	f.mu.Lock()
	begin, commit := f.failBegin, f.failCommit
	f.transaction++
	f.mu.Unlock()
	if begin != nil {
		return begin
	}
	return f.Store.WithIntake(ctx, func(tx store.IntakeTx) error {
		if err := fn(tx); err != nil {
			return err
		}
		return commit
	})
}

func (f *faultyStore) set(begin, commit error) {
	f.mu.Lock()
	f.failBegin, f.failCommit = begin, commit
	f.mu.Unlock()
}

type env struct {
	t    *testing.T
	clk  *testkit.FakeClock
	st   *faultyStore
	recv *signedReceiver
	m    *telemetry.Metrics
	gate *capture.Gate
	h    http.Handler
}

func newEnv(t *testing.T, bp config.Backpressure) *env {
	t.Helper()
	schema, err := canon.ParseSchema([]byte(testSchema))
	if err != nil {
		t.Fatal(err)
	}
	p, err := mapping.CompilePipeline(schema, []byte(testPipeline))
	if err != nil {
		t.Fatal(err)
	}
	set, err := mapping.NewSet(schema, []*mapping.Pipeline{p})
	if err != nil {
		t.Fatal(err)
	}
	clk := testkit.NewFakeClock(time.Time{})
	ids := testkit.NewSeqIDs(5)
	m := telemetry.NewTestMetrics()
	recv := &signedReceiver{webhooks: true}
	conns := connector.Set{"desk": recv}
	st := &faultyStore{Store: memstore.New(clk, ids)}
	in := intake.New(intake.Options{Pipelines: set, Connectors: conns, IDs: ids, Clock: clk, Metrics: m})
	gate := capture.NewGate(st, bp, clk, m)
	gate.Track(tenant)
	e := &env{t: t, clk: clk, st: st, recv: recv, m: m, gate: gate}
	e.h = ingress.New(ingress.Options{
		Store: st, Intake: in, Connectors: conns, Tenants: map[string]string{"desk": tenant, "ghost": tenant},
		PublicBaseURL: "https://sync.example.test/", MaxBodyBytes: 4096, Gate: gate, Clock: clk, Metrics: m,
	})
	return e
}

func body(events ...wireEvent) []byte {
	b, err := json.Marshal(map[string]any{"events": events})
	if err != nil {
		panic(err)
	}
	return b
}

func (e *env) post(path string, b []byte, signature string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(b))
	if signature != "" {
		req.Header.Set("X-Test-Signature", signature)
	}
	rr := httptest.NewRecorder()
	e.h.ServeHTTP(rr, req)
	return rr
}

func (e *env) deliver(b []byte) *httptest.ResponseRecorder {
	return e.post("/webhooks/desk?attempt=1", b, sign(b))
}

func (e *env) fetchTasks() []store.FetchTask {
	e.t.Helper()
	ts, err := e.st.ClaimFetches(context.Background(), "peek", 100, time.Millisecond)
	if err != nil {
		e.t.Fatal(err)
	}
	e.clk.Advance(time.Second) // let the peek leases expire
	return ts
}

func metricValue(c prometheus.Collector) float64 {
	ch := make(chan prometheus.Metric, 1)
	c.Collect(ch)
	m := <-ch
	var d dto.Metric
	if err := m.Write(&d); err != nil {
		panic(err)
	}
	if d.Counter != nil {
		return d.Counter.GetValue()
	}
	return d.Gauge.GetValue()
}

func (e *env) requests(conn, outcome string) float64 {
	return metricValue(e.m.WebhookRequests.WithLabelValues(conn, outcome))
}

func TestValidDeliveryEnqueuesFetchesAndAcknowledges(t *testing.T) {
	e := newEnv(t, config.Backpressure{})
	b := body(wireEvent{Type: "ticket", ID: "t1", EventID: "ev-1"}, wireEvent{Type: "ticket", ID: "t2", EventID: "ev-2", Deleted: true},
		wireEvent{Type: "comment", ID: "c1", EventID: "ev-3"})
	rr := e.deliver(b)
	if rr.Code != http.StatusOK || rr.Body.Len() != 0 {
		t.Fatalf("status %d body %q", rr.Code, rr.Body.String())
	}
	ts := e.fetchTasks()
	if len(ts) != 2 {
		t.Fatalf("fetch tasks = %+v (unmapped object types are not enqueued)", ts)
	}
	byID := map[string]store.FetchTask{}
	for _, ft := range ts {
		byID[ft.Key.ExternalID] = ft
	}
	if ft := byID["t1"]; ft.Reason != capture.ReasonWebhook || ft.HintDeleted || ft.Tenant != tenant || ft.Key.Connection != "desk" {
		t.Fatalf("t1 task = %+v", ft)
	}
	if !byID["t2"].HintDeleted {
		t.Fatal("deletion hint lost")
	}
	if len(e.st.AllEvents()) != 0 {
		t.Fatal("a hint must not write events before the fetch")
	}
	if got := e.recv.urls[0]; got != "https://sync.example.test/webhooks/desk?attempt=1" {
		t.Fatalf("public URL = %q", got)
	}
	if v := e.requests("desk", ingress.OutcomeAccepted); v != 1 {
		t.Fatalf("accepted metric = %v", v)
	}
}

func TestBadSignatureIsRejectedWithoutRecording(t *testing.T) {
	e := newEnv(t, config.Backpressure{})
	b := body(wireEvent{Type: "ticket", ID: "t1", EventID: "ev-1"})
	for name, sig := range map[string]string{
		"missing":  "",
		"wrong":    sign([]byte("other body")),
		"not hex":  "zz",
		"tampered": sign(append(append([]byte(nil), b...), ' ')),
	} {
		rr := e.post("/webhooks/desk", b, sig)
		if rr.Code != http.StatusUnauthorized {
			t.Fatalf("%s: status %d", name, rr.Code)
		}
		if strings.Contains(rr.Body.String(), "mismatch") || strings.Contains(rr.Body.String(), "ev-1") {
			t.Fatalf("%s: response leaks detail: %q", name, rr.Body.String())
		}
	}
	if ts := e.fetchTasks(); len(ts) != 0 {
		t.Fatalf("unauthenticated delivery recorded: %+v", ts)
	}
	// The delivery id was not consumed: the genuine delivery is fresh.
	if rr := e.deliver(b); rr.Code != http.StatusOK || len(e.fetchTasks()) != 1 {
		t.Fatalf("genuine delivery after forgeries: %d", rr.Code)
	}
	if v := e.requests("desk", ingress.OutcomeBadSignature); v != 4 {
		t.Fatalf("bad signature metric = %v", v)
	}
}

func TestDuplicateDeliveryIsRecordedOnce(t *testing.T) {
	e := newEnv(t, config.Backpressure{})
	b := body(wireEvent{Type: "ticket", ID: "t1", EventID: "ev-1"})
	if rr := e.deliver(b); rr.Code != http.StatusOK {
		t.Fatalf("first: %d", rr.Code)
	}
	if ts := e.fetchTasks(); len(ts) != 1 {
		t.Fatalf("tasks after first = %d", len(ts))
	}
	// Complete the fetch so a second enqueue would be visible as a new task.
	ts, err := e.st.ClaimFetches(context.Background(), "w", 10, time.Minute)
	if err != nil || len(ts) != 1 {
		t.Fatalf("claim: %v %+v", err, ts)
	}
	if err := e.st.WithIntake(context.Background(), func(tx store.IntakeTx) error {
		return tx.CompleteFetch(ts[0])
	}); err != nil {
		t.Fatal(err)
	}

	if rr := e.deliver(b); rr.Code != http.StatusOK {
		t.Fatalf("redelivery must still be acknowledged: %d", rr.Code)
	}
	if ts := e.fetchTasks(); len(ts) != 0 {
		t.Fatalf("redelivery recorded again: %+v", ts)
	}
	if v := e.requests("desk", ingress.OutcomeDuplicate); v != 1 {
		t.Fatalf("duplicate metric = %v", v)
	}
	// A delivery mixing a known and a new event records only the new one.
	if rr := e.deliver(body(wireEvent{Type: "ticket", ID: "t1", EventID: "ev-1"}, wireEvent{Type: "ticket", ID: "t9", EventID: "ev-9"})); rr.Code != http.StatusOK {
		t.Fatalf("mixed: %d", rr.Code)
	}
	if ts := e.fetchTasks(); len(ts) != 1 || ts[0].Key.ExternalID != "t9" {
		t.Fatalf("mixed delivery tasks = %+v", ts)
	}
}

func TestBackpressureRejectsWithRetryAfter(t *testing.T) {
	e := newEnv(t, config.Backpressure{HighWatermark: 100, LowWatermark: 10, IngressRejectAt: 2})
	for i := 0; i < 2; i++ {
		if rr := e.deliver(body(wireEvent{Type: "ticket", ID: fmt.Sprintf("t%d", i), EventID: fmt.Sprintf("ev-%d", i)})); rr.Code != http.StatusOK {
			t.Fatalf("delivery %d: %d", i, rr.Code)
		}
	}
	if err := e.gate.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	b := body(wireEvent{Type: "ticket", ID: "t5", EventID: "ev-5"})
	rr := e.deliver(b)
	if rr.Code != http.StatusServiceUnavailable || rr.Header().Get("Retry-After") != "30" {
		t.Fatalf("status %d Retry-After %q", rr.Code, rr.Header().Get("Retry-After"))
	}
	if n := len(e.fetchTasks()); n != 2 {
		t.Fatalf("rejected delivery was recorded (%d tasks)", n)
	}
	// Unauthenticated requests learn nothing about backpressure.
	if rr := e.post("/webhooks/desk", b, "00"); rr.Code != http.StatusUnauthorized {
		t.Fatalf("forged request under backpressure: %d", rr.Code)
	}
	if v := e.requests("desk", ingress.OutcomeRejectedBackpressure); v != 1 {
		t.Fatalf("metric = %v", v)
	}
	// Once the queue drains the provider's retry is accepted as fresh.
	ts, _ := e.st.ClaimFetches(context.Background(), "w", 10, time.Minute)
	for _, ft := range ts {
		if err := e.st.WithIntake(context.Background(), func(tx store.IntakeTx) error { return tx.CompleteFetch(ft) }); err != nil {
			t.Fatal(err)
		}
	}
	_ = e.gate.Refresh(context.Background())
	if rr := e.deliver(b); rr.Code != http.StatusOK {
		t.Fatalf("retry after drain: %d", rr.Code)
	}
	if ts := e.fetchTasks(); len(ts) != 1 || ts[0].Key.ExternalID != "t5" {
		t.Fatalf("tasks = %+v", ts)
	}
}

// Above the entity high watermark a snapshot delivery is held back like a
// poller (it would add entity work at once), while hint deliveries are still
// accepted: their fetch tasks wait for the paused fetchers and count towards
// IngressRejectAt.
func TestEntityBacklogRejectsSnapshotsButQueuesHints(t *testing.T) {
	e := newEnv(t, config.Backpressure{HighWatermark: 2, LowWatermark: 0, IngressRejectAt: 100})
	for i := 0; i < 2; i++ {
		b := body(wireEvent{Type: "ticket", ID: fmt.Sprintf("s%d", i), EventID: fmt.Sprintf("ev-s%d", i),
			Snapshot: map[string]any{"title": "x"}, Version: 1})
		if rr := e.deliver(b); rr.Code != http.StatusOK {
			t.Fatalf("snapshot %d: %d", i, rr.Code)
		}
	}
	if err := e.gate.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !e.gate.Paused(tenant) {
		t.Fatal("two due entities at high watermark 2 did not pause the tenant")
	}
	snap := body(wireEvent{Type: "ticket", ID: "s9", EventID: "ev-s9", Snapshot: map[string]any{"title": "y"}, Version: 1})
	rr := e.deliver(snap)
	if rr.Code != http.StatusServiceUnavailable || rr.Header().Get("Retry-After") != "30" {
		t.Fatalf("snapshot under backlog: status %d Retry-After %q", rr.Code, rr.Header().Get("Retry-After"))
	}
	if n := len(e.st.AllEvents()); n != 2 {
		t.Fatalf("rejected snapshot was recorded (%d events)", n)
	}
	if rr := e.deliver(body(wireEvent{Type: "ticket", ID: "t1", EventID: "ev-h1"})); rr.Code != http.StatusOK {
		t.Fatalf("hint under entity backlog: %d", rr.Code)
	}
	if ts := e.fetchTasks(); len(ts) != 1 || ts[0].Key.ExternalID != "t1" {
		t.Fatalf("tasks = %+v", ts)
	}
	if v := e.requests("desk", ingress.OutcomeRejectedBackpressure); v != 1 {
		t.Fatalf("metric = %v", v)
	}

	// Entity work drains: the provider's retry of the snapshot is accepted.
	ls, err := e.st.ClaimEntities(context.Background(), "w", 10, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range ls {
		if err := e.st.ReleaseEntity(context.Background(), l, time.Time{}); err != nil {
			t.Fatal(err)
		}
	}
	_ = e.gate.Refresh(context.Background())
	if rr := e.deliver(snap); rr.Code != http.StatusOK {
		t.Fatalf("snapshot after drain: %d", rr.Code)
	}
}

func TestStoreFailureAnswers503AndRecordsNothing(t *testing.T) {
	for _, tc := range []struct {
		name          string
		begin, commit error
	}{
		{"store unavailable", errors.New("connection refused"), nil},
		{"commit fails", nil, errors.New("commit: serialization failure")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, config.Backpressure{})
			b := body(wireEvent{Type: "ticket", ID: "t1", EventID: "ev-1"},
				wireEvent{Type: "ticket", ID: "t2", EventID: "ev-2", Snapshot: map[string]any{"title": "x"}, Version: 3})
			e.st.set(tc.begin, tc.commit)
			rr := e.deliver(b)
			if rr.Code != http.StatusServiceUnavailable {
				t.Fatalf("status %d, want 503 (never 200 without a commit)", rr.Code)
			}
			if strings.Contains(rr.Body.String(), "serialization") || strings.Contains(rr.Body.String(), "refused") {
				t.Fatalf("response leaks internals: %q", rr.Body.String())
			}
			e.st.set(nil, nil)
			if len(e.fetchTasks()) != 0 || len(e.st.AllEvents()) != 0 {
				t.Fatal("failed delivery left state behind")
			}
			// The inbox entry rolled back with the rest: the retry is fresh.
			if rr := e.deliver(b); rr.Code != http.StatusOK {
				t.Fatalf("retry: %d", rr.Code)
			}
			if len(e.fetchTasks()) != 1 || len(e.st.AllEvents()) != 1 {
				t.Fatal("retry not recorded")
			}
		})
	}
}

func TestSnapshotHintIsObservedDirectly(t *testing.T) {
	e := newEnv(t, config.Backpressure{})
	rr := e.deliver(body(wireEvent{Type: "ticket", ID: "t1", EventID: "ev-1", Snapshot: map[string]any{"title": "Printer jam"}, Version: 7}))
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d", rr.Code)
	}
	evs := e.st.AllEvents()
	if len(evs) != 1 {
		t.Fatalf("events = %+v", evs)
	}
	ev := evs[0]
	if ev.Origin != store.OriginWebhook || ev.Version != 7 || ev.Causation != "ev-1" || string(ev.Payload) != `{"title":"Printer jam"}` {
		t.Fatalf("event = %+v payload %s", ev, ev.Payload)
	}
	if len(e.fetchTasks()) != 0 {
		t.Fatal("snapshot hint must not enqueue a fetch")
	}
	// An older snapshot delivered later is stale and changes nothing.
	if rr := e.deliver(body(wireEvent{Type: "ticket", ID: "t1", EventID: "ev-0", Snapshot: map[string]any{"title": "old"}, Version: 6})); rr.Code != http.StatusOK {
		t.Fatalf("stale snapshot: %d", rr.Code)
	}
	if n := len(e.st.AllEvents()); n != 1 {
		t.Fatalf("%d events", n)
	}
}

func TestMalformedRequests(t *testing.T) {
	e := newEnv(t, config.Backpressure{})
	cases := []struct {
		name   string
		method string
		path   string
		body   []byte
		want   int
	}{
		{"unknown connection", http.MethodPost, "/webhooks/nope", []byte(`{}`), http.StatusNotFound},
		{"connection without connector", http.MethodPost, "/webhooks/ghost", []byte(`{}`), http.StatusNotFound},
		{"wrong method", http.MethodGet, "/webhooks/desk", nil, http.StatusMethodNotAllowed},
		{"unparseable", http.MethodPost, "/webhooks/desk", []byte(`{"events":`), http.StatusBadRequest},
		{"hint without id", http.MethodPost, "/webhooks/desk", body(wireEvent{Type: "ticket", EventID: "e"}), http.StatusBadRequest},
		{"too large", http.MethodPost, "/webhooks/desk", bytes.Repeat([]byte("x"), 5000), http.StatusRequestEntityTooLarge},
		{"oauth callback not configured", http.MethodGet, "/oauth/callback?code=x", nil, http.StatusNotFound},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(tc.method, tc.path, bytes.NewReader(tc.body))
		req.Header.Set("X-Test-Signature", sign(tc.body))
		rr := httptest.NewRecorder()
		e.h.ServeHTTP(rr, req)
		if rr.Code != tc.want {
			t.Errorf("%s: status %d, want %d", tc.name, rr.Code, tc.want)
		}
	}
	if len(e.fetchTasks()) != 0 {
		t.Fatal("malformed requests recorded work")
	}
	// Unknown connection names never become metric labels.
	if v := e.requests("_unknown", ingress.OutcomeError); v != 2 {
		t.Fatalf("unknown connection metric = %v", v)
	}
}

func TestConnectorWithoutWebhookCapabilityIs404(t *testing.T) {
	e := newEnv(t, config.Backpressure{})
	e.recv.webhooks = false
	if rr := e.deliver(body(wireEvent{Type: "ticket", ID: "t1"})); rr.Code != http.StatusNotFound {
		t.Fatalf("status %d", rr.Code)
	}
}

func TestOverRealServer(t *testing.T) {
	e := newEnv(t, config.Backpressure{})
	srv := httptest.NewServer(e.h) // binds 127.0.0.1:0
	defer srv.Close()
	b := body(wireEvent{Type: "ticket", ID: "t1", EventID: "ev-1"})
	req, err := http.NewRequest(http.MethodPost, srv.URL+"/webhooks/desk", bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Test-Signature", sign(b))
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(e.fetchTasks()) != 1 {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestOAuthCallbackIsDelegated(t *testing.T) {
	called := false
	e := newEnv(t, config.Backpressure{})
	h := ingress.New(ingress.Options{
		Store: e.st, Intake: intake.New(intake.Options{Pipelines: mustSet(t), IDs: testkit.NewSeqIDs(1), Clock: e.clk}),
		Connectors: connector.Set{}, Clock: e.clk,
		OAuthCallback: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			called = r.URL.Query().Get("state") == "s1"
			w.WriteHeader(http.StatusNoContent)
		}),
	})
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/oauth/callback?state=s1&code=c", nil))
	if rr.Code != http.StatusNoContent || !called {
		t.Fatalf("status %d called %v", rr.Code, called)
	}
}

func mustSet(t *testing.T) *mapping.Set {
	t.Helper()
	schema, err := canon.ParseSchema([]byte(testSchema))
	if err != nil {
		t.Fatal(err)
	}
	p, err := mapping.CompilePipeline(schema, []byte(testPipeline))
	if err != nil {
		t.Fatal(err)
	}
	set, err := mapping.NewSet(schema, []*mapping.Pipeline{p})
	if err != nil {
		t.Fatal(err)
	}
	return set
}
