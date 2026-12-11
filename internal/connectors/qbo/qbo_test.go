package qbo_test

// Contract tests against an httptest server that reproduces the request and
// response shapes documented by Intuit (Accounting API v3: query, CDC,
// sparse update, Fault bodies; webhooks in CloudEvents and legacy formats).
// The server is a test double, not a QuickBooks simulation.

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"go.yaml.in/yaml/v3"

	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connectors/qbo"
	"github.com/conduitsync/conduit/internal/telemetry"
	"github.com/conduitsync/conduit/internal/testkit"
)

const realm = "310687"

type request struct {
	Method string
	Path   string
	Query  url.Values
	Body   map[string]any
	Auth   string
}

// fakeQBO records requests and answers with a per-test handler.
type fakeQBO struct {
	t   *testing.T
	srv *httptest.Server

	mu      sync.Mutex
	reqs    []request
	handler func(w http.ResponseWriter, r request) // nil: 500
}

func newFake(t *testing.T) *fakeQBO {
	f := &fakeQBO{t: t}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if r.Body != nil {
			b, _ := io.ReadAll(r.Body)
			if len(b) > 0 {
				dec := json.NewDecoder(strings.NewReader(string(b)))
				dec.UseNumber()
				if err := dec.Decode(&body); err != nil {
					t.Errorf("request body is not JSON: %s", b)
				}
			}
		}
		rq := request{Method: r.Method, Path: r.URL.Path, Query: r.URL.Query(), Body: body, Auth: r.Header.Get("Authorization")}
		if got := r.URL.Query().Get("minorversion"); got != "75" {
			t.Errorf("%s %s without minorversion=75 (got %q)", r.Method, r.URL.Path, got)
		}
		if strings.Contains(r.URL.RawQuery, "+") {
			t.Errorf("query string encodes spaces as '+': %s", r.URL.RawQuery)
		}
		f.mu.Lock()
		f.reqs = append(f.reqs, rq)
		h := f.handler
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if h == nil {
			w.WriteHeader(500)
			return
		}
		h(w, rq)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeQBO) handle(h func(w http.ResponseWriter, r request)) {
	f.mu.Lock()
	f.handler = h
	f.mu.Unlock()
}

func (f *fakeQBO) requests() []request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]request(nil), f.reqs...)
}

func (f *fakeQBO) last() request {
	r := f.requests()
	if len(r) == 0 {
		f.t.Fatal("no request")
	}
	return r[len(r)-1]
}

type harness struct {
	c       *qbo.Connector
	fake    *fakeQBO
	clk     *testkit.FakeClock
	limiter *testkit.UnlimitedLimiter
	tokens  *testkit.StaticTokens
	metrics *telemetry.Metrics
}

const verifier = "verifier-token-0001"

func settingsNode(t *testing.T, extra string, base string) yaml.Node {
	t.Helper()
	var n yaml.Node
	src := fmt.Sprintf("realm_id: %q\nenvironment: sandbox\nobjects: [Customer, Vendor]\napi_base: %s\n%s", realm, base, extra)
	if err := yaml.Unmarshal([]byte(src), &n); err != nil {
		t.Fatal(err)
	}
	return n
}

func baseConfig(t *testing.T, base, extra string) config.Connection {
	t.Setenv("QBO_TEST_VERIFIER", verifier)
	t.Setenv("QBO_TEST_CLIENT_ID", "id")
	t.Setenv("QBO_TEST_CLIENT_SECRET", "secret")
	return config.Connection{
		ID: "books", Kind: "qbo", Tenant: "example",
		Settings:       settingsNode(t, extra, base),
		Auth:           config.Auth{Type: "oauth2", ClientID: config.Secret{Env: "QBO_TEST_CLIENT_ID"}, ClientSecret: config.Secret{Env: "QBO_TEST_CLIENT_SECRET"}},
		Webhook:        &config.Webhook{Secret: config.Secret{Env: "QBO_TEST_VERIFIER"}, Tolerance: config.Duration{D: 5 * time.Minute}},
		Poll:           &config.Poll{Interval: config.Duration{D: time.Minute}, Overlap: config.Duration{D: 2 * time.Minute}, Settle: config.Duration{D: 30 * time.Second}},
		MaxInFlight:    4,
		RequestTimeout: config.Duration{D: 5 * time.Second},
	}
}

func newHarness(t *testing.T, extra string) *harness {
	t.Helper()
	f := newFake(t)
	h := &harness{fake: f, clk: testkit.NewFakeClock(time.Time{}), limiter: &testkit.UnlimitedLimiter{}, tokens: testkit.NewStaticTokens("tok-1", "tok-2"),
		metrics: telemetry.NewTestMetrics()}
	cfg := baseConfig(t, f.srv.URL, extra)
	c, err := qbo.New(cfg, connector.Deps{HTTP: f.srv.Client(), Limiter: h.limiter, Tokens: h.tokens, Clock: h.clk, Metrics: h.metrics})
	if err != nil {
		t.Fatal(err)
	}
	h.c = c.(*qbo.Connector)
	return h
}

func customer(id, syncToken, name string, active bool, updated string) map[string]any {
	return map[string]any{
		"Id": id, "SyncToken": syncToken, "DisplayName": name, "Active": active, "domain": "QBO", "sparse": false,
		"Balance": 0, "MetaData": map[string]any{"CreateTime": "2026-01-01T10:00:00-08:00", "LastUpdatedTime": updated},
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func faultBody(typ, code, msg, detail string) map[string]any {
	return map[string]any{"Fault": map[string]any{"Error": []any{map[string]any{"Message": msg, "Detail": detail, "code": code, "element": ""}}, "type": typ},
		"time": "2026-01-05T01:00:00.000-08:00"}
}

func TestNewValidatesSettings(t *testing.T) {
	cases := map[string]struct {
		mutate func(*config.Connection)
		want   string
	}{
		"bad realm":      {func(c *config.Connection) { c.Settings = settingsNodeRaw(t, "realm_id: abc\nobjects: [Customer]\n") }, "realm_id"},
		"unknown object": {func(c *config.Connection) { c.Settings = settingsNodeRaw(t, "realm_id: \"1\"\nobjects: [Invoice]\n") }, `object "Invoice"`},
		"no objects":     {func(c *config.Connection) { c.Settings = settingsNodeRaw(t, "realm_id: \"1\"\n") }, "objects must list"},
		"unknown key": {func(c *config.Connection) {
			c.Settings = settingsNodeRaw(t, "realm_id: \"1\"\nobjects: [Customer]\nrealm: x\n")
		}, "realm"},
		"retired minor": {func(c *config.Connection) {
			c.Settings = settingsNodeRaw(t, "realm_id: \"1\"\nobjects: [Customer]\nminor_version: 65\n")
		}, "retired"},
		"bad environment": {func(c *config.Connection) {
			c.Settings = settingsNodeRaw(t, "realm_id: \"1\"\nobjects: [Customer]\nenvironment: staging\n")
		}, "environment"},
		"insecure base": {func(c *config.Connection) {
			c.Settings = settingsNodeRaw(t, "realm_id: \"1\"\nobjects: [Customer]\napi_base: http://qbo.example.com\n")
		}, "https"},
		"token auth":       {func(c *config.Connection) { c.Auth.Type = "token" }, "oauth2"},
		"missing verifier": {func(c *config.Connection) { c.Webhook.Secret = config.Secret{Env: "QBO_TEST_UNSET_VERIFIER"} }, "QBO_TEST_UNSET_VERIFIER"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := baseConfig(t, "https://qbo.example.test", "")
			tc.mutate(&cfg)
			_, err := qbo.New(cfg, connector.Deps{Tokens: testkit.NewStaticTokens("t")})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want error containing %q, got %v", tc.want, err)
			}
		})
	}
	cfg := baseConfig(t, "https://qbo.example.test", "")
	if _, err := qbo.New(cfg, connector.Deps{}); err == nil || !strings.Contains(err.Error(), "token source") {
		t.Fatalf("missing token source: %v", err)
	}
}

func settingsNodeRaw(t *testing.T, src string) yaml.Node {
	var n yaml.Node
	if err := yaml.Unmarshal([]byte(src), &n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestCapabilitiesAndBuckets(t *testing.T) {
	h := newHarness(t, "")
	caps := h.c.Capabilities()
	if !caps.Fetch || !caps.Poll || !caps.Webhooks || !caps.List || !caps.Write || !caps.Lookup ||
		caps.Create != connector.CreateRequestID || !caps.ConditionalUpdate || caps.IdentityMarker ||
		len(caps.DeleteActions) != 1 || caps.DeleteActions[0] != "deactivate" || caps.SettleDelay != 30*time.Second {
		t.Fatalf("capabilities %+v", caps)
	}
	b := h.c.RateBuckets()
	if len(b) != 2 || b[0].Key != "qbo:"+realm+":minute" || b[0].Capacity != 500 || b[1].Key != "qbo:"+realm+":second" || b[1].RatePerSec != 10 {
		t.Fatalf("buckets %+v", b)
	}
	// Without poll and webhook configuration the capabilities are absent.
	cfg := baseConfig(t, h.fake.srv.URL, "")
	cfg.Poll, cfg.Webhook = nil, nil
	cfg.RateLimits = map[string]config.RateLimit{"second": {Capacity: 4, RatePerSec: 4}}
	c, err := qbo.New(cfg, connector.Deps{Tokens: h.tokens})
	if err != nil {
		t.Fatal(err)
	}
	if caps := c.Capabilities(); caps.Poll || caps.Webhooks {
		t.Fatalf("unconfigured capabilities reported: %+v", caps)
	}
	if s := c.(*qbo.Connector).RateBuckets()[1]; s.Capacity != 4 || s.RatePerSec != 4 {
		t.Fatalf("override not applied: %+v", s)
	}
	if _, err := c.(*qbo.Connector).Poll(context.Background(), "Customer", nil); connector.ClassOf(err) != connector.ClassUnavailable {
		t.Fatalf("poll without configuration: %v", err)
	}
}

const intentID = "01944f1e-8f2b-7cc4-9a51-5d1c3f0b2a77"

// A create whose response is lost is resent with the same requestid, so
// Intuit can answer with the original response instead of creating again.
func TestCreateReusesRequestID(t *testing.T) {
	h := newHarness(t, "")
	calls := 0
	h.fake.handle(func(w http.ResponseWriter, r request) {
		calls++
		if calls == 1 {
			writeJSON(w, 504, map[string]any{"message": "gateway timeout"})
			return
		}
		writeJSON(w, 200, map[string]any{"Customer": customer("58", "0", "Acme Ltd", true, "2026-01-05T01:00:00-08:00"), "time": "2026-01-05T01:00:00.000-08:00"})
	})
	req := connector.WriteRequest{Kind: connector.WriteCreate, ObjectType: "Customer", IntentID: intentID,
		Identity: connector.Identity{EntityID: "e1", Keys: []connector.KeyValue{{Path: "DisplayName", Value: "Acme Ltd"}}},
		Patch:    []connector.PatchOp{{Path: "DisplayName", Value: "Acme Ltd"}, {Path: "PrimaryEmailAddr.Address", Value: "ap@acme.test"}}}
	_, err := h.c.Apply(context.Background(), req)
	if connector.ClassOf(err) != connector.ClassUncertain {
		t.Fatalf("5xx on create: want Uncertain, got %v", err)
	}
	res, err := h.c.Apply(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if res.ExternalID != "58" || res.Record == nil || res.Record.Version != 0 || res.Record.Data["DisplayName"] != "Acme Ltd" {
		t.Fatalf("result %+v", res)
	}
	reqs := h.fake.requests()
	if len(reqs) != 2 {
		t.Fatalf("%d requests", len(reqs))
	}
	for _, r := range reqs {
		if r.Method != http.MethodPost || r.Path != "/v3/company/"+realm+"/customer" || r.Query.Get("requestid") != intentID {
			t.Fatalf("request %s %s %v", r.Method, r.Path, r.Query)
		}
		if r.Auth != "Bearer tok-1" {
			t.Fatalf("auth header %q", r.Auth)
		}
		email, _ := r.Body["PrimaryEmailAddr"].(map[string]any)
		if r.Body["DisplayName"] != "Acme Ltd" || email["Address"] != "ap@acme.test" || r.Body["sparse"] != nil || r.Body["Id"] != nil {
			t.Fatalf("create body %v", r.Body)
		}
	}
}

// A connection reset after the request was written is uncertain, not retryable.
func TestCreateConnectionDroppedAfterWrite(t *testing.T) {
	h := newHarness(t, "")
	h.fake.srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.ReadAll(r.Body)
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			conn.Close()
		}
	})
	_, err := h.c.Apply(context.Background(), connector.WriteRequest{Kind: connector.WriteCreate, ObjectType: "Vendor", IntentID: intentID,
		Patch: []connector.PatchOp{{Path: "DisplayName", Value: "Supplier"}}})
	var ce *connector.Error
	if !errors.As(err, &ce) || ce.Class != connector.ClassUncertain || !ce.Sent {
		t.Fatalf("want sent Uncertain, got %v", err)
	}
}

func TestSparseUpdateWithSyncToken(t *testing.T) {
	h := newHarness(t, "")
	h.fake.handle(func(w http.ResponseWriter, r request) {
		writeJSON(w, 200, map[string]any{"Customer": customer("42", "4", "Acme Ltd", true, "2026-01-05T02:00:00-08:00"), "time": "x"})
	})
	res, err := h.c.Apply(context.Background(), connector.WriteRequest{Kind: connector.WriteUpdate, ObjectType: "Customer", ExternalID: "42",
		IntentID: intentID, BaseVersion: 3,
		Patch: []connector.PatchOp{{Path: "DisplayName", Value: "Acme Ltd"}, {Path: "BillAddr.City", Value: "Leeds"}}})
	if err != nil {
		t.Fatal(err)
	}
	r := h.fake.last()
	if r.Path != "/v3/company/"+realm+"/customer" || r.Query.Get("requestid") != intentID {
		t.Fatalf("%s %v", r.Path, r.Query)
	}
	got, _ := json.Marshal(r.Body)
	want := `{"BillAddr":{"City":"Leeds"},"DisplayName":"Acme Ltd","Id":"42","SyncToken":"3","sparse":true}`
	if string(got) != want {
		t.Fatalf("sparse body\n got %s\nwant %s", got, want)
	}
	if res.Record.Version != 4 || res.Record.ModifiedAt.IsZero() || res.ExternalID != "42" {
		t.Fatalf("result %+v", res.Record)
	}
	// Reserved members cannot be patched.
	_, err = h.c.Apply(context.Background(), connector.WriteRequest{Kind: connector.WriteUpdate, ObjectType: "Customer", ExternalID: "42",
		IntentID: intentID, BaseVersion: 3, Patch: []connector.PatchOp{{Path: "SyncToken", Value: "9"}}})
	if connector.ClassOf(err) != connector.ClassRejected {
		t.Fatalf("patching SyncToken: %v", err)
	}
}

func TestDeactivateAsDelete(t *testing.T) {
	h := newHarness(t, "")
	h.fake.handle(func(w http.ResponseWriter, r request) {
		writeJSON(w, 200, map[string]any{"Customer": customer("42", "8", "Acme Ltd (deleted)", false, "2026-01-05T02:00:00-08:00")})
	})
	res, err := h.c.Apply(context.Background(), connector.WriteRequest{Kind: connector.WriteDelete, ObjectType: "Customer", ExternalID: "42",
		IntentID: intentID, BaseVersion: 7, DeleteAction: "deactivate"})
	if err != nil {
		t.Fatal(err)
	}
	got, _ := json.Marshal(h.fake.last().Body)
	if string(got) != `{"Active":false,"Id":"42","SyncToken":"7","sparse":true}` {
		t.Fatalf("deactivate body %s", got)
	}
	if !res.Record.Deleted || res.Record.Version != 8 || res.Record.Data != nil {
		t.Fatalf("deactivated record must be a versioned tombstone: %+v", res.Record)
	}
	if _, err := h.c.Apply(context.Background(), connector.WriteRequest{Kind: connector.WriteDelete, ObjectType: "Customer", ExternalID: "42",
		IntentID: intentID, DeleteAction: "delete"}); connector.ClassOf(err) != connector.ClassRejected {
		t.Fatalf("hard delete: %v", err)
	}
}

func TestFaultClassification(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   any
		write  bool
		want   connector.Class
		code   string
	}{
		{"stale SyncToken", 400, faultBody("ValidationFault", "5010", "Stale Object Error", "Stale Object Error : You and Jane were working on this at the same time."), true, connector.ClassConflict, "5010"},
		{"duplicate name", 400, faultBody("ValidationFault", "6240", "Duplicate Name Exists Error", "The name supplied already exists. : Another customer, vendor or employee is already using this name."), true, connector.ClassDuplicate, "6240"},
		{"object not found", 400, faultBody("ValidationFault", "610", "Object Not Found", "Object Not Found : Something you're trying to use has been made inactive."), true, connector.ClassNotFound, "610"},
		{"http 404", 404, map[string]any{}, true, connector.ClassNotFound, ""},
		{"validation", 400, faultBody("ValidationFault", "2050", "Length exceeds limit", "Length of the field exceeds 21 chars"), true, connector.ClassRejected, "2050"},
		{"business validation", 400, faultBody("ValidationFault", "6000", "A business validation error has occurred", "Business Validation Error"), true, connector.ClassRejected, "6000"},
		{"5xx write", 500, faultBody("SystemFault", "10000", "An application error has occurred", ""), true, connector.ClassUncertain, "10000"},
		{"5xx read", 503, map[string]any{}, false, connector.ClassRetryable, ""},
		{"system fault 400 write", 400, faultBody("SystemFault", "10000", "An application error has occurred", ""), true, connector.ClassUncertain, "10000"},
		{"authorization fault", 403, faultBody("AuthorizationFault", "5020", "Permission Denied Error", ""), true, connector.ClassAuth, "5020"},
		{"5010 inside 500 stays uncertain", 500, faultBody("ValidationFault", "5010", "Stale Object Error", ""), true, connector.ClassUncertain, "5010"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, "")
			h.fake.handle(func(w http.ResponseWriter, r request) { writeJSON(w, tc.status, tc.body) })
			var err error
			if tc.write {
				_, err = h.c.Apply(context.Background(), connector.WriteRequest{Kind: connector.WriteUpdate, ObjectType: "Customer", ExternalID: "42",
					IntentID: intentID, BaseVersion: 1, Patch: []connector.PatchOp{{Path: "DisplayName", Value: "x"}}})
			} else {
				_, err = h.c.Fetch(context.Background(), "Customer", []string{"42"})
			}
			var ce *connector.Error
			if !errors.As(err, &ce) {
				t.Fatalf("not a connector error: %v", err)
			}
			if ce.Class != tc.want || ce.Code != tc.code || ce.Status != tc.status || ce.Connection != "books" {
				t.Fatalf("got class=%s code=%q status=%d, want %s %q (%v)", ce.Class, ce.Code, ce.Status, tc.want, tc.code, err)
			}
		})
	}
}

func TestThrottlePauses60s(t *testing.T) {
	h := newHarness(t, "")
	h.fake.handle(func(w http.ResponseWriter, r request) {
		writeJSON(w, 429, map[string]any{"fault": map[string]any{"error": []any{map[string]any{"message": "message=ThrottleExceeded; errorCode=003001; statusCode=429", "code": "3001"}}, "type": "SERVICE"}})
	})
	_, err := h.c.Fetch(context.Background(), "Customer", []string{"1"})
	var ce *connector.Error
	if !errors.As(err, &ce) || ce.Class != connector.ClassRetryable || ce.RetryAfter != 60*time.Second {
		t.Fatalf("429: %v", err)
	}
	if len(h.limiter.FeedbackCalls) != 2 {
		t.Fatalf("feedback calls %+v", h.limiter.FeedbackCalls)
	}
	for _, fc := range h.limiter.FeedbackCalls {
		if !fc.FB.Throttled || fc.FB.RetryAfter != 60*time.Second {
			t.Fatalf("feedback %+v", fc)
		}
	}
	if h.limiter.Acquired["qbo:"+realm+":minute"] != 1 || h.limiter.Acquired["qbo:"+realm+":second"] != 1 {
		t.Fatalf("buckets acquired %v", h.limiter.Acquired)
	}
}

// 401 invalidates the token once and retries; a second 401 is Auth.
func TestUnauthorizedRefreshesOnce(t *testing.T) {
	h := newHarness(t, "")
	h.fake.handle(func(w http.ResponseWriter, r request) {
		if r.Auth == "Bearer tok-1" {
			writeJSON(w, 401, map[string]any{"fault": map[string]any{"error": []any{map[string]any{"message": "message=AuthenticationFailed; errorCode=003200; statusCode=401", "detail": "Token expired", "code": "3200"}}, "type": "AUTHENTICATION"}})
			return
		}
		writeJSON(w, 200, map[string]any{"QueryResponse": map[string]any{"Customer": []any{customer("1", "2", "A", true, "2026-01-05T01:00:00Z")}}})
	})
	recs, err := h.c.Fetch(context.Background(), "Customer", []string{"1"})
	if err != nil || len(recs) != 1 || recs[0].Deleted {
		t.Fatalf("%v %+v", err, recs)
	}
	if len(h.tokens.Invalidated) != 1 || h.tokens.Invalidated[0] != "tok-1" {
		t.Fatalf("invalidated %v", h.tokens.Invalidated)
	}
	h.fake.handle(func(w http.ResponseWriter, r request) {
		writeJSON(w, 401, map[string]any{"fault": map[string]any{"error": []any{map[string]any{"message": "AuthenticationFailed", "code": "3200"}}, "type": "AUTHENTICATION"}})
	})
	if _, err := h.c.Fetch(context.Background(), "Customer", []string{"1"}); connector.ClassOf(err) != connector.ClassAuth {
		t.Fatalf("repeated 401: %v", err)
	}
}

func TestFetchTombstonesAndInactive(t *testing.T) {
	for _, inactiveAsDeleted := range []bool{true, false} {
		t.Run(fmt.Sprint("inactive_as_deleted=", inactiveAsDeleted), func(t *testing.T) {
			h := newHarness(t, fmt.Sprintf("inactive_as_deleted: %v\n", inactiveAsDeleted))
			h.fake.handle(func(w http.ResponseWriter, r request) {
				writeJSON(w, 200, map[string]any{"QueryResponse": map[string]any{
					"Customer":      []any{customer("1", "5", "Live", true, "2026-01-05T01:00:00-08:00"), customer("3", "9", "Gone (deleted)", false, "2026-01-05T01:00:00-08:00")},
					"startPosition": 1, "maxResults": 2}, "time": "2026-01-05T01:00:00.000-08:00"})
			})
			recs, err := h.c.Fetch(context.Background(), "Customer", []string{"1", "2", "3", "x' or '1'='1"})
			if err != nil {
				t.Fatal(err)
			}
			q := h.fake.last().Query.Get("query")
			if q != "select * from Customer where Id in ('1','2','3') and Active in (true, false) maxresults 100" {
				t.Fatalf("query %q", q)
			}
			if len(recs) != 4 || recs[0].ID != "1" || recs[0].Deleted || recs[0].Version != 5 {
				t.Fatalf("records %+v", recs)
			}
			if !recs[1].Deleted || recs[1].ID != "2" || !recs[3].Deleted {
				t.Fatal("absent ids must be tombstones")
			}
			if recs[2].Deleted != inactiveAsDeleted || recs[2].Version != 9 {
				t.Fatalf("inactive record: %+v", recs[2])
			}
			if !recs[0].ModifiedAt.Equal(time.Date(2026, 1, 5, 9, 0, 0, 0, time.UTC)) {
				t.Fatalf("modified %v", recs[0].ModifiedAt)
			}
		})
	}
}

func TestLookupEscapesDisplayName(t *testing.T) {
	h := newHarness(t, "")
	results := []any{}
	h.fake.handle(func(w http.ResponseWriter, r request) {
		writeJSON(w, 200, map[string]any{"QueryResponse": map[string]any{"Customer": results}})
	})
	name := `O'Brien \ Sons' Ltd`
	id := connector.Identity{EntityID: "e1", Keys: []connector.KeyValue{{Path: "DisplayName", Value: name}}}
	rec, err := h.c.LookupByIdentity(context.Background(), "Customer", id)
	if err != nil || rec != nil {
		t.Fatalf("empty lookup: %v %v", rec, err)
	}
	want := `select * from Customer where DisplayName = 'O\'Brien \\ Sons\' Ltd' and Active in (true, false)`
	if q := h.fake.last().Query.Get("query"); q != want {
		t.Fatalf("query\n got %s\nwant %s", q, want)
	}
	results = []any{customer("77", "1", name, true, "2026-01-05T01:00:00Z")}
	rec, err = h.c.LookupByIdentity(context.Background(), "Customer", id)
	if err != nil || rec == nil || rec.ID != "77" {
		t.Fatalf("lookup: %v %v", rec, err)
	}
	if _, err := h.c.LookupByIdentity(context.Background(), "Customer", connector.Identity{Keys: []connector.KeyValue{{Path: "PrimaryEmailAddr.Address", Value: "x"}}}); connector.ClassOf(err) != connector.ClassRejected {
		t.Fatalf("lookup without DisplayName: %v", err)
	}
}

func cdcResponse(objs []any, serverTime string) map[string]any {
	return map[string]any{"CDCResponse": []any{map[string]any{"QueryResponse": []any{map[string]any{"Customer": objs, "startPosition": 1, "maxResults": len(objs)}}}}, "time": serverTime}
}

func cursorOf(t *testing.T, raw json.RawMessage) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestPollCDC(t *testing.T) {
	h := newHarness(t, "")
	now := h.clk.Now()
	serverTime := now.Add(-5 * time.Second) // provider clock slightly behind
	h.fake.handle(func(w http.ResponseWriter, r request) {
		writeJSON(w, 200, cdcResponse([]any{
			customer("63", "2", "Alpha", true, "2026-01-05T00:59:00-08:00"),
			customer("99", "0", "Beta", true, "2026-01-05T00:59:30-08:00"),
			map[string]any{"domain": "QBO", "status": "Deleted", "Id": "979", "MetaData": map[string]any{"LastUpdatedTime": "2026-01-05T00:59:50-08:00"}},
		}, serverTime.Format("2006-01-02T15:04:05.000-07:00")))
	})
	if got := h.c.Streams(); len(got) != 2 || got[0] != "Customer" {
		t.Fatalf("streams %v", got)
	}
	// A new stream starts at now - settle and re-reads the overlap.
	if _, err := h.c.Poll(context.Background(), "Customer", nil); err != nil {
		t.Fatal(err)
	}
	if cs, _ := time.Parse(time.RFC3339, h.fake.last().Query.Get("changedSince")); !cs.Equal(now.Add(-30*time.Second - 2*time.Minute)) {
		t.Fatalf("initial changedSince %s, want now - settle - overlap", h.fake.last().Query.Get("changedSince"))
	}
	start, _ := h.c.CursorAt("Customer", now.Add(-10*time.Minute))
	page, err := h.c.Poll(context.Background(), "Customer", start)
	if err != nil {
		t.Fatal(err)
	}
	r := h.fake.last()
	if r.Path != "/v3/company/"+realm+"/cdc" || r.Query.Get("entities") != "Customer" {
		t.Fatalf("%s %v", r.Path, r.Query)
	}
	if cs, _ := time.Parse(time.RFC3339, r.Query.Get("changedSince")); !cs.Equal(now.Add(-12 * time.Minute)) {
		t.Fatalf("changedSince %s, want since - overlap", r.Query.Get("changedSince"))
	}
	if len(page.Records) != 3 || page.More {
		t.Fatalf("page %+v", page)
	}
	del := page.Records[2]
	if !del.Deleted || del.ID != "979" || del.Data != nil || del.ModifiedAt.IsZero() {
		t.Fatalf("deleted entry %+v", del)
	}
	cur := cursorOf(t, page.Cursor)
	// Cursor = min(server time, now) - settle, never earlier than before.
	if int64(cur["since"].(float64)) != serverTime.Add(-30*time.Second).UnixMilli() || cur["fallback"] != nil {
		t.Fatalf("cursor %s", page.Cursor)
	}
	// The next poll re-reads from since - overlap.
	h.clk.Advance(time.Minute)
	if _, err := h.c.Poll(context.Background(), "Customer", page.Cursor); err != nil {
		t.Fatal(err)
	}
	if cs, _ := time.Parse(time.RFC3339, h.fake.last().Query.Get("changedSince")); !cs.Equal(serverTime.Add(-30*time.Second - 2*time.Minute).Truncate(time.Millisecond)) {
		t.Fatalf("second changedSince %s", h.fake.last().Query.Get("changedSince"))
	}
	// Quiet stream: the cursor keeps moving with time.
	h.fake.handle(func(w http.ResponseWriter, r request) {
		writeJSON(w, 200, map[string]any{"CDCResponse": []any{map[string]any{"QueryResponse": []any{map[string]any{}}}}, "time": h.clk.Now().Format(time.RFC3339Nano)})
	})
	h.clk.Advance(10 * time.Minute)
	page, err = h.c.Poll(context.Background(), "Customer", page.Cursor)
	if err != nil || len(page.Records) != 0 {
		t.Fatalf("%v %+v", err, page)
	}
	if int64(cursorOf(t, page.Cursor)["since"].(float64)) != h.clk.Now().Add(-30*time.Second).UnixMilli() {
		t.Fatalf("quiet cursor %s", page.Cursor)
	}
}

func TestPollResyncBeyond30Days(t *testing.T) {
	h := newHarness(t, "")
	h.fake.handle(func(w http.ResponseWriter, r request) {
		writeJSON(w, 200, map[string]any{"CDCResponse": []any{map[string]any{"QueryResponse": []any{map[string]any{}}}}, "time": "2026-01-05T09:00:00Z"})
	})
	old, _ := h.c.CursorAt("Customer", h.clk.Now().Add(-31*24*time.Hour))
	_, err := h.c.Poll(context.Background(), "Customer", old)
	if !errors.Is(err, connector.ErrResyncRequired) {
		t.Fatalf("want ErrResyncRequired, got %v", err)
	}
	if len(h.fake.requests()) != 0 {
		t.Fatal("no request may be sent for an expired position")
	}
	// Just inside the window: the overlap is clamped to the window.
	edge, _ := h.c.CursorAt("Customer", h.clk.Now().Add(-(30*24*time.Hour - 11*time.Minute)))
	if _, err := h.c.Poll(context.Background(), "Customer", edge); err != nil {
		t.Fatal(err)
	}
	cs, _ := time.Parse(time.RFC3339, h.fake.last().Query.Get("changedSince"))
	if h.clk.Now().Sub(cs) > 30*24*time.Hour-10*time.Minute {
		t.Fatalf("changedSince %s beyond the CDC window", cs)
	}
	if _, err := h.c.CursorAt("Invoice", h.clk.Now()); err == nil {
		t.Fatal("CursorAt for unconfigured stream")
	}
}

func manyCustomers(n, firstID int, ts func(i int) string) []any {
	out := make([]any, n)
	for i := range out {
		out[i] = customer(fmt.Sprint(firstID+i), "1", fmt.Sprintf("C%d", firstID+i), true, ts(i))
	}
	return out
}

// A CDC response with 1,000 objects is truncated: the window is read
// through the Query API (keyset on LastUpdatedTime, tie mode for a full page
// of one timestamp), then CDC resumes from the position computed at
// truncation time.
func TestPollTruncationFallsBackToQuery(t *testing.T) {
	h := newHarness(t, "")
	now := h.clk.Now()
	start, _ := h.c.CursorAt("Customer", now.Add(-time.Hour))
	ts := func(sec int) string {
		return now.Add(-50*time.Minute + time.Duration(sec)*time.Second).Format(time.RFC3339)
	}
	step := 0
	h.fake.handle(func(w http.ResponseWriter, r request) {
		step++
		switch step {
		case 1: // truncated CDC
			writeJSON(w, 200, cdcResponse(manyCustomers(1000, 1, func(i int) string { return ts(i / 10) }), now.Format(time.RFC3339)))
		case 2: // first query page: 1000 records over 100 seconds
			writeJSON(w, 200, map[string]any{"QueryResponse": map[string]any{"Customer": manyCustomers(1000, 1, func(i int) string { return ts(i / 10) }), "startPosition": 1, "maxResults": 1000}})
		case 3: // next keyset page starts at the last second; 1000 records all in one second
			page := manyCustomers(10, 991, func(int) string { return ts(99) }) // already seen
			page = append(page, manyCustomers(990, 2000, func(int) string { return ts(99) })...)
			writeJSON(w, 200, map[string]any{"QueryResponse": map[string]any{"Customer": page}})
		case 4: // tie mode by position, end of result
			writeJSON(w, 200, map[string]any{"QueryResponse": map[string]any{"Customer": manyCustomers(5, 3000, func(int) string { return ts(120) })}})
		default:
			writeJSON(w, 200, cdcResponse(nil, now.Format(time.RFC3339)))
		}
	})
	ctx := context.Background()
	page, err := h.c.Poll(ctx, "Customer", start)
	if err != nil || !page.More || len(page.Records) != 1000 {
		t.Fatalf("truncated CDC: %v more=%v n=%d", err, page.More, len(page.Records))
	}
	cur := cursorOf(t, page.Cursor)
	fb, _ := cur["fallback"].(map[string]any)
	if fb == nil || int64(cur["since"].(float64)) != now.Add(-time.Hour).UnixMilli() {
		t.Fatalf("cursor after truncation %s", page.Cursor)
	}

	page, err = h.c.Poll(ctx, "Customer", page.Cursor)
	if err != nil || !page.More || len(page.Records) != 1000 {
		t.Fatalf("query page 1: %v %+v", err, len(page.Records))
	}
	q := h.fake.last().Query.Get("query")
	wantFrom := now.Add(-time.Hour - 2*time.Minute).UTC().Format(time.RFC3339)
	if q != fmt.Sprintf("select * from Customer where MetaData.LastUpdatedTime >= '%s' and Active in (true, false) orderby MetaData.LastUpdatedTime startposition 1 maxresults 1000", wantFrom) {
		t.Fatalf("fallback query %q", q)
	}

	page, err = h.c.Poll(ctx, "Customer", page.Cursor)
	if err != nil || !page.More {
		t.Fatal(err)
	}
	if len(page.Records) != 990 {
		t.Fatalf("keyset page must drop the 10 ids already emitted at its timestamp, got %d records", len(page.Records))
	}
	q = h.fake.last().Query.Get("query")
	if !strings.Contains(q, ">= '"+now.Add(-50*time.Minute+99*time.Second).UTC().Format(time.RFC3339)+"'") || !strings.Contains(q, "startposition 1 ") {
		t.Fatalf("keyset query %q", q)
	}

	page, err = h.c.Poll(ctx, "Customer", page.Cursor)
	if err != nil || page.More || len(page.Records) != 5 {
		t.Fatalf("tie-mode page: %v more=%v n=%d", err, page.More, len(page.Records))
	}
	if q := h.fake.last().Query.Get("query"); !strings.Contains(q, "startposition 1001 ") {
		t.Fatalf("tie mode query %q", q)
	}
	cur = cursorOf(t, page.Cursor)
	if cur["fallback"] != nil || int64(cur["since"].(float64)) != now.Add(-30*time.Second).UnixMilli() {
		t.Fatalf("cursor after fallback %s", page.Cursor)
	}
	// CDC resumes.
	if _, err := h.c.Poll(ctx, "Customer", page.Cursor); err != nil {
		t.Fatal(err)
	}
	if p := h.fake.last().Path; !strings.HasSuffix(p, "/cdc") {
		t.Fatalf("expected CDC after fallback, got %s", p)
	}
}

func TestList(t *testing.T) {
	h := newHarness(t, "")
	h.fake.handle(func(w http.ResponseWriter, r request) {
		if strings.Contains(r.Query.Get("query"), "startposition 1 ") {
			objs := manyCustomers(1000, 1, func(int) string { return "2026-01-05T01:00:00Z" })
			objs[5] = customer("6", "1", "inactive", false, "2026-01-05T01:00:00Z")
			writeJSON(w, 200, map[string]any{"QueryResponse": map[string]any{"Customer": objs}})
			return
		}
		writeJSON(w, 200, map[string]any{"QueryResponse": map[string]any{"Customer": manyCustomers(3, 1001, func(int) string { return "2026-01-05T01:00:00Z" })}})
	})
	recs, next, err := h.c.List(context.Background(), "Customer", "")
	if err != nil || next != "1001" || len(recs) != 999 {
		t.Fatalf("page 1: %v next=%q n=%d", err, next, len(recs))
	}
	if q := h.fake.last().Query.Get("query"); q != "select * from Customer where Active in (true, false) orderby MetaData.CreateTime startposition 1 maxresults 1000" {
		t.Fatalf("list query %q", q)
	}
	recs, next, err = h.c.List(context.Background(), "Customer", next)
	if err != nil || next != "" || len(recs) != 3 {
		t.Fatalf("page 2: %v next=%q n=%d", err, next, len(recs))
	}
}

func signed(t *testing.T, body string, sig string) *http.Request {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, "/webhooks/books", strings.NewReader(body))
	if sig != "" {
		r.Header.Set("intuit-signature", sig)
	}
	return r
}

// Payloads follow the documented examples (configure-webhooks page) with
// the realm set to this connection's. Signatures were computed
// independently with:
//
//	printf '%s' "$body" | openssl dgst -sha256 -hmac verifier-token-0001 -binary | base64
const (
	cloudEventsBody = `[{"specversion":"1.0","id":"88cd52aa-33b6-4351-9aa4-47572edbd068","source":"intuit.dsnBgbseACLLRZNxo2dfc4evmEJdxde58xeeYcZliOU=","type":"qbo.customer.updated.v1","datacontenttype":"application/json","time":"2025-09-10T21:31:25.179851517Z","intuitentityid":"1234","intuitaccountid":"310687","data":{}}]`
	cloudEventsSig  = "Hhhbp8odA638CIg3GRKXa48gxHknaCxVTFFDzJYzs2I="
	legacyBody      = `{"eventNotifications":[{"realmId":"310687","dataChangeEvent":{"entities":[{"name":"Customer","id":"1","operation":"Create","lastUpdated":"2015-10-05T14:42:19-0700"}]}}]}`
	legacySig       = "AQM+0NH5hlxwKqeovd533Pe2ASMEWJls8i64vUUnc5k="
)

func TestWebhookSignature(t *testing.T) {
	h := newHarness(t, "")
	for _, tc := range []struct{ body, sig string }{{cloudEventsBody, cloudEventsSig}, {legacyBody, legacySig}} {
		if err := h.c.VerifyWebhook(signed(t, tc.body, tc.sig), "https://sync.example.test/webhooks/books", []byte(tc.body)); err != nil {
			t.Fatalf("documented vector rejected: %v", err)
		}
		if got := base64.StdEncoding.EncodeToString(qbo.Sign([]byte(verifier), []byte(tc.body))); got != tc.sig {
			t.Fatalf("Sign = %s, want %s", got, tc.sig)
		}
	}
	bad := []struct{ name, body, sig string }{
		{"modified body", strings.Replace(cloudEventsBody, "1234", "1235", 1), cloudEventsSig},
		{"other vector", cloudEventsBody, legacySig},
		{"missing header", cloudEventsBody, ""},
		{"not base64", cloudEventsBody, "!!!"},
		{"truncated", cloudEventsBody, cloudEventsSig[:20]},
	}
	for _, b := range bad {
		if err := h.c.VerifyWebhook(signed(t, b.body, b.sig), "", []byte(b.body)); err == nil {
			t.Fatalf("%s accepted", b.name)
		}
	}
	cfg := baseConfig(t, h.fake.srv.URL, "")
	cfg.Webhook = nil
	c, _ := qbo.New(cfg, connector.Deps{Tokens: h.tokens})
	if err := c.(*qbo.Connector).VerifyWebhook(signed(t, legacyBody, legacySig), "", []byte(legacyBody)); connector.ClassOf(err) != connector.ClassUnavailable {
		t.Fatalf("unconfigured webhook: %v", err)
	}
}

func TestParseCloudEvents(t *testing.T) {
	h := newHarness(t, "")
	body := `[
 {"specversion":"1.0","id":"ev-1","source":"s","type":"qbo.customer.updated.v1","datacontenttype":"application/json","time":"2026-01-05T09:00:00Z","intuitentityid":"1234","intuitaccountid":"310687","data":{}},
 {"specversion":"1.0","id":"ev-2","source":"s","type":"qbo.vendor.deleted.v1","datacontenttype":"application/json","time":"2026-01-05T09:00:01Z","intuitentityid":"55","intuitaccountid":"310687"},
 {"specversion":"1.0","id":"ev-3","source":"s","type":"qbo.customer.merged.v1","datacontenttype":"application/json","time":"2026-01-05T09:00:02Z","intuitentityid":"10","intuitaccountid":"310687","data":{"deletedid":"11"}},
 {"specversion":"1.0","id":"ev-4","source":"s","type":"qbo.customer.merged.v1","datacontenttype":"application/json","time":"2026-01-05T09:00:03Z","intuitentityid":"12","intuitaccountid":"310687","data":{}},
 {"specversion":"1.0","id":"ev-5","source":"s","type":"qbo.customer.updated.v1","datacontenttype":"application/json","time":"2026-01-05T09:00:04Z","intuitentityid":"99","intuitaccountid":"999999"},
 {"specversion":"1.0","id":"ev-6","source":"s","type":"qbo.invoice.created.v1","datacontenttype":"application/json","time":"2026-01-05T09:00:05Z","intuitentityid":"7","intuitaccountid":"310687"}
]`
	hints, err := h.c.ParseWebhook(signed(t, body, ""), []byte(body))
	if err != nil {
		t.Fatal(err)
	}
	type hk struct {
		typ, id, key string
		deleted      bool
	}
	var got []hk
	for _, x := range hints {
		got = append(got, hk{x.ObjectType, x.ID, x.DedupeKey, x.Deleted})
	}
	want := []hk{
		{"Customer", "1234", "ev-1", false},
		{"Vendor", "55", "ev-2", true},
		{"Customer", "11", "ev-3|deleted", true},
		{"Customer", "10", "ev-3", false},
		{"Customer", "12", "ev-4", true},
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("hints\n got %v\nwant %v", got, want)
	}
	if !hints[0].OccurredAt.Equal(time.Date(2026, 1, 5, 9, 0, 0, 0, time.UTC)) {
		t.Fatalf("occurred %v", hints[0].OccurredAt)
	}
	h.expectSkipped(t, 1, 1) // ev-5 (realm 999999), ev-6 (invoice)
	// The documented single-event example (realm 310687) parses as well.
	if hs, err := h.c.ParseWebhook(nil, []byte(cloudEventsBody)); err != nil || len(hs) != 1 || hs[0].ID != "1234" {
		t.Fatalf("documented example: %v %+v", err, hs)
	}
	for _, bad := range []string{`[{"id":"x"}]`, `{"foo":1}`, `[{"specversion":"1.0","id":"a","type":"bad","intuitentityid":"1","intuitaccountid":"310687"}]`, ``} {
		if _, err := h.c.ParseWebhook(nil, []byte(bad)); err == nil {
			t.Fatalf("malformed payload accepted: %s", bad)
		}
	}
}

func TestParseLegacy(t *testing.T) {
	h := newHarness(t, "")
	body := `{"eventNotifications":[
  {"realmId":"310687","dataChangeEvent":{"entities":[
    {"name":"Customer","id":"1","operation":"Create","lastUpdated":"2015-10-05T14:42:19-0700"},
    {"name":"Vendor","id":"2","operation":"Delete","lastUpdated":"2015-10-05T14:42:20-0700"},
    {"name":"Customer","id":"3","operation":"Merge","lastUpdated":"2015-10-05T14:42:21-0700","deletedId":"4"},
    {"name":"Invoice","id":"5","operation":"Update","lastUpdated":"2015-10-05T14:42:22-0700"}]}},
  {"realmId":"123","dataChangeEvent":{"entities":[{"name":"Customer","id":"9","operation":"Update","lastUpdated":"2015-10-05T14:42:23-0700"}]}}]}`
	hints, err := h.c.ParseWebhook(nil, []byte(body))
	if err != nil {
		t.Fatal(err)
	}
	if len(hints) != 4 {
		t.Fatalf("hints %+v", hints)
	}
	if hints[0].ID != "1" || hints[0].Deleted || hints[0].DedupeKey != "310687|Customer|1|Create|2015-10-05T14:42:19-0700" {
		t.Fatalf("create hint %+v", hints[0])
	}
	if !hints[0].OccurredAt.Equal(time.Date(2015, 10, 5, 21, 42, 19, 0, time.UTC)) {
		t.Fatalf("legacy timestamp %v", hints[0].OccurredAt)
	}
	if hints[1].ObjectType != "Vendor" || !hints[1].Deleted {
		t.Fatalf("delete hint %+v", hints[1])
	}
	if hints[2].ID != "4" || !hints[2].Deleted || !strings.HasSuffix(hints[2].DedupeKey, "|deleted") || hints[3].ID != "3" || hints[3].Deleted {
		t.Fatalf("merge hints %+v %+v", hints[2], hints[3])
	}
	if hs, err := h.c.ParseWebhook(nil, []byte(legacyBody)); err != nil || len(hs) != 1 {
		t.Fatalf("documented legacy example: %v %+v", err, hs)
	}
	// Skipped events are counted: one entity of realm 123, one Invoice
	// (not synchronised).
	h.expectSkipped(t, 1, 1)
}

func (h *harness) expectSkipped(t *testing.T, foreign, unread float64) {
	t.Helper()
	for reason, want := range map[string]float64{telemetry.SkipForeignAccount: foreign, telemetry.SkipUnreadType: unread} {
		var m dto.Metric
		if err := h.metrics.WebhookEventsSkipped.WithLabelValues("books", reason).Write(&m); err != nil {
			t.Fatal(err)
		}
		if got := m.GetCounter().GetValue(); got != want {
			t.Fatalf("skipped %s = %v, want %v", reason, got, want)
		}
	}
}

func TestUnconfiguredObjectRejected(t *testing.T) {
	h := newHarness(t, "")
	if _, err := h.c.Fetch(context.Background(), "Employee", []string{"1"}); connector.ClassOf(err) != connector.ClassRejected {
		t.Fatalf("unconfigured object: %v", err)
	}
	if _, err := h.c.Apply(context.Background(), connector.WriteRequest{Kind: connector.WriteCreate, ObjectType: "Customer", IntentID: strings.Repeat("x", 51)}); connector.ClassOf(err) != connector.ClassRejected {
		t.Fatalf("long requestid: %v", err)
	}
	if _, err := h.c.Apply(context.Background(), connector.WriteRequest{Kind: connector.WriteCreate, ObjectType: "Customer", IntentID: intentID,
		Identity: connector.Identity{MarkerPath: "Notes"}}); connector.ClassOf(err) != connector.ClassRejected {
		t.Fatalf("identity marker: %v", err)
	}
	if len(h.fake.requests()) != 0 {
		t.Fatal("rejected requests must not be sent")
	}
}
