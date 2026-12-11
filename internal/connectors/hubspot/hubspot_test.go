package hubspot

// Contract tests against httptest servers that reproduce HubSpot's
// documented request and response shapes (CRM objects v3, search, batch,
// properties, webhooks). Fixtures are written from the documentation; they
// are not captured traffic.

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"go.yaml.in/yaml/v3"

	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connector/keyset"
	"github.com/conduitsync/conduit/internal/telemetry"
	"github.com/conduitsync/conduit/internal/testkit"
)

var start = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

const secretEnv = "CONDUIT_TEST_HUBSPOT_CLIENT_SECRET"

type call struct {
	Method, Path, RawQuery string
	Header                 http.Header
	Body                   []byte
}

// recorder is an httptest handler that records every request and delegates
// the response to a per-test function.
type recorder struct {
	mu    sync.Mutex
	calls []call
	fn    func(w http.ResponseWriter, c call)
}

func (rc *recorder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	c := call{Method: r.Method, Path: r.URL.EscapedPath(), RawQuery: r.URL.RawQuery, Header: r.Header.Clone(), Body: b}
	rc.mu.Lock()
	rc.calls = append(rc.calls, c)
	fn := rc.fn
	rc.mu.Unlock()
	fn(w, c)
}

func (rc *recorder) set(fn func(w http.ResponseWriter, c call)) {
	rc.mu.Lock()
	rc.fn = fn
	rc.mu.Unlock()
}

func (rc *recorder) take() []call {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	out := rc.calls
	rc.calls = nil
	return out
}

type env struct {
	c      *Connector
	rec    *recorder
	srv    *httptest.Server
	lim    *testkit.UnlimitedLimiter
	clk    *testkit.FakeClock
	tokens *testkit.StaticTokens
}

type opt func(*config.Connection, *connector.Deps)

func settingsNode(t *testing.T, s string) yaml.Node {
	t.Helper()
	var doc yaml.Node
	if err := yaml.Unmarshal([]byte(s), &doc); err != nil {
		t.Fatal(err)
	}
	return *doc.Content[0]
}

func baseSettings(api string) string {
	return fmt.Sprintf(`
portal_id: "12345678"
api_base: %s
objects:
  companies: {properties: [name, domain]}
  contacts: {properties: [email]}
`, api)
}

func newEnv(t *testing.T, opts ...opt) *env {
	t.Helper()
	t.Setenv(secretEnv, "client-secret")
	rec := &recorder{fn: func(w http.ResponseWriter, c call) { http.Error(w, "unexpected", 599) }}
	srv := httptest.NewServer(rec)
	t.Cleanup(srv.Close)
	cfg := config.Connection{
		ID: "crm", Kind: Kind, Tenant: "t1",
		Settings:       settingsNode(t, baseSettings(srv.URL)),
		Auth:           config.Auth{Type: "oauth2"},
		Webhook:        &config.Webhook{Secret: config.Secret{Env: secretEnv}, Tolerance: config.Duration{D: 5 * time.Minute}},
		Poll:           &config.Poll{Interval: config.Duration{D: time.Minute}, Overlap: config.Duration{D: 2 * time.Minute}, Settle: config.Duration{D: 30 * time.Second}},
		MaxInFlight:    4,
		RequestTimeout: config.Duration{D: 5 * time.Second},
	}
	lim := &testkit.UnlimitedLimiter{}
	clk := testkit.NewFakeClock(start)
	tokens := testkit.NewStaticTokens("tok-1", "tok-2")
	deps := connector.Deps{HTTP: srv.Client(), Limiter: lim, Tokens: tokens, Clock: clk,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	for _, o := range opts {
		o(&cfg, &deps)
	}
	conn, err := New(cfg, deps)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	c := conn.(*Connector)
	// The account check is covered by its own tests; elsewhere the test
	// tokens count as verified so that request sequences stay as asserted.
	for _, tok := range []string{"tok-1", "tok-2"} {
		c.acctState[tokenFingerprint(tok)] = accountState{ok: true}
	}
	return &env{c: c, rec: rec, srv: srv, lim: lim, clk: clk, tokens: tokens}
}

func withSettings(s string) opt {
	return func(c *config.Connection, _ *connector.Deps) {
		var n yaml.Node
		_ = yaml.Unmarshal([]byte(s), &n)
		c.Settings = *n.Content[0]
	}
}

func jsonEqual(t *testing.T, what string, got []byte, want string) {
	t.Helper()
	var g, w any
	if err := json.Unmarshal(got, &g); err != nil {
		t.Fatalf("%s: body %q is not JSON: %v", what, got, err)
	}
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatalf("%s: bad expectation: %v", what, err)
	}
	if !reflect.DeepEqual(g, w) {
		t.Fatalf("%s body:\n got  %s\n want %s", what, got, want)
	}
}

func expectCall(t *testing.T, c call, method, path, rawQuery string) {
	t.Helper()
	if c.Method != method || c.Path != path || c.RawQuery != rawQuery {
		t.Fatalf("request %s %s?%s, want %s %s?%s", c.Method, c.Path, c.RawQuery, method, path, rawQuery)
	}
	if got := c.Header.Get("Authorization"); got != "Bearer tok-1" {
		t.Fatalf("Authorization = %q", got)
	}
	if len(c.Body) > 0 && c.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("Content-Type = %q", c.Header.Get("Content-Type"))
	}
}

func reply(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json;charset=utf-8")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

func iso(ms int64) string { return time.UnixMilli(ms).UTC().Format("2006-01-02T15:04:05.000Z") }

func companyJSON(id string, ms int64, name string) string {
	return fmt.Sprintf(`{"id":%q,"properties":{"name":%q,"domain":null,"conduit_id":null,"hs_lastmodifieddate":%q,"hs_object_id":%q},"createdAt":"2026-01-01T00:00:00.000Z","updatedAt":%q,"archived":false}`,
		id, name, iso(ms), id, iso(ms))
}

func manyProps(n int) string {
	var p []string
	for i := 0; i < n; i++ {
		p = append(p, fmt.Sprintf("p_long_property_name_%03d", i))
	}
	return strings.Join(p, ", ")
}

func TestNewValidation(t *testing.T) {
	t.Setenv(secretEnv, "client-secret")
	cases := []struct {
		name string
		opt  opt
		want string
	}{
		{"portal", withSettings(`{portal_id: abc, objects: {companies: {properties: [name]}}}`), "portal_id"},
		{"unknown field", withSettings(`{portal_id: "1", bogus: 1, objects: {companies: {properties: [name]}}}`), "bogus"},
		{"no objects", withSettings(`{portal_id: "1"}`), "settings.objects"},
		{"empty properties", withSettings(`{portal_id: "1", objects: {companies: {properties: []}}}`), "properties must not be empty"},
		{"bad version", withSettings(`{portal_id: "1", webhook_versions: [v4], objects: {companies: {properties: [name]}}}`), "v4"},
		{"app type", withSettings(`{portal_id: "1", app_type: partner, objects: {companies: {properties: [name]}}}`), "app_type"},
		{"plain http api base", withSettings(`{portal_id: "1", api_base: "http://api.example.com", objects: {companies: {properties: [name]}}}`), "must use https"},
		{"named custom object without type id", func(c *config.Connection, d *connector.Deps) {
			withSettings(`{portal_id: "1", objects: {p_cars: {properties: [make]}}}`)(c, d)
			c.Webhook = &config.Webhook{Secret: config.Secret{Env: secretEnv}}
		}, "object_type_id is required"},
		{"bad object type id", withSettings(`{portal_id: "1", objects: {p_cars: {properties: [make], object_type_id: cars}}}`), "not an objectTypeId"},
		{"contradicting type id", withSettings(`{portal_id: "1", objects: {companies: {properties: [name], object_type_id: "0-1"}}}`), "contradicts"},
		{"same type twice", withSettings(`{portal_id: "1", objects: {companies: {properties: [name]}, "0-2": {properties: [name]}}}`), "same object type"},
		{"search body too large", withSettings(`{portal_id: "1", objects: {companies: {properties: [` + manyProps(140) + `]}}}`), "3000"},
		{"rate limit key", func(c *config.Connection, _ *connector.Deps) {
			c.RateLimits = map[string]config.RateLimit{"daily": {Capacity: 1, RatePerSec: 1}}
		}, "unknown bucket"},
		{"oauth without tokens", func(_ *config.Connection, d *connector.Deps) { d.Tokens = nil }, "token source"},
		{"token env unset", func(c *config.Connection, d *connector.Deps) {
			c.Auth = config.Auth{Type: "token", Token: config.Secret{Env: "CONDUIT_TEST_UNSET_HUBSPOT_TOKEN"}}
			d.Tokens = nil
		}, "CONDUIT_TEST_UNSET_HUBSPOT_TOKEN"},
		{"auth none", func(c *config.Connection, _ *connector.Deps) { c.Auth = config.Auth{Type: "none"} }, "auth.type"},
		{"webhook env unset", func(c *config.Connection, _ *connector.Deps) {
			c.Webhook = &config.Webhook{Secret: config.Secret{Env: "CONDUIT_TEST_UNSET_HUBSPOT_SECRET"}}
		}, "CONDUIT_TEST_UNSET_HUBSPOT_SECRET"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config.Connection{ID: "crm", Kind: Kind, Settings: settingsNode(t, baseSettings("https://api.hubapi.com")), Auth: config.Auth{Type: "oauth2"}}
			deps := connector.Deps{Tokens: testkit.NewStaticTokens("x")}
			tc.opt(&cfg, &deps)
			_, err := New(cfg, deps)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want mention of %q", err, tc.want)
			}
		})
	}
}

func TestCapabilitiesBucketsStreams(t *testing.T) {
	e := newEnv(t, func(c *config.Connection, _ *connector.Deps) {
		c.RateLimits = map[string]config.RateLimit{"burst": {Capacity: 190, RatePerSec: 19}}
	})
	caps := e.c.Capabilities()
	want := connector.Capabilities{Fetch: true, Poll: true, Webhooks: true, List: true, Write: true, Lookup: true,
		Create: connector.CreateUpsert, IdentityMarker: true, DeleteActions: []string{"archive"}, SettleDelay: 10 * time.Second}
	if !reflect.DeepEqual(caps, want) {
		t.Fatalf("caps = %+v", caps)
	}
	specs := e.c.RateBuckets()
	wantSpecs := []connector.BucketSpec{
		{Key: "hubspot:12345678:burst", Capacity: 190, RatePerSec: 19},
		{Key: "hubspot:12345678:search", Capacity: 5, RatePerSec: 5},
	}
	if !reflect.DeepEqual(specs, wantSpecs) {
		t.Fatalf("buckets = %+v", specs)
	}
	if got := e.c.Streams(); !reflect.DeepEqual(got, []string{"companies", "contacts"}) {
		t.Fatalf("streams = %v", got)
	}
	// Defaults: public app (oauth2) 110 per 10 s; private app 100 per 10 s.
	pub := newEnv(t).c.RateBuckets()[0]
	if pub.Capacity != 110 || pub.RatePerSec != 11 {
		t.Fatalf("public burst = %+v", pub)
	}
	priv := newEnv(t, func(c *config.Connection, _ *connector.Deps) { c.Auth = config.Auth{Type: "token"} }).c.RateBuckets()[0]
	if priv.Capacity != 100 || priv.RatePerSec != 10 {
		t.Fatalf("private burst = %+v", priv)
	}
	// Without poll and webhook configuration the capabilities are absent.
	bare := newEnv(t, func(c *config.Connection, _ *connector.Deps) { c.Poll, c.Webhook = nil, nil })
	if caps := bare.c.Capabilities(); caps.Poll || caps.Webhooks || bare.c.Streams() != nil {
		t.Fatalf("unconfigured capabilities reported: %+v", caps)
	}
	if _, err := bare.c.Poll(context.Background(), "companies", nil); connector.ClassOf(err) != connector.ClassUnavailable {
		t.Fatalf("poll without configuration: %v", err)
	}
	if err := bare.c.VerifyWebhook(httptest.NewRequest("POST", "/", nil), "https://x", nil); connector.ClassOf(err) != connector.ClassUnavailable {
		t.Fatalf("webhook without configuration: %v", err)
	}
}

func TestFetchBatchReadTombstones(t *testing.T) {
	e := newEnv(t)
	e.rec.set(func(w http.ResponseWriter, c call) {
		// 207: id 3 does not exist; id 4 was merged into 9.
		reply(w, 207, `{"status":"COMPLETE","results":[`+companyJSON("1", 1765000000000, "Acme")+`,`+companyJSON("9", 1765000000500, "Merged")+`],
		  "numErrors":1,"errors":[{"status":"error","category":"OBJECT_NOT_FOUND","message":"Could not get some COMPANY objects, they may be deleted or not exist. Check that ids are valid.","context":{"ids":["3"]}}],
		  "startedAt":"2026-12-10T12:00:00.000Z","completedAt":"2026-12-10T12:00:00.100Z"}`)
	})
	recs, err := e.c.Fetch(context.Background(), "companies", []string{"1", "3", "4", "1"})
	if err != nil {
		t.Fatal(err)
	}
	calls := e.rec.take()
	if len(calls) != 1 {
		t.Fatalf("%d requests", len(calls))
	}
	expectCall(t, calls[0], "POST", "/crm/v3/objects/companies/batch/read", "")
	jsonEqual(t, "batch read", calls[0].Body, `{"properties":["name","domain","conduit_id","hs_lastmodifieddate"],"inputs":[{"id":"1"},{"id":"3"},{"id":"4"}]}`)
	got := map[string]connector.Record{}
	for _, r := range recs {
		got[r.ID] = r
	}
	if r := got["1"]; r.Deleted || r.Version != 1765000000000 || !r.ModifiedAt.Equal(time.UnixMilli(1765000000000)) || r.PayloadSchema != 1 {
		t.Fatalf("record 1 = %+v", r)
	} else if props := r.Data["properties"].(map[string]any); props["name"] != "Acme" || props["domain"] != nil {
		t.Fatalf("record 1 data = %v", r.Data)
	}
	for _, id := range []string{"3", "4"} {
		if r, ok := got[id]; !ok || !r.Deleted || r.Data != nil {
			t.Fatalf("id %s: want tombstone, got %+v", id, r)
		}
	}
	if r := got["9"]; r.Deleted || r.ID != "9" {
		t.Fatalf("surviving merged record missing: %+v", got)
	}
	if e.lim.Acquired["hubspot:12345678:burst"] != 1 || e.lim.Acquired["hubspot:12345678:search"] != 0 {
		t.Fatalf("acquired = %v", e.lim.Acquired)
	}

	// Ids beyond the documented 100 per request are split.
	e.rec.set(func(w http.ResponseWriter, c call) { reply(w, 200, `{"status":"COMPLETE","results":[]}`) })
	ids := make([]string, 150)
	for i := range ids {
		ids[i] = strconv.Itoa(i + 100)
	}
	recs, err = e.c.Fetch(context.Background(), "companies", ids)
	if err != nil || len(recs) != 150 {
		t.Fatalf("chunked fetch: %d records, %v", len(recs), err)
	}
	if calls := e.rec.take(); len(calls) != 2 || strings.Count(string(calls[0].Body), `"id"`) != 100 || strings.Count(string(calls[1].Body), `"id"`) != 50 {
		t.Fatalf("chunking: %d calls", len(calls))
	}

	// An error other than OBJECT_NOT_FOUND never becomes a tombstone.
	e.rec.set(func(w http.ResponseWriter, c call) {
		reply(w, 207, `{"status":"COMPLETE","results":[],"errors":[{"status":"error","category":"VALIDATION_ERROR","message":"bad id"}]}`)
	})
	if _, err := e.c.Fetch(context.Background(), "companies", []string{"x"}); connector.ClassOf(err) != connector.ClassRejected {
		t.Fatalf("validation error class = %v (%v)", connector.ClassOf(err), err)
	}
	if _, err := e.c.Fetch(context.Background(), "deals", []string{"1"}); connector.ClassOf(err) != connector.ClassUnavailable {
		t.Fatalf("undeclared type: %v", err)
	}
}

// searchModel is a simulated HubSpot search endpoint over an in-memory set
// of companies (test-only). It implements the filters, the single sort, the
// 200 limit and the 10,000 result cap the documentation describes.
type searchModel struct {
	mu   sync.Mutex
	recs map[string]int64 // id -> hs_lastmodifieddate ms
}

func (m *searchModel) serve(t *testing.T, w http.ResponseWriter, c call) {
	var req struct {
		FilterGroups []struct {
			Filters []filter `json:"filters"`
		} `json:"filterGroups"`
		Sorts      []sortRule `json:"sorts"`
		Properties []string   `json:"properties"`
		Limit      int        `json:"limit"`
		After      string     `json:"after"`
	}
	if err := json.Unmarshal(c.Body, &req); err != nil || len(req.FilterGroups) != 1 || len(req.Sorts) != 1 || req.Limit > 200 {
		reply(w, 400, `{"status":"error","category":"VALIDATION_ERROR","message":"invalid search"}`)
		return
	}
	if req.After != "" {
		if n, _ := strconv.Atoi(req.After); n >= 10000 {
			reply(w, 400, `{"status":"error","category":"VALIDATION_ERROR","message":"paging beyond 10000 results"}`)
			return
		}
	}
	type row struct {
		id  string
		num int64
		mod int64
	}
	m.mu.Lock()
	var rows []row
	for id, mod := range m.recs {
		n, _ := strconv.ParseInt(id, 10, 64)
		rows = append(rows, row{id, n, mod})
	}
	m.mu.Unlock()
	keep := rows[:0]
	for _, r := range rows {
		ok := true
		for _, f := range req.FilterGroups[0].Filters {
			v, _ := strconv.ParseInt(f.Value, 10, 64)
			x := r.mod
			if f.PropertyName == "hs_object_id" {
				x = r.num
			} else if f.PropertyName != "hs_lastmodifieddate" {
				t.Errorf("filter on %s", f.PropertyName)
			}
			switch f.Operator {
			case "GTE":
				ok = ok && x >= v
			case "LTE":
				ok = ok && x <= v
			case "EQ":
				ok = ok && x == v
			case "GT":
				ok = ok && x > v
			default:
				t.Errorf("operator %s", f.Operator)
			}
		}
		if ok {
			keep = append(keep, r)
		}
	}
	// Order among equal sort keys is unspecified by HubSpot; descending ids
	// here make the simulation adversarial to keyset paging.
	sort.Slice(keep, func(i, j int) bool {
		if req.Sorts[0].PropertyName == "hs_object_id" {
			return keep[i].num < keep[j].num
		}
		if keep[i].mod != keep[j].mod {
			return keep[i].mod < keep[j].mod
		}
		return keep[i].num > keep[j].num
	})
	total := len(keep)
	if len(keep) > req.Limit {
		keep = keep[:req.Limit]
	}
	var parts []string
	for _, r := range keep {
		parts = append(parts, companyJSON(r.id, r.mod, "n"+r.id))
	}
	paging := ""
	if total > len(keep) {
		paging = fmt.Sprintf(`,"paging":{"next":{"after":"%d"}}`, len(keep))
	}
	reply(w, 200, fmt.Sprintf(`{"total":%d,"results":[%s]%s}`, total, strings.Join(parts, ","), paging))
}

func TestPollKeysetTiesAndResultCap(t *testing.T) {
	e := newEnv(t)
	m := &searchModel{recs: map[string]int64{}}
	base := start.Add(-time.Hour).UnixMilli()
	// 10,050 records with distinct timestamps (more than one search query
	// can page through), then 450 records sharing a single millisecond.
	for i := 0; i < 10050; i++ {
		m.recs[strconv.Itoa(i+1)] = base + int64(i)
	}
	tieTS := base + 20000
	for i := 0; i < 450; i++ {
		m.recs[strconv.Itoa(20000+i)] = tieTS
	}
	e.rec.set(func(w http.ResponseWriter, c call) { m.serve(t, w, c) })

	ctx := context.Background()
	var cur json.RawMessage
	seen := map[string]int{}
	polls, ties := 0, 0
	for {
		page, err := e.c.Poll(ctx, "companies", cur)
		if err != nil {
			t.Fatalf("poll %d: %v", polls, err)
		}
		calls := e.rec.take()
		if len(calls) != 1 {
			t.Fatalf("poll %d issued %d requests, want exactly 1", polls, len(calls))
		}
		expectCall(t, calls[0], "POST", "/crm/v3/objects/companies/search", "")
		if bytes.Contains(calls[0].Body, []byte(`"after"`)) {
			t.Fatalf("search paged with after: %s", calls[0].Body)
		}
		if bytes.Contains(calls[0].Body, []byte(`hs_object_id`)) {
			ties++
		}
		for _, r := range page.Records {
			seen[r.ID]++
		}
		cur = page.Cursor
		polls++
		if !page.More {
			break
		}
		if polls > 200 {
			t.Fatal("poll burst does not terminate")
		}
	}
	if len(seen) != 10500 {
		t.Fatalf("emitted %d distinct records, want 10500", len(seen))
	}
	if ties == 0 {
		t.Fatal("tie mode never used for 450 records in one millisecond")
	}
	c, _ := keyset.Decode(cur)
	if c.Tie() || c.TS != tieTS+1 {
		t.Fatalf("final cursor %+v, want ts %d outside tie mode", c, tieTS+1)
	}
	if e.lim.Acquired["hubspot:12345678:search"] != polls || e.lim.Acquired["hubspot:12345678:burst"] != 0 {
		t.Fatalf("acquired %v after %d polls", e.lim.Acquired, polls)
	}
}

func TestPollRequestShapesSettleAndOverlap(t *testing.T) {
	e := newEnv(t)
	now := start.UnixMilli()
	horizon := now - 30_000 - 1
	m := &searchModel{recs: map[string]int64{"1": now - 3_600_000, "2": now - 10_000}} // 2 is inside the settle window
	e.rec.set(func(w http.ResponseWriter, c call) { m.serve(t, w, c) })

	page, err := e.c.Poll(context.Background(), "companies", nil)
	if err != nil {
		t.Fatal(err)
	}
	calls := e.rec.take()
	jsonEqual(t, "initial search", calls[0].Body, fmt.Sprintf(`{"filterGroups":[{"filters":[
		{"propertyName":"hs_lastmodifieddate","operator":"GTE","value":"0"},
		{"propertyName":"hs_lastmodifieddate","operator":"LTE","value":"%d"}]}],
		"sorts":[{"propertyName":"hs_lastmodifieddate","direction":"ASCENDING"}],
		"properties":["name","domain","conduit_id","hs_lastmodifieddate"],"limit":200}`, horizon))
	if len(page.Records) != 1 || page.Records[0].ID != "1" || page.More {
		t.Fatalf("page = %+v", page)
	}
	c, _ := keyset.Decode(page.Cursor)
	if c.TS != now-3_600_000 || !reflect.DeepEqual(c.IDs, []string{"1"}) {
		t.Fatalf("cursor = %+v", c)
	}

	// Later poll: the burst ended, so the window re-reads the overlap (2 min)
	// and record 1 at TS is not re-emitted.
	e.clk.Advance(time.Minute)
	page, err = e.c.Poll(context.Background(), "companies", page.Cursor)
	if err != nil {
		t.Fatal(err)
	}
	body := string(e.rec.take()[0].Body)
	if want := fmt.Sprintf(`"GTE","value":"%d"`, now-3_600_000-120_000); !strings.Contains(body, want) {
		t.Fatalf("overlap window missing %s in %s", want, body)
	}
	if len(page.Records) != 1 || page.Records[0].ID != "2" {
		t.Fatalf("second page = %+v", page.Records)
	}
	c, _ = keyset.Decode(page.Cursor)
	if c.TS != now-10_000 {
		t.Fatalf("cursor = %+v", c)
	}

	// Contacts filter and sort by lastmodifieddate.
	e.rec.set(func(w http.ResponseWriter, c call) { reply(w, 200, `{"total":0,"results":[]}`) })
	if _, err := e.c.Poll(context.Background(), "contacts", nil); err != nil {
		t.Fatal(err)
	}
	body = string(e.rec.take()[0].Body)
	if !strings.Contains(body, `"propertyName":"lastmodifieddate","operator":"GTE"`) || strings.Contains(body, "hs_lastmodifieddate") {
		t.Fatalf("contacts search body %s", body)
	}

	// Tie windows: EQ on the timestamp, hs_object_id keyset, id order.
	tie := keyset.Cursor{TS: 1700000000000, IDs: []string{"5"}, TieID: "77", Page: 2, Seen: 200}
	if _, err := e.c.Poll(context.Background(), "companies", tie.Encode()); err != nil {
		t.Fatal(err)
	}
	jsonEqual(t, "tie search", e.rec.take()[0].Body, `{"filterGroups":[{"filters":[
		{"propertyName":"hs_lastmodifieddate","operator":"EQ","value":"1700000000000"},
		{"propertyName":"hs_object_id","operator":"GT","value":"77"}]}],
		"sorts":[{"propertyName":"hs_object_id","direction":"ASCENDING"}],
		"properties":["name","domain","conduit_id","hs_lastmodifieddate"],"limit":200}`)

	// A corrupt cursor is rejected, not silently reset.
	if _, err := e.c.Poll(context.Background(), "companies", json.RawMessage(`{"ts":"x"}`)); connector.ClassOf(err) != connector.ClassRejected {
		t.Fatalf("corrupt cursor: %v", err)
	}
	raw, _ := e.c.CursorAt("companies", time.UnixMilli(1234))
	if string(raw) != `{"ts":1234,"ids":[]}` {
		t.Fatalf("CursorAt = %s", raw)
	}
}

func TestList(t *testing.T) {
	e := newEnv(t)
	e.rec.set(func(w http.ResponseWriter, c call) {
		reply(w, 200, `{"results":[`+companyJSON("1", 1765000000000, "A")+`,`+
			strings.Replace(companyJSON("2", 1765000000000, "B"), `"archived":false`, `"archived":true`, 1)+
			`],"paging":{"next":{"after":"NTI1Cg%3D%3D","link":"?after=NTI1Cg%3D%3D"}}}`)
	})
	recs, next, err := e.c.List(context.Background(), "companies", "abc")
	if err != nil {
		t.Fatal(err)
	}
	expectCall(t, e.rec.take()[0], "GET", "/crm/v3/objects/companies",
		"after=abc&archived=false&limit=100&properties=name%2Cdomain%2Cconduit_id%2Chs_lastmodifieddate")
	if len(recs) != 1 || recs[0].ID != "1" || next != "NTI1Cg%3D%3D" {
		t.Fatalf("list = %+v next %q", recs, next)
	}
	e.rec.set(func(w http.ResponseWriter, c call) { reply(w, 200, `{"results":[]}`) })
	if _, next, err := e.c.List(context.Background(), "companies", ""); err != nil || next != "" {
		t.Fatalf("last page: %q %v", next, err)
	}
}

const uniqueProperty = `{"name":"conduit_id","label":"Conduit ID","type":"string","fieldType":"text","groupName":"companyinformation","hasUniqueValue":true}`

// writeServer answers the property check and delegates everything else.
func writeServer(prop func() (int, string), rest func(w http.ResponseWriter, c call)) func(http.ResponseWriter, call) {
	return func(w http.ResponseWriter, c call) {
		if strings.HasPrefix(c.Path, "/crm/v3/properties/") {
			status, body := prop()
			reply(w, status, body)
			return
		}
		rest(w, c)
	}
}

func TestCreateUpsertByIdentityProperty(t *testing.T) {
	e := newEnv(t)
	const entity = "0193e4c0-4a5b-7c3d-8e9f-0a1b2c3d4e5f"
	e.rec.set(writeServer(func() (int, string) { return 200, uniqueProperty }, func(w http.ResponseWriter, c call) {
		reply(w, 200, `{"status":"COMPLETE","results":[{"id":"512","properties":{"name":"Acme","conduit_id":"`+entity+`","hs_lastmodifieddate":"2026-12-10T12:00:00.123Z"},"createdAt":"2026-12-10T12:00:00.123Z","updatedAt":"2026-12-10T12:00:00.123Z","archived":false,"new":true}],"startedAt":"2026-12-10T12:00:00.000Z","completedAt":"2026-12-10T12:00:00.200Z"}`)
	}))
	req := connector.WriteRequest{
		Kind: connector.WriteCreate, ObjectType: "companies", IntentID: "i-1",
		Identity: connector.Identity{EntityID: entity, MarkerPath: "properties.conduit_id"},
		Patch: []connector.PatchOp{
			{Path: "properties.name", Value: "Acme"},
			{Path: "properties.numberofemployees", Value: json.Number("5")},
			{Path: "properties.is_public", Value: true},
			{Path: "properties.domain", Value: nil},
		},
	}
	res, err := e.c.Apply(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	calls := e.rec.take()
	if len(calls) != 2 {
		t.Fatalf("%d requests", len(calls))
	}
	expectCall(t, calls[0], "GET", "/crm/v3/properties/companies/conduit_id", "")
	expectCall(t, calls[1], "POST", "/crm/v3/objects/companies/batch/upsert", "")
	jsonEqual(t, "upsert", calls[1].Body, `{"inputs":[{"idProperty":"conduit_id","id":"`+entity+`","properties":{
		"name":"Acme","numberofemployees":"5","is_public":"true","domain":"","conduit_id":"`+entity+`"}}]}`)
	if res.ExternalID != "512" || res.Record == nil || res.Record.Version != time.Date(2026, 12, 10, 12, 0, 0, 123e6, time.UTC).UnixMilli() {
		t.Fatalf("result = %+v", res)
	}
	// The property check is cached; resending the same intent is the same upsert.
	if _, err := e.c.Apply(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	calls = e.rec.take()
	if len(calls) != 1 || calls[0].Path != "/crm/v3/objects/companies/batch/upsert" {
		t.Fatalf("resend issued %+v", calls)
	}

	// Paths outside properties.* and a foreign marker path are rejected unsent.
	bad := req
	bad.Patch = []connector.PatchOp{{Path: "associations", Value: "x"}}
	if _, err := e.c.Apply(context.Background(), bad); connector.ClassOf(err) != connector.ClassRejected {
		t.Fatalf("bad path: %v", err)
	}
	bad = req
	bad.Identity.MarkerPath = "properties.other_id"
	if _, err := e.c.Apply(context.Background(), bad); connector.ClassOf(err) != connector.ClassRejected {
		t.Fatalf("bad marker: %v", err)
	}
	if calls := e.rec.take(); len(calls) != 0 {
		t.Fatalf("rejected writes were sent: %+v", calls)
	}
}

func TestIdentityPropertyCheckGatesWrites(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		want   string
	}{
		{"missing", 404, `{"status":"error","message":"Unable to find property conduit_id","category":"OBJECT_NOT_FOUND"}`, "does not exist"},
		{"not unique", 200, strings.Replace(uniqueProperty, `"hasUniqueValue":true`, `"hasUniqueValue":false`, 1), "hasUniqueValue is false"},
		{"not text", 200, strings.Replace(uniqueProperty, `"type":"string"`, `"type":"number"`, 1), `type "number"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			status, body := tc.status, tc.body
			e.rec.set(writeServer(func() (int, string) { return status, body }, func(w http.ResponseWriter, c call) {
				t.Errorf("write sent despite failed property check: %s %s", c.Method, c.Path)
				reply(w, 500, `{}`)
			}))
			req := connector.WriteRequest{Kind: connector.WriteUpdate, ObjectType: "companies", ExternalID: "1",
				Patch: []connector.PatchOp{{Path: "properties.name", Value: "x"}}}
			_, err := e.c.Apply(context.Background(), req)
			var ce *connector.Error
			if !errors.As(err, &ce) || ce.Class != connector.ClassUnavailable || !strings.Contains(ce.Message, tc.want) || !strings.Contains(ce.Message, "companies") {
				t.Fatalf("err = %v", err)
			}
			if _, err := e.c.LookupByIdentity(context.Background(), "companies", connector.Identity{EntityID: "e"}); connector.ClassOf(err) != connector.ClassUnavailable {
				t.Fatalf("lookup: %v", err)
			}
			// Cached: no further property requests until the recheck interval.
			if n := len(e.rec.take()); n != 1 {
				t.Fatalf("%d property checks, want 1", n)
			}
			// Fixed in HubSpot: picked up after the recheck interval.
			status, body = 200, uniqueProperty
			e.clk.Advance(identityRecheck)
			e.rec.set(writeServer(func() (int, string) { return status, body }, func(w http.ResponseWriter, c call) {
				reply(w, 200, companyJSON("1", 1765000000000, "x"))
			}))
			if _, err := e.c.Apply(context.Background(), req); err != nil {
				t.Fatalf("after fix: %v", err)
			}
			if err := e.c.Preflight(context.Background()); err != nil {
				t.Fatalf("preflight: %v", err)
			}
		})
	}

	// A transient failure of the check is retryable and not cached.
	e := newEnv(t)
	e.rec.set(writeServer(func() (int, string) { return 503, `{"status":"error","message":"unavailable"}` }, nil))
	req := connector.WriteRequest{Kind: connector.WriteDelete, ObjectType: "companies", ExternalID: "1", DeleteAction: "archive"}
	for i := 0; i < 2; i++ {
		if _, err := e.c.Apply(context.Background(), req); connector.ClassOf(err) != connector.ClassRetryable {
			t.Fatalf("transient check: %v", err)
		}
	}
	if n := len(e.rec.take()); n != 2 {
		t.Fatalf("transient failure cached (%d checks)", n)
	}
}

func TestUpdateArchiveLookup(t *testing.T) {
	e := newEnv(t)
	e.rec.set(writeServer(func() (int, string) { return 200, uniqueProperty }, func(w http.ResponseWriter, c call) {
		switch c.Method {
		case "PATCH":
			reply(w, 200, companyJSON("77", 1765000001000, "New name"))
		case "DELETE":
			w.WriteHeader(204)
		case "GET":
			if strings.HasSuffix(c.Path, "/missing") {
				reply(w, 404, `{"status":"error","message":"Object not found","category":"OBJECT_NOT_FOUND"}`)
				return
			}
			reply(w, 200, strings.Replace(companyJSON("77", 1765000001000, "A"), `"conduit_id":null`, `"conduit_id":"ent/1"`, 1))
		}
	}))
	ctx := context.Background()
	res, err := e.c.Apply(ctx, connector.WriteRequest{Kind: connector.WriteUpdate, ObjectType: "companies", ExternalID: "77",
		Patch: []connector.PatchOp{{Path: "properties.name", Value: "New name"}}})
	if err != nil || res.Record == nil || res.Record.Version != 1765000001000 {
		t.Fatalf("update: %+v %v", res, err)
	}
	calls := e.rec.take()
	expectCall(t, calls[1], "PATCH", "/crm/v3/objects/companies/77", "")
	jsonEqual(t, "update", calls[1].Body, `{"properties":{"name":"New name"}}`)

	res, err = e.c.Apply(ctx, connector.WriteRequest{Kind: connector.WriteDelete, ObjectType: "companies", ExternalID: "77", DeleteAction: "archive"})
	if err != nil || res.ExternalID != "77" {
		t.Fatalf("archive: %+v %v", res, err)
	}
	calls = e.rec.take()
	expectCall(t, calls[0], "DELETE", "/crm/v3/objects/companies/77", "")
	if len(calls[0].Body) != 0 {
		t.Fatalf("archive body %q", calls[0].Body)
	}
	if _, err := e.c.Apply(ctx, connector.WriteRequest{Kind: connector.WriteDelete, ObjectType: "companies", ExternalID: "77", DeleteAction: "delete"}); connector.ClassOf(err) != connector.ClassRejected {
		t.Fatalf("unsupported delete action: %v", err)
	}

	rec, err := e.c.LookupByIdentity(ctx, "companies", connector.Identity{EntityID: "ent/1", MarkerPath: "properties.conduit_id"})
	if err != nil || rec == nil || rec.ID != "77" {
		t.Fatalf("lookup: %+v %v", rec, err)
	}
	expectCall(t, e.rec.take()[0], "GET", "/crm/v3/objects/companies/ent%2F1",
		"idProperty=conduit_id&properties=name%2Cdomain%2Cconduit_id%2Chs_lastmodifieddate")
	rec, err = e.c.LookupByIdentity(ctx, "companies", connector.Identity{EntityID: "missing"})
	if err != nil || rec != nil {
		t.Fatalf("lookup miss: %+v %v", rec, err)
	}
}

func TestErrorClassification(t *testing.T) {
	update := connector.WriteRequest{Kind: connector.WriteUpdate, ObjectType: "companies", ExternalID: "1",
		Patch: []connector.PatchOp{{Path: "properties.name", Value: "x"}}}
	create := connector.WriteRequest{Kind: connector.WriteCreate, ObjectType: "companies",
		Identity: connector.Identity{EntityID: "e1"}, Patch: []connector.PatchOp{{Path: "properties.name", Value: "x"}}}
	midnight := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC).Sub(start)
	cases := []struct {
		name       string
		req        *connector.WriteRequest // nil: read (fetch)
		status     int
		header     map[string]string
		body       string
		want       connector.Class
		code       string
		retryAfter time.Duration
	}{
		{"400 write", &update, 400, nil, `{"status":"error","message":"Property values were not valid","category":"VALIDATION_ERROR"}`, connector.ClassRejected, "VALIDATION_ERROR", 0},
		{"403", &update, 403, nil, `{"status":"error","message":"This app hasn't been granted all required scopes","category":"MISSING_SCOPES"}`, connector.ClassAuth, "MISSING_SCOPES", 0},
		{"404 update", &update, 404, nil, `{"status":"error","message":"resource not found","category":"OBJECT_NOT_FOUND"}`, connector.ClassNotFound, "OBJECT_NOT_FOUND", 0},
		{"409 update", &update, 409, nil, `{"status":"error","message":"conflict","category":"CONFLICT"}`, connector.ClassConflict, "CONFLICT", 0},
		{"409 upsert", &create, 409, nil, `{"status":"error","message":"A company with that domain already exists","category":"CONFLICT"}`, connector.ClassRejected, "CONFLICT", 0},
		{"429 ten secondly", &update, 429, map[string]string{"X-HubSpot-RateLimit-Interval-Milliseconds": "10000"},
			`{"status":"error","message":"You have reached your ten_secondly_rolling limit.","errorType":"RATE_LIMIT","correlationId":"c","policyName":"TEN_SECONDLY_ROLLING"}`,
			connector.ClassRetryable, "TEN_SECONDLY_ROLLING", 10 * time.Second},
		{"429 daily", nil, 429, nil, `{"status":"error","message":"You have reached your daily limit.","errorType":"RATE_LIMIT","correlationId":"c","policyName":"DAILY","requestId":"r"}`,
			connector.ClassRetryable, "DAILY", midnight},
		{"500 write", &update, 500, nil, `{"status":"error","message":"internal error"}`, connector.ClassUncertain, "", 0},
		{"502 read", nil, 502, nil, `<html>bad gateway</html>`, connector.ClassRetryable, "", 0},
		{"207 upsert", &create, 207, nil, `{"status":"COMPLETE","results":[],"numErrors":1,"errors":[{"status":"error","category":"VALIDATION_ERROR","message":"Property \"x\" does not exist"}]}`, connector.ClassRejected, "VALIDATION_ERROR", 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			e.rec.set(writeServer(func() (int, string) { return 200, uniqueProperty }, func(w http.ResponseWriter, c call) {
				for k, v := range tc.header {
					w.Header().Set(k, v)
				}
				reply(w, tc.status, tc.body)
			}))
			var err error
			if tc.req != nil {
				_, err = e.c.Apply(context.Background(), *tc.req)
			} else {
				_, err = e.c.Fetch(context.Background(), "companies", []string{"1"})
			}
			var ce *connector.Error
			if !errors.As(err, &ce) {
				t.Fatalf("err = %v", err)
			}
			if ce.Class != tc.want || ce.Code != tc.code || ce.RetryAfter != tc.retryAfter || ce.Status != tc.status || !ce.Sent {
				t.Fatalf("got class %v code %q retry %v status %d sent %v; want %v %q %v", ce.Class, ce.Code, ce.RetryAfter, ce.Status, ce.Sent, tc.want, tc.code, tc.retryAfter)
			}
		})
	}

	// 401: httpx invalidates the token, retries once, then reports Auth.
	e := newEnv(t)
	e.rec.set(func(w http.ResponseWriter, c call) {
		reply(w, 401, `{"status":"error","message":"Authentication credentials not found.","category":"INVALID_AUTHENTICATION"}`)
	})
	_, err := e.c.Fetch(context.Background(), "companies", []string{"1"})
	if connector.ClassOf(err) != connector.ClassAuth {
		t.Fatalf("401: %v", err)
	}
	calls := e.rec.take()
	if len(calls) != 2 || calls[1].Header.Get("Authorization") != "Bearer tok-2" || !reflect.DeepEqual(e.tokens.Invalidated, []string{"tok-1"}) {
		t.Fatalf("401 handling: %d calls, invalidated %v", len(calls), e.tokens.Invalidated)
	}
}

func TestRateFeedback(t *testing.T) {
	e := newEnv(t)
	e.rec.set(func(w http.ResponseWriter, c call) {
		w.Header().Set("X-HubSpot-RateLimit-Max", "110")
		w.Header().Set("X-HubSpot-RateLimit-Remaining", "37")
		w.Header().Set("X-HubSpot-RateLimit-Interval-Milliseconds", "10000")
		reply(w, 200, `{"status":"COMPLETE","results":[]}`)
	})
	if _, err := e.c.Fetch(context.Background(), "companies", []string{"1"}); err != nil {
		t.Fatal(err)
	}
	fb := e.lim.FeedbackCalls
	if len(fb) != 1 || fb[0].Key != "hubspot:12345678:burst" || *fb[0].FB.Limit != 110 || *fb[0].FB.Remaining != 37 || fb[0].FB.Throttled {
		t.Fatalf("feedback = %+v", fb)
	}

	// Private app daily budget exhausted: pause the burst bucket until the reset.
	e = newEnv(t)
	e.rec.set(func(w http.ResponseWriter, c call) {
		w.Header().Set("X-HubSpot-RateLimit-Daily", "250000")
		w.Header().Set("X-HubSpot-RateLimit-Daily-Remaining", "0")
		reply(w, 200, `{"status":"COMPLETE","results":[]}`)
	})
	_, _ = e.c.Fetch(context.Background(), "companies", []string{"1"})
	if fb := e.lim.FeedbackCalls; len(fb) != 1 || *fb[0].FB.Remaining != 0 || !fb[0].FB.ResetAt.Equal(time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("daily feedback = %+v", fb)
	}

	// 429 on search (SECONDLY): the search bucket pauses for one second.
	e = newEnv(t)
	e.rec.set(func(w http.ResponseWriter, c call) {
		reply(w, 429, `{"status":"error","message":"You have reached your secondly limit.","errorType":"RATE_LIMIT","correlationId":"c","policyName":"SECONDLY"}`)
	})
	_, err := e.c.Poll(context.Background(), "companies", nil)
	if connector.ClassOf(err) != connector.ClassRetryable || connector.RetryAfterOf(err) != time.Second {
		t.Fatalf("search 429: %v", err)
	}
	fb = e.lim.FeedbackCalls
	if len(fb) != 1 || fb[0].Key != "hubspot:12345678:search" || !fb[0].FB.Throttled || fb[0].FB.RetryAfter != time.Second {
		t.Fatalf("search 429 feedback = %+v", fb)
	}

	// 429 DAILY on a CRM request.
	e = newEnv(t)
	e.rec.set(func(w http.ResponseWriter, c call) {
		reply(w, 429, `{"status":"error","message":"You have reached your daily limit.","errorType":"RATE_LIMIT","policyName":"DAILY"}`)
	})
	_, _ = e.c.Fetch(context.Background(), "companies", []string{"1"})
	fb = e.lim.FeedbackCalls
	midnight := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	if len(fb) != 1 || fb[0].Key != "hubspot:12345678:burst" || !fb[0].FB.Throttled || !fb[0].FB.ResetAt.Equal(midnight) || fb[0].FB.RetryAfter != midnight.Sub(start) {
		t.Fatalf("daily 429 feedback = %+v", fb)
	}
}

func TestConnectionDropAfterWriteIsUncertain(t *testing.T) {
	e := newEnv(t)
	e.rec.set(writeServer(func() (int, string) { return 200, uniqueProperty }, func(w http.ResponseWriter, c call) {
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			conn.Close() // request fully received, no response
		}
	}))
	_, err := e.c.Apply(context.Background(), connector.WriteRequest{Kind: connector.WriteCreate, ObjectType: "companies",
		Identity: connector.Identity{EntityID: "e1"}, Patch: []connector.PatchOp{{Path: "properties.name", Value: "x"}}})
	var ce *connector.Error
	if !errors.As(err, &ce) || ce.Class != connector.ClassUncertain || !ce.Sent {
		t.Fatalf("dropped upsert: %v", err)
	}
	// The same failure on a read is retryable.
	if _, err := e.c.Fetch(context.Background(), "companies", []string{"1"}); connector.ClassOf(err) != connector.ClassRetryable {
		t.Fatalf("dropped read: %v", err)
	}
}

// v3Vector computes a v3 signature exactly as the HubSpot documentation
// describes it, independently of the implementation under test.
func v3Vector(secret, method, decodedURI, body, ts string) string {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write([]byte(method + decodedURI + body + ts))
	return base64.StdEncoding.EncodeToString(m.Sum(nil))
}

func TestWebhookSignatureV3(t *testing.T) {
	e := newEnv(t)
	const publicURL = "https://sync.example.com/webhooks/crm?portal=12345678&note=a%3Ab%2Cc%20d%2a"
	const decoded = "https://sync.example.com/webhooks/crm?portal=12345678&note=a:b,c%20d*"
	body := `[{"eventId":100,"subscriptionId":2,"portalId":12345678,"appId":3,"occurredAt":1765368000000,"subscriptionType":"company.propertyChange","attemptNumber":0,"objectId":77,"propertyName":"name","propertyValue":"Acme","changeSource":"CRM_UI"}]`
	if got := DecodeV3URI(publicURL); got != decoded {
		t.Fatalf("decoded uri = %s", got)
	}
	ts := strconv.FormatInt(start.Add(-time.Minute).UnixMilli(), 10)
	sign := func(secret, b, ts string) *http.Request {
		r := httptest.NewRequest("POST", "/webhooks/crm", strings.NewReader(b))
		r.Header.Set("X-HubSpot-Signature-v3", v3Vector(secret, "POST", decoded, b, ts))
		r.Header.Set("X-HubSpot-Request-Timestamp", ts)
		return r
	}
	if err := e.c.VerifyWebhook(sign("client-secret", body, ts), publicURL, []byte(body)); err != nil {
		t.Fatalf("valid signature rejected: %v", err)
	}
	stale := strconv.FormatInt(start.Add(-6*time.Minute).UnixMilli(), 10)
	future := strconv.FormatInt(start.Add(6*time.Minute).UnixMilli(), 10)
	rejects := map[string]error{
		"wrong secret":    e.c.VerifyWebhook(sign("other-secret", body, ts), publicURL, []byte(body)),
		"tampered body":   e.c.VerifyWebhook(sign("client-secret", body, ts), publicURL, []byte(strings.Replace(body, "Acme", "Evil", 1))),
		"stale timestamp": e.c.VerifyWebhook(sign("client-secret", body, stale), publicURL, []byte(body)),
		"future":          e.c.VerifyWebhook(sign("client-secret", body, future), publicURL, []byte(body)),
		"other url":       e.c.VerifyWebhook(sign("client-secret", body, ts), "https://sync.example.com/webhooks/other", []byte(body)),
	}
	r := sign("client-secret", body, ts)
	r.Header.Set("X-HubSpot-Request-Timestamp", strconv.FormatInt(start.UnixMilli(), 10)) // timestamp swapped after signing
	rejects["replayed with new timestamp"] = e.c.VerifyWebhook(r, publicURL, []byte(body))
	for name, err := range rejects {
		if !errors.Is(err, ErrSignature) {
			t.Errorf("%s: err = %v, want ErrSignature", name, err)
		}
	}

	// v1/v2 are refused unless enabled.
	v2 := func(secret string) *http.Request {
		sum := sha256.Sum256([]byte(secret + "POST" + publicURL + body))
		r := httptest.NewRequest("POST", "/webhooks/crm", strings.NewReader(body))
		r.Header.Set("X-HubSpot-Signature", hex.EncodeToString(sum[:]))
		r.Header.Set("X-HubSpot-Signature-Version", "v2")
		return r
	}
	if err := e.c.VerifyWebhook(v2("client-secret"), publicURL, []byte(body)); !errors.Is(err, ErrSignature) {
		t.Fatalf("v2 accepted while disabled: %v", err)
	}
	legacy := newEnv(t, withSettings(`{portal_id: "12345678", webhook_versions: [v1, v2, v3], objects: {companies: {properties: [name]}}}`))
	if err := legacy.c.VerifyWebhook(v2("client-secret"), publicURL, []byte(body)); err != nil {
		t.Fatalf("v2 rejected: %v", err)
	}
	if err := legacy.c.VerifyWebhook(v2("wrong"), publicURL, []byte(body)); !errors.Is(err, ErrSignature) {
		t.Fatalf("v2 wrong secret accepted: %v", err)
	}
	sum := sha256.Sum256([]byte("client-secret" + body))
	r = httptest.NewRequest("POST", "/webhooks/crm", strings.NewReader(body))
	r.Header.Set("X-HubSpot-Signature", hex.EncodeToString(sum[:]))
	r.Header.Set("X-HubSpot-Signature-Version", "v1")
	if err := legacy.c.VerifyWebhook(r, publicURL, []byte(body)); err != nil {
		t.Fatalf("v1 rejected: %v", err)
	}
	if err := legacy.c.VerifyWebhook(r, publicURL, []byte(body+" ")); !errors.Is(err, ErrSignature) {
		t.Fatalf("v1 tampered accepted: %v", err)
	}
}

func TestParseWebhook(t *testing.T) {
	e := newEnv(t)
	body := `[
	 {"eventId":1,"subscriptionId":10,"portalId":12345678,"appId":3,"occurredAt":1765368000000,"subscriptionType":"company.propertyChange","attemptNumber":0,"objectId":77,"propertyName":"name","propertyValue":"Acme","changeSource":"CRM_UI"},
	 {"eventId":2,"subscriptionId":11,"portalId":12345678,"appId":3,"occurredAt":1765368000001,"subscriptionType":"contact.deletion","attemptNumber":1,"objectId":5,"changeSource":"CRM"},
	 {"eventId":3,"subscriptionId":12,"portalId":12345678,"appId":3,"occurredAt":1765368000002,"subscriptionType":"deal.creation","attemptNumber":0,"objectId":9},
	 {"eventId":4,"subscriptionId":13,"portalId":12345678,"appId":3,"occurredAt":1765368000003,"subscriptionType":"contact.merge","attemptNumber":0,"objectId":6,"primaryObjectId":6,"mergedObjectIds":[6,8]},
	 {"eventId":5,"subscriptionId":14,"portalId":12345678,"appId":3,"occurredAt":1765368000004,"subscriptionType":"company.associationChange","attemptNumber":0,"fromObjectId":77,"toObjectId":5},
	 {"eventId":6,"subscriptionId":15,"portalId":12345678,"appId":3,"occurredAt":1765368000005,"subscriptionType":"object.propertyChange","objectTypeId":"0-2","attemptNumber":0,"objectId":78,"propertyName":"domain"},
	 {"eventId":7,"subscriptionId":16,"portalId":12345678,"appId":3,"occurredAt":1765368000006,"subscriptionType":"contact.privacyDeletion","attemptNumber":0,"objectId":10}
	]`
	hints, err := e.c.ParseWebhook(nil, []byte(body))
	if err != nil {
		t.Fatal(err)
	}
	want := []connector.Hint{
		{ObjectType: "companies", ID: "77", DedupeKey: "company.propertyChange|77|name|1765368000000|1", OccurredAt: time.UnixMilli(1765368000000).UTC()},
		{ObjectType: "contacts", ID: "5", DedupeKey: "contact.deletion|5||1765368000001|2", OccurredAt: time.UnixMilli(1765368000001).UTC(), Deleted: true},
		{ObjectType: "contacts", ID: "6", DedupeKey: "contact.merge|6||1765368000003|4", OccurredAt: time.UnixMilli(1765368000003).UTC()},
		{ObjectType: "contacts", ID: "8", DedupeKey: "contact.merge|6||1765368000003|4|merged:8", OccurredAt: time.UnixMilli(1765368000003).UTC(), Deleted: true},
		{ObjectType: "companies", ID: "78", DedupeKey: "object.propertyChange|78|domain|1765368000005|6", OccurredAt: time.UnixMilli(1765368000005).UTC()},
		{ObjectType: "contacts", ID: "10", DedupeKey: "contact.privacyDeletion|10||1765368000006|7", OccurredAt: time.UnixMilli(1765368000006).UTC(), Deleted: true},
	}
	if !reflect.DeepEqual(hints, want) {
		t.Fatalf("hints:\n got  %+v\n want %+v", hints, want)
	}
	if _, err := e.c.ParseWebhook(nil, []byte(`{"not":"an array"}`)); err == nil {
		t.Fatal("non-array body accepted")
	}
	for name, bad := range map[string]string{
		"no portalId":         `[{"eventId":1,"subscriptionType":"company.creation","objectId":1}]`,
		"no subscriptionType": `[{"eventId":1,"portalId":12345678,"objectId":1}]`,
		"no objectTypeId":     `[{"eventId":1,"portalId":12345678,"subscriptionType":"object.creation","objectId":1}]`,
	} {
		if _, err := e.c.ParseWebhook(nil, []byte(bad)); err == nil {
			t.Errorf("%s: structurally invalid event accepted", name)
		}
	}
}

// One HubSpot app has one target URL for every portal it is installed in, so
// a delivery can mix portals. Events of other portals are skipped; this
// portal's events in the same batch must still become hints (a 400 would make
// HubSpot drop the whole batch after its retries).
func TestParseWebhookSkipsOtherPortals(t *testing.T) {
	e := newEnv(t)
	e.c.metrics = telemetry.NewTestMetrics()
	body := `[
	 {"eventId":1,"subscriptionId":10,"portalId":999,"appId":3,"occurredAt":1765368000000,"subscriptionType":"company.propertyChange","objectId":500,"propertyName":"name"},
	 {"eventId":2,"subscriptionId":10,"portalId":12345678,"appId":3,"occurredAt":1765368000001,"subscriptionType":"company.propertyChange","objectId":77,"propertyName":"name"},
	 {"eventId":3,"subscriptionId":11,"portalId":999,"appId":3,"occurredAt":1765368000002,"subscriptionType":"object.creation","objectTypeId":"2-555","objectId":501}
	]`
	hints, err := e.c.ParseWebhook(nil, []byte(body))
	if err != nil {
		t.Fatalf("mixed-portal batch rejected: %v", err)
	}
	want := []connector.Hint{
		{ObjectType: "companies", ID: "77", DedupeKey: "company.propertyChange|77|name|1765368000001|2", OccurredAt: time.UnixMilli(1765368000001).UTC()},
	}
	if !reflect.DeepEqual(hints, want) {
		t.Fatalf("hints:\n got  %+v\n want %+v", hints, want)
	}
	only := `[{"eventId":1,"portalId":999,"occurredAt":1765368000000,"subscriptionType":"company.creation","objectId":500}]`
	if hints, err := e.c.ParseWebhook(nil, []byte(only)); err != nil || len(hints) != 0 {
		t.Fatalf("batch of another portal: hints %+v, err %v (want none, no error)", hints, err)
	}
	// Skips are counted by reason; an event of an object type this
	// connection does not read (tickets) counts as unread_type.
	unread := `[{"eventId":4,"portalId":12345678,"occurredAt":1765368000003,"subscriptionType":"ticket.creation","objectId":9}]`
	if hints, err := e.c.ParseWebhook(nil, []byte(unread)); err != nil || len(hints) != 0 {
		t.Fatalf("unread type: hints %+v, err %v", hints, err)
	}
	if got := counterValue(t, e.c.metrics.WebhookEventsSkipped.WithLabelValues("crm", telemetry.SkipForeignAccount)); got != 3 {
		t.Fatalf("foreign_account skips = %v, want 3", got)
	}
	if got := counterValue(t, e.c.metrics.WebhookEventsSkipped.WithLabelValues("crm", telemetry.SkipUnreadType)); got != 1 {
		t.Fatalf("unread_type skips = %v, want 1", got)
	}
}

func counterValue(t *testing.T, c prometheus.Counter) float64 {
	t.Helper()
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetCounter().GetValue()
}

// Custom objects arrive through generic object.* subscriptions identified by
// objectTypeId "2-<n>". They resolve to a type configured by id or to a named
// type that declares object_type_id; unconfigured custom types are skipped.
func TestParseWebhookCustomObjects(t *testing.T) {
	e := newEnv(t, withSettings(`
portal_id: "12345678"
objects:
  companies: {properties: [name]}
  "2-12345": {properties: [model]}
  p_cars: {properties: [make], object_type_id: "2-777"}
`))
	body := `[
	 {"eventId":1,"portalId":12345678,"occurredAt":1765368000000,"subscriptionType":"object.propertyChange","objectTypeId":"2-12345","objectId":40,"propertyName":"model"},
	 {"eventId":2,"portalId":12345678,"occurredAt":1765368000001,"subscriptionType":"object.deletion","objectTypeId":"2-777","objectId":41},
	 {"eventId":3,"portalId":12345678,"occurredAt":1765368000002,"subscriptionType":"object.creation","objectTypeId":"2-99999","objectId":42},
	 {"eventId":4,"portalId":12345678,"occurredAt":1765368000003,"eventType":"object.creation","objectTypeId":"0-2","objectId":43}
	]`
	hints, err := e.c.ParseWebhook(nil, []byte(body))
	if err != nil {
		t.Fatal(err)
	}
	want := []connector.Hint{
		{ObjectType: "2-12345", ID: "40", DedupeKey: "object.propertyChange|40|model|1765368000000|1", OccurredAt: time.UnixMilli(1765368000000).UTC()},
		{ObjectType: "p_cars", ID: "41", DedupeKey: "object.deletion|41||1765368000001|2", OccurredAt: time.UnixMilli(1765368000001).UTC(), Deleted: true},
		{ObjectType: "companies", ID: "43", DedupeKey: "object.creation|43||1765368000003|4", OccurredAt: time.UnixMilli(1765368000003).UTC()},
	}
	if !reflect.DeepEqual(hints, want) {
		t.Fatalf("hints:\n got  %+v\n want %+v", hints, want)
	}

	// A standard object configured by its id still receives legacy
	// prefix-style subscriptions.
	byID := newEnv(t, withSettings(`{portal_id: "12345678", objects: {"0-1": {properties: [email]}}}`))
	hints, err = byID.c.ParseWebhook(nil, []byte(`[{"eventId":9,"portalId":12345678,"occurredAt":1765368000000,"subscriptionType":"contact.creation","objectId":7}]`))
	if err != nil || len(hints) != 1 || hints[0].ObjectType != "0-1" {
		t.Fatalf("contact.creation for type 0-1: %+v, %v", hints, err)
	}
}

// unverified forgets the account verdicts newEnv pre-seeds, so the next
// request runs the account check.
func (e *env) unverified() *env {
	e.c.acctMu.Lock()
	clear(e.c.acctState)
	e.c.acctMu.Unlock()
	return e
}

const accountDetails = `{"portalId":%s,"accountType":"STANDARD","timeZone":"US/Eastern","companyCurrency":"USD","additionalCurrencies":[],"utcOffset":"-05:00","utcOffsetMilliseconds":-18000000,"uiDomain":"app.hubspot.com","dataHostingLocation":"na1"}`

// A credential of another HubSpot account is refused before any request is
// made with it: no read, no write, no lookup. The verdict holds for that
// token; a new token (refresh or re-authorization) is checked again.
func TestAccountOfCredentialIsVerifiedBeforeUse(t *testing.T) {
	e := newEnv(t).unverified()
	portal := "99999999"
	e.rec.set(func(w http.ResponseWriter, c call) {
		if c.Path == accountDetailsPath {
			reply(w, 200, fmt.Sprintf(accountDetails, portal))
			return
		}
		reply(w, 200, `{"status":"COMPLETE","results":[]}`)
	})
	ctx := context.Background()
	_, err := e.c.Fetch(ctx, "companies", []string{"1"})
	var ce *connector.Error
	if !errors.As(err, &ce) || ce.Class != connector.ClassUnavailable || !strings.Contains(ce.Message, "99999999") || !strings.Contains(ce.Message, "12345678") {
		t.Fatalf("fetch with a foreign credential: %v", err)
	}
	_, err = e.c.Apply(ctx, connector.WriteRequest{Kind: connector.WriteUpdate, ObjectType: "companies", ExternalID: "1",
		Patch: []connector.PatchOp{{Path: "properties.name", Value: "x"}}})
	if connector.ClassOf(err) != connector.ClassUnavailable {
		t.Fatalf("write with a foreign credential: %v", err)
	}
	if err := e.c.Preflight(ctx); connector.ClassOf(err) != connector.ClassUnavailable {
		t.Fatalf("preflight with a foreign credential: %v", err)
	}
	calls := e.rec.take()
	if len(calls) != 1 {
		t.Fatalf("%d requests, want only the account check: %+v", len(calls), calls)
	}
	expectCall(t, calls[0], "GET", accountDetailsPath, "")

	// The verdict is per token: the next token is checked and, belonging to
	// the configured account, used.
	portal = "12345678"
	if err := e.tokens.Invalidate(ctx, "tok-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.c.Fetch(ctx, "companies", []string{"1"}); err != nil {
		t.Fatalf("fetch after re-authorization: %v", err)
	}
	calls = e.rec.take()
	if len(calls) != 2 || calls[0].Path != accountDetailsPath || calls[1].Path != "/crm/v3/objects/companies/batch/read" {
		t.Fatalf("requests = %+v", calls)
	}
	if got := calls[0].Header.Get("Authorization"); got != "Bearer tok-2" {
		t.Fatalf("account check sent %q", got)
	}
	// Verified once per token.
	if _, err := e.c.Fetch(ctx, "companies", []string{"1"}); err != nil {
		t.Fatal(err)
	}
	if calls := e.rec.take(); len(calls) != 1 {
		t.Fatalf("account re-checked for a verified token: %+v", calls)
	}
}

func TestAccountCheckFailures(t *testing.T) {
	ctx := context.Background()
	write := connector.WriteRequest{Kind: connector.WriteCreate, ObjectType: "companies",
		Identity: connector.Identity{EntityID: "e1"}, Patch: []connector.PatchOp{{Path: "properties.name", Value: "x"}}}

	// A transient failure is retryable (never uncertain, even for a write:
	// the write was not sent) and not cached.
	e := newEnv(t).unverified()
	e.rec.set(func(w http.ResponseWriter, c call) {
		if c.Path != accountDetailsPath {
			t.Errorf("request sent before the account was verified: %s %s", c.Method, c.Path)
		}
		reply(w, 503, `{"status":"error","message":"unavailable"}`)
	})
	for range 2 {
		if _, err := e.c.Apply(ctx, write); connector.ClassOf(err) != connector.ClassRetryable {
			t.Fatalf("transient account check: %v", err)
		}
	}
	if n := len(e.rec.take()); n != 2 {
		t.Fatalf("transient failure cached (%d checks)", n)
	}

	// The endpoint refused to this credential (403): requests proceed
	// unverified, and the check is repeated after the recheck interval.
	e = newEnv(t).unverified()
	e.rec.set(func(w http.ResponseWriter, c call) {
		if c.Path == accountDetailsPath {
			reply(w, 403, `{"status":"error","message":"This app hasn't been granted all required scopes","category":"MISSING_SCOPES"}`)
			return
		}
		reply(w, 200, `{"status":"COMPLETE","results":[]}`)
	})
	for range 2 {
		if _, err := e.c.Fetch(ctx, "companies", []string{"1"}); err != nil {
			t.Fatalf("fetch with an unverifiable account: %v", err)
		}
	}
	if calls := e.rec.take(); len(calls) != 3 || calls[0].Path != accountDetailsPath {
		t.Fatalf("requests = %+v, want one account check and two reads", calls)
	}
	e.clk.Advance(identityRecheck)
	if _, err := e.c.Fetch(ctx, "companies", []string{"1"}); err != nil {
		t.Fatal(err)
	}
	if calls := e.rec.take(); len(calls) != 2 || calls[0].Path != accountDetailsPath {
		t.Fatalf("no re-check after the interval: %+v", calls)
	}

	// No credential at all: the token source's error, nothing sent.
	e = newEnv(t, func(_ *config.Connection, d *connector.Deps) { d.Tokens = testkit.NewStaticTokens() }).unverified()
	e.rec.set(func(w http.ResponseWriter, c call) { t.Errorf("request sent without a credential: %s", c.Path) })
	if _, err := e.c.Fetch(ctx, "companies", []string{"1"}); connector.ClassOf(err) != connector.ClassAuth {
		t.Fatalf("no credential: %v", err)
	}
}
