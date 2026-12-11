package clickup

// Contract tests against httptest servers that reproduce ClickUp API v2's
// documented request and response shapes (tasks, Filtered Team Tasks, custom
// fields, webhooks, rate-limit headers). Fixtures are written from the
// documentation; they are not captured traffic.

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connector/keyset"
	"github.com/conduitsync/conduit/internal/testkit"
)

var start = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

const (
	fieldID    = "0a52c486-5f05-403b-b4fd-c512ff05131c"
	otherField = "5d1b0c2e-9e0f-4a5b-8c7d-6e5f4a3b2c1d"
	thirdField = "f1e2d3c4-b5a6-4978-8a6b-5c4d3e2f1a0b"
	list1      = "901234567890"
	list2      = "901234567891"
	secretEnv  = "CONDUIT_TEST_CLICKUP_WEBHOOK_SECRET"
	tokenEnv   = "CONDUIT_TEST_CLICKUP_TOKEN"
)

type call struct {
	Method, Path, RawQuery string
	Query                  url.Values
	Header                 http.Header
	Body                   []byte
}

type recorder struct {
	mu    sync.Mutex
	calls []call
	fn    func(w http.ResponseWriter, c call)
}

func (rc *recorder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	c := call{Method: r.Method, Path: r.URL.EscapedPath(), RawQuery: r.URL.RawQuery, Query: r.URL.Query(), Header: r.Header.Clone(), Body: b}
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
	c   *Connector
	rec *recorder
	lim *testkit.UnlimitedLimiter
	clk *testkit.FakeClock
}

type opt func(*config.Connection, *connector.Deps)

func node(t *testing.T, s string) yaml.Node {
	t.Helper()
	var doc yaml.Node
	if err := yaml.Unmarshal([]byte(s), &doc); err != nil {
		t.Fatal(err)
	}
	return *doc.Content[0]
}

func settings(api string, lists ...string) string {
	if len(lists) == 0 {
		lists = []string{list1}
	}
	return fmt.Sprintf(`{team_id: "9012345678", list_ids: [%s], identity_field_id: %q, api_base: %q}`,
		`"`+strings.Join(lists, `", "`)+`"`, fieldID, api)
}

func withSettings(s string) opt {
	return func(c *config.Connection, _ *connector.Deps) {
		var n yaml.Node
		_ = yaml.Unmarshal([]byte(s), &n)
		c.Settings = *n.Content[0]
	}
}

// withLists configures several lists against the test server's api_base.
func withLists(lists ...string) opt {
	return func(c *config.Connection, _ *connector.Deps) {
		var s struct {
			APIBase string `yaml:"api_base"`
		}
		_ = c.Settings.Decode(&s)
		var n yaml.Node
		_ = yaml.Unmarshal([]byte(settings(s.APIBase, lists...)), &n)
		c.Settings = *n.Content[0]
	}
}

func newEnv(t *testing.T, opts ...opt) *env {
	t.Helper()
	t.Setenv(secretEnv, "secret")
	t.Setenv(tokenEnv, "pk_42_TESTTOKEN")
	rec := &recorder{fn: func(w http.ResponseWriter, c call) { http.Error(w, "unexpected", 599) }}
	srv := httptest.NewServer(rec)
	t.Cleanup(srv.Close)
	cfg := config.Connection{
		ID: "tasks", Kind: Kind, Tenant: "t1",
		Settings:       node(t, settings(srv.URL+"/api")),
		Auth:           config.Auth{Type: "token", Token: config.Secret{Env: tokenEnv}},
		Webhook:        &config.Webhook{Secret: config.Secret{Env: secretEnv}},
		Poll:           &config.Poll{Interval: config.Duration{D: time.Minute}, Overlap: config.Duration{D: 2 * time.Minute}, Settle: config.Duration{D: time.Minute}},
		MaxInFlight:    4,
		RequestTimeout: config.Duration{D: 5 * time.Second},
	}
	lim := &testkit.UnlimitedLimiter{}
	clk := testkit.NewFakeClock(start)
	deps := connector.Deps{HTTP: srv.Client(), Limiter: lim, Clock: clk, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	for _, o := range opts {
		o(&cfg, &deps)
	}
	conn, err := New(cfg, deps)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return &env{c: conn.(*Connector), rec: rec, lim: lim, clk: clk}
}

func reply(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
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

func expect(t *testing.T, c call, method, path string, query url.Values) {
	t.Helper()
	if c.Method != method || c.Path != path {
		t.Fatalf("request %s %s, want %s %s", c.Method, c.Path, method, path)
	}
	if query != nil && !reflect.DeepEqual(c.Query, query) {
		t.Fatalf("query %v, want %v", c.Query, query)
	}
	if query == nil && c.RawQuery != "" {
		t.Fatalf("unexpected query %q", c.RawQuery)
	}
	if got := c.Header.Get("Authorization"); got != "pk_42_TESTTOKEN" {
		t.Fatalf("Authorization = %q", got)
	}
	if len(c.Body) > 0 && c.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("Content-Type = %q", c.Header.Get("Content-Type"))
	}
}

func taskJSON(id string, updated int64, marker string) string {
	cf := fmt.Sprintf(`{"id":%q,"name":"Conduit ID","type":"short_text","type_config":{},"date_created":"1700000000000","hide_from_guests":false,"required":false}`, fieldID)
	if marker != "" {
		cf = fmt.Sprintf(`{"id":%q,"name":"Conduit ID","type":"short_text","type_config":{},"date_created":"1700000000000","hide_from_guests":false,"value":%q,"required":false}`, fieldID, marker)
	}
	return fmt.Sprintf(`{"id":%q,"custom_id":null,"name":"Task %s","text_content":"","description":"","status":{"status":"to do","color":"#d3d3d3","orderindex":0,"type":"open"},"orderindex":"1.0","date_created":"1700000000000","date_updated":"%d","date_closed":null,"archived":false,"creator":{"id":183},"assignees":[],"tags":[],"parent":null,"priority":null,"due_date":null,"start_date":null,"points":null,"time_estimate":null,"custom_fields":[%s],"list":{"id":%q},"team_id":"9012345678","url":"https://app.clickup.com/t/%s"}`,
		id, id, updated, cf, list1, id)
}

func TestNewValidation(t *testing.T) {
	cases := []struct {
		name string
		opt  opt
		want string
	}{
		{"team", withSettings(`{team_id: x, list_ids: ["1"], identity_field_id: "` + fieldID + `"}`), "team_id"},
		{"lists", withSettings(`{team_id: "1", identity_field_id: "` + fieldID + `"}`), "list_ids"},
		{"duplicate list", withSettings(`{team_id: "1", list_ids: ["1", "1"], identity_field_id: "` + fieldID + `"}`), "twice"},
		{"field", withSettings(`{team_id: "1", list_ids: ["1"], identity_field_id: "conduit"}`), "identity_field_id"},
		{"unknown field", withSettings(`{team_id: "1", list_ids: ["1"], identity_field_id: "` + fieldID + `", space: 1}`), "space"},
		{"plain http api base", withSettings(`{team_id: "1", list_ids: ["1"], identity_field_id: "` + fieldID + `", api_base: "http://api.example.com/api"}`), "must use https"},
		{"rate limit key", func(c *config.Connection, _ *connector.Deps) {
			c.RateLimits = map[string]config.RateLimit{"second": {Capacity: 1, RatePerSec: 1}}
		}, "unknown bucket"},
		{"token env unset", func(c *config.Connection, _ *connector.Deps) {
			c.Auth = config.Auth{Type: "token", Token: config.Secret{Env: "CONDUIT_TEST_UNSET_CLICKUP_TOKEN"}}
		}, "CONDUIT_TEST_UNSET_CLICKUP_TOKEN"},
		{"oauth without tokens", func(c *config.Connection, _ *connector.Deps) { c.Auth = config.Auth{Type: "oauth2"} }, "token source"},
		{"auth none", func(c *config.Connection, _ *connector.Deps) { c.Auth = config.Auth{Type: "none"} }, "auth.type"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tokenEnv, "pk_1")
			cfg := config.Connection{ID: "tasks", Kind: Kind, Settings: node(t, settings("https://api.clickup.com/api")),
				Auth: config.Auth{Type: "token", Token: config.Secret{Env: tokenEnv}}}
			deps := connector.Deps{}
			tc.opt(&cfg, &deps)
			if _, err := New(cfg, deps); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want mention of %q", err, tc.want)
			}
		})
	}
}

func TestCapabilitiesBucketsAuth(t *testing.T) {
	e := newEnv(t)
	want := connector.Capabilities{Fetch: true, Poll: true, Webhooks: true, List: true, Write: true, Lookup: true,
		Create: connector.CreateLookup, IdentityMarker: true, DeleteActions: []string{"delete"}, SettleDelay: 60 * time.Second}
	if caps := e.c.Capabilities(); !reflect.DeepEqual(caps, want) {
		t.Fatalf("caps = %+v", caps)
	}
	if b := e.c.RateBuckets(); !reflect.DeepEqual(b, []connector.BucketSpec{{Key: testBucket, Capacity: 100, RatePerSec: 100.0 / 60}}) {
		t.Fatalf("buckets = %+v", b)
	}
	if e.c.MaxFetchBatch() != 1 || !reflect.DeepEqual(e.c.Streams(), []string{"task"}) {
		t.Fatal("fetch batch or streams")
	}
	if p := e.c.IdentityPath(); p != "custom_fields[id="+fieldID+"].value" {
		t.Fatalf("identity path %s", p)
	}

	// OAuth access tokens use the Bearer scheme.
	o := newEnv(t, func(c *config.Connection, d *connector.Deps) {
		c.Auth = config.Auth{Type: "oauth2"}
		d.Tokens = testkit.NewStaticTokens("oauth-token")
	})
	o.rec.set(func(w http.ResponseWriter, c call) { reply(w, 200, taskJSON("abc", 1, "")) })
	if _, err := o.c.Fetch(context.Background(), "task", []string{"abc"}); err != nil {
		t.Fatal(err)
	}
	if got := o.rec.take()[0].Header.Get("Authorization"); got != "Bearer oauth-token" {
		t.Fatalf("oauth Authorization = %q", got)
	}
	// A personal token from a token source is sent without a scheme.
	p := newEnv(t, func(_ *config.Connection, d *connector.Deps) { d.Tokens = testkit.NewStaticTokens("pk_from_source") })
	p.rec.set(func(w http.ResponseWriter, c call) { reply(w, 200, taskJSON("abc", 1, "")) })
	_, _ = p.c.Fetch(context.Background(), "task", []string{"abc"})
	if got := p.rec.take()[0].Header.Get("Authorization"); got != "pk_from_source" {
		t.Fatalf("token source Authorization = %q", got)
	}
	bare := newEnv(t, func(c *config.Connection, _ *connector.Deps) { c.Poll, c.Webhook = nil, nil })
	if caps := bare.c.Capabilities(); caps.Poll || caps.Webhooks || bare.c.Streams() != nil {
		t.Fatalf("unconfigured capabilities reported: %+v", caps)
	}
}

func TestFetchAndTombstones(t *testing.T) {
	e := newEnv(t)
	e.rec.set(func(w http.ResponseWriter, c call) {
		switch c.Path {
		case "/api/v2/task/abc":
			reply(w, 200, taskJSON("abc", 1765368000123, "ent-1"))
		case "/api/v2/task/arch":
			reply(w, 200, strings.Replace(taskJSON("arch", 1765368000000, ""), `"archived":false`, `"archived":true`, 1))
		default:
			reply(w, 404, `{"err":"Task not found, deleted","ECODE":"ITEM_013"}`)
		}
	})
	recs, err := e.c.Fetch(context.Background(), "task", []string{"abc", "gone", "arch"})
	if err != nil {
		t.Fatal(err)
	}
	calls := e.rec.take()
	expect(t, calls[0], "GET", "/api/v2/task/abc", nil)
	if len(recs) != 3 || recs[0].Deleted || recs[0].Version != 1765368000123 || !recs[1].Deleted || recs[1].ID != "gone" || !recs[2].Deleted || recs[2].Data != nil {
		t.Fatalf("records = %+v", recs)
	}
	if st := recs[0].Data["status"].(map[string]any)["status"]; st != "to do" {
		t.Fatalf("data = %v", recs[0].Data)
	}
	if _, err := e.c.Fetch(context.Background(), "list", []string{"x"}); connector.ClassOf(err) != connector.ClassUnavailable {
		t.Fatalf("unsupported type: %v", err)
	}
}

// ClickUp webhooks fire for every task of the Workspace, and Get Task reads
// any of them. A task outside settings.list_ids (home List and locations) must
// read as a tombstone carrying no document, as List would omit it; a task in
// multiple Lists is in scope when one of its locations is configured.
func TestFetchOutOfScopeTaskIsTombstone(t *testing.T) {
	const foreign = "999000111"
	e := newEnv(t)
	inForeign := func(id string, ms int64) string {
		return strings.Replace(taskJSON(id, ms, ""), `"list":{"id":"`+list1+`"}`, `"list":{"id":"`+foreign+`"}`, 1)
	}
	e.rec.set(func(w http.ResponseWriter, c call) {
		switch c.Path {
		case "/api/v2/task/hr1":
			reply(w, 200, strings.Replace(inForeign("hr1", 1765368000500), `"description":""`, `"description":"salary review"`, 1))
		case "/api/v2/task/timl":
			reply(w, 200, strings.Replace(inForeign("timl", 1765368000600), `"url"`, `"locations":[{"id":"`+list1+`","name":"Synced"}],"url"`, 1))
		case "/api/v2/task/nolist":
			reply(w, 200, strings.Replace(taskJSON("nolist", 1765368000700, ""), `"list":{"id":"`+list1+`"},`, ``, 1))
		}
	})
	hints, err := e.c.ParseWebhook(nil, []byte(`{"event":"taskUpdated","history_items":[{"id":"1","date":"1765368000500","field":"content"}],"task_id":"hr1","webhook_id":"w"}`))
	if err != nil || len(hints) != 1 || hints[0].Deleted {
		t.Fatalf("webhook hints = %+v, %v", hints, err)
	}
	recs, err := e.c.Fetch(context.Background(), hints[0].ObjectType, []string{hints[0].ID, "timl"})
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 {
		t.Fatalf("records = %+v", recs)
	}
	if r := recs[0]; r.ID != "hr1" || !r.Deleted || r.Data != nil || r.Version != 1765368000500 {
		t.Fatalf("out-of-scope task = %+v (want tombstone without data, version kept)", r)
	}
	if r := recs[1]; r.ID != "timl" || r.Deleted || r.Data == nil {
		t.Fatalf("task with an in-scope location = %+v (want live)", r)
	}
	if _, err := e.c.Fetch(context.Background(), "task", []string{"nolist"}); connector.ClassOf(err) != connector.ClassRejected {
		t.Fatalf("task without list: %v (want Rejected)", err)
	}
}

// taskModel is a simulated Filtered Team Tasks endpoint (test-only): strict
// date_updated bounds, order_by updated or id, a `reverse` flag whose
// direction is a parameter of the simulation, 100 tasks per page.
type taskModel struct {
	mu sync.Mutex
	// ascWhenReverse: reverse=true sorts ascending (else reverse=false does).
	ascWhenReverse bool
	tasks          map[string]int64
}

func (m *taskModel) serve(t *testing.T, w http.ResponseWriter, c call) {
	q := c.Query
	if q.Get("subtasks") != "true" || !reflect.DeepEqual(q["list_ids[]"], []string{list1}) || q.Get("include_closed") != "true" {
		t.Errorf("scope parameters missing: %v", q)
	}
	gt, _ := strconv.ParseInt(q.Get("date_updated_gt"), 10, 64)
	lt, _ := strconv.ParseInt(q.Get("date_updated_lt"), 10, 64)
	page, _ := strconv.Atoi(q.Get("page"))
	type row struct {
		id  string
		upd int64
	}
	var rows []row
	m.mu.Lock()
	for id, upd := range m.tasks {
		if upd > gt && upd < lt {
			rows = append(rows, row{id, upd})
		}
	}
	m.mu.Unlock()
	asc := (q.Get("reverse") == "true") == m.ascWhenReverse
	sort.Slice(rows, func(i, j int) bool {
		if q.Get("order_by") == "id" {
			return rows[i].id < rows[j].id
		}
		if rows[i].upd != rows[j].upd {
			return (rows[i].upd < rows[j].upd) == asc
		}
		return rows[i].id > rows[j].id
	})
	lo := min(page*100, len(rows))
	hi := min(lo+100, len(rows))
	var parts []string
	for _, r := range rows[lo:hi] {
		parts = append(parts, taskJSON(r.id, r.upd, ""))
	}
	reply(w, 200, `{"tasks":[`+strings.Join(parts, ",")+`]}`)
}

func pollAll(t *testing.T, e *env, cur json.RawMessage) (json.RawMessage, map[string]int, []call) {
	t.Helper()
	seen := map[string]int{}
	var calls []call
	for i := 0; ; i++ {
		page, err := e.c.Poll(context.Background(), "task", cur)
		if err != nil {
			t.Fatalf("poll %d: %v", i, err)
		}
		calls = append(calls, e.rec.take()...)
		for _, r := range page.Records {
			seen[r.ID]++
		}
		cur = page.Cursor
		if !page.More {
			return cur, seen, calls
		}
		if i > 100 {
			t.Fatal("poll burst does not terminate")
		}
	}
}

func TestPollKeysetAndTies(t *testing.T) {
	for _, ascWhenReverse := range []bool{true, false} {
		t.Run(fmt.Sprintf("reverse_true_ascending=%v", ascWhenReverse), func(t *testing.T) {
			e := newEnv(t)
			m := &taskModel{ascWhenReverse: ascWhenReverse, tasks: map[string]int64{}}
			base := start.Add(-time.Hour).UnixMilli()
			for i := 0; i < 330; i++ {
				m.tasks[fmt.Sprintf("a%04d", i)] = base + int64(i)
			}
			tie := base + 1000
			for i := 0; i < 250; i++ {
				m.tasks[fmt.Sprintf("b%04d", i)] = tie
			}
			m.tasks["late"] = start.Add(-30 * time.Second).UnixMilli() // inside the 60 s settle window
			e.rec.set(func(w http.ResponseWriter, c call) { m.serve(t, w, c) })

			cur, seen, calls := pollAll(t, e, nil)
			horizon := start.Add(-time.Minute).UnixMilli() - 1
			first := calls[0]
			expect(t, first, "GET", "/api/v2/team/9012345678/task", url.Values{
				"date_updated_gt": {"-1"}, "date_updated_lt": {strconv.FormatInt(horizon+1, 10)},
				"include_closed": {"true"}, "list_ids[]": {list1}, "order_by": {"updated"},
				"page": {"0"}, "reverse": {"true"}, "subtasks": {"true"},
			})
			if len(seen) != 580 || seen["late"] != 0 {
				t.Fatalf("emitted %d tasks (late=%d), want 580 settled tasks", len(seen), seen["late"])
			}
			ties := 0
			for _, c := range calls {
				if c.Query.Get("order_by") == "id" {
					ties++
					if c.Query.Get("date_updated_gt") != strconv.FormatInt(tie-1, 10) || c.Query.Get("date_updated_lt") != strconv.FormatInt(tie+1, 10) {
						t.Fatalf("tie window %v", c.Query)
					}
				}
			}
			if ties == 0 {
				t.Fatal("tie mode never used for 250 tasks in one millisecond")
			}
			c, _ := keyset.Decode(cur)
			if c.Tie() || c.TS != tie+1 {
				t.Fatalf("cursor %+v", c)
			}
			if !ascWhenReverse {
				if got := calls[len(calls)-1].Query.Get("reverse"); got != "" && got != "false" {
					t.Fatalf("reverse not flipped after descending pages: %s", got)
				}
			}
			// The settled late task is picked up once the horizon passes it.
			e.clk.Advance(time.Minute)
			_, seen, _ = pollAll(t, e, cur)
			if seen["late"] != 1 {
				t.Fatalf("late task: %v", seen)
			}
		})
	}
}

func TestPollProbesAmbiguousPage(t *testing.T) {
	// ClickUp sorts descending for reverse=true here. The first full page
	// holds 100 tasks sharing the newest timestamp, which says nothing about
	// direction; a probe finds older tasks, so the flag is flipped and the
	// cursor does not advance past them.
	e := newEnv(t)
	m := &taskModel{ascWhenReverse: false, tasks: map[string]int64{}}
	older, newer := start.Add(-2*time.Hour).UnixMilli(), start.Add(-time.Hour).UnixMilli()
	for i := 0; i < 5; i++ {
		m.tasks[fmt.Sprintf("o%d", i)] = older
	}
	for i := 0; i < 150; i++ {
		m.tasks[fmt.Sprintf("n%03d", i)] = newer
	}
	e.rec.set(func(w http.ResponseWriter, c call) { m.serve(t, w, c) })
	page, err := e.c.Poll(context.Background(), "task", nil)
	if err != nil {
		t.Fatal(err)
	}
	calls := e.rec.take()
	if len(calls) != 2 || calls[1].Query.Get("date_updated_lt") != strconv.FormatInt(newer, 10) {
		t.Fatalf("probe missing: %+v", calls)
	}
	c, _ := keyset.Decode(page.Cursor)
	if !page.More || len(page.Records) != 0 || c.TS != 0 {
		t.Fatalf("ambiguous page advanced: more=%v records=%d cursor=%+v", page.More, len(page.Records), c)
	}
	_, seen, _ := pollAll(t, e, page.Cursor)
	if len(seen) != 155 {
		t.Fatalf("emitted %d of 155", len(seen))
	}
}

func TestPollRejectsUnorderedPages(t *testing.T) {
	e := newEnv(t)
	e.rec.set(func(w http.ResponseWriter, c call) {
		reply(w, 200, `{"tasks":[`+taskJSON("a", 1000, "")+`,`+taskJSON("b", 3000, "")+`,`+taskJSON("c", 2000, "")+`]}`)
	})
	if _, err := e.c.Poll(context.Background(), "task", nil); connector.ClassOf(err) != connector.ClassRetryable || !strings.Contains(err.Error(), "not ordered") {
		t.Fatalf("unordered page: %v", err)
	}
}

func TestList(t *testing.T) {
	e := newEnv(t, withLists(list1, list2))
	e.rec.set(func(w http.ResponseWriter, c call) {
		reply(w, 200, `{"tasks":[`+taskJSON("t1", 1, "")+`,`+strings.Replace(taskJSON("t2", 1, ""), `"archived":false`, `"archived":true`, 1)+`],"last_page":true}`)
	})
	recs, next, err := e.c.List(context.Background(), "task", "")
	if err != nil {
		t.Fatal(err)
	}
	expect(t, e.rec.take()[0], "GET", "/api/v2/list/"+list1+"/task", url.Values{
		"archived": {"false"}, "include_closed": {"true"}, "page": {"0"}, "subtasks": {"true"}})
	if len(recs) != 1 || recs[0].ID != "t1" || next != "1:0" {
		t.Fatalf("list = %+v next %q", recs, next)
	}
	e.rec.set(func(w http.ResponseWriter, c call) {
		var parts []string
		for i := 0; i < 100; i++ {
			parts = append(parts, taskJSON(fmt.Sprintf("x%d", i), 1, ""))
		}
		reply(w, 200, `{"tasks":[`+strings.Join(parts, ",")+`],"last_page":false}`)
	})
	if _, next, _ = e.c.List(context.Background(), "task", "1:0"); next != "1:1" {
		t.Fatalf("next = %q", next)
	}
	e.rec.set(func(w http.ResponseWriter, c call) { reply(w, 200, `{"tasks":[],"last_page":true}`) })
	if _, next, _ = e.c.List(context.Background(), "task", "1:1"); next != "" {
		t.Fatalf("final next = %q", next)
	}
	if calls := e.rec.take(); calls[1].Path != "/api/v2/list/"+list2+"/task" || calls[1].Query.Get("page") != "1" {
		t.Fatalf("second list request %+v", calls[1])
	}
	if _, _, err := e.c.List(context.Background(), "task", "7:0"); connector.ClassOf(err) != connector.ClassRejected {
		t.Fatalf("bad token: %v", err)
	}
}

func TestCreateWithIdentityField(t *testing.T) {
	e := newEnv(t)
	const entity = "0193e4c0-4a5b-7c3d-8e9f-0a1b2c3d4e5f"
	e.rec.set(func(w http.ResponseWriter, c call) { reply(w, 200, taskJSON("86a1", 1765368000500, entity)) })
	req := connector.WriteRequest{
		Kind: connector.WriteCreate, ObjectType: "task", IntentID: "i-1", Scope: map[string]string{"list_id": list1},
		Identity: connector.Identity{EntityID: entity, MarkerPath: "custom_fields[id=" + fieldID + "].value"},
		Patch: []connector.PatchOp{
			{Path: "name", Value: "Acme onboarding"},
			{Path: "status.status", Value: "to do"},
			{Path: "priority.priority", Value: "high"},
			{Path: "due_date", Value: "1767225600000"},
			{Path: "custom_fields[id=" + otherField + "].value", Value: "acme.com"},
			{Path: "custom_fields[id=" + thirdField + "].value", Value: nil},
		},
	}
	res, err := e.c.Apply(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	calls := e.rec.take()
	expect(t, calls[0], "POST", "/api/v2/list/"+list1+"/task", nil)
	jsonEqual(t, "create", calls[0].Body, `{"name":"Acme onboarding","status":"to do","priority":2,"due_date":1767225600000,
		"custom_fields":[{"id":"`+fieldID+`","value":"`+entity+`"},{"id":"`+otherField+`","value":"acme.com"}]}`)
	if res.ExternalID != "86a1" || res.Record == nil || res.Record.Version != 1765368000500 {
		t.Fatalf("result = %+v", res)
	}

	bad := []struct {
		name  string
		mod   func(*connector.WriteRequest)
		class connector.Class
	}{
		{"no scope with several lists", func(r *connector.WriteRequest) { r.Scope = nil }, connector.ClassUnavailable},
		{"list outside settings", func(r *connector.WriteRequest) { r.Scope = map[string]string{"list_id": "1"} }, connector.ClassUnavailable},
		{"no name", func(r *connector.WriteRequest) { r.Patch = r.Patch[1:] }, connector.ClassRejected},
		{"unwritable path", func(r *connector.WriteRequest) {
			r.Patch = append(r.Patch, connector.PatchOp{Path: "assignees", Value: "x"})
		}, connector.ClassRejected},
		{"bad priority", func(r *connector.WriteRequest) { r.Patch[2].Value = "asap" }, connector.ClassRejected},
		{"foreign marker", func(r *connector.WriteRequest) { r.Identity.MarkerPath = "custom_fields[id=" + otherField + "].value" }, connector.ClassRejected},
	}
	two := newEnv(t)
	two.c.s.ListIDs = []string{list1, list2}
	two.c.lists[list2] = true
	for _, b := range bad {
		r := req
		r.Patch = append([]connector.PatchOp(nil), req.Patch...)
		b.mod(&r)
		if _, err := two.c.Apply(context.Background(), r); connector.ClassOf(err) != b.class {
			t.Errorf("%s: %v", b.name, err)
		}
	}
	if calls := two.rec.take(); len(calls) != 0 {
		t.Fatalf("invalid creates were sent: %d", len(calls))
	}
}

func TestUpdateSplitsStandardAndCustomFields(t *testing.T) {
	e := newEnv(t)
	e.rec.set(func(w http.ResponseWriter, c call) {
		switch c.Method {
		case "PUT":
			reply(w, 200, taskJSON("abc", 1765368001000, ""))
		case "POST":
			reply(w, 200, `{}`)
		case "DELETE":
			reply(w, 200, `{}`)
		}
	})
	req := connector.WriteRequest{Kind: connector.WriteUpdate, ObjectType: "task", ExternalID: "abc", Patch: []connector.PatchOp{
		{Path: "name", Value: "Renamed"},
		{Path: "status.status", Value: "complete"},
		{Path: "custom_fields[id=" + otherField + "].value", Value: "beta.example"},
		{Path: "custom_fields[id=" + thirdField + "].value", Value: nil},
	}}
	res, err := e.c.Apply(context.Background(), req)
	if err != nil || res.ExternalID != "abc" || res.Record != nil {
		t.Fatalf("update: %+v %v", res, err)
	}
	calls := e.rec.take()
	if len(calls) != 3 {
		t.Fatalf("%d requests", len(calls))
	}
	expect(t, calls[0], "PUT", "/api/v2/task/abc", nil)
	jsonEqual(t, "put", calls[0].Body, `{"name":"Renamed","status":"complete"}`)
	expect(t, calls[1], "POST", "/api/v2/task/abc/field/"+otherField, nil)
	jsonEqual(t, "set field", calls[1].Body, `{"value":"beta.example"}`)
	expect(t, calls[2], "DELETE", "/api/v2/task/abc/field/"+thirdField, nil)

	// Standard fields only: the PUT response is the post-write record.
	res, err = e.c.Apply(context.Background(), connector.WriteRequest{Kind: connector.WriteUpdate, ObjectType: "task", ExternalID: "abc",
		Patch: []connector.PatchOp{{Path: "name", Value: "Renamed"}}})
	if err != nil || res.Record == nil || res.Record.Version != 1765368001000 {
		t.Fatalf("std update: %+v %v", res, err)
	}
	e.rec.take()

	// Partial application: PUT applied, custom field rejected -> uncertain.
	for _, status := range []int{400, 429, 500} {
		e.rec.set(func(w http.ResponseWriter, c call) {
			if c.Method == "PUT" {
				reply(w, 200, taskJSON("abc", 1765368001000, ""))
				return
			}
			reply(w, status, `{"err":"failure","ECODE":"FIELD_001"}`)
		})
		_, err := e.c.Apply(context.Background(), req)
		var ce *connector.Error
		if !errors.As(err, &ce) || ce.Class != connector.ClassUncertain || !strings.Contains(ce.Message, "1 of 3") {
			t.Fatalf("partial failure with %d: %v", status, err)
		}
		e.rec.take()
	}
	// Failure of the first request: its own class, nothing applied.
	e.rec.set(func(w http.ResponseWriter, c call) {
		reply(w, 400, `{"err":"Status does not exist","ECODE":"CRTSK_001"}`)
	})
	if _, err := e.c.Apply(context.Background(), req); connector.ClassOf(err) != connector.ClassRejected {
		t.Fatalf("first request failure: %v", err)
	}
	if n := len(e.rec.take()); n != 1 {
		t.Fatalf("continued after first failure: %d requests", n)
	}
}

func TestDeleteAndLookup(t *testing.T) {
	e := newEnv(t)
	const entity = "ent-7"
	e.rec.set(func(w http.ResponseWriter, c call) {
		switch {
		case c.Method == "DELETE":
			w.WriteHeader(204)
		case c.Query.Get("custom_fields") != "":
			older := strings.Replace(taskJSON("dup2", 1765368000000, entity), `"date_created":"1700000000000","date_updated"`, `"date_created":"1600000000000","date_updated"`, 1)
			reply(w, 200, `{"tasks":[`+taskJSON("dup1", 1765368000000, entity)+`,`+older+`,`+taskJSON("other", 1765368000000, "ent-8")+`]}`)
		}
	})
	if _, err := e.c.Apply(context.Background(), connector.WriteRequest{Kind: connector.WriteDelete, ObjectType: "task", ExternalID: "abc", DeleteAction: "delete"}); err != nil {
		t.Fatal(err)
	}
	expect(t, e.rec.take()[0], "DELETE", "/api/v2/task/abc", nil)
	if _, err := e.c.Apply(context.Background(), connector.WriteRequest{Kind: connector.WriteDelete, ObjectType: "task", ExternalID: "abc", DeleteAction: "archive"}); connector.ClassOf(err) != connector.ClassRejected {
		t.Fatalf("archive action: %v", err)
	}

	rec, err := e.c.LookupByIdentity(context.Background(), "task", connector.Identity{EntityID: entity, MarkerPath: e.c.IdentityPath()})
	if err != nil || rec == nil || rec.ID != "dup2" {
		t.Fatalf("lookup = %+v, %v (want the earliest created of two)", rec, err)
	}
	expect(t, e.rec.take()[0], "GET", "/api/v2/team/9012345678/task", url.Values{
		"custom_fields":  {`[{"field_id":"` + fieldID + `","operator":"=","value":"` + entity + `"}]`},
		"include_closed": {"true"}, "list_ids[]": {list1}, "page": {"0"}, "subtasks": {"true"},
	})
	rec, err = e.c.LookupByIdentity(context.Background(), "task", connector.Identity{EntityID: "ent-none"})
	if err != nil || rec != nil {
		t.Fatalf("lookup miss = %+v, %v", rec, err)
	}
}

func TestErrorClassification(t *testing.T) {
	update := connector.WriteRequest{Kind: connector.WriteUpdate, ObjectType: "task", ExternalID: "abc", Patch: []connector.PatchOp{{Path: "name", Value: "x"}}}
	reset := start.Add(42 * time.Second)
	cases := []struct {
		name   string
		write  bool
		status int
		header map[string]string
		body   string
		want   connector.Class
		code   string
		retry  time.Duration
	}{
		{"400", true, 400, nil, `{"err":"Task name invalid","ECODE":"INPUT_005"}`, connector.ClassRejected, "INPUT_005", 0},
		{"401", true, 401, nil, `{"err":"Token invalid","ECODE":"OAUTH_025"}`, connector.ClassAuth, "OAUTH_025", 0},
		{"403", false, 403, nil, `{"err":"Team not authorized","ECODE":"OAUTH_027"}`, connector.ClassAuth, "OAUTH_027", 0},
		{"404", true, 404, nil, `{"err":"Task not found","ECODE":"ITEM_013"}`, connector.ClassNotFound, "ITEM_013", 0},
		{"429", true, 429, map[string]string{"X-RateLimit-Limit": "100", "X-RateLimit-Remaining": "0", "X-RateLimit-Reset": strconv.FormatInt(reset.Unix(), 10)},
			`{"err":"Rate limit reached","ECODE":"APP_002"}`, connector.ClassRetryable, "APP_002", 42 * time.Second},
		{"500 write", true, 500, nil, `{"err":"Internal error","ECODE":"SHARD_001"}`, connector.ClassUncertain, "SHARD_001", 0},
		{"503 read", false, 503, nil, `upstream unavailable`, connector.ClassRetryable, "", 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			e.rec.set(func(w http.ResponseWriter, c call) {
				for k, v := range tc.header {
					w.Header().Set(k, v)
				}
				reply(w, tc.status, tc.body)
			})
			var err error
			if tc.write {
				_, err = e.c.Apply(context.Background(), update)
			} else {
				_, err = e.c.Fetch(context.Background(), "task", []string{"abc"})
			}
			var ce *connector.Error
			if !errors.As(err, &ce) || ce.Class != tc.want || ce.Code != tc.code || ce.RetryAfter != tc.retry || ce.Status != tc.status {
				t.Fatalf("err = %#v", err)
			}
			// Personal tokens cannot be refreshed: a 401 is not retried.
			if n := len(e.rec.take()); n != 1 {
				t.Fatalf("%d requests", n)
			}
		})
	}
}

func TestRateFeedback(t *testing.T) {
	e := newEnv(t)
	reset := start.Add(30 * time.Second)
	e.rec.set(func(w http.ResponseWriter, c call) {
		w.Header().Set("X-RateLimit-Limit", "100")
		w.Header().Set("X-RateLimit-Remaining", "12")
		w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10))
		reply(w, 200, taskJSON("abc", 1, ""))
	})
	if _, err := e.c.Fetch(context.Background(), "task", []string{"abc"}); err != nil {
		t.Fatal(err)
	}
	fb := e.lim.FeedbackCalls
	if len(fb) != 1 || fb[0].Key != testBucket || *fb[0].FB.Limit != 100 || *fb[0].FB.Remaining != 12 || !fb[0].FB.ResetAt.Equal(reset) || fb[0].FB.Throttled {
		t.Fatalf("feedback = %+v", fb)
	}
	if e.lim.Acquired[testBucket] != 1 {
		t.Fatalf("acquired = %v", e.lim.Acquired)
	}
	e = newEnv(t)
	e.rec.set(func(w http.ResponseWriter, c call) {
		w.Header().Set("X-RateLimit-Limit", "100")
		w.Header().Set("X-RateLimit-Remaining", "0")
		w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10))
		reply(w, 429, `{"err":"Rate limit reached","ECODE":"APP_002"}`)
	})
	_, _ = e.c.Fetch(context.Background(), "task", []string{"abc"})
	fb = e.lim.FeedbackCalls
	if len(fb) != 1 || !fb[0].FB.Throttled || fb[0].FB.RetryAfter != 30*time.Second || *fb[0].FB.Remaining != 0 {
		t.Fatalf("429 feedback = %+v", fb)
	}
}

func TestConnectionDropAfterWriteIsUncertain(t *testing.T) {
	e := newEnv(t)
	drop := func(w http.ResponseWriter) {
		if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
			conn.Close()
		}
	}
	e.rec.set(func(w http.ResponseWriter, c call) { drop(w) })
	_, err := e.c.Apply(context.Background(), connector.WriteRequest{Kind: connector.WriteCreate, ObjectType: "task",
		Identity: connector.Identity{EntityID: "e"}, Patch: []connector.PatchOp{{Path: "name", Value: "x"}}})
	var ce *connector.Error
	if !errors.As(err, &ce) || ce.Class != connector.ClassUncertain || !ce.Sent {
		t.Fatalf("dropped create: %v", err)
	}
	// Dropped after the PUT of a multi-request update.
	e.rec.set(func(w http.ResponseWriter, c call) {
		if c.Method == "PUT" {
			reply(w, 200, taskJSON("abc", 1, ""))
			return
		}
		drop(w)
	})
	_, err = e.c.Apply(context.Background(), connector.WriteRequest{Kind: connector.WriteUpdate, ObjectType: "task", ExternalID: "abc",
		Patch: []connector.PatchOp{{Path: "name", Value: "x"}, {Path: "custom_fields[id=" + otherField + "].value", Value: "y"}}})
	if connector.ClassOf(err) != connector.ClassUncertain {
		t.Fatalf("dropped field update: %v", err)
	}
	if _, err := e.c.Fetch(context.Background(), "task", []string{"abc"}); connector.ClassOf(err) != connector.ClassRetryable {
		t.Fatalf("dropped read: %v", err)
	}
}

// signature computes X-Signature as the ClickUp documentation describes:
// hex(HMAC-SHA256(secret, raw body)), independently of the implementation.
func signature(secret, body string) string {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write([]byte(body))
	return hex.EncodeToString(m.Sum(nil))
}

func TestWebhookSignature(t *testing.T) {
	e := newEnv(t)
	// The body of the documentation's verification example.
	body := `{"webhook_id":"7689a169-a000-4985-8676-6902b96d6627","event":"taskCreated","task_id":"c0j"}`
	req := func(sig string) *http.Request {
		r := httptest.NewRequest("POST", "/webhooks/tasks", strings.NewReader(body))
		if sig != "" {
			r.Header.Set("X-Signature", sig)
		}
		return r
	}
	if err := e.c.VerifyWebhook(req(signature("secret", body)), "", []byte(body)); err != nil {
		t.Fatalf("valid signature rejected: %v", err)
	}
	if err := e.c.VerifyWebhook(req(strings.ToUpper(signature("secret", body))), "", []byte(body)); err != nil {
		t.Fatalf("upper-case hex rejected: %v", err)
	}
	// ClickUp signs no timestamp, so there is no stale-timestamp case;
	// replays are absorbed by the de-duplication key.
	for name, err := range map[string]error{
		"wrong secret":  e.c.VerifyWebhook(req(signature("other", body)), "", []byte(body)),
		"tampered body": e.c.VerifyWebhook(req(signature("secret", body)), "", []byte(strings.Replace(body, "c0j", "c0k", 1))),
		"missing":       e.c.VerifyWebhook(req(""), "", []byte(body)),
		"not hex":       e.c.VerifyWebhook(req("zz"), "", []byte(body)),
	} {
		if !errors.Is(err, ErrSignature) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestParseWebhook(t *testing.T) {
	e := newEnv(t)
	updated := `{"event":"taskUpdated","history_items":[{"id":"2800787326392370170","type":1,"date":"1642736073330","field":"status","parent_id":"162641062","data":{"status_type":"custom"},"source":null,"user":{"id":183},"before":{"status":"to do"},"after":{"status":"in progress"}}],"task_id":"1vj38vv","webhook_id":"7fa3ec74-69a8-4530-a251-8a13730bd204"}`
	hints, err := e.c.ParseWebhook(nil, []byte(updated))
	want := []connector.Hint{{ObjectType: "task", ID: "1vj38vv", DedupeKey: "taskUpdated|1vj38vv|2800787326392370170", OccurredAt: time.UnixMilli(1642736073330).UTC()}}
	if err != nil || !reflect.DeepEqual(hints, want) {
		t.Fatalf("taskUpdated hints = %+v, %v", hints, err)
	}
	deleted := `{"event":"taskDeleted","task_id":"1vj37mc","webhook_id":"7fa3ec74-69a8-4530-a251-8a13730bd204"}`
	hints, err = e.c.ParseWebhook(nil, []byte(deleted))
	sum := sha256.Sum256([]byte(deleted))
	if err != nil || len(hints) != 1 || !hints[0].Deleted || hints[0].DedupeKey != "taskDeleted|1vj37mc|sha256:"+hex.EncodeToString(sum[:]) {
		t.Fatalf("taskDeleted hints = %+v, %v", hints, err)
	}
	hints, err = e.c.ParseWebhook(nil, []byte(`{"event":"listUpdated","list_id":"162641285","webhook_id":"x","history_items":[]}`))
	if err != nil || len(hints) != 0 {
		t.Fatalf("list event hints = %+v, %v", hints, err)
	}
	if _, err := e.c.ParseWebhook(nil, []byte(`[]`)); err == nil {
		t.Fatal("array body accepted")
	}
}

// testBucket is the rate bucket of the test token "pk_42_TESTTOKEN": the
// first 16 hex digits of its SHA-256.
var testBucket = func() string {
	sum := sha256.Sum256([]byte("pk_42_TESTTOKEN"))
	return "clickup:tok-" + hex.EncodeToString(sum[:8]) + ":minute"
}()

// The rate limit is per token: connections sharing a personal token share a
// bucket, different tokens of one Workspace do not, OAuth connections are
// scoped to their own grant, and the key never contains the token.
func TestRateBucketIsScopedToTheToken(t *testing.T) {
	key := func(t *testing.T, id string, auth config.Auth, deps connector.Deps) string {
		t.Helper()
		cfg := config.Connection{ID: id, Kind: Kind, Settings: node(t, settings("https://api.clickup.com/api")), Auth: auth}
		c, err := New(cfg, deps)
		if err != nil {
			t.Fatal(err)
		}
		return c.(*Connector).RateBuckets()[0].Key
	}
	tokenAuth := func(env string) config.Auth { return config.Auth{Type: "token", Token: config.Secret{Env: env}} }
	t.Setenv("CONDUIT_TEST_CLICKUP_TOKEN_A", "pk_1_AAAA")
	t.Setenv("CONDUIT_TEST_CLICKUP_TOKEN_A2", "pk_1_AAAA")
	t.Setenv("CONDUIT_TEST_CLICKUP_TOKEN_B", "pk_2_BBBB")
	a := key(t, "tasks-a", tokenAuth("CONDUIT_TEST_CLICKUP_TOKEN_A"), connector.Deps{})
	a2 := key(t, "tasks-a2", tokenAuth("CONDUIT_TEST_CLICKUP_TOKEN_A2"), connector.Deps{})
	b := key(t, "tasks-b", tokenAuth("CONDUIT_TEST_CLICKUP_TOKEN_B"), connector.Deps{})
	if a != a2 || a == b {
		t.Fatalf("token buckets: a=%s a2=%s b=%s; want a == a2 != b", a, a2, b)
	}
	if strings.Contains(a, "AAAA") || strings.Contains(b, "BBBB") {
		t.Fatalf("bucket key reveals the token: %s %s", a, b)
	}
	o := key(t, "tasks-oauth", config.Auth{Type: "oauth2"}, connector.Deps{Tokens: testkit.NewStaticTokens("x")})
	if o != "clickup:conn-tasks-oauth:minute" {
		t.Fatalf("oauth bucket = %s", o)
	}
}
