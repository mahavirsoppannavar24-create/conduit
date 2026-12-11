package app

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connstate"
	"github.com/conduitsync/conduit/internal/oauth"
	"github.com/conduitsync/conduit/internal/secrets"
	"github.com/conduitsync/conduit/internal/testkit"
)

// lockedBuffer collects log output from many goroutines.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) lines(level, substr string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for _, line := range strings.Split(l.b.String(), "\n") {
		if strings.Contains(line, "level="+level) && strings.Contains(line, substr) {
			out = append(out, line)
		}
	}
	return out
}

// providerCounter is a stand-in QuickBooks API that only counts requests
// and the bearer tokens they carry; it answers every request with 503.
type providerCounter struct {
	requests atomic.Int32
	mu       sync.Mutex
	tokens   map[string]int
}

func (p *providerCounter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.requests.Add(1)
	p.mu.Lock()
	p.tokens[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")]++
	p.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusServiceUnavailable)
	_, _ = io.WriteString(w, `{"Fault":{"Error":[{"Message":"unavailable"}],"type":"SystemFault"}}`)
}

func (p *providerCounter) sawToken(tok string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.tokens[tok] > 0
}

const parkedPipeline = miniPipeline + `  - connection: books
    object: Customer
    create: {when: {field: stage, op: eq, value: customer}}
    match: [{key: name, field: name}]
    fields:
      - {field: name, path: DisplayName}
`

const qboRealm = "9130350000000000"

func parkedConfig(apiBase string) string {
	return strings.Replace(miniConfig, "tenants:\n", `secrets:
  provider: local
  local:
    current: k1
    keys:
      k1: ${env:CONDUIT_TEST_KEK_K1}
tenants:
`, 1) + `      - id: books
        kind: qbo
        settings:
          realm_id: "` + qboRealm + `"
          environment: sandbox
          objects: [Customer]
          api_base: ` + apiBase + `
        auth:
          type: oauth2
          client_id: ${env:CONDUIT_TEST_QBO_CLIENT_ID}
          client_secret: ${env:CONDUIT_TEST_QBO_CLIENT_SECRET}
        poll:
          interval: 1s
        request_timeout: 5s
`
}

// A QuickBooks connection that was never authorized, in a running
// conduitd: it is recorded as reauth_required at startup with what to do;
// no poller, fetcher, engine worker, reconciliation or preflight contacts
// the provider; its writes stay PLANNED (deferred, no attempts counted, no
// dead letters); the scheduled reconciliation is recorded as skipped with
// the reason; the process stays ready; and exactly one WARN is logged.
// Storing a credential from another process (conduitctl auth import-token)
// resumes the work without a restart, with one INFO line: the deferred
// write is made due at once (the recheck here is a minute, longer than the
// test waits), and the reconciliation that was skipped is requested again
// at the next scheduler tick, not one reconcile.interval (1h) later.
func TestNeverAuthorizedConnectionIsParkedAndResumes(t *testing.T) {
	db := testkit.NewDB(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, readExampleOpsSchema(t)); err != nil {
		t.Fatalf("create example table: %v", err)
	}
	provider := &providerCounter{tokens: map[string]int{}}
	srv := httptest.NewServer(provider)
	t.Cleanup(srv.Close)
	kek := make([]byte, 32)
	if _, err := rand.Read(kek); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CONDUIT_DATABASE_URL", db.URL)
	t.Setenv("OPS_DATABASE_URL", db.URL)
	t.Setenv("FORMS_WEBHOOK_SECRET", formsSecret)
	t.Setenv("CONDUIT_TEST_KEK_K1", base64.StdEncoding.EncodeToString(kek))
	t.Setenv("CONDUIT_TEST_QBO_CLIENT_ID", "client-id")
	t.Setenv("CONDUIT_TEST_QBO_CLIENT_SECRET", "client-secret")
	cfg := writeDeployment(t, parkedConfig(srv.URL), parkedPipeline)

	logs := &lockedBuffer{}
	a, err := New(ctx, cfg, Options{
		Logger:  slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelInfo})),
		Version: "test", ShutdownGrace: 10 * time.Second, SchedulerTick: 100 * time.Millisecond,
		AuthorizationRecheck: time.Minute,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(a.Close)

	// Recorded at startup, before anything asked for a token.
	var state, detail string
	if err := db.Pool.QueryRow(ctx, `SELECT state, state_detail FROM conduit.connections WHERE id = 'books'`).Scan(&state, &detail); err != nil {
		t.Fatal(err)
	}
	if state != oauth.StateReauthRequired || detail != oauth.MissingCredentialDetail {
		t.Fatalf("books after New: %s %q", state, detail)
	}

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- a.Run(runCtx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
	}()

	body := []byte(`{"type":"client.submitted","data":{"id":"form-1","name":"Acme Ltd","domain":"acme.example","stage":"customer","updated_at":"2026-12-10T10:00:00Z"}}`)
	mac := hmac.New(sha256.New, []byte(formsSecret))
	mac.Write(body)
	req, _ := http.NewRequest(http.MethodPost, "http://"+a.HTTPAddr().String()+"/webhooks/forms", bytes.NewReader(body))
	req.Header.Set("X-Form-Signature", hex.EncodeToString(mac.Sum(nil)))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		t.Fatalf("webhook answered %d", resp.StatusCode)
	}

	// The PostgreSQL member is written; the QuickBooks create waits.
	eventually(t, 20*time.Second, "the ops row and a deferred books create", func() (bool, string) {
		var rows int
		_ = db.Pool.QueryRow(ctx, `SELECT count(*) FROM public.clients`).Scan(&rows)
		var st, class string
		var attempts int
		err := db.Pool.QueryRow(ctx, `SELECT state, last_class, attempts FROM conduit.intents WHERE connection_id = 'books'`).Scan(&st, &class, &attempts)
		if err != nil {
			return false, fmt.Sprintf("rows=%d intent: %v", rows, err)
		}
		return rows == 1 && st == "planned" && class == "authorization_required" && attempts == 0,
			fmt.Sprintf("rows=%d intent %s %s attempts=%d", rows, st, class, attempts)
	})
	eventually(t, 20*time.Second, "the scheduled books reconciliation recorded as skipped", func() (bool, string) {
		var st, reason string
		err := db.Pool.QueryRow(ctx, `SELECT state, coalesce(error, '') FROM conduit.operations
 WHERE kind = 'reconcile' AND args->>'connection' = 'books' ORDER BY requested_at LIMIT 1`).Scan(&st, &reason)
		if err != nil {
			return false, err.Error()
		}
		return st == "skipped" && strings.Contains(reason, "requires authorization") && strings.Contains(reason, "no credential stored"), st + " " + reason
	})
	// Let several poll intervals and scheduler ticks pass.
	time.Sleep(2 * time.Second)

	if n := provider.requests.Load(); n != 0 {
		t.Fatalf("%d provider requests for a connection without a credential", n)
	}
	var dead, failedRuns int
	_ = db.Pool.QueryRow(ctx, `SELECT count(*) FROM conduit.dead_letters`).Scan(&dead)
	_ = db.Pool.QueryRow(ctx, `SELECT count(*) FROM conduit.reconcile_runs WHERE connection_id = 'books'`).Scan(&failedRuns)
	if dead != 0 || failedRuns != 0 {
		t.Fatalf("dead letters %d, books reconcile runs %d: want none", dead, failedRuns)
	}
	admin := "http://" + a.AdminAddr().String()
	code, rbody := get(t, admin+"/readyz")
	var rep Readiness
	if err := json.Unmarshal([]byte(rbody), &rep); err != nil || code != 200 || !rep.Ready ||
		len(rep.AuthorizationRequired) != 1 || rep.AuthorizationRequired[0].Connection != "books" ||
		!strings.Contains(rep.AuthorizationRequired[0].Action, "conduitctl auth url --connection books") {
		t.Fatalf("/readyz = %d %s", code, rbody)
	}
	if code, mbody := get(t, admin+"/metrics"); code != 200 || !strings.Contains(mbody, `conduit_connection_authorization_required{connection="books"} 1`) {
		t.Fatalf("authorization gauge missing from /metrics")
	}
	if n := len(logs.lines("WARN", "connection requires authorization")); n != 1 {
		t.Fatalf("%d WARN lines for the parked connection, want 1:\n%s", n, strings.Join(logs.lines("WARN", ""), "\n"))
	}
	if errs := logs.lines("ERROR", ""); len(errs) != 0 {
		t.Fatalf("ERROR lines while parked:\n%s", strings.Join(errs, "\n"))
	}

	// Another process stores a credential (conduitctl auth import-token).
	importFromOtherProcess(t, db, cfg, oauth.Token{
		AccessToken: "AT-IMPORTED", RefreshToken: "RT-IMPORTED", TokenType: "bearer", Expiry: time.Now().Add(time.Hour),
	})
	eventually(t, 20*time.Second, "work resumed with the imported credential", func() (bool, string) {
		return provider.sawToken("AT-IMPORTED"), fmt.Sprintf("requests=%d", provider.requests.Load())
	})
	eventually(t, 5*time.Second, "the resume announced once", func() (bool, string) {
		n := len(logs.lines("INFO", "connection authorized; resuming its work"))
		return n == 1, fmt.Sprint(n)
	})
	if _, parked := a.auth.Parked("books"); parked {
		t.Fatal("books still parked after the credential was stored")
	}
	if n := len(logs.lines("WARN", "connection requires authorization")); n != 1 {
		t.Fatalf("%d WARN lines after resuming, want still 1", n)
	}
	if n := len(logs.lines("INFO", "deferred work of the connection is due again")); n != 1 {
		t.Fatalf("%d INFO lines for the deferred work made due, want 1", n)
	}
	eventually(t, 20*time.Second, "the deferred books create sent", func() (bool, string) {
		var attempts int
		var class string
		_ = db.Pool.QueryRow(ctx, `SELECT attempts, last_class FROM conduit.intents WHERE connection_id = 'books'`).Scan(&attempts, &class)
		return attempts >= 1 && class != "authorization_required", fmt.Sprintf("attempts=%d class=%s", attempts, class)
	})
	eventually(t, 20*time.Second, "the skipped reconciliation requested again", func() (bool, string) {
		var n int
		_ = db.Pool.QueryRow(ctx, `SELECT count(*) FROM conduit.operations
 WHERE kind = 'reconcile' AND args->>'connection' = 'books' AND state <> 'skipped'`).Scan(&n)
		return n > 0, fmt.Sprint(n)
	})
}

func readExampleOpsSchema(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(exampleDir, "ops-db", "schema.sql"))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// importFromOtherProcess stores a credential for books through its own
// pool and manager, as conduitctl auth import-token does.
func importFromOtherProcess(t *testing.T, db *testkit.TestDB, cfg *config.Config, tok oauth.Token) {
	t.Helper()
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, db.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	kp, err := secrets.NewLocalKeyProvider(cfg.Secrets.Local)
	if err != nil {
		t.Fatal(err)
	}
	conn, ok := cfg.Connection("books")
	if !ok {
		t.Fatal("books not configured")
	}
	m, err := oauth.NewManager(pool, kp, http.DefaultClient, clock.Real{}, oauth.Options{
		PublicBaseURL: "http://127.0.0.1", Logger: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Import(ctx, *conn, tok); err != nil {
		t.Fatalf("import: %v", err)
	}
}

// Two processes share the connection state through PostgreSQL. A token
// lookup in one parks the connection durably; the other process's tracker
// sees it at its next refresh without contacting the provider; a credential
// stored by the first resumes both; and a stale cache in the second costs
// at most one token lookup that fails before any request is sent.
func TestTwoProcessesAgreeOnConnectionState(t *testing.T) {
	db := testkit.NewDB(t)
	ctx := context.Background()
	kek := make([]byte, 32)
	if _, err := rand.Read(kek); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CONDUIT_TEST_KEK_K1", base64.StdEncoding.EncodeToString(kek))
	t.Setenv("CONDUIT_TEST_QBO_CLIENT_ID", "client-id")
	t.Setenv("CONDUIT_TEST_QBO_CLIENT_SECRET", "client-secret")
	t.Setenv("CONDUIT_DATABASE_URL", db.URL)
	t.Setenv("OPS_DATABASE_URL", db.URL)
	t.Setenv("FORMS_WEBHOOK_SECRET", formsSecret)
	cfg := writeDeployment(t, parkedConfig("http://127.0.0.1:1"), parkedPipeline)
	books, _ := cfg.Connection("books")
	kp, err := secrets.NewLocalKeyProvider(cfg.Secrets.Local)
	if err != nil {
		t.Fatal(err)
	}
	type proc struct {
		m   *oauth.Manager
		tr  *connstate.Tracker
		src connector.TokenSource
		log *lockedBuffer
	}
	newProc := func() *proc {
		pool, err := pgxpool.New(ctx, db.URL)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		p := &proc{log: &lockedBuffer{}}
		p.tr = connstate.New(connstate.Options{Load: NewReader(pool).AuthorizationRequired, Durable: []string{"books"},
			Logger: slog.New(slog.NewTextHandler(p.log, nil))})
		p.m, err = oauth.NewManager(pool, kp, http.DefaultClient, clock.Real{}, oauth.Options{
			PublicBaseURL: "http://127.0.0.1", Logger: slog.New(slog.DiscardHandler), Connections: []config.Connection{*books},
			OnAuthorized: func(string) { p.tr.Kick() },
		})
		if err != nil {
			t.Fatal(err)
		}
		if p.src, err = p.m.TokenSource(*books); err != nil {
			t.Fatal(err)
		}
		return p
	}
	a, b := newProc(), newProc()
	for _, p := range []*proc{a, b} {
		if err := p.tr.Refresh(ctx); err != nil {
			t.Fatal(err)
		}
		if _, parked := p.tr.Parked("books"); parked {
			t.Fatal("parked before anything happened")
		}
	}
	// Process A asks for a token: no credential. It parks durably.
	_, err = a.src.Token(ctx)
	if !a.tr.Report("books", err) {
		t.Fatalf("token lookup: %v, want an authorization error", err)
	}
	if err := b.tr.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	reason, parked := b.tr.Parked("books")
	if !parked || reason != oauth.MissingCredentialDetail {
		t.Fatalf("process B: parked=%v %q", parked, reason)
	}
	// Process A stores a credential. Until B refreshes its cache is stale:
	// at worst one more token lookup, which now succeeds.
	if err := a.m.Import(ctx, *books, oauth.Token{AccessToken: "AT-NEW", RefreshToken: "RT-NEW", Expiry: time.Now().Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if tok, err := b.src.Token(ctx); err != nil || tok != "AT-NEW" {
		t.Fatalf("process B token after import: %q %v", tok, err)
	}
	for _, p := range []*proc{a, b} {
		if err := p.tr.Refresh(ctx); err != nil {
			t.Fatal(err)
		}
		if _, parked := p.tr.Parked("books"); parked {
			t.Fatal("still parked after the credential was stored")
		}
		if n := len(p.log.lines("WARN", "connection requires authorization")); n != 1 {
			t.Fatalf("%d WARN lines, want 1 per process", n)
		}
		if n := len(p.log.lines("INFO", "resuming its work")); n != 1 {
			t.Fatalf("%d INFO lines, want 1 per process", n)
		}
	}
}

// Rows in state reauth_required that this configuration cannot act on must
// park nothing. Here no OAuth connection is configured at all (the case in
// which the tracker used to park every reauth_required row), the PostgreSQL
// connection ops has a row left in reauth_required by an earlier
// configuration of the same id, and books is a leftover row of a connection
// that is no longer configured. ops is cleared at start and works (its CDC
// stream and its writes run); books is left alone, but neither /readyz nor
// the gauge lists it, and nothing is announced.
func TestLeftoverAuthorizationStateParksNothing(t *testing.T) {
	db := testkit.NewDB(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, readExampleOpsSchema(t)); err != nil {
		t.Fatalf("create example table: %v", err)
	}
	if _, err := db.Pool.Exec(ctx, `
INSERT INTO conduit.connections (id, tenant_id, kind, state, state_detail) VALUES
  ('ops', 't1', 'postgres', 'reauth_required', $1),
  ('books', 't1', 'qbo', 'reauth_required', $1)`, oauth.MissingCredentialDetail); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CONDUIT_DATABASE_URL", db.URL)
	t.Setenv("OPS_DATABASE_URL", db.URL)
	t.Setenv("FORMS_WEBHOOK_SECRET", formsSecret)
	cfg := writeMini(t, miniPipeline)
	logs := &lockedBuffer{}
	a, err := New(ctx, cfg, Options{
		Logger:  slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelInfo})),
		Version: "test", ShutdownGrace: 10 * time.Second, SchedulerTick: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(a.Close)
	state := func(id string) string {
		var st string
		if err := db.Pool.QueryRow(ctx, `SELECT state FROM conduit.connections WHERE id = $1`, id).Scan(&st); err != nil {
			t.Fatal(err)
		}
		return st
	}
	if state("ops") != "active" || state("books") != "reauth_required" {
		t.Fatalf("after New: ops %s, books %s; want ops cleared and the unconfigured row left alone", state("ops"), state("books"))
	}
	if n := len(logs.lines("INFO", "reauth_required cleared")); n != 1 {
		t.Fatalf("%d INFO lines for the cleared state, want 1", n)
	}

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- a.Run(runCtx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
	}()
	body := []byte(`{"type":"client.submitted","data":{"id":"form-1","name":"Acme Ltd","domain":"acme.example","stage":"customer","updated_at":"2026-12-10T10:00:00Z"}}`)
	mac := hmac.New(sha256.New, []byte(formsSecret))
	mac.Write(body)
	req, _ := http.NewRequest(http.MethodPost, "http://"+a.HTTPAddr().String()+"/webhooks/forms", bytes.NewReader(body))
	req.Header.Set("X-Form-Signature", hex.EncodeToString(mac.Sum(nil)))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		t.Fatalf("webhook answered %d", resp.StatusCode)
	}
	eventually(t, 20*time.Second, "the ops row written", func() (bool, string) {
		var n int
		_ = db.Pool.QueryRow(ctx, `SELECT count(*) FROM public.clients WHERE conduit_id IS NOT NULL`).Scan(&n)
		return n == 1, fmt.Sprint(n)
	})
	// The insert is captured back through the CDC stream of ops.
	eventually(t, 20*time.Second, "the ops CDC stream running", func() (bool, string) {
		var n int
		_ = db.Pool.QueryRow(ctx, `SELECT count(*) FROM conduit.events WHERE connection_id = 'ops'`).Scan(&n)
		return n > 0, fmt.Sprintf("%d ops events", n)
	})
	for _, c := range []string{"ops", "books", "forms"} {
		if _, parked := a.auth.Parked(c); parked {
			t.Fatalf("%s parked", c)
		}
	}
	code, rbody := get(t, "http://"+a.AdminAddr().String()+"/readyz")
	var rep Readiness
	if err := json.Unmarshal([]byte(rbody), &rep); err != nil || code != 200 || !rep.Ready || len(rep.AuthorizationRequired) != 0 {
		t.Fatalf("/readyz = %d %s", code, rbody)
	}
	if _, mbody := get(t, "http://"+a.AdminAddr().String()+"/metrics"); strings.Contains(mbody, `conduit_connection_authorization_required{connection="books"} 1`) ||
		strings.Contains(mbody, `conduit_connection_authorization_required{connection="ops"} 1`) {
		t.Fatal("the authorization gauge reports a connection this configuration does not park")
	}
	if n := len(logs.lines("WARN", "connection requires authorization")); n != 0 {
		t.Fatalf("%d WARN lines announcing a parked connection, want none", n)
	}
}
