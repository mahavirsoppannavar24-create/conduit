package oauth_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	dto "github.com/prometheus/client_model/go"
	"go.yaml.in/yaml/v3"

	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/oauth"
	"github.com/conduitsync/conduit/internal/secrets"
	"github.com/conduitsync/conduit/internal/telemetry"
	"github.com/conduitsync/conduit/internal/testkit"
)

const (
	realm        = "9130000000000000"
	portal       = "12345678"
	clientID     = "client-abc"
	clientSecret = "client-shh"
)

// tokenServer is a test double of an OAuth token endpoint that rotates
// refresh tokens like Intuit's: each refresh consumes the presented refresh
// token and issues a new one.
type tokenServer struct {
	t   *testing.T
	srv *httptest.Server

	mu             sync.Mutex
	current        string // the refresh token the server accepts
	previous       string
	acceptPrevious bool // model a provider grace period for the previous token
	issued         int
	codes          map[string]bool
	style          string // basic | form | json
	delay          time.Duration

	// hubID, when set, is returned as hub_id (a JSON number) with every
	// issued token, as HubSpot's token endpoint does.
	hubID string
	// introspectHub is the hub_id the introspection endpoint reports;
	// introspectStatus, when non-zero, makes it fail with that status.
	introspectHub    string
	introspectStatus int

	refreshes      atomic.Int32
	exchanges      atomic.Int32
	introspections atomic.Int32
	failWith       atomic.Int32 // non-zero: answer refreshes with this status
}

func newTokenServer(t *testing.T, style string) *tokenServer {
	ts := &tokenServer{t: t, current: "RT-SECRET-0", codes: map[string]bool{}, style: style}
	ts.srv = httptest.NewServer(http.HandlerFunc(ts.serve))
	t.Cleanup(ts.srv.Close)
	return ts
}

func (ts *tokenServer) serve(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	params := map[string]string{}
	switch ts.style {
	case "basic":
		id, sec, ok := r.BasicAuth()
		if !ok || id != clientID || sec != clientSecret {
			w.WriteHeader(401)
			io.WriteString(w, `{"error":"invalid_client"}`)
			return
		}
		if ct := r.Header.Get("Content-Type"); ct != "application/x-www-form-urlencoded" {
			ts.t.Errorf("content type %q", ct)
		}
		r.ParseForm()
		for k := range r.PostForm {
			params[k] = r.PostForm.Get(k)
		}
	case "form":
		r.ParseForm()
		for k := range r.PostForm {
			params[k] = r.PostForm.Get(k)
		}
		if params["client_id"] != clientID || params["client_secret"] != clientSecret {
			w.WriteHeader(400)
			io.WriteString(w, `{"error":"invalid_client"}`)
			return
		}
	case "json":
		if err := json.NewDecoder(r.Body).Decode(&params); err != nil {
			w.WriteHeader(400)
			return
		}
		if params["client_id"] != clientID || params["client_secret"] != clientSecret {
			w.WriteHeader(400)
			io.WriteString(w, `{"err":"Client not found","ECODE":"OAUTH_010"}`)
			return
		}
		params["grant_type"] = "authorization_code"
	}
	if strings.HasSuffix(r.URL.Path, "/introspect") {
		ts.introspections.Add(1)
		ts.mu.Lock()
		defer ts.mu.Unlock()
		if params["token_type_hint"] != "access_token" || !strings.HasPrefix(params["token"], "AT-SECRET-") {
			ts.t.Errorf("introspection params %v", params["token_type_hint"])
		}
		if ts.introspectStatus != 0 {
			w.WriteHeader(ts.introspectStatus)
			io.WriteString(w, `{"status":"error","message":"internal error","correlationId":"00000000-0000-0000-0000-000000000000","category":"INTERNAL_ERROR"}`)
			return
		}
		fmt.Fprintf(w, `{"active":true,"token":%q,"hub_id":%s,"user_id":1,"client_id":%q,"app_id":2,"scopes":["crm.objects.companies.read"],"token_use":"access_token","token_type":"bearer","expires_in":1700,"is_private_distribution":false}`,
			params["token"], ts.introspectHub, clientID)
		return
	}
	switch params["grant_type"] {
	case "refresh_token":
		ts.refreshes.Add(1)
		if ts.delay > 0 {
			time.Sleep(ts.delay)
		}
		if s := ts.failWith.Load(); s != 0 {
			w.WriteHeader(int(s))
			io.WriteString(w, `{"error":"server_error"}`)
			return
		}
		ts.mu.Lock()
		defer ts.mu.Unlock()
		rt := params["refresh_token"]
		if !(rt == ts.current || (ts.acceptPrevious && rt == ts.previous && rt != "")) {
			w.WriteHeader(400)
			io.WriteString(w, `{"error":"invalid_grant","error_description":"Incorrect or invalid refresh token"}`)
			return
		}
		ts.issueLocked(w)
	case "authorization_code":
		ts.exchanges.Add(1)
		ts.mu.Lock()
		defer ts.mu.Unlock()
		if !ts.codes[params["code"]] {
			w.WriteHeader(400)
			io.WriteString(w, `{"error":"invalid_grant"}`)
			return
		}
		delete(ts.codes, params["code"])
		if ts.style == "json" {
			fmt.Fprintf(w, `{"access_token":"AT-SECRET-CODE"}`)
			return
		}
		ts.issueLocked(w)
	default:
		w.WriteHeader(400)
		io.WriteString(w, `{"error":"unsupported_grant_type"}`)
	}
}

func (ts *tokenServer) currentToken() string {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return ts.current
}

func (ts *tokenServer) issueLocked(w http.ResponseWriter) {
	ts.issued++
	ts.previous = ts.current
	ts.current = fmt.Sprintf("RT-SECRET-%d", ts.issued)
	hub := ""
	if ts.hubID != "" {
		hub = `"hub_id":` + ts.hubID + `,`
	}
	fmt.Fprintf(w, `{"token_type":"bearer","expires_in":3600,%s"refresh_token":%q,"x_refresh_token_expires_in":8640000,"access_token":"AT-SECRET-%d"}`, hub, ts.current, ts.issued)
}

type env struct {
	db   *testkit.TestDB
	kp   *secrets.Local
	clk  *testkit.FakeClock
	logs *syncBuffer
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func newEnv(t *testing.T) *env {
	t.Helper()
	db := testkit.NewDB(t)
	return &env{db: db, kp: keyProvider(t, "k1", "k1"), clk: testkit.NewFakeClock(time.Time{}), logs: &syncBuffer{}}
}

var keyMaterial sync.Map // key id -> base64, stable within the test binary

func keyProvider(t *testing.T, current string, ids ...string) *secrets.Local {
	t.Helper()
	cfg := config.LocalSecret{Current: current, Keys: map[string]config.Secret{}}
	for _, id := range ids {
		v, ok := keyMaterial.Load(id)
		if !ok {
			b := make([]byte, 32)
			rand.Read(b)
			v, _ = keyMaterial.LoadOrStore(id, base64.StdEncoding.EncodeToString(b))
		}
		name := "CONDUIT_OAUTH_TEST_KEK_" + strings.ToUpper(id)
		t.Setenv(name, v.(string))
		cfg.Keys[id] = config.Secret{Env: name}
	}
	kp, err := secrets.NewLocalKeyProvider(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return kp
}

func (e *env) manager(t *testing.T, pool *pgxpool.Pool, kp secrets.KeyProvider, metrics *telemetry.Metrics) *oauth.Manager {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(e.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	m, err := oauth.NewManager(pool, kp, &http.Client{Timeout: 10 * time.Second}, e.clk, oauth.Options{
		PublicBaseURL: "https://sync.example.test/", Logger: logger, Metrics: metrics,
		LockTimeout: 5 * time.Second, RefreshTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func (e *env) secondPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	p, err := pgxpool.New(context.Background(), e.db.URL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

// assertNoSecrets fails when token material appears in logs.
func (e *env) assertNoSecrets(t *testing.T) {
	t.Helper()
	if s := e.logs.String(); strings.Contains(s, "SECRET") || strings.Contains(s, clientSecret) {
		t.Fatalf("token material in logs:\n%s", s)
	}
}

func connection(t *testing.T, id, kind string, ts *tokenServer) config.Connection {
	t.Helper()
	t.Setenv("CONDUIT_OAUTH_TEST_CLIENT_ID", clientID)
	t.Setenv("CONDUIT_OAUTH_TEST_CLIENT_SECRET", clientSecret)
	var settings yaml.Node
	switch kind {
	case "qbo":
		if err := yaml.Unmarshal([]byte("realm_id: \""+realm+"\"\nenvironment: sandbox\n"), &settings); err != nil {
			t.Fatal(err)
		}
	case "hubspot":
		if err := yaml.Unmarshal([]byte("portal_id: \""+portal+"\"\n"), &settings); err != nil {
			t.Fatal(err)
		}
	}
	c := config.Connection{ID: id, Kind: kind, Tenant: "example", Settings: settings, Auth: config.Auth{
		Type: "oauth2", ClientID: config.Secret{Env: "CONDUIT_OAUTH_TEST_CLIENT_ID"},
		ClientSecret: config.Secret{Env: "CONDUIT_OAUTH_TEST_CLIENT_SECRET"},
		AuthorizeURL: "https://authorize.example.test/oauth",
	}}
	if kind == "hubspot" {
		c.Auth.Scopes = []string{"crm.objects.companies.read", "crm.objects.companies.write"}
	}
	if ts != nil {
		c.Auth.TokenURL = ts.srv.URL + "/token"
	}
	return c
}

// seed stores an expired token whose refresh token the server accepts.
func (e *env) seed(t *testing.T, m *oauth.Manager, conn config.Connection) {
	t.Helper()
	err := m.Import(context.Background(), conn, oauth.Token{
		AccessToken: "AT-SECRET-0", RefreshToken: "RT-SECRET-0", TokenType: "bearer",
		Expiry: e.clk.Now().Add(-time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
}

// storedToken decrypts the credential row directly.
func (e *env) storedToken(t *testing.T, connID string) (oauth.Token, int64) {
	t.Helper()
	var s secrets.Sealed
	var version int64
	err := e.db.Pool.QueryRow(context.Background(), `SELECT key_id, wrapped_key, nonce, ciphertext, version FROM conduit.credentials WHERE connection_id=$1`, connID).
		Scan(&s.KeyID, &s.WrappedKey, &s.Nonce, &s.Ciphertext, &version)
	if err != nil {
		t.Fatal(err)
	}
	pt, err := secrets.Open(context.Background(), e.kp, s, []byte(connID))
	if err != nil {
		t.Fatal(err)
	}
	var tok oauth.Token
	if err := json.Unmarshal(pt, &tok); err != nil {
		t.Fatal(err)
	}
	return tok, version
}

func (e *env) state(t *testing.T, connID string) string {
	t.Helper()
	var st string
	if err := e.db.Pool.QueryRow(context.Background(), `SELECT state FROM conduit.connections WHERE id=$1`, connID).Scan(&st); err != nil {
		t.Fatal(err)
	}
	return st
}

func counter(t *testing.T, m *telemetry.Metrics, conn, outcome string) float64 {
	t.Helper()
	var mm dto.Metric
	if err := m.OAuthRefreshes.WithLabelValues(conn, outcome).Write(&mm); err != nil {
		t.Fatal(err)
	}
	return mm.GetCounter().GetValue()
}

func classOf(err error) connector.Class { return connector.ClassOf(err) }

// Two managers (two processes) sharing one database, 16 concurrent callers
// after expiry: exactly one provider refresh, everyone gets the rotated
// token, and the rotated refresh token is what the database holds.
func TestConcurrentRefreshAcrossProcesses(t *testing.T) {
	e := newEnv(t)
	ts := newTokenServer(t, "basic")
	ts.delay = 150 * time.Millisecond // keep the lock held while others arrive
	conn := connection(t, "books", "qbo", ts)
	metrics1, metrics2 := telemetry.NewTestMetrics(), telemetry.NewTestMetrics()
	m1 := e.manager(t, e.db.Pool, e.kp, metrics1)
	m2 := e.manager(t, e.secondPool(t), e.kp, metrics2)
	e.seed(t, m1, conn)

	src1, err := m1.TokenSource(conn)
	if err != nil {
		t.Fatal(err)
	}
	src2, err := m2.TokenSource(conn)
	if err != nil {
		t.Fatal(err)
	}
	// Import cached the expired token in m1; it must not be served.
	var wg sync.WaitGroup
	start := make(chan struct{})
	results := make([]string, 16)
	errs := make([]error, 16)
	for i := 0; i < 16; i++ {
		src := src1
		if i%2 == 1 {
			src = src2
		}
		wg.Add(1)
		go func(i int, src connector.TokenSource) {
			defer wg.Done()
			<-start
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			results[i], errs[i] = src.Token(ctx)
		}(i, src)
	}
	close(start)
	wg.Wait()
	for i := range results {
		if errs[i] != nil {
			t.Fatalf("caller %d: %v", i, errs[i])
		}
		if results[i] != "AT-SECRET-1" {
			t.Fatalf("caller %d got %q, want the rotated token", i, results[i])
		}
	}
	if n := ts.refreshes.Load(); n != 1 {
		t.Fatalf("provider saw %d refresh requests, want exactly 1", n)
	}
	stored, version := e.storedToken(t, "books")
	if stored.RefreshToken != "RT-SECRET-1" || stored.AccessToken != "AT-SECRET-1" {
		t.Fatalf("stored token not rotated: %v", stored)
	}
	if version != 2 {
		t.Fatalf("credential version %d, want 2 (import + one refresh)", version)
	}
	if stored.Extra["realm_id"] != realm {
		t.Fatalf("realm_id lost on refresh: %v", stored.Extra)
	}
	ok := counter(t, metrics1, "books", "ok") + counter(t, metrics2, "books", "ok")
	reused := counter(t, metrics1, "books", "reused") + counter(t, metrics2, "books", "reused")
	if ok != 1 || reused < 1 {
		// m1 refreshed (one singleflight); m2's singleflight waited on the row
		// lock and re-read the stored token.
		t.Fatalf("metrics ok=%v reused=%v, want exactly one refresh and at least one reuse", ok, reused)
	}

	// The next expiry is refreshed with the persisted rotated refresh token;
	// the server accepts only that one.
	e.clk.Advance(time.Hour)
	tok, err := src2.Token(context.Background())
	if err != nil || tok != "AT-SECRET-2" {
		t.Fatalf("second refresh: %q %v", tok, err)
	}
	if n := ts.refreshes.Load(); n != 2 {
		t.Fatalf("refreshes %d, want 2", n)
	}
	// m1 sees m2's refresh without calling the provider.
	if tok, err := src1.Token(context.Background()); err != nil || tok != "AT-SECRET-2" {
		t.Fatalf("m1 after m2 refreshed: %q %v", tok, err)
	}
	if n := ts.refreshes.Load(); n != 2 {
		t.Fatalf("refreshes %d, want 2", n)
	}
	e.assertNoSecrets(t)
}

// A crash after the provider rotated the refresh token but before COMMIT
// leaves the previous credential in place. Whether the connection survives
// depends on the provider honouring the previous refresh token.
func TestCrashAfterRotationBeforeCommit(t *testing.T) {
	for _, grace := range []bool{false, true} {
		t.Run(fmt.Sprintf("previous_token_accepted=%v", grace), func(t *testing.T) {
			e := newEnv(t)
			ts := newTokenServer(t, "basic")
			ts.acceptPrevious = grace
			conn := connection(t, "books", "qbo", ts)
			m := e.manager(t, e.db.Pool, e.kp, telemetry.NewTestMetrics())
			e.seed(t, m, conn)
			src, _ := m.TokenSource(conn)

			crash := errors.New("process killed")
			oauth.SetBeforeCommit(m, func(string) error { return crash })
			_, err := src.Token(context.Background())
			if classOf(err) != connector.ClassRetryable || !errors.Is(err, crash) {
				t.Fatalf("want Retryable carrying the crash, got %v", err)
			}
			if ts.refreshes.Load() != 1 || ts.currentToken() != "RT-SECRET-1" {
				t.Fatal("the provider must have rotated")
			}
			stored, version := e.storedToken(t, "books")
			if stored.RefreshToken != "RT-SECRET-0" || version != 1 {
				t.Fatalf("rolled back credential expected, got %v version %d", stored, version)
			}
			if e.state(t, "books") != oauth.StateActive {
				t.Fatal("a crash alone must not change the connection state")
			}

			oauth.SetBeforeCommit(m, nil)
			tok, err := src.Token(context.Background())
			if grace {
				if err != nil || tok != "AT-SECRET-2" {
					t.Fatalf("with a grace period the next refresh recovers: %q %v", tok, err)
				}
				if s, _ := e.storedToken(t, "books"); s.RefreshToken != "RT-SECRET-2" {
					t.Fatalf("stored %v", s)
				}
				return
			}
			if classOf(err) != connector.ClassAuth {
				t.Fatalf("strict rotation: want Auth, got %v", err)
			}
			if e.state(t, "books") != oauth.StateReauthRequired {
				t.Fatal("strict rotation: connection must require re-authorization")
			}
			e.assertNoSecrets(t)
		})
	}
}

func TestInvalidGrantSetsReauthRequired(t *testing.T) {
	e := newEnv(t)
	ts := newTokenServer(t, "basic")
	conn := connection(t, "books", "qbo", ts)
	metrics := telemetry.NewTestMetrics()
	m := e.manager(t, e.db.Pool, e.kp, metrics)
	e.seed(t, m, conn)
	ts.mu.Lock()
	ts.current = "RT-SECRET-REVOKED" // the user disconnected the app
	ts.mu.Unlock()

	src, _ := m.TokenSource(conn)
	_, err := src.Token(context.Background())
	var ce *connector.Error
	if !errors.As(err, &ce) || ce.Class != connector.ClassAuth || ce.Connection != "books" {
		t.Fatalf("want ClassAuth connector error, got %v", err)
	}
	if strings.Contains(err.Error(), "SECRET") {
		t.Fatalf("error leaks a token: %v", err)
	}
	if e.state(t, "books") != oauth.StateReauthRequired {
		t.Fatal("state not reauth_required")
	}
	if counter(t, metrics, "books", "invalid_grant") != 1 {
		t.Fatal("invalid_grant not counted")
	}
	// The revoked grant is not presented again.
	if _, err := src.Token(context.Background()); classOf(err) != connector.ClassAuth {
		t.Fatalf("want Auth, got %v", err)
	}
	if ts.refreshes.Load() != 1 {
		t.Fatalf("refreshes %d: a reauth_required connection must not call the provider", ts.refreshes.Load())
	}
	st, err := m.Status(context.Background(), "books")
	if err != nil || st.State != oauth.StateReauthRequired || !strings.Contains(st.StateDetail, "invalid_grant") {
		t.Fatalf("status %+v %v", st, err)
	}
	e.assertNoSecrets(t)
}

// A refresh that ends in invalid_grant updates the connection row while a
// concurrent authorization (store) holds the connection row and then needs
// the credential row. Both lock the connection row first, so the refresh
// waits instead of deadlocking: the authorization's credential lock is
// granted at once, and the refresh then records reauth_required.
func TestRefreshAndAuthorizationLockInOneOrder(t *testing.T) {
	e := newEnv(t)
	ts := newTokenServer(t, "basic")
	conn := connection(t, "books", "qbo", ts)
	m := e.manager(t, e.db.Pool, e.kp, telemetry.NewTestMetrics())
	e.seed(t, m, conn)
	ts.mu.Lock()
	ts.current = "RT-SECRET-REVOKED"
	ts.mu.Unlock()
	ctx := context.Background()

	// The authorization's transaction holds the connection row, as store's
	// upsert does before it writes the credential.
	tx, err := e.secondPool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `UPDATE conduit.connections SET updated_at = now() WHERE id = 'books'`); err != nil {
		t.Fatal(err)
	}

	src, _ := m.TokenSource(conn)
	done := make(chan error, 1)
	go func() {
		_, err := src.Token(ctx)
		done <- err
	}()
	// Wait until the refresh is blocked on a lock.
	deadline := time.Now().Add(5 * time.Second)
	for {
		var waiting int
		if err := e.db.Pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("refresh never waited for the connection lock")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// The refresh must not hold the credential row while it waits.
	if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '2s'`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `SELECT 1 FROM conduit.credentials WHERE connection_id = 'books' FOR UPDATE`); err != nil {
		t.Fatalf("authorization could not lock the credential behind a waiting refresh: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; classOf(err) != connector.ClassAuth {
		t.Fatalf("refresh after the authorization committed: %v, want ClassAuth (invalid_grant)", err)
	}
	if e.state(t, "books") != oauth.StateReauthRequired {
		t.Fatal("state not reauth_required")
	}
}

func TestTransientFailureIsRetryable(t *testing.T) {
	e := newEnv(t)
	ts := newTokenServer(t, "basic")
	conn := connection(t, "books", "qbo", ts)
	m := e.manager(t, e.db.Pool, e.kp, nil)
	e.seed(t, m, conn)
	src, _ := m.TokenSource(conn)
	ts.failWith.Store(503)
	if _, err := src.Token(context.Background()); classOf(err) != connector.ClassRetryable || connector.IsAuthorizationRequired(err) {
		t.Fatalf("503: want Retryable (not a parking error), got %v", err)
	}
	ts.failWith.Store(429)
	if _, err := src.Token(context.Background()); classOf(err) != connector.ClassRetryable {
		t.Fatalf("429: want Retryable, got %v", err)
	}
	if e.state(t, "books") != oauth.StateActive {
		t.Fatal("transient failures must not change the connection state")
	}
	ts.failWith.Store(0)
	if tok, err := src.Token(context.Background()); err != nil || tok != "AT-SECRET-1" {
		t.Fatalf("recovery: %q %v", tok, err)
	}
}

func TestInvalidateSemantics(t *testing.T) {
	e := newEnv(t)
	ts := newTokenServer(t, "basic")
	conn := connection(t, "books", "qbo", ts)
	m1 := e.manager(t, e.db.Pool, e.kp, nil)
	m2 := e.manager(t, e.secondPool(t), e.kp, nil)
	e.seed(t, m1, conn)
	src1, _ := m1.TokenSource(conn)
	src2, _ := m2.TokenSource(conn)
	ctx := context.Background()

	tok, err := src1.Token(ctx)
	if err != nil || tok != "AT-SECRET-1" {
		t.Fatalf("%q %v", tok, err)
	}
	// Cached and unexpired: no refresh.
	if tok, _ := src1.Token(ctx); tok != "AT-SECRET-1" || ts.refreshes.Load() != 1 {
		t.Fatal("cached token not reused")
	}
	// The provider rejects the token although it has not expired: the next
	// Token refreshes even though the stored token looks valid.
	if err := src1.Invalidate(ctx, "AT-SECRET-1"); err != nil {
		t.Fatal(err)
	}
	if tok, err := src1.Token(ctx); err != nil || tok != "AT-SECRET-2" || ts.refreshes.Load() != 2 {
		t.Fatalf("after invalidate: %q %v refreshes=%d", tok, err, ts.refreshes.Load())
	}
	// m2 still caches nothing; it loads AT-SECRET-2. A rejection of an older
	// token that another process already replaced does not refresh again.
	if err := src2.Invalidate(ctx, "AT-SECRET-1"); err != nil {
		t.Fatal(err)
	}
	if tok, err := src2.Token(ctx); err != nil || tok != "AT-SECRET-2" || ts.refreshes.Load() != 2 {
		t.Fatalf("stale invalidate: %q %v refreshes=%d", tok, err, ts.refreshes.Load())
	}
	// A cancelled caller gets a Retryable error and does not break the refresh.
	e.clk.Advance(2 * time.Hour)
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := src2.Token(cctx); classOf(err) != connector.ClassRetryable {
		t.Fatalf("cancelled caller: %v", err)
	}
	if tok, err := src2.Token(ctx); err != nil || tok != "AT-SECRET-3" {
		t.Fatalf("after cancelled caller: %q %v", tok, err)
	}
}

func TestAuthorizeAndCallback(t *testing.T) {
	e := newEnv(t)
	ts := newTokenServer(t, "basic")
	conn := connection(t, "books", "qbo", ts)
	m := e.manager(t, e.db.Pool, e.kp, nil)
	ctx := context.Background()

	raw, err := m.AuthorizeURL(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	u, _ := url.Parse(raw)
	q := u.Query()
	if u.Host != "authorize.example.test" || q.Get("client_id") != clientID || q.Get("response_type") != "code" ||
		q.Get("scope") != "com.intuit.quickbooks.accounting" || q.Get("redirect_uri") != "https://sync.example.test/oauth/callback" {
		t.Fatalf("authorize URL %s", raw)
	}
	state := q.Get("state")
	h := m.CallbackHandler()
	call := func(query url.Values) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/oauth/callback?"+query.Encode(), nil))
		return rec
	}
	ts.codes["CODE-1"] = true

	// Tampering: every single-character change of the state is rejected.
	stateRaw, _ := base64.RawURLEncoding.DecodeString(state)
	for i := 0; i < len(stateRaw); i++ {
		b := append([]byte(nil), stateRaw...)
		b[i] ^= 0x02
		rec := call(url.Values{"state": {base64.RawURLEncoding.EncodeToString(b)}, "code": {"CODE-1"}, "realmId": {realm}})
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("tampered byte %d accepted: %d", i, rec.Code)
		}
	}
	// A state naming another connection with the original MAC.
	forged := strings.Replace(string(stateRaw), "books|", "crm|", 1)
	if rec := call(url.Values{"state": {base64.RawURLEncoding.EncodeToString([]byte(forged))}, "code": {"CODE-1"}, "realmId": {realm}}); rec.Code != http.StatusBadRequest {
		t.Fatalf("forged connection accepted: %d", rec.Code)
	}
	// A state signed by another deployment's key.
	other := e.manager(t, e.db.Pool, keyProvider(t, "other", "other"), nil)
	otherURL, _ := other.AuthorizeURL(ctx, conn)
	ou, _ := url.Parse(otherURL)
	if rec := call(url.Values{"state": {ou.Query().Get("state")}, "code": {"CODE-1"}, "realmId": {realm}}); rec.Code != http.StatusBadRequest {
		t.Fatalf("foreign state accepted: %d", rec.Code)
	}
	if rec := call(url.Values{"state": {"garbage"}, "code": {"CODE-1"}}); rec.Code != http.StatusBadRequest {
		t.Fatal("garbage state accepted")
	}
	// Wrong company chosen on the consent screen: refused without exchanging the code.
	if rec := call(url.Values{"state": {state}, "code": {"CODE-1"}, "realmId": {"123"}}); rec.Code != http.StatusBadRequest {
		t.Fatalf("realm mismatch accepted: %d", rec.Code)
	}
	if ts.exchanges.Load() != 0 {
		t.Fatal("code exchanged before state and realm were verified")
	}
	// User denied access.
	if rec := call(url.Values{"state": {state}, "error": {"access_denied"}}); rec.Code != http.StatusBadRequest {
		t.Fatal("error callback accepted")
	}

	rec := call(url.Values{"state": {state}, "code": {"CODE-1"}, "realmId": {realm}})
	if rec.Code != http.StatusOK {
		t.Fatalf("valid callback: %d %s", rec.Code, rec.Body)
	}
	if strings.Contains(rec.Body.String(), "SECRET") {
		t.Fatal("callback response contains a token")
	}
	// The credential row holds no plaintext token in any column.
	var keyID string
	var wrapped, nonce, ct []byte
	if err := e.db.Pool.QueryRow(ctx, `SELECT key_id, wrapped_key, nonce, ciphertext FROM conduit.credentials WHERE connection_id='books'`).
		Scan(&keyID, &wrapped, &nonce, &ct); err != nil {
		t.Fatal(err)
	}
	for _, col := range [][]byte{[]byte(keyID), wrapped, nonce, ct} {
		if bytes.Contains(col, []byte("AT-SECRET")) || bytes.Contains(col, []byte("RT-SECRET")) {
			t.Fatal("plaintext token stored")
		}
	}
	var rowText string
	if err := e.db.Pool.QueryRow(ctx, `SELECT row_to_json(c)::text FROM conduit.credentials c WHERE connection_id='books'`).Scan(&rowText); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(rowText, "SECRET") {
		t.Fatal("plaintext token in row")
	}
	stored, _ := e.storedToken(t, "books")
	if stored.AccessToken != "AT-SECRET-1" || stored.RefreshToken != "RT-SECRET-1" || stored.Extra["realm_id"] != realm {
		t.Fatalf("stored %v extra=%v", stored, stored.Extra)
	}
	if !stored.RefreshExpiry.Equal(e.clk.Now().Add(8640000 * time.Second)) {
		t.Fatalf("refresh expiry %v", stored.RefreshExpiry)
	}
	if e.state(t, "books") != oauth.StateActive {
		t.Fatal("connection not active")
	}
	src, _ := m.TokenSource(conn)
	if tok, err := src.Token(ctx); err != nil || tok != "AT-SECRET-1" {
		t.Fatalf("token after callback: %q %v", tok, err)
	}
	// Expired state.
	raw2, _ := m.AuthorizeURL(ctx, conn)
	u2, _ := url.Parse(raw2)
	ts.codes["CODE-2"] = true
	e.clk.Advance(15*time.Minute + time.Second)
	if rec := call(url.Values{"state": {u2.Query().Get("state")}, "code": {"CODE-2"}, "realmId": {realm}}); rec.Code != http.StatusBadRequest {
		t.Fatalf("expired state accepted: %d", rec.Code)
	}
	if ts.exchanges.Load() != 1 {
		t.Fatalf("exchanges %d", ts.exchanges.Load())
	}
	e.assertNoSecrets(t)
}

func TestCallbackReauthorizesAfterInvalidGrant(t *testing.T) {
	e := newEnv(t)
	ts := newTokenServer(t, "form")
	ts.hubID = portal
	conn := connection(t, "crm", "hubspot", ts)
	m := e.manager(t, e.db.Pool, e.kp, nil)
	ctx := context.Background()
	e.seed(t, m, conn)
	ts.mu.Lock()
	ts.current = "RT-SECRET-REVOKED"
	ts.mu.Unlock()
	src, _ := m.TokenSource(conn)
	if _, err := src.Token(ctx); classOf(err) != connector.ClassAuth {
		t.Fatalf("want Auth, got %v", err)
	}
	if e.state(t, "crm") != oauth.StateReauthRequired {
		t.Fatal("not reauth_required")
	}
	raw, err := m.AuthorizeURL(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	u, _ := url.Parse(raw)
	if u.Query().Get("scope") != "crm.objects.companies.read crm.objects.companies.write" || u.Query().Has("response_type") {
		t.Fatalf("hubspot authorize URL %s", raw)
	}
	ts.codes["CODE-H"] = true
	rec := httptest.NewRecorder()
	m.CallbackHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/oauth/callback?"+url.Values{"state": {u.Query().Get("state")}, "code": {"CODE-H"}}.Encode(), nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("callback %d %s", rec.Code, rec.Body)
	}
	if e.state(t, "crm") != oauth.StateActive {
		t.Fatal("re-authorization did not reactivate the connection")
	}
	if tok, err := src.Token(ctx); err != nil || tok != "AT-SECRET-1" {
		t.Fatalf("%q %v", tok, err)
	}
	e.assertNoSecrets(t)
}

func TestClickUpTokensWithoutRefresh(t *testing.T) {
	e := newEnv(t)
	ts := newTokenServer(t, "json")
	conn := connection(t, "tasks", "clickup", ts)
	m := e.manager(t, e.db.Pool, e.kp, nil)
	ctx := context.Background()
	if err := m.Import(ctx, conn, oauth.Token{AccessToken: "AT-SECRET-X", RefreshToken: "nope"}); err == nil {
		t.Fatal("clickup import with refresh token accepted")
	}
	// Authorize through the callback (JSON body exchange).
	raw, err := m.AuthorizeURL(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	u, _ := url.Parse(raw)
	if u.Query().Has("scope") || u.Query().Has("response_type") || u.Query().Get("client_id") != clientID {
		t.Fatalf("clickup authorize URL %s", raw)
	}
	ts.codes["CODE-C"] = true
	rec := httptest.NewRecorder()
	m.CallbackHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/oauth/callback?"+url.Values{"state": {u.Query().Get("state")}, "code": {"CODE-C"}}.Encode(), nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("callback %d %s", rec.Code, rec.Body)
	}
	src, _ := m.TokenSource(conn)
	e.clk.Advance(1000 * time.Hour) // ClickUp tokens do not expire
	tok, err := src.Token(ctx)
	if err != nil || tok != "AT-SECRET-CODE" {
		t.Fatalf("%q %v", tok, err)
	}
	if ts.refreshes.Load() != 0 {
		t.Fatal("clickup must never refresh")
	}
	// A rejection of an older token does not mark anything.
	if err := src.Invalidate(ctx, "AT-SECRET-OLD"); err != nil {
		t.Fatalf("stale invalidate: %v", err)
	}
	if e.state(t, "tasks") != oauth.StateActive {
		t.Fatal("stale invalidate changed state")
	}
	err = src.Invalidate(ctx, tok)
	if classOf(err) != connector.ClassAuth {
		t.Fatalf("want Auth, got %v", err)
	}
	if e.state(t, "tasks") != oauth.StateReauthRequired {
		t.Fatal("clickup invalidate must set reauth_required")
	}
	if _, err := src.Token(ctx); classOf(err) != connector.ClassAuth {
		t.Fatalf("token after reauth_required: %v", err)
	}
	e.assertNoSecrets(t)
}

func TestNoCredentialAndConfigErrors(t *testing.T) {
	e := newEnv(t)
	ts := newTokenServer(t, "basic")
	conn := connection(t, "books", "qbo", ts)
	m := e.manager(t, e.db.Pool, e.kp, nil)
	src, err := m.TokenSource(conn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := src.Token(context.Background()); classOf(err) != connector.ClassAuth || !strings.Contains(err.Error(), "no credential stored") {
		t.Fatalf("unauthorized connection: %v", err)
	}
	bad := conn
	bad.Auth.Type = "token"
	if _, err := m.TokenSource(bad); err == nil {
		t.Fatal("auth.type token accepted")
	}
	pg := conn
	pg.Kind = "postgres"
	if _, err := m.TokenSource(pg); err == nil {
		t.Fatal("postgres accepted")
	}
	insecure := conn
	insecure.Auth.TokenURL = "http://oauth.example.com/token"
	if _, err := m.TokenSource(insecure); err == nil {
		t.Fatal("plain-http token URL accepted")
	}
	hs := connection(t, "crm", "hubspot", ts)
	hs.Auth.Scopes = nil
	if _, err := m.AuthorizeURL(context.Background(), hs); err == nil {
		t.Fatal("hubspot without scopes accepted")
	}
	noBase, _ := oauth.NewManager(e.db.Pool, e.kp, nil, e.clk, oauth.Options{})
	if _, err := noBase.AuthorizeURL(context.Background(), conn); err == nil || !strings.Contains(err.Error(), "public_base_url") {
		t.Fatalf("missing public_base_url: %v", err)
	}
	if _, err := m.Status(context.Background(), "nope"); !errors.Is(err, oauth.ErrUnknownConnection) {
		t.Fatalf("status of unknown connection: %v", err)
	}
	if err := m.Import(context.Background(), conn, oauth.Token{AccessToken: "a", RefreshToken: "b", Extra: map[string]string{"realm_id": "1"}}); err == nil {
		t.Fatal("import with foreign realm accepted")
	}
}

func TestRewrap(t *testing.T) {
	e := newEnv(t)
	ts := newTokenServer(t, "basic")
	conn := connection(t, "books", "qbo", ts)
	m := e.manager(t, e.db.Pool, e.kp, nil)
	e.seed(t, m, conn)
	ctx := context.Background()

	rotated := keyProvider(t, "k2", "k1", "k2")
	m2 := e.manager(t, e.db.Pool, rotated, nil)
	n, err := m2.Rewrap(ctx)
	if err != nil || n != 1 {
		t.Fatalf("Rewrap: %d %v", n, err)
	}
	if n, err := m2.Rewrap(ctx); err != nil || n != 0 {
		t.Fatalf("second Rewrap: %d %v", n, err)
	}
	st, err := m2.Status(ctx, "books")
	if err != nil || st.KeyID != "k2" || !st.HasCredential || st.Version != 2 {
		t.Fatalf("status %+v %v", st, err)
	}
	// With k1 retired the credential still works and refreshes.
	retired := keyProvider(t, "k2", "k2")
	m3 := e.manager(t, e.db.Pool, retired, nil)
	src, _ := m3.TokenSource(conn)
	if tok, err := src.Token(ctx); err != nil || tok != "AT-SECRET-1" {
		t.Fatalf("token under rotated key: %q %v", tok, err)
	}
}

// A credential row copied to another connection does not decrypt (AAD).
func TestCredentialBoundToConnection(t *testing.T) {
	e := newEnv(t)
	ts := newTokenServer(t, "basic")
	books := connection(t, "books", "qbo", ts)
	other := connection(t, "books-two", "qbo", ts)
	m := e.manager(t, e.db.Pool, e.kp, nil)
	e.seed(t, m, books)
	ctx := context.Background()
	if err := m.Import(ctx, other, oauth.Token{AccessToken: "AT-SECRET-O", RefreshToken: "RT-SECRET-O"}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.db.Pool.Exec(ctx, `UPDATE conduit.credentials d SET key_id=s.key_id, wrapped_key=s.wrapped_key, nonce=s.nonce, ciphertext=s.ciphertext
FROM conduit.credentials s WHERE s.connection_id='books' AND d.connection_id='books-two'`); err != nil {
		t.Fatal(err)
	}
	m2 := e.manager(t, e.db.Pool, e.kp, nil)
	src, _ := m2.TokenSource(other)
	_, err := src.Token(ctx)
	if classOf(err) != connector.ClassAuth || !errors.Is(err, secrets.ErrDecrypt) {
		t.Fatalf("swapped credential: want Auth wrapping ErrDecrypt, got %v", err)
	}
}

func TestStaticToken(t *testing.T) {
	t.Setenv("CONDUIT_OAUTH_TEST_STATIC", "pat-value")
	s := oauth.StaticToken(config.Secret{Env: "CONDUIT_OAUTH_TEST_STATIC"})
	if tok, err := s.Token(context.Background()); err != nil || tok != "pat-value" {
		t.Fatalf("%q %v", tok, err)
	}
	err := s.Invalidate(context.Background(), "pat-value")
	if classOf(err) != connector.ClassAuth || strings.Contains(err.Error(), "pat-value") {
		t.Fatalf("Invalidate: %v", err)
	}
	missing := oauth.StaticToken(config.Secret{Env: "CONDUIT_OAUTH_TEST_UNSET_VAR"})
	if _, err := missing.Token(context.Background()); classOf(err) != connector.ClassUnavailable || !connector.IsAuthorizationRequired(err) ||
		!strings.Contains(err.Error(), "CONDUIT_OAUTH_TEST_UNSET_VAR") {
		t.Fatalf("missing secret: %v", err)
	}
}

func TestTokenRedaction(t *testing.T) {
	tok := oauth.Token{AccessToken: "AT-SECRET-R", RefreshToken: "RT-SECRET-R", TokenType: "bearer"}
	var buf bytes.Buffer
	slog.New(slog.NewJSONHandler(&buf, nil)).Info("x", "token", tok, "ptr", &tok)
	for _, s := range []string{fmt.Sprint(tok), fmt.Sprintf("%v %+v %#v %s", tok, tok, tok, &tok), buf.String()} {
		if strings.Contains(s, "SECRET") {
			t.Fatalf("token leaked: %s", s)
		}
	}
}

func callback(m *oauth.Manager, query url.Values) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/oauth/callback?"+query.Encode(), nil)
	req.RemoteAddr = "192.0.2.10:51000"
	m.CallbackHandler().ServeHTTP(rec, req)
	return rec
}

func authorizeState(t *testing.T, m *oauth.Manager, conn config.Connection) string {
	t.Helper()
	raw, err := m.AuthorizeURL(context.Background(), conn)
	if err != nil {
		t.Fatal(err)
	}
	u, _ := url.Parse(raw)
	return u.Query().Get("state")
}

// callbackAudits returns the detail documents of the oauth.callback audit
// rows of a connection, oldest first.
func (e *env) callbackAudits(t *testing.T, connID string) []map[string]any {
	t.Helper()
	rows, err := e.db.Pool.Query(context.Background(), `SELECT actor, detail::text FROM conduit.audit_log WHERE action = 'oauth.callback' AND target = $1 ORDER BY id`, connID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []map[string]any
	for rows.Next() {
		var actor, detail string
		if err := rows.Scan(&actor, &detail); err != nil {
			t.Fatal(err)
		}
		if actor != "oauth-callback" {
			t.Fatalf("audit actor %q", actor)
		}
		if strings.Contains(detail, "SECRET") || strings.Contains(detail, clientSecret) {
			t.Fatalf("token material in the audit entry: %s", detail)
		}
		var d map[string]any
		if err := json.Unmarshal([]byte(detail), &d); err != nil {
			t.Fatal(err)
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func (e *env) hasCredential(t *testing.T, connID string) bool {
	t.Helper()
	var n int
	if err := e.db.Pool.QueryRow(context.Background(), `SELECT count(*) FROM conduit.credentials WHERE connection_id = $1`, connID).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n > 0
}

// The person authorizing picks another HubSpot account in HubSpot's account
// selector. The grant must not be stored: every later call would read from
// and write into that account.
func TestHubSpotCallbackRefusesGrantForAnotherAccount(t *testing.T) {
	e := newEnv(t)
	ts := newTokenServer(t, "form")
	conn := connection(t, "crm", "hubspot", ts)
	m := e.manager(t, e.db.Pool, e.kp, nil)

	// hub_id in the token response names another account.
	ts.hubID = "22222222"
	ts.codes["CODE-OTHER"] = true
	rec := callback(m, url.Values{"state": {authorizeState(t, m, conn)}, "code": {"CODE-OTHER"}})
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "22222222") || !strings.Contains(rec.Body.String(), portal) {
		t.Fatalf("foreign hub_id: %d %s", rec.Code, rec.Body)
	}
	if e.hasCredential(t, "crm") || len(e.callbackAudits(t, "crm")) != 0 {
		t.Fatal("a grant for another HubSpot account was stored")
	}
	if ts.introspections.Load() != 0 {
		t.Fatal("introspection used although the token response carried hub_id")
	}

	// No hub_id in the token response: the account is resolved by
	// introspection, and a foreign account is refused the same way.
	ts.hubID = ""
	ts.introspectHub = "22222222"
	ts.codes["CODE-OTHER-2"] = true
	if rec := callback(m, url.Values{"state": {authorizeState(t, m, conn)}, "code": {"CODE-OTHER-2"}}); rec.Code != http.StatusBadRequest {
		t.Fatalf("foreign introspected hub_id: %d %s", rec.Code, rec.Body)
	}
	if e.hasCredential(t, "crm") || ts.introspections.Load() != 1 {
		t.Fatalf("stored=%t introspections=%d", e.hasCredential(t, "crm"), ts.introspections.Load())
	}

	// Introspection fails: nothing is stored (an unverified grant is not
	// accepted on the strength of the state alone).
	ts.introspectStatus = http.StatusInternalServerError
	ts.codes["CODE-FAIL"] = true
	if rec := callback(m, url.Values{"state": {authorizeState(t, m, conn)}, "code": {"CODE-FAIL"}}); rec.Code != http.StatusBadGateway {
		t.Fatalf("failed introspection: %d %s", rec.Code, rec.Body)
	}
	if e.hasCredential(t, "crm") {
		t.Fatal("unverified grant stored")
	}

	// The configured account, resolved by introspection, is accepted and
	// the verified hub_id is kept with the credential.
	ts.introspectStatus = 0
	ts.introspectHub = portal
	ts.codes["CODE-OK"] = true
	if rec := callback(m, url.Values{"state": {authorizeState(t, m, conn)}, "code": {"CODE-OK"}}); rec.Code != http.StatusOK {
		t.Fatalf("matching account: %d %s", rec.Code, rec.Body)
	}
	stored, version := e.storedToken(t, "crm")
	if stored.Extra["hub_id"] != portal || version != 1 {
		t.Fatalf("stored extra %v version %d", stored.Extra, version)
	}
	audits := e.callbackAudits(t, "crm")
	if len(audits) != 1 || audits[0]["account"] != portal || audits[0]["kind"] != "hubspot" || audits[0]["remote_addr"] != "192.0.2.10:51000" {
		t.Fatalf("audit %v", audits)
	}

	// Import applies the same check to a token that carries hub_id.
	err := m.Import(context.Background(), conn, oauth.Token{AccessToken: "AT-SECRET-I", RefreshToken: "RT-SECRET-I", Extra: map[string]string{"hub_id": "22222222"}})
	if err == nil || !strings.Contains(err.Error(), "portal_id") {
		t.Fatalf("import with foreign hub_id: %v", err)
	}
	if _, v := e.storedToken(t, "crm"); v != 1 {
		t.Fatal("refused import replaced the credential")
	}
	if err := m.Import(context.Background(), conn, oauth.Token{AccessToken: "AT-SECRET-I", RefreshToken: "RT-SECRET-I", Extra: map[string]string{"hub_id": portal}}); err != nil {
		t.Fatalf("import with matching hub_id: %v", err)
	}
	e.assertNoSecrets(t)
}

// A state is good for one authorization. Anyone who sees the authorization
// URL (pasted into a ticket, kept in browser history) cannot use its state to
// replace the grant once it has been used.
func TestCallbackStateIsSingleUse(t *testing.T) {
	e := newEnv(t)
	ts := newTokenServer(t, "basic")
	conn := connection(t, "books", "qbo", ts)
	m := e.manager(t, e.db.Pool, e.kp, nil)

	state := authorizeState(t, m, conn)
	ts.codes["CODE-1"] = true
	ts.codes["CODE-REPLAY"] = true
	if rec := callback(m, url.Values{"state": {state}, "code": {"CODE-1"}, "realmId": {realm}}); rec.Code != http.StatusOK {
		t.Fatalf("first callback: %d %s", rec.Code, rec.Body)
	}
	rec := callback(m, url.Values{"state": {state}, "code": {"CODE-REPLAY"}, "realmId": {realm}})
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "already used") {
		t.Fatalf("replayed state: %d %s", rec.Code, rec.Body)
	}
	if ts.exchanges.Load() != 1 {
		t.Fatalf("the replayed code was exchanged (%d exchanges)", ts.exchanges.Load())
	}
	stored, version := e.storedToken(t, "books")
	if stored.AccessToken != "AT-SECRET-1" || version != 1 {
		t.Fatalf("replay replaced the credential: %v v%d", stored, version)
	}
	audits := e.callbackAudits(t, "books")
	if len(audits) != 1 || audits[0]["account"] != realm || audits[0]["replaced_version"] != float64(0) || audits[0]["state_nonce"] == "" {
		t.Fatalf("audit after first authorization: %v", audits)
	}

	// A new authorization (new state) replaces the credential and the audit
	// entry records which version it replaced.
	ts.codes["CODE-2"] = true
	if rec := callback(m, url.Values{"state": {authorizeState(t, m, conn)}, "code": {"CODE-2"}, "realmId": {realm}}); rec.Code != http.StatusOK {
		t.Fatalf("re-authorization: %d %s", rec.Code, rec.Body)
	}
	audits = e.callbackAudits(t, "books")
	if len(audits) != 2 || audits[1]["replaced_version"] != float64(1) {
		t.Fatalf("audit after re-authorization: %v", audits)
	}
	if !strings.Contains(e.logs.String(), "existing credential replaced") {
		t.Fatal("replacement of a credential was not logged")
	}
	e.assertNoSecrets(t)
}

// Concurrent callbacks carrying one state (each with its own code), served by
// two processes: exactly one stores a credential. The early check cannot see
// an authorization that has not committed yet; the check under the
// connection row lock in the storing transaction must.
func TestConcurrentCallbacksWithOneStateStoreOnce(t *testing.T) {
	e := newEnv(t)
	ts := newTokenServer(t, "basic")
	conn := connection(t, "books", "qbo", ts)
	m1 := e.manager(t, e.db.Pool, e.kp, nil)
	m2 := e.manager(t, e.secondPool(t), e.kp, nil)
	if err := m2.Register(conn); err != nil {
		t.Fatal(err)
	}
	state := authorizeState(t, m1, conn)
	const n = 8
	for i := range n {
		ts.codes[fmt.Sprintf("CODE-%d", i)] = true
	}
	var ok, used atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			m := m1
			if i%2 == 1 {
				m = m2
			}
			rec := callback(m, url.Values{"state": {state}, "code": {fmt.Sprintf("CODE-%d", i)}, "realmId": {realm}})
			switch {
			case rec.Code == http.StatusOK:
				ok.Add(1)
			case rec.Code == http.StatusBadRequest && strings.Contains(rec.Body.String(), "already used"):
				used.Add(1)
			default:
				t.Errorf("callback %d: %d %s", i, rec.Code, rec.Body)
			}
		}()
	}
	close(start)
	wg.Wait()
	if ok.Load() != 1 || used.Load() != n-1 {
		t.Fatalf("%d callbacks succeeded and %d were refused as used; want 1 and %d", ok.Load(), used.Load(), n-1)
	}
	if _, version := e.storedToken(t, "books"); version != 1 {
		t.Fatalf("credential written %d times", version)
	}
	if a := e.callbackAudits(t, "books"); len(a) != 1 {
		t.Fatalf("%d audit entries", len(a))
	}
	e.assertNoSecrets(t)
}

// A connection without any stored credential is parked durably: the first
// token lookup records reauth_required with a detail that says what to do,
// the error is marked AuthorizationRequired (the request was never sent),
// and storing a credential makes the connection active again in the same
// transaction.
func TestMissingCredentialParksConnection(t *testing.T) {
	e := newEnv(t)
	ts := newTokenServer(t, "basic")
	ctx := context.Background()
	for _, tc := range []struct {
		id, kind string
		token    oauth.Token
	}{
		{"books", "qbo", oauth.Token{AccessToken: "AT-SECRET-I", RefreshToken: "RT-SECRET-0", Expiry: e.clk.Now().Add(time.Hour)}},
		{"tasks", "clickup", oauth.Token{AccessToken: "AT-SECRET-I"}},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			conn := connection(t, tc.id, tc.kind, ts)
			m := e.manager(t, e.db.Pool, e.kp, nil)
			src, err := m.TokenSource(conn)
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 2; i++ {
				_, err := src.Token(ctx)
				if !connector.IsAuthorizationRequired(err) || classOf(err) != connector.ClassAuth {
					t.Fatalf("lookup %d: want an AuthorizationRequired Auth error, got %v", i, err)
				}
			}
			st, err := m.Status(ctx, tc.id)
			if err != nil || st.State != oauth.StateReauthRequired || !strings.Contains(st.StateDetail, "no credential stored") ||
				!strings.Contains(st.StateDetail, "conduitctl auth url") || !strings.Contains(st.StateDetail, "conduitctl auth import-token") {
				t.Fatalf("status after a lookup without credential: %+v %v", st, err)
			}
			if err := m.Import(ctx, conn, tc.token); err != nil {
				t.Fatal(err)
			}
			if got := e.state(t, tc.id); got != oauth.StateActive {
				t.Fatalf("state after import %q, want active", got)
			}
			if tok, err := src.Token(ctx); err != nil || tok != "AT-SECRET-I" {
				t.Fatalf("token after import: %q %v", tok, err)
			}
		})
	}
	if ts.refreshes.Load() != 0 {
		t.Fatalf("refreshes %d: nothing to refresh without a credential", ts.refreshes.Load())
	}
	e.assertNoSecrets(t)
}

// MarkMissingCredentials records reauth_required at startup for every
// registered connection without a credential, so the state is visible
// before any component asks for a token, and leaves authorized and
// disabled connections alone.
func TestMarkMissingCredentials(t *testing.T) {
	e := newEnv(t)
	ts := newTokenServer(t, "basic")
	ctx := context.Background()
	books := connection(t, "books", "qbo", ts)
	crm := connection(t, "crm", "hubspot", ts)
	off := connection(t, "off", "qbo", ts)
	m := e.manager(t, e.db.Pool, e.kp, nil)
	e.seed(t, m, books)
	for _, c := range []config.Connection{crm, off} {
		if err := m.Register(c); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.db.Pool.Exec(ctx, `INSERT INTO conduit.connections (id, tenant_id, kind, state, state_detail) VALUES ('off', 'example', 'qbo', 'disabled', 'by operator')`); err != nil {
		t.Fatal(err)
	}
	parked, err := m.MarkMissingCredentials(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(parked) != 1 || parked[0] != "crm" {
		t.Fatalf("parked %v, want [crm]", parked)
	}
	if e.state(t, "books") != oauth.StateActive || e.state(t, "crm") != oauth.StateReauthRequired || e.state(t, "off") != oauth.StateDisabled {
		t.Fatalf("states books=%s crm=%s off=%s", e.state(t, "books"), e.state(t, "crm"), e.state(t, "off"))
	}
	if again, err := m.MarkMissingCredentials(ctx); err != nil || len(again) != 0 {
		t.Fatalf("second run parked %v %v, want nothing new", again, err)
	}
}
