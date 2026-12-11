package oauth_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/oauth"
	"github.com/conduitsync/conduit/internal/secrets"
)

// waitForLockWait blocks until a backend of the test database waits for a
// lock (the statement under test reached the row another transaction holds).
func waitForLockWait(t *testing.T, e *env) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var n int
		if err := e.db.Pool.QueryRow(context.Background(), `
SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no backend waited for a lock")
}

// A ClickUp token rejected by the provider parks the connection only if it
// is still the stored token when the decision is made. An authorization
// that stores a new token concurrently (callback or import in another
// process) must win: the connection stays active, the caller retries with
// the new token, and nothing is parked while a valid credential is stored.
func TestRejectedTokenDoesNotParkAConcurrentlyStoredCredential(t *testing.T) {
	e := newEnv(t)
	ts := newTokenServer(t, "json")
	conn := connection(t, "tasks", "clickup", ts)
	m := e.manager(t, e.db.Pool, e.kp, nil)
	ctx := context.Background()
	if err := m.Import(ctx, conn, oauth.Token{AccessToken: "AT-SECRET-1", TokenType: "bearer"}); err != nil {
		t.Fatal(err)
	}
	src, err := m.TokenSource(conn)
	if err != nil {
		t.Fatal(err)
	}
	if tok, err := src.Token(ctx); err != nil || tok != "AT-SECRET-1" {
		t.Fatalf("%q %v", tok, err)
	}

	// Another process stores AT-SECRET-2 with the writes of the
	// authorization (connection row first, then the credential), and has
	// not committed yet.
	pt, _ := json.Marshal(oauth.Token{AccessToken: "AT-SECRET-2", TokenType: "bearer"})
	sealed, err := secrets.Seal(ctx, e.kp, pt, []byte("tasks"))
	if err != nil {
		t.Fatal(err)
	}
	other := e.secondPool(t)
	tx, err := other.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `UPDATE conduit.connections SET state = 'active', state_detail = '', updated_at = now() WHERE id = 'tasks'`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `UPDATE conduit.credentials SET key_id = $2, wrapped_key = $3, nonce = $4, ciphertext = $5, version = version + 1 WHERE connection_id = $1`,
		"tasks", sealed.KeyID, sealed.WrappedKey, sealed.Nonce, sealed.Ciphertext); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- src.Invalidate(ctx, "AT-SECRET-1") }()
	waitForLockWait(t, e)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var invErr error
	select {
	case invErr = <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("Invalidate did not return")
	}
	if invErr != nil {
		t.Fatalf("Invalidate of a token that was replaced meanwhile: %v", invErr)
	}
	if st := e.state(t, "tasks"); st != oauth.StateActive {
		t.Fatalf("state %s: a rejected old token parked a connection whose new credential was stored", st)
	}
	if tok, _ := e.storedToken(t, "tasks"); tok.AccessToken != "AT-SECRET-2" {
		t.Fatalf("stored %q", tok.AccessToken)
	}
	if tok, err := src.Token(ctx); err != nil || tok != "AT-SECRET-2" {
		t.Fatalf("token after the concurrent authorization: %q %v", tok, err)
	}

	// The current token rejected: parked, as before.
	err = src.Invalidate(ctx, "AT-SECRET-2")
	if !connector.IsAuthorizationRequired(err) || e.state(t, "tasks") != oauth.StateReauthRequired {
		t.Fatalf("rejection of the stored token: %v, state %s", err, e.state(t, "tasks"))
	}
	e.assertNoSecrets(t)
}

// Start-up marking of never-authorized connections must not wait for the
// row lock of a connection that has a credential (another replica may hold
// it for a whole token-endpoint call while refreshing), and a lock timeout
// on a connection without one is not fatal: the first token lookup records
// the state.
func TestMarkMissingCredentialsDoesNotWaitForRefreshLocks(t *testing.T) {
	e := newEnv(t)
	ts := newTokenServer(t, "basic")
	ctx := context.Background()
	books := connection(t, "books", "qbo", ts)
	crm := connection(t, "crm", "hubspot", ts)
	m := e.manager(t, e.db.Pool, e.kp, nil)
	e.seed(t, m, books)
	if err := m.Register(crm); err != nil {
		t.Fatal(err)
	}
	if _, err := e.db.Pool.Exec(ctx, `INSERT INTO conduit.connections (id, tenant_id, kind) VALUES ('crm', 'example', 'hubspot')`); err != nil {
		t.Fatal(err)
	}
	other := e.secondPool(t)
	tx, err := other.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	// The statement refresh uses, held as during a token-endpoint call.
	if _, err := tx.Exec(ctx, `SELECT 1 FROM conduit.connections WHERE id = 'books' FOR NO KEY UPDATE`); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	parked, err := m.MarkMissingCredentials(ctx)
	if err != nil {
		t.Fatalf("MarkMissingCredentials with an authorized connection locked elsewhere: %v", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("MarkMissingCredentials waited %s for the lock of an authorized connection", d)
	}
	if len(parked) != 1 || parked[0] != "crm" || e.state(t, "books") != oauth.StateActive {
		t.Fatalf("parked %v, books %s", parked, e.state(t, "books"))
	}

	// A never-authorized connection whose row is locked: skipped after the
	// lock timeout, not an error.
	if _, err := e.db.Pool.Exec(ctx, `UPDATE conduit.connections SET state = 'active', state_detail = '' WHERE id = 'crm'`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `SELECT 1 FROM conduit.connections WHERE id = 'crm' FOR NO KEY UPDATE`); err != nil {
		t.Fatal(err)
	}
	parked, err = m.MarkMissingCredentials(ctx)
	if err != nil || len(parked) != 0 {
		t.Fatalf("lock timeout at start-up: parked %v, err %v; want it skipped", parked, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if parked, err := m.MarkMissingCredentials(ctx); err != nil || len(parked) != 1 || parked[0] != "crm" {
		t.Fatalf("after the lock was released: %v %v", parked, err)
	}
}
