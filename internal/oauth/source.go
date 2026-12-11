package oauth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/secrets"
)

// source is the connector.TokenSource of one connection.
type source struct {
	m *Manager

	mu   sync.Mutex
	conn config.Connection
	p    provider
	// cached is the last token this process obtained or stored.
	cached *Token
	// rejected is an access token a provider refused (Invalidate). The next
	// refresh does not accept it from the database even if it looks valid.
	rejected string
}

var _ connector.TokenSource = (*source)(nil)

func (s *source) authErr(msg string, err error) error {
	return &connector.Error{Class: connector.ClassAuth, Connection: s.conn.ID, Op: "oauth_token", Message: msg, Err: err}
}

// parkedErr is an Auth error that only an operator can resolve: the
// connection has no usable credential. It is marked AuthorizationRequired so
// that callers park the connection's work instead of retrying on a timer.
func (s *source) parkedErr(msg string) error {
	return &connector.Error{Class: connector.ClassAuth, Connection: s.conn.ID, Op: "oauth_token", Message: msg, AuthorizationRequired: true}
}

// MissingCredentialDetail is the state detail of a connection that was never
// authorized (or whose credential was removed).
const MissingCredentialDetail = "no credential stored; authorize the connection (conduitctl auth url) or import a token (conduitctl auth import-token)"

func (s *source) retryErr(msg string, err error) error {
	return &connector.Error{Class: connector.ClassRetryable, Connection: s.conn.ID, Op: "oauth_token", Message: msg, Err: err}
}

func usable(t *Token, now time.Time) bool {
	return t != nil && t.AccessToken != "" && (t.Expiry.IsZero() || t.Expiry.Add(-skew).After(now))
}

// Token implements connector.TokenSource (ARCHITECTURE 15.2).
func (s *source) Token(ctx context.Context) (string, error) {
	now := s.m.clk.Now()
	s.mu.Lock()
	if usable(s.cached, now) && s.cached.AccessToken != s.rejected {
		tok := s.cached.AccessToken
		s.mu.Unlock()
		return tok, nil
	}
	rejected, conn, p := s.rejected, s.conn, s.p
	s.mu.Unlock()

	if !p.refreshable {
		t, err := s.m.loadStatic(ctx, conn)
		if err != nil {
			return "", err
		}
		s.remember(t)
		return t.AccessToken, nil
	}

	// One refresh per connection and rejected token in this process. The
	// shared call runs on a context detached from the first caller, so a
	// caller giving up does not abort the refresh other callers wait for
	// (and cannot abandon a provider call that already rotated the token).
	key := "refresh:" + conn.ID + ":" + fingerprint(rejected)
	ch := s.m.sf.DoChan(key, func() (any, error) {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.m.o.LockTimeout+s.m.o.RefreshTimeout+5*time.Second)
		defer cancel()
		t, err := s.m.refresh(rctx, conn, p, rejected)
		if err == nil {
			// Cache before the flight ends so that callers arriving between
			// the end of this flight and their own wake-up hit the cache.
			s.remember(t)
		}
		return t, err
	})
	select {
	case r := <-ch:
		if r.Err != nil {
			return "", r.Err
		}
		t := r.Val.(Token)
		s.remember(t)
		return t.AccessToken, nil
	case <-ctx.Done():
		return "", s.retryErr("waiting for token refresh", ctx.Err())
	}
}

func (s *source) remember(t Token) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tt := t
	s.cached = &tt
	if t.AccessToken != s.rejected {
		s.rejected = ""
	}
}

// Invalidate implements connector.TokenSource. For refreshable providers it
// drops the cached token and makes the next Token refresh unless the stored
// token already differs from token (another caller refreshed). For providers
// without refresh (ClickUp) a rejected token can only be replaced by a new
// authorization: the connection moves to reauth_required and the call
// returns an Auth error.
func (s *source) Invalidate(ctx context.Context, token string) error {
	s.mu.Lock()
	if s.cached != nil && s.cached.AccessToken == token {
		s.cached = nil
	}
	conn, p := s.conn, s.p
	if p.refreshable {
		s.rejected = token
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()
	return s.m.invalidateStatic(ctx, conn, token)
}

func fingerprint(token string) string {
	if token == "" {
		return "-"
	}
	h := sha256.Sum256([]byte(token))
	return hex.EncodeToString(h[:8])
}

// refresh is the cross-process critical section of ARCHITECTURE 15.2.
func (m *Manager) refresh(ctx context.Context, conn config.Connection, p provider, rejected string) (Token, error) {
	s := &source{conn: conn}
	tx, err := m.pool.Begin(ctx)
	if err != nil {
		m.metric(conn.ID, "error")
		return Token{}, s.retryErr("begin credential transaction", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.WithoutCancel(ctx))
		}
	}()
	if err := m.setLockTimeout(ctx, tx); err != nil {
		m.metric(conn.ID, "error")
		return Token{}, s.retryErr("", err)
	}
	// Lock order: the connection row first, then the credential row, the
	// order store (callback and import) uses. A refresh that ends in
	// invalid_grant updates the connection row (markReauth); taking the
	// credential row first would deadlock with a concurrent callback that
	// holds the connection row and waits for the credential row. FOR NO KEY
	// UPDATE conflicts with store's upsert and with markReauth's update but
	// not with the key-share locks that foreign keys take. A missing row
	// takes no lock and is reported below as a missing credential.
	if _, err := tx.Exec(ctx, `SELECT 1 FROM conduit.connections WHERE id = $1 FOR NO KEY UPDATE`, conn.ID); err != nil {
		m.metric(conn.ID, "error")
		if isLockTimeout(err) {
			return Token{}, s.retryErr("another process holds the connection lock (authorization or refresh in progress)", err)
		}
		return Token{}, s.retryErr("lock connection", err)
	}
	var sealed secrets.Sealed
	var version int64
	err = tx.QueryRow(ctx, `SELECT key_id, wrapped_key, nonce, ciphertext, version FROM conduit.credentials WHERE connection_id = $1 FOR UPDATE`, conn.ID).
		Scan(&sealed.KeyID, &sealed.WrappedKey, &sealed.Nonce, &sealed.Ciphertext, &version)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		// Nothing to refresh. The connection row is locked (when it exists),
		// so the state read here is current; a connection already parked is
		// not written again.
		if err := checkState(ctx, tx, s); err != nil {
			return Token{}, err
		}
		return Token{}, m.missing(ctx, tx, &committed, s)
	case isLockTimeout(err):
		m.metric(conn.ID, "error")
		return Token{}, s.retryErr("another process holds the credential lock (refresh in progress)", err)
	case err != nil:
		m.metric(conn.ID, "error")
		return Token{}, s.retryErr("read credential", err)
	}
	// The state is read after the lock so that a process that waited behind
	// an invalid_grant does not present the same refresh token again.
	if err := checkState(ctx, tx, s); err != nil {
		return Token{}, err
	}
	stored, err := m.open(ctx, conn.ID, sealed)
	if err != nil {
		m.metric(conn.ID, "error")
		return Token{}, s.authErr("", err)
	}
	now := m.clk.Now()
	// Re-read after the lock: a process that held it before us may have
	// refreshed already. Reuse its token unless it is the one just rejected.
	if usable(&stored, now) && stored.AccessToken != rejected {
		if err := tx.Commit(ctx); err != nil {
			m.metric(conn.ID, "error")
			return Token{}, s.retryErr("commit", err)
		}
		committed = true
		m.metric(conn.ID, "reused")
		return stored, nil
	}
	if stored.RefreshToken == "" {
		return Token{}, m.reauth(ctx, tx, &committed, s, "access token expired or rejected and no refresh token is stored")
	}
	if !stored.RefreshExpiry.IsZero() && !now.Before(stored.RefreshExpiry) {
		return Token{}, m.reauth(ctx, tx, &committed, s, "refresh token expired")
	}

	// The provider call runs while the row lock is held: with rotating
	// refresh tokens a second concurrent refresh would present a token the
	// first one just consumed.
	fresh, eerr := m.callTokenEndpoint(ctx, conn, p, map[string]string{
		"grant_type":    "refresh_token",
		"refresh_token": stored.RefreshToken,
	})
	if eerr != nil {
		switch {
		case eerr.invalidGrant:
			m.metric(conn.ID, "invalid_grant")
			// The connection state change is announced once by the
			// connection state tracker (WARN); this line records the cause.
			m.log.Info("oauth refresh rejected; connection requires re-authorization", "connection", conn.ID, "error_code", eerr.code)
			return Token{}, m.reauth(ctx, tx, &committed, s, "refresh token rejected by the provider (invalid_grant)")
		case eerr.retryable:
			m.metric(conn.ID, "error")
			m.log.Warn("oauth refresh failed; will retry", "connection", conn.ID, "error", eerr.Error())
			return Token{}, s.retryErr("refresh", eerr)
		default:
			// invalid_client, unauthorized_client and similar: configuration
			// errors that re-authorization does not fix. The grant may still be
			// good, so the connection state is left alone.
			m.metric(conn.ID, "error")
			m.log.Error("oauth refresh refused", "connection", conn.ID, "error", eerr.Error())
			return Token{}, s.authErr("refresh refused", eerr)
		}
	}
	if fresh.RefreshToken == "" {
		// Providers that do not rotate may omit it; keep the current one.
		fresh.RefreshToken = stored.RefreshToken
		if fresh.RefreshExpiry.IsZero() {
			fresh.RefreshExpiry = stored.RefreshExpiry
		}
	}
	fresh.Extra = mergeExtra(stored.Extra, fresh.Extra)
	if fresh.Scope == "" {
		fresh.Scope = stored.Scope
	}
	sealedNew, err := m.seal(ctx, conn.ID, fresh)
	if err != nil {
		m.metric(conn.ID, "error")
		m.log.Error("oauth refresh succeeded at the provider but the new token could not be sealed; the rotated refresh token is lost", "connection", conn.ID, "error", err)
		return Token{}, s.retryErr("seal refreshed token", err)
	}
	if _, err := tx.Exec(ctx, `
UPDATE conduit.credentials
   SET key_id = $2, wrapped_key = $3, nonce = $4, ciphertext = $5, version = version + 1,
       access_expires_at = $6, refresh_expires_at = $7, updated_at = now()
 WHERE connection_id = $1`,
		conn.ID, sealedNew.KeyID, sealedNew.WrappedKey, sealedNew.Nonce, sealedNew.Ciphertext,
		nullTime(fresh.Expiry), nullTime(fresh.RefreshExpiry)); err != nil {
		return Token{}, m.lostRotation(conn.ID, s, err)
	}
	if m.beforeCommit != nil {
		if err := m.beforeCommit(conn.ID); err != nil {
			return Token{}, m.lostRotation(conn.ID, s, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return Token{}, m.lostRotation(conn.ID, s, err)
	}
	committed = true
	m.metric(conn.ID, "ok")
	m.log.Info("oauth token refreshed", "connection", conn.ID, "credential_version", version+1, "expiry", fresh.Expiry)
	return fresh, nil
}

// lostRotation handles a failure after the provider issued new tokens but
// before they were committed. The previous refresh token stays stored; for
// providers that rotate, it may already be consumed, in which case the next
// refresh gets invalid_grant and the connection moves to reauth_required.
// Nothing here can make that window smaller than one database commit.
func (m *Manager) lostRotation(connID string, s *source, err error) error {
	m.metric(connID, "error")
	m.log.Error("oauth refresh succeeded at the provider but the new token was not persisted", "connection", connID, "error", err)
	return s.retryErr("persist refreshed token", err)
}

func (m *Manager) reauth(ctx context.Context, tx pgx.Tx, committed *bool, s *source, detail string) error {
	if err := markReauth(ctx, tx, s.conn.ID, detail); err != nil {
		return s.retryErr("", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return s.retryErr("commit reauth_required", err)
	}
	*committed = true
	return s.parkedErr(detail + "; re-authorize the connection")
}

// missing records that the connection has no credential: reauth_required
// with MissingCredentialDetail, in tx. The upsert takes the connection row
// lock (creating the row if the topology was not recorded yet) and the
// credential is checked afterwards, in a statement that sees every
// authorization committed before the lock was granted. If a credential was
// stored meanwhile, nothing is written and the caller retries at once.
func (m *Manager) missing(ctx context.Context, tx pgx.Tx, committed *bool, s *source) error {
	_, stored, err := markMissing(ctx, tx, s.conn)
	if err != nil {
		return s.retryErr("", err)
	}
	if stored {
		return s.retryErr("a credential was stored concurrently; retry", nil)
	}
	if err := tx.Commit(ctx); err != nil {
		return s.retryErr("commit reauth_required", err)
	}
	*committed = true
	return s.parkedErr(MissingCredentialDetail)
}

// checkState refuses to use a grant that is known to be unusable, so a
// revoked grant is not presented to the provider again and again.
func checkState(ctx context.Context, q interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}, s *source) error {
	var state, detail string
	err := q.QueryRow(ctx, `SELECT state, state_detail FROM conduit.connections WHERE id = $1`, s.conn.ID).Scan(&state, &detail)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		// Not recorded yet; the credential lookup decides.
		return nil
	case err != nil:
		return s.retryErr("read connection state", err)
	}
	switch state {
	case StateReauthRequired:
		if detail == "" {
			return s.parkedErr("connection requires authorization")
		}
		return s.parkedErr(fmt.Sprintf("connection requires authorization: %s", detail))
	case StateDisabled:
		return s.authErr("connection is disabled", nil)
	}
	return nil
}

func mergeExtra(old, add map[string]string) map[string]string {
	if len(old) == 0 && len(add) == 0 {
		return nil
	}
	out := make(map[string]string, len(old)+len(add))
	for k, v := range old {
		out[k] = v
	}
	for k, v := range add {
		out[k] = v
	}
	return out
}

// loadStatic reads the stored token of a provider without refresh.
func (m *Manager) loadStatic(ctx context.Context, conn config.Connection) (Token, error) {
	s := &source{conn: conn}
	if err := checkState(ctx, m.pool, s); err != nil {
		return Token{}, err
	}
	var sealed secrets.Sealed
	err := m.pool.QueryRow(ctx, `SELECT key_id, wrapped_key, nonce, ciphertext FROM conduit.credentials WHERE connection_id = $1`, conn.ID).
		Scan(&sealed.KeyID, &sealed.WrappedKey, &sealed.Nonce, &sealed.Ciphertext)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		tx, err := m.pool.Begin(ctx)
		if err != nil {
			return Token{}, s.retryErr("begin", err)
		}
		committed := false
		defer func() {
			if !committed {
				_ = tx.Rollback(context.WithoutCancel(ctx))
			}
		}()
		if err := m.setLockTimeout(ctx, tx); err != nil {
			return Token{}, s.retryErr("", err)
		}
		return Token{}, m.missing(ctx, tx, &committed, s)
	case err != nil:
		return Token{}, s.retryErr("read credential", err)
	}
	t, err := m.open(ctx, conn.ID, sealed)
	if err != nil {
		return Token{}, s.authErr("", err)
	}
	if t.AccessToken == "" {
		return Token{}, s.authErr("stored credential has no access token", nil)
	}
	return t, nil
}

// invalidateStatic marks the connection reauth_required when the rejected
// token is still the stored one. If the credential was replaced meanwhile
// (a new authorization), nothing is written and the caller retries with the
// new token.
//
// The decision is made under the locks store (callback and import) and
// refresh take, in their order: the connection row, then the credential
// row. An authorization that committed before the connection lock was
// granted is seen by the credential read; one that starts later waits for
// this transaction and then sets the connection active again. Comparing
// with a read taken before the lock would let a concurrent authorization
// commit in between and be parked by a rejection of the token it replaced.
func (m *Manager) invalidateStatic(ctx context.Context, conn config.Connection, token string) error {
	s := &source{conn: conn}
	tx, err := m.pool.Begin(ctx)
	if err != nil {
		return s.retryErr("begin credential transaction", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.WithoutCancel(ctx))
		}
	}()
	if err := m.setLockTimeout(ctx, tx); err != nil {
		return s.retryErr("", err)
	}
	if _, err := tx.Exec(ctx, `SELECT 1 FROM conduit.connections WHERE id = $1 FOR NO KEY UPDATE`, conn.ID); err != nil {
		if isLockTimeout(err) {
			return s.retryErr("another process holds the connection lock (authorization in progress)", err)
		}
		return s.retryErr("lock connection", err)
	}
	if err := checkState(ctx, tx, s); err != nil {
		return err
	}
	var sealed secrets.Sealed
	err = tx.QueryRow(ctx, `SELECT key_id, wrapped_key, nonce, ciphertext FROM conduit.credentials WHERE connection_id = $1 FOR UPDATE`, conn.ID).
		Scan(&sealed.KeyID, &sealed.WrappedKey, &sealed.Nonce, &sealed.Ciphertext)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return m.missing(ctx, tx, &committed, s)
	case isLockTimeout(err):
		return s.retryErr("another process holds the credential lock", err)
	case err != nil:
		return s.retryErr("read credential", err)
	}
	stored, err := m.open(ctx, conn.ID, sealed)
	if err != nil {
		return s.authErr("", err)
	}
	if stored.AccessToken != token {
		return nil
	}
	m.log.Info("access token rejected by the provider; connection requires re-authorization", "connection", conn.ID)
	return m.reauth(ctx, tx, &committed, s, "access token rejected by the provider (HTTP 401)")
}
