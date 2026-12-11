package oauth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.yaml.in/yaml/v3"
	"golang.org/x/sync/singleflight"

	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/secrets"
	"github.com/conduitsync/conduit/internal/telemetry"
)

// Options configures a Manager.
type Options struct {
	// PublicBaseURL is the externally visible base URL; the redirect URI is
	// PublicBaseURL + "/oauth/callback" and must be registered with the
	// provider app exactly.
	PublicBaseURL string
	Logger        *slog.Logger
	Metrics       *telemetry.Metrics
	// Connections are registered at construction (see Register).
	Connections []config.Connection
	// LockTimeout bounds the wait for another process's refresh (default 10s).
	LockTimeout time.Duration
	// RefreshTimeout bounds one token endpoint call (default 30s).
	RefreshTimeout time.Duration
	// OnAuthorized, when set, is called after a credential was stored by the
	// authorization callback or Import (the connection is active again), so
	// that this process resumes the connection's work without waiting for
	// its next state refresh.
	OnAuthorized func(connectionID string)
}

// Manager owns OAuth credentials of every OAuth connection.
type Manager struct {
	pool *pgxpool.Pool
	kp   secrets.KeyProvider
	hc   *http.Client
	clk  clock.Clock
	o    Options
	log  *slog.Logger

	sf singleflight.Group

	mu      sync.Mutex
	conns   map[string]config.Connection
	sources map[string]*source

	// beforeCommit runs after a refreshed token was obtained from the
	// provider and written, immediately before COMMIT. Tests set it to model
	// a crash in that window; it is nil in production.
	beforeCommit func(connectionID string) error
}

// skew is how long before expiry an access token is treated as expired, so
// that a token handed to a request does not expire in flight.
const skew = 60 * time.Second

// stateTTL bounds the validity of an authorization request.
const stateTTL = 15 * time.Minute

// CallbackPath is the route of the authorization callback on the public listener.
const CallbackPath = "/oauth/callback"

// NewManager returns a Manager. kp encrypts credentials and signs OAuth state.
func NewManager(pool *pgxpool.Pool, kp secrets.KeyProvider, hc *http.Client, clk clock.Clock, o Options) (*Manager, error) {
	if pool == nil {
		return nil, errors.New("oauth: database pool is required")
	}
	if kp == nil {
		return nil, errors.New("oauth: key provider is required (configure secrets.local)")
	}
	if hc == nil {
		hc = &http.Client{}
	}
	if clk == nil {
		clk = clock.Real{}
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	if o.LockTimeout <= 0 {
		o.LockTimeout = 10 * time.Second
	}
	if o.RefreshTimeout <= 0 {
		o.RefreshTimeout = 30 * time.Second
	}
	o.PublicBaseURL = strings.TrimRight(o.PublicBaseURL, "/")
	m := &Manager{pool: pool, kp: kp, hc: hc, clk: clk, o: o, log: o.Logger,
		conns: map[string]config.Connection{}, sources: map[string]*source{}}
	for _, c := range o.Connections {
		if err := m.Register(c); err != nil {
			return nil, err
		}
	}
	return m, nil
}

// Register makes conn known to the callback handler. TokenSource,
// AuthorizeURL and Import register implicitly. A conduitd process receives
// callbacks for flows started by conduitctl, so the composition registers
// every OAuth connection (directly or through TokenSource) at startup.
func (m *Manager) Register(conn config.Connection) error {
	if _, err := providerFor(conn); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.conns[conn.ID] = conn
	return nil
}

func (m *Manager) registered(id string) (config.Connection, provider, bool) {
	m.mu.Lock()
	conn, ok := m.conns[id]
	m.mu.Unlock()
	if !ok {
		return config.Connection{}, provider{}, false
	}
	p, err := providerFor(conn)
	if err != nil {
		return config.Connection{}, provider{}, false
	}
	return conn, p, true
}

// TokenSource returns the token source of conn. The same source (and cache)
// is returned for repeated calls with the same connection id.
func (m *Manager) TokenSource(conn config.Connection) (connector.TokenSource, error) {
	p, err := providerFor(conn)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.conns[conn.ID] = conn
	if s, ok := m.sources[conn.ID]; ok {
		s.mu.Lock()
		s.conn, s.p = conn, p
		s.mu.Unlock()
		return s, nil
	}
	s := &source{m: m, conn: conn, p: p}
	m.sources[conn.ID] = s
	return s, nil
}

// Import stores a token obtained outside the authorization flow and marks
// the connection active.
//
// Account checks: a QuickBooks token whose realm_id differs from
// settings.realm_id is refused (an absent realm_id is filled in from the
// settings, because QuickBooks API paths name the realm). A HubSpot token
// carrying hub_id is refused unless it equals settings.portal_id. Import does
// not resolve an absent hub_id over the network; such a token is stored as
// presented, without a hub_id, and the HubSpot connector verifies its
// account (account details, portalId) before the first request it makes
// with the token.
func (m *Manager) Import(ctx context.Context, conn config.Connection, t Token) error {
	p, err := providerFor(conn)
	if err != nil {
		return err
	}
	if t.AccessToken == "" {
		return errors.New("oauth: import: access_token is required")
	}
	if p.refreshable && t.RefreshToken == "" {
		return fmt.Errorf("oauth: import: %s access tokens expire; refresh_token is required", p.kind)
	}
	if !p.refreshable && t.RefreshToken != "" {
		return fmt.Errorf("oauth: import: %s does not use refresh tokens", p.kind)
	}
	switch conn.Kind {
	case "qbo":
		want, err := settingString(conn, "realm_id")
		if err != nil {
			return err
		}
		if t.Extra == nil {
			t.Extra = map[string]string{}
		}
		switch got := t.Extra["realm_id"]; {
		case got == "":
			t.Extra["realm_id"] = want
		case !sameAccount(got, want):
			return fmt.Errorf("oauth: import: token realm_id %q does not match settings.realm_id %q", got, want)
		}
	case "hubspot":
		want, err := settingString(conn, "portal_id")
		if err != nil {
			return err
		}
		if got := t.Extra["hub_id"]; got != "" && !sameAccount(got, want) {
			return fmt.Errorf("oauth: import: token hub_id %q does not match settings.portal_id %q", got, want)
		}
	}
	if err := m.Register(conn); err != nil {
		return err
	}
	if _, err := m.store(ctx, conn, t, nil); err != nil {
		return err
	}
	m.cacheStored(conn.ID, t)
	m.log.Info("oauth credential imported", "connection", conn.ID)
	return nil
}

func (m *Manager) cacheStored(connID string, t Token) {
	m.mu.Lock()
	s := m.sources[connID]
	m.mu.Unlock()
	if s != nil {
		s.mu.Lock()
		tt := t
		s.cached = &tt
		s.rejected = ""
		s.mu.Unlock()
	}
}

// callbackRecord is what the authorization callback adds to store: the
// state nonce it consumes and the audit details of the replacement.
type callbackRecord struct {
	nonce      string
	account    string // verified realm_id or hub_id; "" for providers without one
	remoteAddr string
}

// auditActionCallback is the audit_log action of a credential stored by the
// authorization callback. Its rows double as the record of consumed states.
const auditActionCallback = "oauth.callback"

// store seals t and writes it, and marks the connection active, in one
// transaction. It is used by the callback and Import, which replace the
// credential outright; refresh updates under the row lock instead. It
// returns the version of the credential it replaced (0 when there was none).
//
// With cb (the callback), the same transaction consumes the state and writes
// the audit entry. A consumed state is recorded only by that entry, so the
// audit trail and replay protection cannot disagree: a state is used exactly
// when an oauth.callback row names its nonce, and that row exists exactly
// when the credential it describes committed. audit_log is append-only and
// not subject to retention, so a consumed state stays consumed.
func (m *Manager) store(ctx context.Context, conn config.Connection, t Token, cb *callbackRecord) (int64, error) {
	sealed, err := m.seal(ctx, conn.ID, t)
	if err != nil {
		return 0, err
	}
	tx, err := m.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("oauth: store credential: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	// The row normally exists (the store synchronises configured connections);
	// creating it here keeps the credentials foreign key satisfied when an
	// authorization completes first. An operator-disabled connection stays
	// disabled. The upsert also takes the connection row lock, which
	// serialises concurrent callbacks for one connection: the state check
	// below runs in a statement that starts after any earlier holder
	// committed, so under READ COMMITTED it sees that holder's audit row.
	if _, err := tx.Exec(ctx, `
INSERT INTO conduit.connections (id, tenant_id, kind, state, state_detail)
VALUES ($1, $2, $3, 'active', '')
ON CONFLICT (id) DO UPDATE
   SET state = CASE WHEN conduit.connections.state = 'disabled' THEN 'disabled' ELSE 'active' END,
       state_detail = CASE WHEN conduit.connections.state = 'disabled' THEN conduit.connections.state_detail ELSE '' END,
       updated_at = now()`, conn.ID, conn.Tenant, conn.Kind); err != nil {
		return 0, fmt.Errorf("oauth: mark connection active: %w", err)
	}
	if cb != nil {
		used, err := m.stateUsed(ctx, tx, conn.ID, cb.nonce)
		if err != nil {
			return 0, err
		}
		if used {
			return 0, errStateUsed
		}
	}
	var prev int64
	err = tx.QueryRow(ctx, `SELECT version FROM conduit.credentials WHERE connection_id = $1`, conn.ID).Scan(&prev)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("oauth: store credential: %w", err)
	}
	if _, err := tx.Exec(ctx, `
INSERT INTO conduit.credentials (connection_id, key_id, wrapped_key, nonce, ciphertext, version,
                                 access_expires_at, refresh_expires_at, updated_at)
VALUES ($1, $2, $3, $4, $5, 1, $6, $7, now())
ON CONFLICT (connection_id) DO UPDATE
   SET key_id = EXCLUDED.key_id, wrapped_key = EXCLUDED.wrapped_key, nonce = EXCLUDED.nonce,
       ciphertext = EXCLUDED.ciphertext, version = conduit.credentials.version + 1,
       access_expires_at = EXCLUDED.access_expires_at, refresh_expires_at = EXCLUDED.refresh_expires_at,
       updated_at = now()`,
		conn.ID, sealed.KeyID, sealed.WrappedKey, sealed.Nonce, sealed.Ciphertext,
		nullTime(t.Expiry), nullTime(t.RefreshExpiry)); err != nil {
		return 0, fmt.Errorf("oauth: store credential: %w", err)
	}
	if cb != nil {
		// Never token material: the kind, the verified account, the state
		// nonce (already public in the authorization URL), the credential
		// version replaced and the peer address of the callback request.
		detail, err := json.Marshal(map[string]any{
			"kind": conn.Kind, "account": cb.account, "state_nonce": cb.nonce,
			"replaced_version": prev, "has_refresh_token": t.RefreshToken != "",
			"scope": t.Scope, "remote_addr": cb.remoteAddr,
		})
		if err != nil {
			return 0, fmt.Errorf("oauth: audit detail: %w", err)
		}
		if _, err := tx.Exec(ctx, `
INSERT INTO conduit.audit_log (actor, action, target, detail) VALUES ($1, $2, $3, $4::jsonb)`,
			callbackActor, auditActionCallback, conn.ID, string(detail)); err != nil {
			return 0, fmt.Errorf("oauth: audit entry: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("oauth: store credential: %w", err)
	}
	if m.o.OnAuthorized != nil {
		m.o.OnAuthorized(conn.ID)
	}
	return prev, nil
}

// callbackActor is the audit actor of the authorization callback. The
// person who consented is known only to the provider; the audit detail
// carries the peer address of the request.
const callbackActor = "oauth-callback"

// stateUsed reports whether an authorization already completed with the
// state nonce of connection connID.
func (m *Manager) stateUsed(ctx context.Context, q interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}, connID, nonce string) (bool, error) {
	var used bool
	err := q.QueryRow(ctx, `
SELECT EXISTS (SELECT 1 FROM conduit.audit_log
                WHERE action = $1 AND target = $2 AND detail->>'state_nonce' = $3)`,
		auditActionCallback, connID, nonce).Scan(&used)
	if err != nil {
		return false, fmt.Errorf("oauth: state lookup: %w", err)
	}
	return used, nil
}

func (m *Manager) seal(ctx context.Context, connID string, t Token) (secrets.Sealed, error) {
	pt, err := json.Marshal(t)
	if err != nil {
		return secrets.Sealed{}, fmt.Errorf("oauth: encode token: %w", err)
	}
	defer clear(pt)
	s, err := secrets.Seal(ctx, m.kp, pt, aad(connID))
	if err != nil {
		return secrets.Sealed{}, fmt.Errorf("oauth: seal credential: %w", err)
	}
	return s, nil
}

func (m *Manager) open(ctx context.Context, connID string, s secrets.Sealed) (Token, error) {
	pt, err := secrets.Open(ctx, m.kp, s, aad(connID))
	if err != nil {
		return Token{}, fmt.Errorf("oauth: stored credential of %s cannot be decrypted with key %q: %w", connID, s.KeyID, err)
	}
	defer clear(pt)
	var t Token
	if err := json.Unmarshal(pt, &t); err != nil {
		return Token{}, fmt.Errorf("oauth: stored credential of %s is not a token document", connID)
	}
	return t, nil
}

// aad binds a credential ciphertext to its connection: a row copied to
// another connection id does not decrypt.
func aad(connID string) []byte { return []byte(connID) }

func nullTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t.UTC()
}

// Status reports the authorization state of a connection.
func (m *Manager) Status(ctx context.Context, connectionID string) (Status, error) {
	st := Status{ConnectionID: connectionID}
	var keyID *string
	var version *int64
	var acc, ref, upd *time.Time
	err := m.pool.QueryRow(ctx, `
SELECT c.kind, c.state, c.state_detail, cr.key_id, cr.version,
       cr.access_expires_at, cr.refresh_expires_at, cr.updated_at
  FROM conduit.connections c
  LEFT JOIN conduit.credentials cr ON cr.connection_id = c.id
 WHERE c.id = $1`, connectionID).Scan(&st.Kind, &st.State, &st.StateDetail, &keyID, &version, &acc, &ref, &upd)
	if errors.Is(err, pgx.ErrNoRows) {
		return st, fmt.Errorf("%w %q", ErrUnknownConnection, connectionID)
	}
	if err != nil {
		return st, fmt.Errorf("oauth: status: %w", err)
	}
	if keyID != nil {
		st.HasCredential = true
		st.KeyID = *keyID
		st.Version = *version
		if acc != nil {
			st.AccessExpiresAt = *acc
		}
		if ref != nil {
			st.RefreshExpiresAt = *ref
		}
		if upd != nil {
			st.UpdatedAt = *upd
		}
	}
	return st, nil
}

// Rewrap moves every credential's data key to the key provider's current
// key (key rotation). Payloads are not re-encrypted. It returns the number of
// rows rewrapped; rows already under the current key are skipped.
func (m *Manager) Rewrap(ctx context.Context) (int, error) {
	current := m.kp.CurrentKeyID()
	rows, err := m.pool.Query(ctx, `SELECT connection_id FROM conduit.credentials WHERE key_id <> $1 ORDER BY connection_id`, current)
	if err != nil {
		return 0, fmt.Errorf("oauth: rewrap: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, fmt.Errorf("oauth: rewrap: %w", err)
	}
	n := 0
	for _, id := range ids {
		changed, err := m.rewrapOne(ctx, id)
		if err != nil {
			return n, err
		}
		if changed {
			n++
		}
	}
	return n, nil
}

func (m *Manager) rewrapOne(ctx context.Context, id string) (bool, error) {
	tx, err := m.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("oauth: rewrap %s: %w", id, err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if err := m.setLockTimeout(ctx, tx); err != nil {
		return false, err
	}
	var s secrets.Sealed
	err = tx.QueryRow(ctx, `SELECT key_id, wrapped_key, nonce, ciphertext FROM conduit.credentials WHERE connection_id = $1 FOR UPDATE`, id).
		Scan(&s.KeyID, &s.WrappedKey, &s.Nonce, &s.Ciphertext)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("oauth: rewrap %s: %w", id, err)
	}
	out, changed, err := secrets.Rewrap(ctx, m.kp, s)
	if err != nil {
		return false, fmt.Errorf("oauth: rewrap %s (key %q): %w", id, s.KeyID, err)
	}
	if !changed {
		return false, nil
	}
	if _, err := tx.Exec(ctx, `UPDATE conduit.credentials SET key_id = $2, wrapped_key = $3, version = version + 1, updated_at = now() WHERE connection_id = $1`,
		id, out.KeyID, out.WrappedKey); err != nil {
		return false, fmt.Errorf("oauth: rewrap %s: %w", id, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("oauth: rewrap %s: %w", id, err)
	}
	return true, nil
}

func (m *Manager) setLockTimeout(ctx context.Context, tx pgx.Tx) error {
	// SET does not accept bind parameters; the value is an integer we format.
	if _, err := tx.Exec(ctx, fmt.Sprintf("SET LOCAL lock_timeout = '%dms'", m.o.LockTimeout.Milliseconds())); err != nil {
		return fmt.Errorf("oauth: set lock_timeout: %w", err)
	}
	return nil
}

// markReauth records that the grant is no longer usable. Disabled
// connections keep their state.
func markReauth(ctx context.Context, tx pgx.Tx, connID, detail string) error {
	_, err := tx.Exec(ctx, `UPDATE conduit.connections SET state = 'reauth_required', state_detail = $2, updated_at = now() WHERE id = $1 AND state <> 'disabled'`, connID, detail)
	if err != nil {
		return fmt.Errorf("oauth: mark %s reauth_required: %w", connID, err)
	}
	return nil
}

func (m *Manager) metric(connID, outcome string) {
	if m.o.Metrics != nil {
		m.o.Metrics.OAuthRefreshes.WithLabelValues(connID, outcome).Inc()
	}
}

// isLockTimeout reports PostgreSQL lock_not_available (lock_timeout expired).
func isLockTimeout(err error) bool {
	var pe *pgconn.PgError
	return errors.As(err, &pe) && pe.Code == "55P03"
}

// settingString reads one scalar key from a connection's settings without
// decoding the connector's full settings type.
func settingString(conn config.Connection, key string) (string, error) {
	n := conn.Settings
	if n.Kind == yaml.DocumentNode && len(n.Content) == 1 {
		n = *n.Content[0]
	}
	for i := 0; i+1 < len(n.Content); i += 2 {
		if n.Content[i].Value == key {
			if v := strings.TrimSpace(n.Content[i+1].Value); v != "" {
				return v, nil
			}
		}
	}
	return "", fmt.Errorf("oauth: connection %s: settings.%s is required", conn.ID, key)
}

// readLimited reads at most 1 MiB of a token endpoint response.
func readLimited(r io.Reader) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, 1<<20+1))
	if err != nil {
		return nil, err
	}
	if len(b) > 1<<20 {
		return nil, errors.New("token endpoint response exceeds 1 MiB")
	}
	return b, nil
}

// markMissing sets reauth_required with MissingCredentialDetail on an
// active (or not yet recorded) connection, in tx, unless a credential exists.
// The upsert comes first so that the connection row lock is held when the
// credential is checked: an authorization (store) that committed before the
// lock was granted is seen by the check, and one that starts later waits for
// tx. stored reports a credential (tx then holds an uncommitted write and
// must be rolled back); changed reports that the state moved.
func markMissing(ctx context.Context, tx pgx.Tx, conn config.Connection) (changed, stored bool, err error) {
	tag, err := tx.Exec(ctx, `
INSERT INTO conduit.connections (id, tenant_id, kind, state, state_detail)
VALUES ($1, $2, $3, 'reauth_required', $4)
ON CONFLICT (id) DO UPDATE
   SET state = 'reauth_required', state_detail = EXCLUDED.state_detail, updated_at = now()
 WHERE conduit.connections.state = 'active'`, conn.ID, conn.Tenant, conn.Kind, MissingCredentialDetail)
	if err != nil {
		return false, false, fmt.Errorf("oauth: mark %s reauth_required: %w", conn.ID, err)
	}
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM conduit.credentials WHERE connection_id = $1)`, conn.ID).Scan(&stored); err != nil {
		return false, false, fmt.Errorf("oauth: check credential of %s: %w", conn.ID, err)
	}
	return tag.RowsAffected() == 1, stored, nil
}

// MarkMissingCredentials records reauth_required (MissingCredentialDetail)
// for every registered connection that is active but has no stored
// credential, and returns the connections it changed. conduitd calls it at
// startup so that a connection that was never authorized is visible as such
// in status output before any component asks for a token. Connections that
// are disabled or already reauth_required are left alone.
//
// Candidates are found with a plain read first, so that start-up never
// waits for the row lock of an authorized connection (a replica refreshing
// it holds that lock for a whole token-endpoint call). The locked re-check
// in markMissing still decides each candidate. A candidate whose row lock
// is not granted within LockTimeout is skipped and logged: start-up
// continues, and the first token lookup of that connection records the
// state instead.
func (m *Manager) MarkMissingCredentials(ctx context.Context) ([]string, error) {
	m.mu.Lock()
	byID := make(map[string]config.Connection, len(m.conns))
	ids := make([]string, 0, len(m.conns))
	for _, c := range m.conns {
		byID[c.ID] = c
		ids = append(ids, c.ID)
	}
	m.mu.Unlock()
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := m.pool.Query(ctx, `
SELECT x.id FROM unnest($1::text[]) AS x(id)
 WHERE NOT EXISTS (SELECT 1 FROM conduit.credentials cr WHERE cr.connection_id = x.id)
   AND NOT EXISTS (SELECT 1 FROM conduit.connections c WHERE c.id = x.id AND c.state <> 'active')
 ORDER BY x.id`, ids)
	if err != nil {
		return nil, fmt.Errorf("oauth: find connections without credentials: %w", err)
	}
	candidates, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("oauth: find connections without credentials: %w", err)
	}
	var changed []string
	for _, id := range candidates {
		ok, err := m.markMissingOne(ctx, byID[id])
		if isLockTimeout(err) {
			m.log.Info("connection state not recorded at start: another process holds its lock; its first token lookup records it",
				"connection", id)
			continue
		}
		if err != nil {
			return changed, err
		}
		if ok {
			changed = append(changed, id)
		}
	}
	return changed, nil
}

func (m *Manager) markMissingOne(ctx context.Context, conn config.Connection) (bool, error) {
	tx, err := m.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("oauth: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if err := m.setLockTimeout(ctx, tx); err != nil {
		return false, err
	}
	changed, stored, err := markMissing(ctx, tx, conn)
	if err != nil || stored || !changed {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("oauth: commit reauth_required of %s: %w", conn.ID, err)
	}
	return true, nil
}
