package oauth

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/conduitsync/conduit/internal/config"
)

const statePurpose = "oauth-state"

// AuthorizeURL returns the provider authorization URL for conn. The state
// parameter is base64url(connection|expiry|nonce|HMAC-SHA256) keyed by
// kp.DeriveKey("oauth-state"). It is valid for 15 minutes and for one
// completed authorization (CallbackHandler).
func (m *Manager) AuthorizeURL(ctx context.Context, conn config.Connection) (string, error) {
	p, err := providerFor(conn)
	if err != nil {
		return "", err
	}
	redirect, err := m.redirectURI()
	if err != nil {
		return "", err
	}
	clientID, err := conn.Auth.ClientID.Value()
	if err != nil {
		return "", fmt.Errorf("oauth: connection %s: auth.client_id: %w", conn.ID, err)
	}
	// The account the grant must belong to is checked at the callback; a
	// connection without it configured cannot be verified, so no flow starts.
	if key := accountSetting(conn.Kind); key != "" {
		if _, err := settingString(conn, key); err != nil {
			return "", err
		}
	}
	state, err := m.newState(ctx, conn.ID)
	if err != nil {
		return "", err
	}
	u, err := url.Parse(p.authorizeURL)
	if err != nil {
		return "", fmt.Errorf("oauth: authorize URL: %w", err)
	}
	q := u.Query()
	q.Set("client_id", clientID)
	q.Set("redirect_uri", redirect)
	q.Set("state", state)
	if p.sendScope {
		scopes, err := p.scopes(conn)
		if err != nil {
			return "", err
		}
		q.Set("scope", strings.Join(scopes, " "))
	}
	if p.sendResponseType {
		q.Set("response_type", "code")
	}
	u.RawQuery = q.Encode()
	if err := m.Register(conn); err != nil {
		return "", err
	}
	return u.String(), nil
}

func (m *Manager) redirectURI() (string, error) {
	if m.o.PublicBaseURL == "" {
		return "", errors.New("oauth: http.public_base_url is required for the authorization flow")
	}
	return m.o.PublicBaseURL + CallbackPath, nil
}

func (m *Manager) newState(ctx context.Context, connID string) (string, error) {
	key, err := m.kp.DeriveKey(ctx, statePurpose)
	if err != nil {
		return "", fmt.Errorf("oauth: state key: %w", err)
	}
	defer clear(key)
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		return "", fmt.Errorf("oauth: state nonce: %w", err)
	}
	payload := connID + "|" + strconv.FormatInt(m.clk.Now().Add(stateTTL).Unix(), 10) + "|" + hex.EncodeToString(nonce)
	return base64.RawURLEncoding.EncodeToString([]byte(payload + "|" + hex.EncodeToString(stateMAC(key, payload)))), nil
}

func stateMAC(key []byte, payload string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(payload))
	return h.Sum(nil)
}

// errBadState is deliberately unspecific towards the client.
var errBadState = errors.New("oauth: invalid or expired state")

// errStateUsed: the state already completed an authorization. Its text is
// shown to the browser.
var errStateUsed = errors.New("this authorization state was already used; start the authorization again (conduitctl auth url)")

// verifyState returns the connection id and nonce carried by a valid,
// unexpired state. Validity is necessary but not sufficient: the state is
// single-use, which the callback enforces against the audit log (see
// consumeState in store).
func (m *Manager) verifyState(ctx context.Context, state string) (connID, nonce string, err error) {
	raw, err := base64.RawURLEncoding.DecodeString(state)
	if err != nil || len(raw) > 512 {
		return "", "", errBadState
	}
	s := string(raw)
	i := strings.LastIndexByte(s, '|')
	if i < 0 {
		return "", "", errBadState
	}
	payload, macHex := s[:i], s[i+1:]
	mac, err := hex.DecodeString(macHex)
	if err != nil {
		return "", "", errBadState
	}
	key, err := m.kp.DeriveKey(ctx, statePurpose)
	if err != nil {
		return "", "", fmt.Errorf("oauth: state key: %w", err)
	}
	defer clear(key)
	if !hmac.Equal(mac, stateMAC(key, payload)) {
		return "", "", errBadState
	}
	parts := strings.Split(payload, "|")
	if len(parts) != 3 || parts[0] == "" || len(parts[2]) != 32 {
		return "", "", errBadState
	}
	exp, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return "", "", errBadState
	}
	now := m.clk.Now()
	expiry := time.Unix(exp, 0)
	if !now.Before(expiry) || expiry.Sub(now) > stateTTL+time.Minute {
		return "", "", errBadState
	}
	return parts[0], parts[2], nil
}

// accountSetting names the connection setting that identifies the provider
// account a grant must belong to, or "" when the kind has none.
//
// Both providers let the consenting user pick the account on their consent
// screen (Intuit's company picker, HubSpot's account selector). HubSpot API
// paths carry no account id, so the token alone selects the account and a
// grant for the wrong one would silently read from and write into another
// CRM. QuickBooks paths carry the realm, but a grant for another company
// would leave a connection that looks authorized and fails every call. Both
// are refused before anything is stored.
func accountSetting(kind string) string {
	switch kind {
	case "qbo":
		return "realm_id"
	case "hubspot":
		return "portal_id"
	}
	return ""
}

// sameAccount compares provider account ids. Both are decimal integers for
// the providers above; comparing numerically tolerates a JSON number that was
// rendered differently from the configured string (leading zeros).
func sameAccount(a, b string) bool {
	a, b = strings.TrimSpace(a), strings.TrimSpace(b)
	x, errA := strconv.ParseUint(a, 10, 64)
	y, errB := strconv.ParseUint(b, 10, 64)
	if errA == nil && errB == nil {
		return x == y
	}
	return a != "" && a == b
}

// CallbackHandler serves GET /oauth/callback. In order, it:
//
//  1. verifies the signed state and that it has not been used before;
//  2. for QuickBooks, refuses a realmId other than settings.realm_id before
//     the code is exchanged;
//  3. exchanges the code;
//  4. for HubSpot, refuses a grant whose hub_id (from the token response, or
//     from token introspection when absent) is not settings.portal_id;
//  5. in one transaction: consumes the state, stores the credential
//     encrypted, marks the connection active and writes an oauth.callback
//     audit_log entry.
//
// Responses are plain text and never contain codes or tokens.
//
// The state cannot be bound to the browser that started the flow: the
// authorization URL is printed by conduitctl and the callback is served by
// conduitd, so there is no shared session or cookie. A state seen by someone
// else (the URL is pasted into tickets, kept in browser history) is
// therefore usable by them until it is consumed or expires. Single use limits
// that to one grant per state, the account checks keep that grant inside the
// configured account, and the audit entry (with the replaced credential
// version) makes any replacement visible.
func (m *Manager) CallbackHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*m.o.RefreshTimeout+10*time.Second)
		defer cancel()
		q := r.URL.Query()
		connID, nonce, err := m.verifyState(ctx, q.Get("state"))
		if err != nil {
			m.log.Warn("oauth callback rejected", "reason", "state")
			http.Error(w, "invalid or expired authorization state; start the authorization again", http.StatusBadRequest)
			return
		}
		conn, p, ok := m.registered(connID)
		if !ok {
			m.log.Warn("oauth callback for unregistered connection", "connection", connID)
			http.Error(w, "connection is not configured for OAuth in this process", http.StatusNotFound)
			return
		}
		// Cheap early refusal of a replayed state, so a second code is not even
		// exchanged. The authoritative check runs again under the connection
		// row lock in store, which closes the race between two concurrent
		// callbacks carrying the same state.
		used, err := m.stateUsed(ctx, m.pool, connID, nonce)
		if err != nil {
			m.log.Error("oauth callback: state lookup failed", "connection", connID, "error", err)
			http.Error(w, "authorization state could not be checked; retry", http.StatusServiceUnavailable)
			return
		}
		if used {
			m.log.Warn("oauth callback rejected: state already used", "connection", connID, "remote_addr", r.RemoteAddr)
			http.Error(w, errStateUsed.Error(), http.StatusBadRequest)
			return
		}
		if e := q.Get("error"); e != "" {
			m.log.Warn("oauth authorization not granted", "connection", connID, "error_code", truncate(e, 64))
			http.Error(w, "authorization was not granted: "+truncate(e, 64), http.StatusBadRequest)
			return
		}
		code := q.Get("code")
		if code == "" {
			http.Error(w, "missing authorization code", http.StatusBadRequest)
			return
		}
		var want string
		if key := accountSetting(conn.Kind); key != "" {
			if want, err = settingString(conn, key); err != nil {
				http.Error(w, fmt.Sprintf("connection is missing settings.%s", key), http.StatusInternalServerError)
				return
			}
		}
		var account string
		if conn.Kind == "qbo" {
			account = q.Get("realmId")
			// Intuit reports the chosen company on the redirect, so a grant for
			// another company is refused without exchanging the code.
			if !sameAccount(account, want) {
				m.log.Warn("oauth callback realm mismatch", "connection", connID, "realm", truncate(account, 32), "expected", want)
				http.Error(w, fmt.Sprintf("authorized company %q does not match settings.realm_id %q of connection %s", truncate(account, 32), want, connID), http.StatusBadRequest)
				return
			}
		}
		redirect, err := m.redirectURI()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		tok, eerr := m.callTokenEndpoint(ctx, conn, p, map[string]string{
			"grant_type":   "authorization_code",
			"code":         code,
			"redirect_uri": redirect,
		})
		if eerr != nil {
			m.log.Error("oauth code exchange failed", "connection", connID, "error", eerr.Error())
			http.Error(w, "code exchange failed: "+eerr.Error(), http.StatusBadGateway)
			return
		}
		switch conn.Kind {
		case "qbo":
			tok.Extra = mergeExtra(tok.Extra, map[string]string{"realm_id": account})
		case "hubspot":
			// HubSpot reports the chosen account only with the token, so the
			// check runs after the exchange; a mismatching grant is dropped.
			hub := tok.Extra["hub_id"]
			if hub == "" {
				if hub, err = m.introspectHubID(ctx, conn, p, tok.AccessToken); err != nil {
					m.log.Error("oauth callback: hub_id could not be resolved", "connection", connID, "error", err)
					http.Error(w, "the HubSpot account of the grant could not be verified ("+err.Error()+"); nothing was stored, retry the authorization", http.StatusBadGateway)
					return
				}
			}
			if !sameAccount(hub, want) {
				m.log.Warn("oauth callback hub_id mismatch; grant discarded", "connection", connID, "hub_id", truncate(hub, 32), "expected", want)
				http.Error(w, fmt.Sprintf("authorized HubSpot account %s does not match settings.portal_id %s of connection %s; nothing was stored. "+
					"Authorize again and choose account %s (uninstall the app from account %s if it was installed there by mistake)",
					truncate(hub, 32), want, connID, want, truncate(hub, 32)), http.StatusBadRequest)
				return
			}
			account = hub
			tok.Extra = mergeExtra(tok.Extra, map[string]string{"hub_id": hub})
		}
		prev, err := m.store(ctx, conn, tok, &callbackRecord{nonce: nonce, account: account, remoteAddr: r.RemoteAddr})
		if errors.Is(err, errStateUsed) {
			m.log.Warn("oauth callback rejected: state already used (concurrent callback)", "connection", connID, "remote_addr", r.RemoteAddr)
			http.Error(w, errStateUsed.Error(), http.StatusBadRequest)
			return
		}
		if err != nil {
			m.log.Error("oauth credential could not be stored", "connection", connID, "error", err)
			http.Error(w, "credential could not be stored; retry the authorization", http.StatusServiceUnavailable)
			return
		}
		m.cacheStored(connID, tok)
		if prev > 0 {
			m.log.Warn("oauth connection re-authorized; existing credential replaced", "connection", connID, "replaced_version", prev, "account", account, "remote_addr", r.RemoteAddr)
		} else {
			m.log.Info("oauth connection authorized", "connection", connID, "account", account)
		}
		fmt.Fprintf(w, "connection %s authorized\n", connID)
	})
}
