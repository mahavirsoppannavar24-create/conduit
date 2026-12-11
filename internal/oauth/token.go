// Package oauth manages provider OAuth credentials: the authorization-code
// flow, encrypted storage in conduit.credentials, and token refresh that is
// safe across processes.
//
// Refresh correctness is the reason this package exists. QuickBooks Online
// rotates refresh tokens: a refresh consumes the stored refresh token and
// returns a new one, and Intuit documents that concurrent exchanges can
// revoke the grant. Two replicas refreshing at the same moment would
// therefore lose the connection. Refreshes are serialised by holding the
// credential row lock (SELECT ... FOR UPDATE) across the provider call, after
// in-process de-duplication with singleflight; every waiter re-reads the row
// after acquiring the lock and reuses a token another process just stored.
// Every transaction that locks both rows locks the connection row first and
// the credential row second, so refreshes and authorizations cannot deadlock.
package oauth

import (
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// Token is the stored credential, serialised as JSON and sealed with
// envelope encryption before it reaches the database.
type Token struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token,omitempty"`
	TokenType    string `json:"token_type,omitempty"`
	// Expiry is when the access token expires; zero means it does not
	// expire (ClickUp).
	Expiry time.Time `json:"expiry,omitzero"`
	// RefreshExpiry is when the refresh token expires (QuickBooks
	// x_refresh_token_expires_in); zero when unknown.
	RefreshExpiry time.Time `json:"refresh_expiry,omitzero"`
	Scope         string    `json:"scope,omitempty"`
	// Extra holds provider account identifiers returned with the grant
	// (realm_id for QuickBooks, hub_id for HubSpot).
	Extra map[string]string `json:"extra,omitempty"`
}

// String never reveals token values; tokens therefore cannot leak through
// fmt verbs in logs or error messages.
func (t Token) String() string {
	return fmt.Sprintf("oauth.Token{type=%q expiry=%s refresh=%t}", t.TokenType, t.Expiry.Format(time.RFC3339), t.RefreshToken != "")
}

// GoString implements fmt.GoStringer with the same redaction.
func (t Token) GoString() string { return t.String() }

// LogValue implements slog.LogValuer with the same redaction.
func (t Token) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("token_type", t.TokenType),
		slog.Time("expiry", t.Expiry),
		slog.Bool("has_refresh_token", t.RefreshToken != ""),
	)
}

// Status describes a connection's authorization state for operators.
type Status struct {
	ConnectionID string
	Kind         string
	// State is connections.state: active, reauth_required or disabled.
	State       string
	StateDetail string
	// HasCredential reports whether a credential row exists.
	HasCredential bool
	KeyID         string
	// Version counts credential writes (exchange, refresh, import, rewrap).
	Version          int64
	AccessExpiresAt  time.Time
	RefreshExpiresAt time.Time
	UpdatedAt        time.Time
}

// ErrUnknownConnection is returned by Status for a connection id that has
// no row in conduit.connections.
var ErrUnknownConnection = errors.New("oauth: unknown connection")

// Connection states written by this package.
const (
	StateActive         = "active"
	StateReauthRequired = "reauth_required"
	StateDisabled       = "disabled"
)
