package oauth

import (
	"fmt"
	"net"
	"net/url"
	"strings"

	"github.com/conduitsync/conduit/internal/config"
)

// clientAuthStyle is how the client credentials reach the token endpoint.
type clientAuthStyle int

const (
	// clientAuthBasic: "Authorization: Basic base64(client_id:client_secret)"
	// with a form-encoded body (Intuit).
	clientAuthBasic clientAuthStyle = iota
	// clientAuthForm: client_id and client_secret as form fields (HubSpot).
	clientAuthForm
	// clientAuthJSON: client_id, client_secret and code in a JSON body
	// (ClickUp Get Access Token reference).
	clientAuthJSON
)

// provider describes one OAuth authorization server.
type provider struct {
	kind         string
	authorizeURL string
	tokenURL     string
	clientAuth   clientAuthStyle
	// refreshable: access tokens expire and are renewed with a refresh
	// token. ClickUp tokens do not expire and come without one.
	refreshable bool
	// defaultScopes apply when auth.scopes is empty; nil with requireScopes
	// means the operator must configure them.
	defaultScopes    []string
	requireScopes    bool
	sendScope        bool
	sendResponseType bool
	// introspectURL resolves the account of an access token (HubSpot); ""
	// when the provider has no introspection endpoint in use here.
	introspectURL string
}

// providers is the registry by connection kind. Endpoints follow the
// providers' documentation; auth.authorize_url and auth.token_url override
// them (sandbox hosts, future endpoint versions).
var providers = map[string]provider{
	// Intuit: authorization request with client_id, scope, redirect_uri,
	// response_type=code and state; token endpoint with HTTP Basic client
	// credentials. Access tokens last about an hour; refresh tokens rotate.
	"qbo": {
		kind:             "qbo",
		authorizeURL:     "https://appcenter.intuit.com/connect/oauth2",
		tokenURL:         "https://oauth.platform.intuit.com/oauth2/v1/tokens/bearer",
		clientAuth:       clientAuthBasic,
		refreshable:      true,
		defaultScopes:    []string{"com.intuit.quickbooks.accounting"},
		sendScope:        true,
		sendResponseType: true,
	},
	// HubSpot: form-encoded client credentials on the date-versioned token
	// endpoint. Scopes depend on the objects synchronised and must be
	// configured.
	"hubspot": {
		kind:          "hubspot",
		authorizeURL:  "https://app.hubspot.com/oauth/authorize",
		tokenURL:      "https://api.hubapi.com/oauth/2026-03/token",
		clientAuth:    clientAuthForm,
		refreshable:   true,
		requireScopes: true,
		sendScope:     true,
	},
	// ClickUp: authorize at app.clickup.com/api with client_id, redirect_uri
	// and state; tokens currently do not expire and there is no refresh.
	"clickup": {
		kind:         "clickup",
		authorizeURL: "https://app.clickup.com/api",
		tokenURL:     "https://api.clickup.com/api/v2/oauth/token",
		clientAuth:   clientAuthJSON,
		refreshable:  false,
	},
}

// providerFor resolves the provider of conn with configured overrides.
func providerFor(conn config.Connection) (provider, error) {
	p, ok := providers[conn.Kind]
	if !ok {
		return provider{}, fmt.Errorf("oauth: connection %s: kind %q does not support OAuth", conn.ID, conn.Kind)
	}
	if conn.Auth.Type != "oauth2" {
		return provider{}, fmt.Errorf("oauth: connection %s: auth.type is %q, want oauth2", conn.ID, conn.Auth.Type)
	}
	if conn.Auth.ClientID.IsZero() || conn.Auth.ClientSecret.IsZero() {
		return provider{}, fmt.Errorf("oauth: connection %s: auth.client_id and auth.client_secret are required", conn.ID)
	}
	if conn.Auth.AuthorizeURL != "" {
		if err := checkEndpoint(conn.Auth.AuthorizeURL); err != nil {
			return provider{}, fmt.Errorf("oauth: connection %s: auth.authorize_url: %w", conn.ID, err)
		}
		p.authorizeURL = conn.Auth.AuthorizeURL
	}
	if conn.Auth.TokenURL != "" {
		if err := checkEndpoint(conn.Auth.TokenURL); err != nil {
			return provider{}, fmt.Errorf("oauth: connection %s: auth.token_url: %w", conn.ID, err)
		}
		p.tokenURL = conn.Auth.TokenURL
	}
	if p.kind == "hubspot" {
		// HubSpot documents token introspection as a sibling of the token
		// endpoint (POST /oauth/2026-03/token/introspect, and /oauth/v3/token/
		// introspect for v3), so it follows a configured token_url.
		p.introspectURL = strings.TrimRight(p.tokenURL, "/") + "/introspect"
	}
	return p, nil
}

func (p provider) scopes(conn config.Connection) ([]string, error) {
	if len(conn.Auth.Scopes) > 0 {
		return conn.Auth.Scopes, nil
	}
	if p.requireScopes {
		return nil, fmt.Errorf("oauth: connection %s: auth.scopes is required for %s", conn.ID, p.kind)
	}
	return p.defaultScopes, nil
}

// checkEndpoint requires HTTPS, except for loopback hosts (local test servers).
func checkEndpoint(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return fmt.Errorf("%q is not an absolute URL", raw)
	}
	switch u.Scheme {
	case "https":
		return nil
	case "http":
		if ip := net.ParseIP(u.Hostname()); (ip != nil && ip.IsLoopback()) || u.Hostname() == "localhost" {
			return nil
		}
	}
	return fmt.Errorf("%q must use https", raw)
}
