package oauth

import (
	"context"
	"fmt"

	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
)

// StaticToken returns the TokenSource of a connection with auth.type token
// (HubSpot private app, ClickUp personal token). The value is read from the
// environment on every call, so a rotated secret takes effect when the
// process environment changes. It never touches the credentials table.
func StaticToken(s config.Secret) connector.TokenSource { return staticToken{s: s} }

type staticToken struct{ s config.Secret }

func (t staticToken) Token(context.Context) (string, error) {
	v, err := t.s.Value()
	if err != nil {
		// Nothing was sent, and nothing but an operator supplying the secret
		// changes this: AuthorizationRequired parks the connection's work.
		return "", &connector.Error{Class: connector.ClassUnavailable, Op: "static_token", Message: "auth.token " + t.s.String(),
			AuthorizationRequired: true, Err: err}
	}
	return v, nil
}

// Invalidate reports that the provider rejected the configured token. There
// is nothing to refresh: an operator must replace the secret.
func (t staticToken) Invalidate(context.Context, string) error {
	return &connector.Error{Class: connector.ClassAuth, Op: "static_token",
		Message: fmt.Sprintf("the provider rejected the static token in %s; replace the secret", t.s)}
}
