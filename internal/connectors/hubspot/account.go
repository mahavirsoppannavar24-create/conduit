package hubspot

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connector/httpx"
)

// accountDetailsPath is HubSpot's account information endpoint. It answers
// for the account the bearer token belongs to (OAuth access token or private
// app token alike) and carries that account's id as portalId.
const accountDetailsPath = "/account-info/2026-09/details"

// accountState is the verdict of one account check for one token.
type accountState struct {
	// ok: the token's account is settings.portal_id.
	ok bool
	// err: the token belongs to another account (kept for the token's
	// lifetime: a token never changes accounts), or the account could not
	// be determined (until is set; requests proceed meanwhile, see
	// checkAccount).
	err   error
	until time.Time
}

// ensureAccount verifies that the credential the client is about to send
// belongs to settings.portal_id before any request uses it.
//
// The OAuth callback and token import verify hub_id when they know it, but
// two credentials reach the connector unverified: a token imported without
// hub_id, and a private app access token (auth.type token), which never
// passes through the OAuth manager. Polling, fetching or writing with such a
// token would read another account's records into the pipeline (an origin
// member creates entities from them) and write canonical data into that
// account. The check runs once per distinct token: a refreshed access token
// is checked again with one extra request, which is negligible beside the
// refresh itself.
func (c *Connector) ensureAccount(ctx context.Context) error {
	tok, err := c.tokens.Token(ctx)
	if err != nil {
		return err
	}
	fp := tokenFingerprint(tok)
	c.acctMu.Lock()
	st, seen := c.acctState[fp]
	c.acctMu.Unlock()
	switch {
	case st.ok:
		return nil
	case seen && st.until.IsZero():
		return st.err
	case seen && c.clock.Now().Before(st.until):
		return nil
	}
	_, err, _ = c.acctCheck.Do(fp, func() (any, error) {
		return nil, c.checkAccount(ctx, fp)
	})
	return err
}

// checkAccount reads the account of the current token and records the
// verdict under fp.
//
// A different portalId is definitive and refuses every request made with
// that token (ClassUnavailable with both account ids). A transient failure
// is returned as retryable and not recorded; nothing was sent for the
// caller's request, so a write failing here is never uncertain. A
// definitive refusal of the account endpoint itself (403 or 404: the
// endpoint is not available to this credential) leaves the account
// unverified: the connector logs an error naming the gap and proceeds,
// re-checking after identityRecheck, rather than stopping all
// synchronisation on a check HubSpot does not let it make. 401 keeps its
// class (the credential needs operator action either way).
func (c *Connector) checkAccount(ctx context.Context, fp string) error {
	const op = "account_check"
	resp, err := c.send(ctx, httpx.Request{Op: op, Method: http.MethodGet, URL: c.s.APIBase + accountDetailsPath, Buckets: []string{c.burst}})
	if err != nil {
		var ce *connector.Error
		if errors.As(err, &ce) && (ce.Status == http.StatusForbidden || ce.Status == http.StatusNotFound) {
			c.log.Error("hubspot account of the credential could not be verified; proceeding unverified",
				"status", ce.Status, "error", err, "expected_portal", c.s.PortalID)
			c.acctMu.Lock()
			c.acctState[fp] = accountState{err: err, until: c.clock.Now().Add(identityRecheck)}
			c.acctMu.Unlock()
			return nil
		}
		if connector.ClassOf(err) == connector.ClassUncertain {
			// A read that may have reached HubSpot is still a read: the
			// caller's own request was not sent.
			return &connector.Error{Class: connector.ClassRetryable, Connection: c.id, Op: op,
				Message: "account check failed before the request was sent", Err: err}
		}
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(resp.Body))
	dec.UseNumber()
	var doc struct {
		PortalID json.Number `json:"portalId"`
	}
	if err := dec.Decode(&doc); err != nil || doc.PortalID.String() == "" {
		return &connector.Error{Class: connector.ClassRetryable, Connection: c.id, Op: op,
			Message: "account details response carries no portalId"}
	}
	if got := doc.PortalID.String(); got != c.s.PortalID {
		e := connector.Unavailable(c.id, op, fmt.Sprintf(
			"the credential belongs to HubSpot account %s, not settings.portal_id %s; no request is made with it "+
				"(authorize or import a token of account %s, or correct settings.portal_id)", got, c.s.PortalID, c.s.PortalID))
		c.log.Error("hubspot credential belongs to another account; requests refused", "portal", got, "expected_portal", c.s.PortalID)
		c.acctMu.Lock()
		c.acctState[fp] = accountState{err: e}
		c.acctMu.Unlock()
		return e
	}
	c.acctMu.Lock()
	c.acctState[fp] = accountState{ok: true}
	c.acctMu.Unlock()
	return nil
}

// tokenFingerprint identifies a token in the verdict cache without keeping
// the token itself.
func tokenFingerprint(tok string) string {
	sum := sha256.Sum256([]byte(tok))
	return hex.EncodeToString(sum[:8])
}
