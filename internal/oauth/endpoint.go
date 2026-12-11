package oauth

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/conduitsync/conduit/internal/config"
)

// endpointError is a failed token endpoint call. Its message carries the
// provider's OAuth error code and description, never request parameters.
type endpointError struct {
	status       int
	code         string
	description  string
	invalidGrant bool
	// retryable: the provider did not answer conclusively (transport error,
	// 429, 5xx). For a refresh this includes the case where the provider
	// rotated the refresh token but the response was lost; see refresh.
	retryable bool
	err       error
}

func (e *endpointError) Error() string {
	var b strings.Builder
	b.WriteString("token endpoint")
	if e.status != 0 {
		fmt.Fprintf(&b, " HTTP %d", e.status)
	}
	if e.code != "" {
		b.WriteString(" error=" + e.code)
	}
	if e.description != "" {
		b.WriteString(": " + e.description)
	}
	if e.err != nil {
		b.WriteString(": " + e.err.Error())
	}
	return b.String()
}

func (e *endpointError) Unwrap() error { return e.err }

// callTokenEndpoint posts a token request (authorization_code or
// refresh_token grant) with the provider's client authentication style.
func (m *Manager) callTokenEndpoint(ctx context.Context, conn config.Connection, p provider, params map[string]string) (Token, *endpointError) {
	clientID, err := conn.Auth.ClientID.Value()
	if err != nil {
		return Token{}, &endpointError{err: fmt.Errorf("auth.client_id: %w", err)}
	}
	clientSecret, err := conn.Auth.ClientSecret.Value()
	if err != nil {
		return Token{}, &endpointError{err: fmt.Errorf("auth.client_secret: %w", err)}
	}
	var body []byte
	header := http.Header{"Accept": {"application/json"}}
	switch p.clientAuth {
	case clientAuthBasic:
		form := url.Values{}
		for k, v := range params {
			form.Set(k, v)
		}
		body = []byte(form.Encode())
		header.Set("Content-Type", "application/x-www-form-urlencoded")
		header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte(clientID+":"+clientSecret)))
	case clientAuthForm:
		form := url.Values{"client_id": {clientID}, "client_secret": {clientSecret}}
		for k, v := range params {
			form.Set(k, v)
		}
		body = []byte(form.Encode())
		header.Set("Content-Type", "application/x-www-form-urlencoded")
	case clientAuthJSON:
		doc := map[string]string{"client_id": clientID, "client_secret": clientSecret}
		for k, v := range params {
			if k == "grant_type" || k == "redirect_uri" {
				continue // not part of ClickUp's documented body
			}
			doc[k] = v
		}
		if body, err = json.Marshal(doc); err != nil {
			return Token{}, &endpointError{err: err}
		}
		header.Set("Content-Type", "application/json")
	}
	ctx, cancel := context.WithTimeout(ctx, m.o.RefreshTimeout)
	defer cancel()
	// The body carries the refresh token or code (and possibly the client
	// secret); it is cleared once the request has been sent.
	defer clear(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.tokenURL, bytes.NewReader(body))
	if err != nil {
		return Token{}, &endpointError{err: err}
	}
	req.Header = header
	resp, err := m.hc.Do(req)
	if err != nil {
		// The URL in *url.Error carries no credentials: they are in the body
		// or the Authorization header.
		return Token{}, &endpointError{retryable: true, err: err}
	}
	defer resp.Body.Close()
	raw, err := readLimited(resp.Body)
	if err != nil {
		return Token{}, &endpointError{status: resp.StatusCode, retryable: true, err: err}
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		t, err := parseTokenResponse(raw, m.clk.Now())
		if err != nil {
			return Token{}, &endpointError{status: resp.StatusCode, retryable: true, err: err}
		}
		return t, nil
	}
	return Token{}, classifyEndpointError(resp.StatusCode, raw)
}

func classifyEndpointError(status int, raw []byte) *endpointError {
	e := &endpointError{status: status}
	var doc struct {
		Error            string `json:"error"`
		ErrorDescription string `json:"error_description"`
		Status           string `json:"status"`
		Message          string `json:"message"`
	}
	if json.Unmarshal(raw, &doc) == nil {
		e.code = doc.Error
		e.description = doc.ErrorDescription
		if e.description == "" {
			e.description = doc.Message
		}
		if e.code == "" && doc.Status != "" {
			e.code = doc.Status
		}
	}
	e.description = truncate(e.description, 200)
	switch {
	case status == http.StatusTooManyRequests || status >= 500:
		e.retryable = true
	// RFC 6749 section 5.2: the refresh token (or code) is invalid, expired
	// or revoked. HubSpot's legacy status field reports BAD_REFRESH_TOKEN.
	case e.code == "invalid_grant" || e.code == "BAD_REFRESH_TOKEN" || doc.Status == "BAD_REFRESH_TOKEN":
		e.invalidGrant = true
	}
	return e
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}

// parseTokenResponse decodes an RFC 6749 token response plus the provider
// extensions used here (Intuit x_refresh_token_expires_in, HubSpot hub_id
// and scopes array).
func parseTokenResponse(raw []byte, now time.Time) (Token, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var doc map[string]any
	if err := dec.Decode(&doc); err != nil {
		return Token{}, fmt.Errorf("token response is not a JSON object")
	}
	str := func(k string) string {
		switch v := doc[k].(type) {
		case string:
			return v
		case json.Number:
			return v.String()
		}
		return ""
	}
	seconds := func(k string) (int64, error) {
		s := str(k)
		if s == "" {
			return 0, nil
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil || f < 0 {
			return 0, fmt.Errorf("token response field %s is not a number of seconds", k)
		}
		return int64(f), nil
	}
	t := Token{AccessToken: str("access_token"), RefreshToken: str("refresh_token"), TokenType: str("token_type"), Scope: str("scope")}
	if t.AccessToken == "" {
		return Token{}, fmt.Errorf("token response has no access_token")
	}
	if exp, err := seconds("expires_in"); err != nil {
		return Token{}, err
	} else if exp > 0 {
		t.Expiry = now.Add(time.Duration(exp) * time.Second).UTC()
	}
	if exp, err := seconds("x_refresh_token_expires_in"); err != nil {
		return Token{}, err
	} else if exp > 0 {
		t.RefreshExpiry = now.Add(time.Duration(exp) * time.Second).UTC()
	}
	if t.Scope == "" {
		if arr, ok := doc["scopes"].([]any); ok {
			parts := make([]string, 0, len(arr))
			for _, a := range arr {
				if s, ok := a.(string); ok {
					parts = append(parts, s)
				}
			}
			t.Scope = strings.Join(parts, " ")
		}
	}
	if hub := str("hub_id"); hub != "" {
		t.Extra = map[string]string{"hub_id": hub}
	}
	return t, nil
}

// introspectHubID resolves the HubSpot account (hub_id) of an access token
// with HubSpot's token introspection endpoint: POST, form-encoded client_id,
// client_secret, token and token_type_hint; the response carries active and
// hub_id. It is the fallback for a token response without hub_id.
func (m *Manager) introspectHubID(ctx context.Context, conn config.Connection, p provider, accessToken string) (string, error) {
	if p.introspectURL == "" {
		return "", fmt.Errorf("no token introspection endpoint for %s", p.kind)
	}
	clientID, err := conn.Auth.ClientID.Value()
	if err != nil {
		return "", fmt.Errorf("auth.client_id: %w", err)
	}
	clientSecret, err := conn.Auth.ClientSecret.Value()
	if err != nil {
		return "", fmt.Errorf("auth.client_secret: %w", err)
	}
	body := []byte(url.Values{
		"client_id": {clientID}, "client_secret": {clientSecret},
		"token": {accessToken}, "token_type_hint": {"access_token"},
	}.Encode())
	defer clear(body)
	ctx, cancel := context.WithTimeout(ctx, m.o.RefreshTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.introspectURL, bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	resp, err := m.hc.Do(req)
	if err != nil {
		return "", fmt.Errorf("token introspection: %w", err)
	}
	defer resp.Body.Close()
	raw, err := readLimited(resp.Body)
	if err != nil {
		return "", fmt.Errorf("token introspection: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		// HubSpot's error schema: category, correlationId, message.
		var e struct {
			Category string `json:"category"`
			Message  string `json:"message"`
		}
		_ = json.Unmarshal(raw, &e)
		return "", fmt.Errorf("token introspection HTTP %d %s: %s", resp.StatusCode, e.Category, truncate(e.Message, 200))
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var doc struct {
		Active *bool       `json:"active"`
		HubID  json.Number `json:"hub_id"`
	}
	if err := dec.Decode(&doc); err != nil {
		return "", fmt.Errorf("token introspection response is not the documented JSON object")
	}
	if doc.Active == nil || !*doc.Active {
		return "", fmt.Errorf("token introspection reports the new access token as inactive")
	}
	if doc.HubID.String() == "" {
		return "", fmt.Errorf("token introspection response has no hub_id")
	}
	return doc.HubID.String(), nil
}
