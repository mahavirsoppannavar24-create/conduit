package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connstate"
	"github.com/conduitsync/conduit/internal/oauth"
	"github.com/conduitsync/conduit/internal/secrets"
	"github.com/conduitsync/conduit/internal/store"
)

// oauthManager builds the credential manager over the database and the
// configured key provider. Every OAuth connection of the configuration is
// registered.
func (c *ctl) oauthManager(ctx context.Context) (*oauth.Manager, *config.Config, error) {
	st, err := c.open(ctx)
	if err != nil {
		return nil, nil, err
	}
	_ = st
	cfg, err := c.config()
	if err != nil {
		return nil, nil, err
	}
	if cfg.Secrets.Local.Current == "" {
		return nil, nil, errors.New("secrets.local is not configured; stored credentials are encrypted under a key from it")
	}
	kp, err := secrets.NewLocalKeyProvider(cfg.Secrets.Local)
	if err != nil {
		return nil, nil, err
	}
	var conns []config.Connection
	for _, cn := range cfg.Connections() {
		if cn.Auth.Type == "oauth2" {
			conns = append(conns, *cn)
		}
	}
	m, err := oauth.NewManager(c.pool, kp, &http.Client{Timeout: 45 * time.Second}, clock.Real{}, oauth.Options{
		PublicBaseURL: cfg.HTTP.PublicBaseURL, Connections: conns})
	if err != nil {
		return nil, nil, err
	}
	return m, cfg, nil
}

// oauthConnection finds a connection that uses OAuth.
func oauthConnection(cfg *config.Config, id string) (config.Connection, error) {
	cn, ok := cfg.Connection(id)
	if !ok {
		return config.Connection{}, fmt.Errorf("connection %q is not in the configuration", id)
	}
	if cn.Auth.Type != "oauth2" {
		return config.Connection{}, fmt.Errorf("connection %q does not use OAuth (auth.type is %q)", id, cn.Auth.Type)
	}
	return *cn, nil
}

func cmdAuthURL(ctx context.Context, c *ctl, args []string) error {
	fs := c.flags("auth url")
	id := fs.String("connection", "", "connection id")
	pos, err := c.parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 0 || *id == "" {
		return usagef("auth url needs --connection")
	}
	m, cfg, err := c.oauthManager(ctx)
	if err != nil {
		return err
	}
	conn, err := oauthConnection(cfg, *id)
	if err != nil {
		return err
	}
	u, err := m.AuthorizeURL(ctx, conn)
	if err != nil {
		return err
	}
	return c.emit(map[string]string{"connection": *id, "url": u}, func(w io.Writer) {
		fmt.Fprintln(w, "Open this URL in a browser as a user who may authorize the connection. The grant completes at conduitd's /oauth/callback, which must be reachable at http.public_base_url.")
		fmt.Fprintln(w, u)
	})
}

func cmdAuthImportToken(ctx context.Context, c *ctl, args []string) error {
	fs := c.flags("auth import-token")
	id := fs.String("connection", "", "connection id")
	file := fs.String("file", "", "token document (JSON: access_token, refresh_token, expiry, extra), or - for standard input; "+
		"include extra.hub_id (HubSpot) or extra.realm_id (QuickBooks) so that the account is checked against the connection's settings at import")
	pos, err := c.parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 0 || *id == "" || *file == "" {
		return usagef("auth import-token needs --connection and --file")
	}
	raw, err := c.readFile(*file)
	if err != nil {
		return err
	}
	var tok oauth.Token
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&tok); err != nil {
		// The error text names fields, never values.
		return fmt.Errorf("token document: %w", err)
	}
	m, cfg, err := c.oauthManager(ctx)
	if err != nil {
		return err
	}
	conn, err := oauthConnection(cfg, *id)
	if err != nil {
		return err
	}
	if err := m.Import(ctx, conn, tok); err != nil {
		return err
	}
	// The audit entry records that a credential was replaced and by whom,
	// never the credential.
	detail, _ := json.Marshal(map[string]any{"kind": conn.Kind, "has_refresh_token": tok.RefreshToken != "", "expiry": tok.Expiry})
	if err := c.st.Audit(ctx, store.AuditEntry{Actor: c.actor(), Action: "auth.import_token", Target: *id, Detail: detail}); err != nil {
		return fmt.Errorf("the token was imported, but recording the audit entry failed: %w", err)
	}
	return c.emit(resultView{Action: "auth.import_token", ID: *id}, func(w io.Writer) {
		fmt.Fprintf(w, "imported credentials for %s\n", *id)
	})
}

type authStatusView struct {
	Connection       string    `json:"connection"`
	Kind             string    `json:"kind"`
	State            string    `json:"state"`
	StateDetail      string    `json:"state_detail,omitempty"`
	Action           string    `json:"action,omitempty"`
	HasCredential    bool      `json:"has_credential"`
	KeyID            string    `json:"key_id,omitempty"`
	Version          int64     `json:"version"`
	AccessExpiresAt  time.Time `json:"access_expires_at,omitzero"`
	RefreshExpiresAt time.Time `json:"refresh_expires_at,omitzero"`
	UpdatedAt        time.Time `json:"updated_at,omitzero"`
}

func cmdAuthStatus(ctx context.Context, c *ctl, args []string) error {
	fs := c.flags("auth status")
	id := fs.String("connection", "", "only this connection")
	pos, err := c.parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return usagef("auth status takes no arguments")
	}
	m, cfg, err := c.oauthManager(ctx)
	if err != nil {
		return err
	}
	var ids []string
	if *id != "" {
		if _, err := oauthConnection(cfg, *id); err != nil {
			return err
		}
		ids = []string{*id}
	} else {
		for _, cn := range cfg.Connections() {
			if cn.Auth.Type == "oauth2" {
				ids = append(ids, cn.ID)
			}
		}
	}
	views := []authStatusView{}
	for _, cid := range ids {
		s, err := m.Status(ctx, cid)
		if err != nil {
			return err
		}
		v := authStatusView{Connection: s.ConnectionID, Kind: s.Kind, State: s.State, StateDetail: s.StateDetail,
			HasCredential: s.HasCredential, KeyID: s.KeyID, Version: s.Version, AccessExpiresAt: s.AccessExpiresAt,
			RefreshExpiresAt: s.RefreshExpiresAt, UpdatedAt: s.UpdatedAt}
		if s.State == oauth.StateReauthRequired {
			v.Action = connstate.Action(s.ConnectionID, true)
		}
		views = append(views, v)
	}
	now := c.now()
	return c.emit(views, func(w io.Writer) {
		tw := table(w)
		row(tw, "CONNECTION", "KIND", "STATE", "CREDENTIAL", "KEY", "ACCESS EXPIRES", "REFRESH EXPIRES")
		for _, v := range views {
			cred := "none"
			if v.HasCredential {
				cred = fmt.Sprintf("v%d", v.Version)
			}
			row(tw, v.Connection, v.Kind, v.State, cred, orDash(v.KeyID), expiry(now, v.AccessExpiresAt), expiry(now, v.RefreshExpiresAt))
		}
		tw.Flush()
		for _, v := range views {
			if v.StateDetail != "" {
				fmt.Fprintf(w, "%s: %s\n", v.Connection, v.StateDetail)
			}
			if v.Action != "" {
				fmt.Fprintf(w, "%s: its work is paused until then; %s\n", v.Connection, v.Action)
			}
		}
		if len(views) == 0 {
			fmt.Fprintln(w, "no OAuth connections are configured")
		}
	})
}

func expiry(now, t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	if t.Before(now) {
		return ts(t) + " (expired)"
	}
	return ts(t)
}

func cmdSecretsRewrap(ctx context.Context, c *ctl, args []string) error {
	fs := c.flags("secrets rewrap")
	pos, err := c.parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return usagef("secrets rewrap takes no arguments")
	}
	m, cfg, err := c.oauthManager(ctx)
	if err != nil {
		return err
	}
	n, rerr := m.Rewrap(ctx)
	// Record what happened even when it was partial: some credentials may
	// have been re-encrypted before the failure.
	if n > 0 || rerr == nil {
		detail, _ := json.Marshal(map[string]any{"rewrapped": n, "key": cfg.Secrets.Local.Current, "complete": rerr == nil})
		if aerr := c.st.Audit(ctx, store.AuditEntry{Actor: c.actor(), Action: "secrets.rewrap", Target: "credentials", Detail: detail}); aerr != nil {
			rerr = errors.Join(rerr, fmt.Errorf("recording the audit entry: %w", aerr))
		}
	}
	if rerr != nil {
		return fmt.Errorf("rewrapped %d credential(s) before failing: %w", n, rerr)
	}
	return c.emit(map[string]any{"action": "secrets.rewrap", "rewrapped": n, "key": cfg.Secrets.Local.Current}, func(w io.Writer) {
		fmt.Fprintf(w, "re-encrypted %d credential(s) under key %s\n", n, cfg.Secrets.Local.Current)
	})
}
