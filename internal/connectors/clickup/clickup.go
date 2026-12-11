// Package clickup is the ClickUp connector for tasks: per-task reads,
// incremental polling through Filtered Team Tasks with a keyset cursor,
// listing, creates marked with an identity custom field, field-wise updates,
// deletes, and webhook signature verification.
//
// ClickUp offers no idempotent create. A create writes the entity id into a
// text custom field; an uncertain create is resolved by looking that value
// up (Filtered Team Tasks with a custom_fields filter) after a settle delay,
// twice (ARCHITECTURE 11.1). A duplicate task is possible only if the
// filter lags the create by longer than that window; the engine then reports
// an identity dead letter.
package clickup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connector/httpx"
)

// Kind is the connector kind in configuration.
const Kind = "clickup"

// ObjectType is the only object type: ClickUp tasks.
const ObjectType = "task"

const (
	pageSize    = 100 // tasks per page of Filtered Team Tasks and Get Tasks
	settleDelay = 60 * time.Second
)

// Settings is the connection's `settings` block.
type Settings struct {
	// TeamID is the Workspace id (Filtered Team Tasks).
	TeamID string `yaml:"team_id"`
	// ListIDs scope polling, listing, lookups and fetches: a fetched task
	// whose home List and locations are all outside them reads as a tombstone.
	// Creates must target one of them, otherwise a lookup could not find the
	// created task.
	ListIDs []string `yaml:"list_ids"`
	// IdentityFieldID is the UUID of the text custom field holding the
	// Conduit entity id.
	IdentityFieldID string `yaml:"identity_field_id"`
	// RatePerMinute is the plan's per-token limit (100, 1000 or 10000).
	RatePerMinute int `yaml:"rate_per_minute"`
	// IncludeClosed includes closed tasks in polls (default true).
	IncludeClosed *bool `yaml:"include_closed"`
	// APIBase defaults to https://api.clickup.com/api.
	APIBase string `yaml:"api_base"`
	// PollReverse is the initial `reverse` flag sent with order_by=updated
	// (default true, expected to yield ascending order). The connector checks
	// the order of every page and flips the flag if ClickUp sorts the other
	// way; see Poll.
	PollReverse *bool `yaml:"poll_reverse"`
}

var (
	idRE    = regexp.MustCompile(`^[0-9]+$`)
	uuidRE  = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
	fieldRE = regexp.MustCompile(`^custom_fields\[id=([^\]]+)\]\.value$`)
)

// Connector is a configured ClickUp connection.
type Connector struct {
	id            string
	s             Settings
	includeClosed bool
	caps          connector.Capabilities
	client        *httpx.Client
	clock         clock.Clock
	log           *slog.Logger
	timeout       time.Duration
	poll          *config.Poll
	secret        []byte
	spec          connector.BucketSpec
	bucket        string
	lists         map[string]bool

	pollMu     sync.Mutex
	continuing bool
	reverse    bool // current `reverse` flag for order_by=updated
	ascending  bool // a page confirmed that the current flag yields ascending order
	flipped    bool // the flag was flipped after a descending page
}

// Compile-time checks of the capability interfaces (ARCHITECTURE 12.6).
var (
	_ connector.Factory         = New
	_ connector.Connector       = (*Connector)(nil)
	_ connector.Fetcher         = (*Connector)(nil)
	_ connector.Poller          = (*Connector)(nil)
	_ connector.CursorResetter  = (*Connector)(nil)
	_ connector.Lister          = (*Connector)(nil)
	_ connector.Writer          = (*Connector)(nil)
	_ connector.WebhookReceiver = (*Connector)(nil)
	_ connector.RateLimited     = (*Connector)(nil)
)

// New constructs a ClickUp connector. It performs no network I/O.
func New(cfg config.Connection, deps connector.Deps) (connector.Connector, error) {
	if cfg.Kind != "" && cfg.Kind != Kind {
		return nil, fmt.Errorf("clickup: connection %s has kind %q", cfg.ID, cfg.Kind)
	}
	var s Settings
	if err := cfg.DecodeSettings(&s); err != nil {
		return nil, err
	}
	errf := func(f string, a ...any) error {
		return fmt.Errorf("clickup: connection %s: "+f, append([]any{cfg.ID}, a...)...)
	}
	if !idRE.MatchString(s.TeamID) {
		return nil, errf("settings.team_id must be the numeric Workspace id")
	}
	if len(s.ListIDs) == 0 {
		return nil, errf("settings.list_ids must name at least one list")
	}
	lists := map[string]bool{}
	for _, l := range s.ListIDs {
		if !idRE.MatchString(l) {
			return nil, errf("settings.list_ids: %q is not a list id", l)
		}
		if lists[l] {
			return nil, errf("settings.list_ids: %s listed twice", l)
		}
		lists[l] = true
	}
	if !uuidRE.MatchString(s.IdentityFieldID) {
		return nil, errf("settings.identity_field_id must be the UUID of a text custom field")
	}
	if s.RatePerMinute == 0 {
		s.RatePerMinute = 100
	}
	if s.RatePerMinute < 0 {
		return nil, errf("settings.rate_per_minute must be positive")
	}
	includeClosed := true
	if s.IncludeClosed != nil {
		includeClosed = *s.IncludeClosed
	}
	reverse := true
	if s.PollReverse != nil {
		reverse = *s.PollReverse
	}
	if s.APIBase == "" {
		s.APIBase = "https://api.clickup.com/api"
	}
	s.APIBase = strings.TrimRight(s.APIBase, "/")
	if err := connector.CheckAPIBase(s.APIBase); err != nil {
		return nil, errf("settings.api_base: %v", err)
	}

	// Personal tokens are sent as "Authorization: <token>", OAuth access
	// tokens as "Authorization: Bearer <token>" (ClickUp authentication docs).
	var auth httpx.Auth
	var refresh connector.TokenSource
	switch cfg.Auth.Type {
	case "token":
		if deps.Tokens != nil {
			auth = rawTokenAuth{deps.Tokens}
		} else {
			tok, err := cfg.Auth.Token.Value()
			if err != nil {
				return nil, errf("auth.token: %v", err)
			}
			auth = httpx.RawHeaderAuth{Header: "Authorization", Value: tok}
		}
	case "oauth2":
		if deps.Tokens == nil {
			return nil, errf("auth.type oauth2 requires a token source (OAuth manager not wired)")
		}
		auth, refresh = httpx.BearerAuth{Tokens: deps.Tokens}, deps.Tokens
	default:
		return nil, errf("auth.type must be token (personal token) or oauth2, not %q", cfg.Auth.Type)
	}

	var secret []byte
	if cfg.Webhook != nil {
		v, err := cfg.Webhook.Secret.Value()
		if err != nil {
			return nil, errf("webhook.secret: %v", err)
		}
		secret = []byte(v)
	}

	bucket := "clickup:" + rateScope(cfg, s.TeamID) + ":minute"
	spec := connector.BucketSpec{Key: bucket, Capacity: float64(s.RatePerMinute), RatePerSec: float64(s.RatePerMinute) / 60}
	for suffix, rl := range cfg.RateLimits {
		if suffix != "minute" {
			return nil, errf("rate_limits: unknown bucket %q (minute)", suffix)
		}
		if rl.Capacity <= 0 || rl.RatePerSec <= 0 {
			return nil, errf("rate_limits.minute: capacity and rate_per_sec must be positive")
		}
		spec.Capacity, spec.RatePerSec = rl.Capacity, rl.RatePerSec
	}

	clk := deps.Clock
	if clk == nil {
		clk = clock.Real{}
	}
	log := deps.Logger
	if log == nil {
		log = slog.Default()
	}
	c := &Connector{
		id: cfg.ID, s: s, includeClosed: includeClosed, clock: clk, log: log.With("connection", cfg.ID, "kind", Kind),
		timeout: cfg.RequestTimeout.D, poll: cfg.Poll, secret: secret, spec: spec, bucket: bucket, lists: lists,
		reverse: reverse,
	}
	c.caps = connector.Capabilities{
		Fetch: true, Poll: cfg.Poll != nil, Webhooks: cfg.Webhook != nil, List: true,
		Write: true, Lookup: true, Create: connector.CreateLookup, IdentityMarker: true,
		DeleteActions: []string{"delete"}, SettleDelay: settleDelay,
	}
	c.client = httpx.New(httpx.Options{
		Connection: cfg.ID, HTTP: deps.HTTP, Limiter: deps.Limiter, Auth: auth, Tokens: refresh,
		Clock: clk, Metrics: deps.Metrics, MaxInFlight: cfg.MaxInFlight, RateFeedback: c.rateFeedback,
	})
	return c, nil
}

// rawTokenAuth sends a personal token from a token source without a scheme.
type rawTokenAuth struct{ tokens connector.TokenSource }

func (a rawTokenAuth) Apply(ctx context.Context, r *http.Request) (string, error) {
	t, err := a.tokens.Token(ctx)
	if err != nil {
		return "", err
	}
	r.Header.Set("Authorization", t)
	return t, nil
}

// ID implements connector.Connector.
func (c *Connector) ID() string { return c.id }

// Kind implements connector.Connector.
func (c *Connector) Kind() string { return Kind }

// Capabilities implements connector.Connector.
func (c *Connector) Capabilities() connector.Capabilities {
	caps := c.caps
	caps.DeleteActions = append([]string(nil), c.caps.DeleteActions...)
	return caps
}

// RateBuckets implements connector.RateLimited. ClickUp limits requests per
// token per minute, so the bucket is keyed by the token (see rateScope).
func (c *Connector) RateBuckets() []connector.BucketSpec { return []connector.BucketSpec{c.spec} }

// rateScope names the token whose per-minute limit the bucket tracks,
// without revealing it, because bucket keys are stored in the database and
// shown by operator tools:
//
//   - personal token: "tok-" and the first 16 hex digits of its SHA-256, so
//     connections that share a token share one bucket, and connections of
//     one Workspace with different tokens do not throttle each other;
//   - OAuth: "conn-" and the connection id, because every connection holds
//     its own grant and therefore its own access token;
//   - personal token whose value is not available at construction (offline
//     validation, where no request is sent): the Workspace id.
func rateScope(cfg config.Connection, teamID string) string {
	switch cfg.Auth.Type {
	case "oauth2":
		return "conn-" + cfg.ID
	case "token":
		if tok, err := cfg.Auth.Token.Value(); err == nil && tok != "" {
			sum := sha256.Sum256([]byte(tok))
			return "tok-" + hex.EncodeToString(sum[:8])
		}
	}
	return teamID
}

// MaxFetchBatch implements connector.Fetcher: ClickUp reads one task per request.
func (c *Connector) MaxFetchBatch() int { return 1 }

// IdentityPath is the native path of the identity custom field.
func (c *Connector) IdentityPath() string {
	return "custom_fields[id=" + c.s.IdentityFieldID + "].value"
}

func (c *Connector) checkType(op, typ string) error {
	if typ != ObjectType {
		return connector.Unavailable(c.id, op, fmt.Sprintf("object type %q is not supported (task)", typ))
	}
	return nil
}

func (c *Connector) do(ctx context.Context, req httpx.Request) (*httpx.Response, error) {
	if c.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.timeout)
		defer cancel()
	}
	req.Buckets = []string{c.bucket}
	resp, err := c.client.Do(ctx, req)
	if err != nil {
		return resp, c.classify(req, resp, err)
	}
	return resp, nil
}

func (c *Connector) rejected(op, msg string) error {
	return &connector.Error{Class: connector.ClassRejected, Connection: c.id, Op: op, Message: msg}
}
