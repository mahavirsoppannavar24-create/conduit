// Package hubspot is the HubSpot CRM connector: batch reads, incremental
// polling through the CRM search API with a keyset cursor, full listing,
// idempotent creates through batch upsert keyed by a unique identity
// property, updates, archiving, and verification of webhook signatures
// (v3; v1 and v2 only when explicitly enabled).
//
// Create idempotency rests on HubSpot's upsert: re-sending the same intent
// upserts the record whose identity property equals the entity id, so an
// uncertain create can be resent safely. That only holds if the property
// enforces unique values, which the connector checks before the first write
// for each object type; writes are refused (ClassUnavailable) until it does.
//
// Every credential is checked against settings.portal_id (account details,
// portalId) before the first request made with it, so a token of another
// HubSpot account never reads or writes through this connection.
package hubspot

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connector/httpx"
	"github.com/conduitsync/conduit/internal/telemetry"
)

// Kind is the connector kind in configuration.
const Kind = "hubspot"

// Documented limits of the CRM APIs used here.
const (
	batchReadMax    = 100  // ids per batch/read request
	searchPageLimit = 200  // maximum "limit" of a search request
	listPageLimit   = 100  // maximum "limit" of a basic list request
	searchBodyMax   = 3000 // characters per search request body
	settleDelay     = 10 * time.Second
	identityRecheck = 5 * time.Minute
)

// Settings is the connection's `settings` block.
type Settings struct {
	// PortalID is the HubSpot account id. It qualifies rate-limit buckets and
	// selects this connection's webhook events: one app has one target URL for
	// every account it is installed in, and events of other portals are
	// skipped (see ParseWebhook).
	PortalID string `yaml:"portal_id"`
	// APIBase defaults to https://api.hubapi.com.
	APIBase string `yaml:"api_base"`
	// APIPathPrefix is the CRM objects path prefix (default /crm/v3/objects).
	APIPathPrefix string `yaml:"api_path_prefix"`
	// AppType selects default burst limits: public (OAuth app installed in the
	// account) or private (static access token). Defaults from auth.type.
	AppType string `yaml:"app_type"`
	// IdentityProperty is the unique text property holding the Conduit
	// entity id on every object type (default conduit_id).
	IdentityProperty string `yaml:"identity_property"`
	// WebhookVersions lists accepted signature versions (default [v3]). v1
	// and v2 carry no timestamp and can be replayed; enable them only for
	// apps that cannot send v3.
	WebhookVersions []string `yaml:"webhook_versions"`
	// Objects maps object types ("companies", "contacts", "deals", custom
	// object type ids such as "2-12345", or names with object_type_id) to
	// what is read.
	Objects map[string]ObjectSettings `yaml:"objects"`
}

// ObjectSettings configures one object type.
type ObjectSettings struct {
	// Properties are read by fetch, poll, list and lookup. The identity and
	// modification properties are always added.
	Properties []string `yaml:"properties"`
	// ModifiedProperty is the property polls filter and sort by. Default:
	// lastmodifieddate for contacts, hs_lastmodifieddate otherwise.
	ModifiedProperty string `yaml:"modified_property"`
	// ObjectTypeID is the HubSpot objectTypeId ("2-12345") of a type that is
	// configured by name, such as a custom object addressed as "p_cars".
	// Generic webhook subscriptions (object.*) identify the object type only
	// by this id, so it is required when webhooks are configured. Types
	// configured by id ("2-12345") and the standard objects need no value.
	ObjectTypeID string `yaml:"object_type_id"`
}

var (
	nameRE   = regexp.MustCompile(`^[A-Za-z0-9_]+$`)
	typeRE   = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)
	typeIDRE = regexp.MustCompile(`^[0-9]+-[0-9]+$`)
	portalRE = regexp.MustCompile(`^[0-9]+$`)
)

type objectConf struct {
	properties []string // read by fetch, search, list and lookup
	modified   string   // filtered and sorted by polls
}

// Connector is a configured HubSpot connection.
type Connector struct {
	id        string
	s         Settings
	objects   map[string]objectConf
	byTypeID  map[string]string // objectTypeId -> configured object type
	caps      connector.Capabilities
	client    *httpx.Client
	clock     clock.Clock
	log       *slog.Logger
	timeout   time.Duration
	poll      *config.Poll
	versions  map[string]bool
	secret    []byte // webhook signing secret (app client secret); nil without webhooks
	tolerance time.Duration
	specs     []connector.BucketSpec
	burst     string
	search    string

	idMu    sync.Mutex
	idState map[string]identityState
	idCheck singleflight.Group

	// tokens is the credential the client sends; account verification is
	// keyed by a fingerprint of the token it verified.
	tokens    connector.TokenSource
	metrics   *telemetry.Metrics
	acctMu    sync.Mutex
	acctState map[string]accountState // token fingerprint -> verdict
	acctCheck singleflight.Group

	pollMu     sync.Mutex
	continuing map[string]bool
}

type identityState struct {
	ok    bool
	err   error
	until time.Time
}

// Compile-time checks of the capability interfaces (ARCHITECTURE 12.2).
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

// New constructs a HubSpot connector. It performs no network I/O; the
// identity-property check runs before the first write of each object type
// (or eagerly through Preflight).
func New(cfg config.Connection, deps connector.Deps) (connector.Connector, error) {
	if cfg.Kind != "" && cfg.Kind != Kind {
		return nil, fmt.Errorf("hubspot: connection %s has kind %q", cfg.ID, cfg.Kind)
	}
	var s Settings
	if err := cfg.DecodeSettings(&s); err != nil {
		return nil, err
	}
	errf := func(f string, a ...any) error {
		return fmt.Errorf("hubspot: connection %s: "+f, append([]any{cfg.ID}, a...)...)
	}
	if !portalRE.MatchString(s.PortalID) {
		return nil, errf("settings.portal_id must be the numeric HubSpot account id")
	}
	if s.APIBase == "" {
		s.APIBase = "https://api.hubapi.com"
	}
	s.APIBase = strings.TrimRight(s.APIBase, "/")
	if err := connector.CheckAPIBase(s.APIBase); err != nil {
		return nil, errf("settings.api_base: %v", err)
	}
	if s.APIPathPrefix == "" {
		s.APIPathPrefix = "/crm/v3/objects"
	}
	s.APIPathPrefix = "/" + strings.Trim(s.APIPathPrefix, "/")
	if s.AppType == "" {
		s.AppType = "private"
		if cfg.Auth.Type == "oauth2" {
			s.AppType = "public"
		}
	}
	if s.AppType != "public" && s.AppType != "private" {
		return nil, errf("settings.app_type must be public or private, not %q", s.AppType)
	}
	if s.IdentityProperty == "" {
		s.IdentityProperty = "conduit_id"
	}
	if !nameRE.MatchString(s.IdentityProperty) {
		return nil, errf("settings.identity_property %q is not a property name", s.IdentityProperty)
	}
	if len(s.WebhookVersions) == 0 {
		s.WebhookVersions = []string{"v3"}
	}
	versions := map[string]bool{}
	for _, v := range s.WebhookVersions {
		if v != "v1" && v != "v2" && v != "v3" {
			return nil, errf("settings.webhook_versions: unknown version %q (v1, v2, v3)", v)
		}
		versions[v] = true
	}
	if len(s.Objects) == 0 {
		return nil, errf("settings.objects must declare at least one object type")
	}
	objects := map[string]objectConf{}
	for typ, o := range s.Objects {
		if !typeRE.MatchString(typ) {
			return nil, errf("settings.objects: invalid object type %q", typ)
		}
		if len(o.Properties) == 0 {
			return nil, errf("settings.objects.%s.properties must not be empty", typ)
		}
		mod := o.ModifiedProperty
		if mod == "" {
			mod = "hs_lastmodifieddate"
			if typ == "contacts" {
				mod = "lastmodifieddate"
			}
		}
		props := append([]string(nil), o.Properties...)
		props = append(props, s.IdentityProperty, mod)
		for _, p := range props {
			if !nameRE.MatchString(p) {
				return nil, errf("settings.objects.%s: invalid property name %q", typ, p)
			}
		}
		props = dedupe(props)
		oc := objectConf{properties: props, modified: mod}
		if n := maxSearchBody(oc); n > searchBodyMax {
			return nil, errf("settings.objects.%s: search request would be %d characters; HubSpot accepts at most %d (read fewer properties)", typ, n, searchBodyMax)
		}
		objects[typ] = oc
	}
	byTypeID := map[string]string{}
	for _, typ := range sortedKeys(s.Objects) {
		id := s.Objects[typ].ObjectTypeID
		if id != "" && !typeIDRE.MatchString(id) {
			return nil, errf("settings.objects.%s.object_type_id %q is not an objectTypeId such as 2-12345", typ, id)
		}
		implied := standardTypeIDs[typ]
		if typeIDRE.MatchString(typ) {
			implied = typ
		}
		switch {
		case implied != "" && id != "" && id != implied:
			return nil, errf("settings.objects.%s.object_type_id %s contradicts the type's id %s", typ, id, implied)
		case implied != "":
			id = implied
		case id == "" && cfg.Webhook != nil:
			return nil, errf("settings.objects.%s.object_type_id is required with webhooks: generic webhook events name object types only by objectTypeId (GET /crm/v3/schemas lists them)", typ)
		}
		if id == "" {
			continue
		}
		if other, dup := byTypeID[id]; dup {
			return nil, errf("settings.objects: %s and %s are the same object type (%s)", other, typ, id)
		}
		byTypeID[id] = typ
	}

	var tokens connector.TokenSource
	switch cfg.Auth.Type {
	case "oauth2":
		if deps.Tokens == nil {
			return nil, errf("auth.type oauth2 requires a token source (OAuth manager not wired)")
		}
		tokens = deps.Tokens
	case "token":
		if deps.Tokens != nil {
			tokens = deps.Tokens
		} else {
			tok, err := cfg.Auth.Token.Value()
			if err != nil {
				return nil, errf("auth.token: %v", err)
			}
			tokens = staticToken(tok)
		}
	default:
		return nil, errf("auth.type must be oauth2 (public app) or token (private app access token), not %q", cfg.Auth.Type)
	}

	var secret []byte
	tolerance := 5 * time.Minute
	if cfg.Webhook != nil {
		v, err := cfg.Webhook.Secret.Value()
		if err != nil {
			return nil, errf("webhook.secret: %v", err)
		}
		secret = []byte(v)
		if cfg.Webhook.Tolerance.D > 0 {
			tolerance = cfg.Webhook.Tolerance.D
		}
	}

	burst := "hubspot:" + s.PortalID + ":burst"
	search := "hubspot:" + s.PortalID + ":search"
	burstSpec := connector.BucketSpec{Key: burst, Capacity: 110, RatePerSec: 11}
	if s.AppType == "private" {
		burstSpec = connector.BucketSpec{Key: burst, Capacity: 100, RatePerSec: 10}
	}
	searchSpec := connector.BucketSpec{Key: search, Capacity: 5, RatePerSec: 5}
	for suffix, rl := range cfg.RateLimits {
		if rl.Capacity <= 0 || rl.RatePerSec <= 0 {
			return nil, errf("rate_limits.%s: capacity and rate_per_sec must be positive", suffix)
		}
		switch suffix {
		case "burst":
			burstSpec.Capacity, burstSpec.RatePerSec = rl.Capacity, rl.RatePerSec
		case "search":
			searchSpec.Capacity, searchSpec.RatePerSec = rl.Capacity, rl.RatePerSec
		default:
			return nil, errf("rate_limits: unknown bucket %q (burst, search)", suffix)
		}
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
		id: cfg.ID, s: s, objects: objects, byTypeID: byTypeID, clock: clk, log: log.With("connection", cfg.ID, "kind", Kind),
		timeout: cfg.RequestTimeout.D, poll: cfg.Poll, versions: versions, secret: secret, tolerance: tolerance,
		specs: []connector.BucketSpec{burstSpec, searchSpec}, burst: burst, search: search,
		idState: map[string]identityState{}, continuing: map[string]bool{},
		tokens: tokens, metrics: deps.Metrics, acctState: map[string]accountState{},
	}
	c.caps = connector.Capabilities{
		Fetch: true, Poll: cfg.Poll != nil, Webhooks: cfg.Webhook != nil, List: true,
		Write: true, Lookup: true, Create: connector.CreateUpsert, IdentityMarker: true,
		DeleteActions: []string{"archive"}, SettleDelay: settleDelay,
	}
	c.client = httpx.New(httpx.Options{
		Connection: cfg.ID, HTTP: deps.HTTP, Limiter: deps.Limiter,
		Auth: httpx.BearerAuth{Tokens: tokens}, Tokens: tokens,
		Clock: clk, Metrics: deps.Metrics, MaxInFlight: cfg.MaxInFlight,
		RateFeedback: c.rateFeedback,
	})
	return c, nil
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

// RateBuckets implements connector.RateLimited. The burst bucket covers every
// request except CRM search, which HubSpot limits separately per account.
func (c *Connector) RateBuckets() []connector.BucketSpec {
	return append([]connector.BucketSpec(nil), c.specs...)
}

// MaxFetchBatch implements connector.Fetcher.
func (c *Connector) MaxFetchBatch() int { return batchReadMax }

func (c *Connector) object(op, typ string) (objectConf, error) {
	o, ok := c.objects[typ]
	if !ok {
		return objectConf{}, connector.Unavailable(c.id, op, fmt.Sprintf("object type %q is not declared in settings.objects", typ))
	}
	return o, nil
}

func (c *Connector) objectsURL(typ string, rest ...string) string {
	u := c.s.APIBase + c.s.APIPathPrefix + "/" + url.PathEscape(typ)
	for _, r := range rest {
		u += "/" + r
	}
	return u
}

func (c *Connector) reqCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	if c.timeout > 0 {
		return context.WithTimeout(ctx, c.timeout)
	}
	return context.WithCancel(ctx)
}

// do sends one request and refines the error classification. The request
// is sent only with a credential whose HubSpot account was verified to be
// settings.portal_id (see ensureAccount).
func (c *Connector) do(ctx context.Context, req httpx.Request) (*httpx.Response, error) {
	if err := c.ensureAccount(ctx); err != nil {
		return nil, err
	}
	return c.send(ctx, req)
}

// send issues one request without the account check.
func (c *Connector) send(ctx context.Context, req httpx.Request) (*httpx.Response, error) {
	ctx, cancel := c.reqCtx(ctx)
	defer cancel()
	resp, err := c.client.Do(ctx, req)
	if err != nil {
		return resp, c.classify(req, resp, err)
	}
	return resp, nil
}

// staticToken is the credential of a private app (auth.type token) when the
// composition supplies no token source. HubSpot cannot refresh it.
type staticToken string

func (t staticToken) Token(context.Context) (string, error) { return string(t), nil }

func (t staticToken) Invalidate(context.Context, string) error {
	return &connector.Error{Class: connector.ClassAuth, Op: "token", Message: "private app access token was rejected"}
}

func dedupe(in []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range in {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
