// Package config loads the engine configuration file (conduit.yaml).
//
// Pipelines and the canonical schema live in separate files referenced from
// here (see internal/mapping and internal/canon). Secrets never appear in
// configuration files: fields of type Secret accept only an environment
// reference of the form ${env:NAME}.
package config

import (
	"bytes"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

// Config is the root of conduit.yaml.
type Config struct {
	Database     Database     `yaml:"database"`
	HTTP         HTTP         `yaml:"http"`
	Admin        Admin        `yaml:"admin"`
	Workers      Workers      `yaml:"workers"`
	Intents      Intents      `yaml:"intents"`
	Backpressure Backpressure `yaml:"backpressure"`
	Retention    Retention    `yaml:"retention"`
	Reconcile    Reconcile    `yaml:"reconcile"`
	Telemetry    Telemetry    `yaml:"telemetry"`
	Secrets      Secrets      `yaml:"secrets"`
	// Schema is the canonical schema file, relative to this file.
	Schema string `yaml:"schema"`
	// Pipelines are glob patterns of pipeline files, relative to this file.
	Pipelines []string `yaml:"pipelines"`
	Tenants   []Tenant `yaml:"tenants"`

	// Dir is the directory of the loaded file; relative paths resolve against it.
	Dir string `yaml:"-"`
}

// Database configures the PostgreSQL substrate.
type Database struct {
	URL Secret `yaml:"url"`
	// MaxConns bounds the pool. Each entity worker, fetch worker, poller and
	// CDC stream holds at most one connection at a time.
	MaxConns int32 `yaml:"max_conns"`
	// StatementTimeout bounds every statement issued by the engine.
	StatementTimeout Duration `yaml:"statement_timeout"`
}

// HTTP configures the public listener (webhook ingress, OAuth callback).
type HTTP struct {
	Listen string `yaml:"listen"`
	// PublicBaseURL is the externally visible base URL. Webhook signature
	// schemes that sign the URL (HubSpot v3) are verified against it.
	PublicBaseURL string   `yaml:"public_base_url"`
	MaxBodyBytes  int64    `yaml:"max_body_bytes"`
	ReadTimeout   Duration `yaml:"read_timeout"`
	// IngestTimeout bounds the durable-capture transaction of one webhook;
	// providers time out deliveries (HubSpot after 5 s).
	IngestTimeout Duration `yaml:"ingest_timeout"`
}

// Admin configures the internal listener (metrics, health, readiness).
type Admin struct {
	Listen string `yaml:"listen"`
}

// Workers sizes the worker pools and leases.
type Workers struct {
	Entity int `yaml:"entity"`
	Fetch  int `yaml:"fetch"`
	// LeaseTTL is the entity, fetch and cursor lease duration. It must exceed
	// the longest connector request timeout plus RenewMargin so that a lease
	// cannot expire while its holder still has a request in flight unless the
	// holder itself is stalled.
	LeaseTTL    Duration `yaml:"lease_ttl"`
	RenewMargin Duration `yaml:"renew_margin"`
	// ClaimBatch is the number of entities claimed per query.
	ClaimBatch int `yaml:"claim_batch"`
	// TurnEvents bounds the events folded per reduce step.
	TurnEvents int `yaml:"turn_events"`
	// LaneParallelism bounds concurrent target writes within one entity turn.
	LaneParallelism int `yaml:"lane_parallelism"`
	// IdlePoll is the longest wait between claim attempts when no
	// notification arrives (LISTEN/NOTIFY is an optimisation only).
	IdlePoll Duration `yaml:"idle_poll"`
}

// Intents tunes the write-intent retry policy.
type Intents struct {
	BackoffBase Duration `yaml:"backoff_base"`
	BackoffMax  Duration `yaml:"backoff_max"`
	// MaxAttempts moves a PLANNED intent that keeps failing retryably to
	// FAILED. UNKNOWN intents are never failed without verification.
	MaxAttempts int `yaml:"max_attempts"`
	// DependencyRecheck is how often an entity whose writes are blocked
	// (held field, missing required value) is re-evaluated.
	DependencyRecheck Duration `yaml:"dependency_recheck"`
}

// Backpressure pauses ingestion when the work queue is saturated.
type Backpressure struct {
	// HighWatermark of due entity work items per tenant at which pollers pause.
	HighWatermark int64 `yaml:"high_watermark"`
	// LowWatermark at which they resume.
	LowWatermark int64 `yaml:"low_watermark"`
	// IngressRejectAt is the due fetch-task backlog per tenant at which the
	// webhook endpoint answers 503 so providers retry later.
	IngressRejectAt int64 `yaml:"ingress_reject_at"`
}

// Retention bounds stored history.
type Retention struct {
	// Events older than this are pruned, except the latest event per record,
	// which replay needs.
	Events Duration `yaml:"events"`
	// Inbox entries (webhook de-duplication) older than this are pruned. Must
	// exceed the longest provider retry horizon (HubSpot: about 24 h).
	Inbox Duration `yaml:"inbox"`
	// Settled intents older than this are pruned.
	Intents Duration `yaml:"intents"`
}

// Reconcile schedules periodic reconciliation.
type Reconcile struct {
	// Interval between scheduled runs per member; zero disables scheduling
	// (runs can still be requested with conduitctl).
	Interval Duration `yaml:"interval"`
	// PageDelay spaces listing requests to leave rate budget for sync traffic.
	PageDelay Duration `yaml:"page_delay"`
}

// Telemetry configures logs, metrics and traces.
type Telemetry struct {
	LogLevel  string `yaml:"log_level"`
	LogFormat string `yaml:"log_format"` // json | text
	// OTLPEndpoint enables trace export over OTLP/HTTP when non-empty.
	OTLPEndpoint string `yaml:"otlp_endpoint"`
	ServiceName  string `yaml:"service_name"`
	// TraceSampleRatio in [0,1].
	TraceSampleRatio float64 `yaml:"trace_sample_ratio"`
}

// Secrets selects the key provider for credential encryption at rest.
type Secrets struct {
	// Provider is "local": key-encryption keys come from environment variables.
	Provider string      `yaml:"provider"`
	Local    LocalSecret `yaml:"local"`
}

// LocalSecret lists key-encryption keys. Current encrypts new data; all
// listed keys can decrypt, which allows rotation.
type LocalSecret struct {
	Current string            `yaml:"current"`
	Keys    map[string]Secret `yaml:"keys"` // key id -> base64 of 32 random bytes
}

// Tenant groups the connections of one customer workspace.
type Tenant struct {
	ID          string       `yaml:"id"`
	Connections []Connection `yaml:"connections"`
}

// Connection is one configured system instance.
type Connection struct {
	ID   string `yaml:"id"`
	Kind string `yaml:"kind"`
	// Tenant is filled from the enclosing tenant.
	Tenant string `yaml:"-"`
	// Settings are connector-specific; see DecodeSettings.
	Settings yaml.Node `yaml:"settings"`
	Auth     Auth      `yaml:"auth"`
	Webhook  *Webhook  `yaml:"webhook"`
	// Poll enables incremental polling; nil disables it.
	Poll *Poll `yaml:"poll"`
	// RateLimits override the connector's default bucket definitions by
	// bucket suffix (the part after the account qualifier).
	RateLimits map[string]RateLimit `yaml:"rate_limits"`
	// MaxInFlight bounds concurrent requests from one process.
	MaxInFlight int `yaml:"max_in_flight"`
	// RequestTimeout bounds one provider request.
	RequestTimeout Duration `yaml:"request_timeout"`
}

// Auth configures connection authentication.
type Auth struct {
	// Type is "oauth2", "token" or "none".
	Type         string   `yaml:"type"`
	ClientID     Secret   `yaml:"client_id"`
	ClientSecret Secret   `yaml:"client_secret"`
	AuthorizeURL string   `yaml:"authorize_url"`
	TokenURL     string   `yaml:"token_url"`
	Scopes       []string `yaml:"scopes"`
	// Token is a static credential (HubSpot private app, ClickUp personal token).
	Token Secret `yaml:"token"`
}

// Webhook configures signed notification ingress.
type Webhook struct {
	// Secret verifies signatures: HubSpot client secret, QuickBooks verifier
	// token, ClickUp webhook secret, Standard Webhooks whsec_ secret.
	Secret Secret `yaml:"secret"`
	// Tolerance bounds the accepted timestamp skew where the scheme has one.
	Tolerance Duration `yaml:"tolerance"`
}

// Poll configures incremental polling.
type Poll struct {
	Interval Duration `yaml:"interval"`
	// Overlap re-reads this much history on every poll, absorbing provider
	// index lag; duplicates are discarded by version.
	Overlap Duration `yaml:"overlap"`
	// Settle keeps the persisted cursor at least this far behind now.
	Settle Duration `yaml:"settle"`
}

// RateLimit overrides one bucket.
type RateLimit struct {
	Capacity   float64 `yaml:"capacity"`
	RatePerSec float64 `yaml:"rate_per_sec"`
}

// SettingsSecrets returns the environment references (${env:NAME} scalars)
// anywhere in the connector settings, such as a PostgreSQL DSN, so that a
// missing variable is reported before any connector is constructed.
func (c *Connection) SettingsSecrets() []Secret {
	var out []Secret
	var walk func(n *yaml.Node)
	walk = func(n *yaml.Node) {
		if n == nil {
			return
		}
		if n.Kind == yaml.ScalarNode {
			if m := secretRE.FindStringSubmatch(n.Value); m != nil {
				out = append(out, Secret{Env: m[1]})
			}
			return
		}
		for _, ch := range n.Content {
			walk(ch)
		}
	}
	walk(&c.Settings)
	return out
}

// DecodeSettings decodes connector settings into v, rejecting unknown keys.
func (c *Connection) DecodeSettings(v any) error {
	if c.Settings.Kind == 0 {
		return nil
	}
	b, err := yaml.Marshal(&c.Settings)
	if err != nil {
		return fmt.Errorf("config: connection %s settings: %w", c.ID, err)
	}
	dec := yaml.NewDecoder(bytes.NewReader(b))
	dec.KnownFields(true)
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("config: connection %s settings: %w", c.ID, err)
	}
	return nil
}

// Connection returns a connection by id.
func (c *Config) Connection(id string) (*Connection, bool) {
	for ti := range c.Tenants {
		for ci := range c.Tenants[ti].Connections {
			if c.Tenants[ti].Connections[ci].ID == id {
				return &c.Tenants[ti].Connections[ci], true
			}
		}
	}
	return nil, false
}

// Connections returns all connections in declaration order.
func (c *Config) Connections() []*Connection {
	var out []*Connection
	for ti := range c.Tenants {
		for ci := range c.Tenants[ti].Connections {
			out = append(out, &c.Tenants[ti].Connections[ci])
		}
	}
	return out
}

// SchemaPath returns the schema file path resolved against Dir.
func (c *Config) SchemaPath() string { return c.resolve(c.Schema) }

// PipelinePatterns returns pipeline globs resolved against Dir.
func (c *Config) PipelinePatterns() []string {
	out := make([]string, len(c.Pipelines))
	for i, p := range c.Pipelines {
		out[i] = c.resolve(p)
	}
	return out
}

func (c *Config) resolve(p string) string {
	if p == "" || filepath.IsAbs(p) {
		return p
	}
	return filepath.Join(c.Dir, p)
}

// LoadOptions controls Load.
type LoadOptions struct {
	// RequireSecrets fails the load when a referenced environment variable
	// is unset. conduitd requires them; offline conduitctl commands (mapping
	// validation) do not.
	RequireSecrets bool
}

// Load reads, defaults and validates a configuration file.
func Load(path string, opts LoadOptions) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	cfg, err := Parse(b)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	cfg.Dir = filepath.Dir(path)
	if opts.RequireSecrets {
		if missing := cfg.MissingSecrets(); len(missing) > 0 {
			return nil, fmt.Errorf("%s: unset environment variables: %s", path, strings.Join(missing, ", "))
		}
	}
	return cfg, nil
}

// Parse parses, defaults and validates configuration bytes.
func Parse(b []byte) (*Config, error) {
	var cfg Config
	dec := yaml.NewDecoder(bytes.NewReader(b))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("config: parse: %w", err)
	}
	cfg.applyDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (c *Config) applyDefaults() {
	def := func(d *Duration, v time.Duration) {
		if d.D == 0 {
			d.D = v
		}
	}
	defInt := func(i *int, v int) {
		if *i == 0 {
			*i = v
		}
	}
	if c.Database.MaxConns == 0 {
		c.Database.MaxConns = 20
	}
	def(&c.Database.StatementTimeout, 30*time.Second)
	if c.HTTP.Listen == "" {
		c.HTTP.Listen = ":18300"
	}
	if c.HTTP.MaxBodyBytes == 0 {
		c.HTTP.MaxBodyBytes = 1 << 20
	}
	def(&c.HTTP.ReadTimeout, 10*time.Second)
	def(&c.HTTP.IngestTimeout, 3*time.Second)
	if c.Admin.Listen == "" {
		c.Admin.Listen = ":18301"
	}
	defInt(&c.Workers.Entity, 8)
	defInt(&c.Workers.Fetch, 4)
	def(&c.Workers.LeaseTTL, 90*time.Second)
	def(&c.Workers.RenewMargin, 20*time.Second)
	defInt(&c.Workers.ClaimBatch, 8)
	defInt(&c.Workers.TurnEvents, 256)
	defInt(&c.Workers.LaneParallelism, 4)
	def(&c.Workers.IdlePoll, 2*time.Second)
	def(&c.Intents.BackoffBase, time.Second)
	def(&c.Intents.BackoffMax, 15*time.Minute)
	defInt(&c.Intents.MaxAttempts, 20)
	def(&c.Intents.DependencyRecheck, 5*time.Minute)
	if c.Backpressure.HighWatermark == 0 {
		c.Backpressure.HighWatermark = 50_000
	}
	if c.Backpressure.LowWatermark == 0 {
		c.Backpressure.LowWatermark = c.Backpressure.HighWatermark / 2
	}
	if c.Backpressure.IngressRejectAt == 0 {
		c.Backpressure.IngressRejectAt = 200_000
	}
	def(&c.Retention.Events, 30*24*time.Hour)
	def(&c.Retention.Inbox, 7*24*time.Hour)
	def(&c.Retention.Intents, 14*24*time.Hour)
	def(&c.Reconcile.PageDelay, 250*time.Millisecond)
	if c.Telemetry.LogLevel == "" {
		c.Telemetry.LogLevel = "info"
	}
	if c.Telemetry.LogFormat == "" {
		c.Telemetry.LogFormat = "json"
	}
	if c.Telemetry.ServiceName == "" {
		c.Telemetry.ServiceName = "conduitd"
	}
	if c.Telemetry.TraceSampleRatio == 0 {
		c.Telemetry.TraceSampleRatio = 1
	}
	if c.Secrets.Provider == "" {
		c.Secrets.Provider = "local"
	}
	for ti := range c.Tenants {
		for ci := range c.Tenants[ti].Connections {
			conn := &c.Tenants[ti].Connections[ci]
			conn.Tenant = c.Tenants[ti].ID
			if conn.MaxInFlight == 0 {
				conn.MaxInFlight = 4
			}
			def(&conn.RequestTimeout, 30*time.Second)
			if conn.Auth.Type == "" {
				conn.Auth.Type = "none"
			}
			if conn.Webhook != nil {
				def(&conn.Webhook.Tolerance, 5*time.Minute)
			}
			if conn.Poll != nil {
				def(&conn.Poll.Interval, 30*time.Second)
				def(&conn.Poll.Overlap, 2*time.Minute)
				def(&conn.Poll.Settle, 30*time.Second)
			}
		}
	}
}

var idRE = regexp.MustCompile(`^[a-z][a-z0-9-]{0,62}$`)

// KnownKinds are the connector kinds this build supports.
var KnownKinds = map[string]bool{"hubspot": true, "qbo": true, "clickup": true, "postgres": true, "webhook": true}

func (c *Config) validate() error {
	var errs []string
	add := func(f string, a ...any) { errs = append(errs, fmt.Sprintf(f, a...)) }
	if c.Database.URL.IsZero() {
		add("database.url is required")
	}
	if c.HTTP.PublicBaseURL != "" {
		u, err := url.Parse(c.HTTP.PublicBaseURL)
		if err != nil || u.Scheme == "" || u.Host == "" {
			add("http.public_base_url must be an absolute URL")
		}
	}
	if c.Workers.RenewMargin.D*2 >= c.Workers.LeaseTTL.D {
		add("workers.renew_margin must be less than half of workers.lease_ttl")
	}
	if c.Intents.BackoffBase.D <= 0 || c.Intents.BackoffBase.D > c.Intents.BackoffMax.D {
		add("intents.backoff_base must be positive and not above intents.backoff_max")
	}
	if c.Intents.MaxAttempts < 1 {
		add("intents.max_attempts must be at least 1")
	}
	if c.Backpressure.LowWatermark >= c.Backpressure.HighWatermark {
		add("backpressure.low_watermark must be below high_watermark")
	}
	if c.Schema == "" {
		add("schema is required")
	}
	if len(c.Pipelines) == 0 {
		add("pipelines is required")
	}
	switch c.Secrets.Provider {
	case "local":
		if c.Secrets.Local.Current != "" {
			if _, ok := c.Secrets.Local.Keys[c.Secrets.Local.Current]; !ok {
				add("secrets.local.current names an undeclared key")
			}
		}
	default:
		add("secrets.provider %q is not supported", c.Secrets.Provider)
	}
	seenTenant, seenConn := map[string]bool{}, map[string]bool{}
	for _, t := range c.Tenants {
		if !idRE.MatchString(t.ID) {
			add("tenant id %q is invalid", t.ID)
		}
		if seenTenant[t.ID] {
			add("tenant %q declared twice", t.ID)
		}
		seenTenant[t.ID] = true
		for _, conn := range t.Connections {
			if !idRE.MatchString(conn.ID) {
				add("connection id %q is invalid", conn.ID)
			}
			if seenConn[conn.ID] {
				add("connection %q declared twice", conn.ID)
			}
			seenConn[conn.ID] = true
			if !KnownKinds[conn.Kind] {
				add("connection %s: unknown kind %q", conn.ID, conn.Kind)
			}
			switch conn.Auth.Type {
			case "none":
			case "token":
				if conn.Auth.Token.IsZero() {
					add("connection %s: auth.token is required for type token", conn.ID)
				}
			case "oauth2":
				if conn.Auth.ClientID.IsZero() || conn.Auth.ClientSecret.IsZero() {
					add("connection %s: oauth2 requires client_id and client_secret", conn.ID)
				}
				if c.Secrets.Local.Current == "" {
					add("connection %s: oauth2 tokens are stored encrypted; configure secrets.local.current", conn.ID)
				}
			default:
				add("connection %s: unknown auth.type %q", conn.ID, conn.Auth.Type)
			}
			if conn.Webhook != nil && conn.Webhook.Secret.IsZero() {
				add("connection %s: webhook.secret is required", conn.ID)
			}
			if conn.Webhook != nil && c.HTTP.PublicBaseURL == "" {
				add("connection %s: webhooks require http.public_base_url", conn.ID)
			}
			if conn.RequestTimeout.D+c.Workers.RenewMargin.D >= c.Workers.LeaseTTL.D {
				add("connection %s: request_timeout + workers.renew_margin must be below workers.lease_ttl", conn.ID)
			}
		}
	}
	if len(errs) > 0 {
		sort.Strings(errs)
		return fmt.Errorf("config: %s", strings.Join(errs, "; "))
	}
	return nil
}

// MissingSecrets lists referenced environment variables that are unset.
func (c *Config) MissingSecrets() []string {
	var refs []Secret
	refs = append(refs, c.Database.URL)
	for _, k := range c.Secrets.Local.Keys {
		refs = append(refs, k)
	}
	for _, conn := range c.Connections() {
		refs = append(refs, conn.Auth.ClientID, conn.Auth.ClientSecret, conn.Auth.Token)
		refs = append(refs, conn.SettingsSecrets()...)
		if conn.Webhook != nil {
			refs = append(refs, conn.Webhook.Secret)
		}
	}
	seen := map[string]bool{}
	var missing []string
	for _, s := range refs {
		if s.IsZero() || seen[s.Env] {
			continue
		}
		seen[s.Env] = true
		if _, ok := os.LookupEnv(s.Env); !ok {
			missing = append(missing, s.Env)
		}
	}
	sort.Strings(missing)
	return missing
}
