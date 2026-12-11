package app

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sort"
	"time"

	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/oauth"
)

// Report is the result of validating a configuration without a database or
// any provider.
type Report struct {
	Pipelines   []PipelineInfo
	Connections []ConnectionInfo
	// Problems lists every violated rule; empty means the configuration is
	// accepted by conduitd.
	Problems []error
}

// PipelineInfo summarises one compiled pipeline.
type PipelineInfo struct {
	Tenant  string
	Name    string
	Version int
	Digest  string
	Entity  string
	Members []string
}

// ConnectionInfo summarises one connection and, when it could be
// constructed, its capabilities.
type ConnectionInfo struct {
	ID           string
	Tenant       string
	Kind         string
	Constructed  bool
	Capabilities []string
}

// Validate checks a configuration the way conduitd does at start, minus
// everything that needs infrastructure: it loads the schema and pipelines,
// constructs every connector and applies mapping.ValidateCapabilities.
//
// Secrets that are not set in the environment are replaced by inert
// placeholders for the duration of the call, so that an operator can
// validate a change from a machine that holds no credentials. Nothing is
// sent anywhere: connector construction performs no I/O, the token source
// and limiter handed to the connectors refuse every call, and the
// placeholders are removed again before Validate returns.
func Validate(cfg *config.Config) (*Report, error) {
	defs, err := LoadDefinitions(cfg)
	if err != nil {
		return nil, err
	}
	rep := &Report{}
	for _, p := range defs.Pipelines.Pipelines {
		pi := PipelineInfo{Tenant: p.Tenant, Name: p.Name, Version: p.Version, Digest: p.Digest, Entity: p.EntityType}
		for _, m := range p.Members {
			pi.Members = append(pi.Members, m.Key())
		}
		rep.Pipelines = append(rep.Pipelines, pi)
	}

	restore := placeholderSecrets(cfg)
	defer restore()
	set, err := buildConnectors(cfg, Registry(), offlineDeps)
	if err != nil {
		rep.Problems = append(rep.Problems, flatten(err)...)
		// Connections that failed to construct are listed without capabilities.
		for _, c := range cfg.Connections() {
			rep.Connections = append(rep.Connections, ConnectionInfo{ID: c.ID, Tenant: c.Tenant, Kind: c.Kind})
		}
		return rep, nil
	}
	defer closeConnectors(set)
	for _, c := range cfg.Connections() {
		rep.Connections = append(rep.Connections, ConnectionInfo{
			ID: c.ID, Tenant: c.Tenant, Kind: c.Kind, Constructed: true,
			Capabilities: describeCapabilities(set[c.ID].Capabilities()),
		})
	}
	rep.Problems = append(rep.Problems, checkCapabilities(defs, set)...)
	if _, err := bucketSpecs(set); err != nil {
		rep.Problems = append(rep.Problems, flatten(err)...)
	}
	return rep, nil
}

func flatten(err error) []error {
	if j, ok := err.(interface{ Unwrap() []error }); ok {
		return j.Unwrap()
	}
	return []error{err}
}

func describeCapabilities(c connector.Capabilities) []string {
	var out []string
	add := func(on bool, name string) {
		if on {
			out = append(out, name)
		}
	}
	add(c.Fetch, "fetch")
	add(c.Poll, "poll")
	add(c.CDC, "cdc")
	add(c.Webhooks, "webhooks")
	add(c.List, "list")
	add(c.Write, "write")
	add(c.Lookup, "lookup")
	if c.Create != "" {
		out = append(out, "create:"+string(c.Create))
	}
	add(c.ConditionalUpdate, "conditional-update")
	add(c.IdentityMarker, "identity-marker")
	for _, a := range c.DeleteActions {
		out = append(out, "delete:"+a)
	}
	return out
}

// offlineDeps returns dependencies that refuse to do anything, for
// construction-only use.
func offlineDeps(c config.Connection) (connector.Deps, error) {
	d := connector.Deps{HTTP: &http.Client{Timeout: time.Second}, Limiter: offlineLimiter{}}
	switch c.Auth.Type {
	case "oauth2":
		d.Tokens = offlineTokens{id: c.ID}
	case "token":
		d.Tokens = oauth.StaticToken(c.Auth.Token)
	}
	return d, nil
}

var errOffline = errors.New("offline validation: the connector was used for I/O")

type offlineLimiter struct{}

func (offlineLimiter) Acquire(context.Context, []string, int) (time.Duration, error) {
	return 0, errOffline
}
func (offlineLimiter) Feedback(context.Context, string, connector.Feedback) error { return errOffline }
func (offlineLimiter) Ensure(context.Context, []connector.BucketSpec) error       { return errOffline }

type offlineTokens struct{ id string }

func (t offlineTokens) Token(context.Context) (string, error) {
	return "", fmt.Errorf("connection %s: %w", t.id, errOffline)
}
func (t offlineTokens) Invalidate(context.Context, string) error { return errOffline }

// placeholderSecrets sets an inert value for every referenced environment
// variable that is unset, shaped so that connector construction (which
// parses some secrets) accepts it, and returns the function that removes
// them again.
func placeholderSecrets(cfg *config.Config) (restore func()) {
	const generic = "offline-validation-placeholder"
	standardWebhooks := "whsec_" + base64.StdEncoding.EncodeToString([]byte("offline-validation-placeholder-secret"))
	const dsn = "postgres://conduit@127.0.0.1:1/offline_validation?sslmode=disable"

	want := map[string]string{}
	set := func(s config.Secret, v string) {
		if !s.IsZero() {
			if _, ok := want[s.Env]; !ok || v != generic {
				want[s.Env] = v
			}
		}
	}
	for _, conn := range cfg.Connections() {
		set(conn.Auth.ClientID, generic)
		set(conn.Auth.ClientSecret, generic)
		set(conn.Auth.Token, generic)
		var s struct {
			DSN    config.Secret `yaml:"dsn"`
			Scheme string        `yaml:"scheme"`
		}
		if conn.Settings.Kind != 0 {
			// Not strict: only the fields that shape a placeholder are read.
			_ = conn.Settings.Decode(&s)
		}
		if conn.Webhook != nil {
			if conn.Kind == "webhook" && s.Scheme == "standard_webhooks" {
				set(conn.Webhook.Secret, standardWebhooks)
			} else {
				set(conn.Webhook.Secret, generic)
			}
		}
		if conn.Kind == "postgres" {
			set(s.DSN, dsn)
		}
	}
	var applied []string
	names := make([]string, 0, len(want))
	for n := range want {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		if v, ok := os.LookupEnv(n); ok && v != "" {
			continue
		}
		if os.Setenv(n, want[n]) == nil {
			applied = append(applied, n)
		}
	}
	return func() {
		for _, n := range applied {
			_ = os.Unsetenv(n)
		}
	}
}
