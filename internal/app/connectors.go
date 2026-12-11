package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"time"

	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/mapping"
)

// depsFunc supplies the runtime services of one connection.
type depsFunc func(config.Connection) (connector.Deps, error)

// buildConnectors constructs every configured connection through the
// registry. Construction must not contact providers: connectors validate
// settings and read secrets from the environment, nothing more. Every
// failure is reported, not just the first, so an operator fixes a
// configuration in one pass. On error the connectors already built are
// closed.
func buildConnectors(cfg *config.Config, reg map[string]connector.Factory, deps depsFunc) (connector.Set, error) {
	set := connector.Set{}
	var errs []error
	for _, conn := range cfg.Connections() {
		f, ok := reg[conn.Kind]
		if !ok {
			errs = append(errs, fmt.Errorf("connection %s: no connector registered for kind %q", conn.ID, conn.Kind))
			continue
		}
		d, err := deps(*conn)
		if err != nil {
			errs = append(errs, fmt.Errorf("connection %s: %w", conn.ID, err))
			continue
		}
		c, err := f(*conn, d)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if c.ID() != conn.ID {
			errs = append(errs, fmt.Errorf("connection %s: connector reports id %q", conn.ID, c.ID()))
			closeConnector(c)
			continue
		}
		set[conn.ID] = c
	}
	if len(errs) > 0 {
		closeConnectors(set)
		return nil, errors.Join(errs...)
	}
	return set, nil
}

func closeConnector(c connector.Connector) {
	if cl, ok := c.(io.Closer); ok {
		_ = cl.Close()
	}
}

func closeConnectors(set connector.Set) {
	for _, c := range set {
		closeConnector(c)
	}
}

// capabilitiesOf collects what mapping.ValidateCapabilities needs.
func capabilitiesOf(set connector.Set) (map[string]connector.Capabilities, map[string]string) {
	caps := make(map[string]connector.Capabilities, len(set))
	kinds := make(map[string]string, len(set))
	for id, c := range set {
		caps[id] = c.Capabilities()
		kinds[id] = c.Kind()
	}
	return caps, kinds
}

// checkCapabilities applies the semantic pipeline rules. Every violation is
// returned; conduitd refuses to start on any.
func checkCapabilities(defs *Definitions, set connector.Set) []error {
	caps, kinds := capabilitiesOf(set)
	return mapping.ValidateCapabilities(defs.Pipelines, caps, kinds)
}

// bucketSpecs gathers the rate-limit buckets declared by the connectors.
// Bucket keys embed the provider account, so two connections to one account
// share a bucket; if they declare different limits for it the configuration
// is contradictory and is rejected rather than resolved by start order.
// Connectors already apply the connection's rate_limits overrides to the
// specs they declare.
func bucketSpecs(set connector.Set) ([]connector.BucketSpec, error) {
	ids := make([]string, 0, len(set))
	for id := range set {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	byKey := map[string]connector.BucketSpec{}
	declaredBy := map[string]string{}
	var out []connector.BucketSpec
	var errs []error
	for _, id := range ids {
		rl, ok := set[id].(connector.RateLimited)
		if !ok {
			continue
		}
		for _, s := range rl.RateBuckets() {
			prev, seen := byKey[s.Key]
			if !seen {
				byKey[s.Key] = s
				declaredBy[s.Key] = id
				out = append(out, s)
				continue
			}
			if prev != s {
				errs = append(errs, fmt.Errorf("rate-limit bucket %q is declared by connections %s and %s with different limits (%g/%g and %g/%g per second)",
					s.Key, declaredBy[s.Key], id, prev.Capacity, prev.RatePerSec, s.Capacity, s.RatePerSec))
			}
		}
	}
	return out, errors.Join(errs...)
}

// newHTTPClient returns the HTTP client of one connection. Request deadlines
// are set by the connectors through contexts; Client.Timeout is only a
// backstop above them, so it can never decide the outcome of a request that
// the connector's own deadline would have classified.
func newHTTPClient(c config.Connection) *http.Client {
	inflight := max(c.MaxInFlight, 1)
	tr := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          2 * inflight,
		MaxIdleConnsPerHost:   inflight,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	return &http.Client{Transport: tr, Timeout: c.RequestTimeout.D + 15*time.Second}
}

// preflight runs a connector's remote checks, if it has any, and returns the
// result. It never gates startup: a provider outage must not stop the
// engine from capturing webhooks, and every operation re-runs the check
// lazily anyway.
func preflight(ctx context.Context, c connector.Connector) (checked bool, err error) {
	if p, ok := c.(connector.Preflighter); ok {
		return true, p.Preflight(ctx)
	}
	return false, nil
}
