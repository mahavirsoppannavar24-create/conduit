// Package qbo is the QuickBooks Online connector (Accounting API v3).
//
// Effect mechanisms (ARCHITECTURE 11 and 13):
//   - Creates carry requestid = intent id. Intuit replays the original
//     response for a repeated requestid, so a resend after an uncertain
//     outcome does not create a second record within Intuit's (undocumented)
//     de-duplication window. Beyond it, the engine's lookup by DisplayName
//     (unique across Customer, Vendor and Employee) finds the record first.
//   - Updates and deactivations are sparse updates conditional on SyncToken:
//     a stale SyncToken fails with fault 5010 (ClassConflict) instead of
//     overwriting a concurrent edit.
//   - Notifications are hints; changes are read back through the Query API
//     (fetch) and the CDC endpoint (poll).
package qbo

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connector/httpx"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/telemetry"
)

// Kind is the connector kind in configuration.
const Kind = "qbo"

const (
	// maxResults is Intuit's maximum page size for queries and the maximum
	// number of objects one CDC response carries.
	maxResults = 1000
	// maxFetch bounds ids per fetch query.
	maxFetch = 100
	// cdcWindow is how far back CDC can look.
	cdcWindow = 30 * 24 * time.Hour
	// cdcMargin keeps requests clear of the window edge (clock skew,
	// request latency).
	cdcMargin = 10 * time.Minute
	// throttlePause is Intuit's documented wait after HTTP 429.
	throttlePause = 60 * time.Second
	// settleDelay covers Intuit's 45 s request processing limit minus the
	// time our own request timeout already waited, plus query visibility.
	settleDelay = 30 * time.Second
	// maxRequestID is Intuit's limit for requestid on non-batch operations.
	maxRequestID  = 50
	payloadSchema = 1
)

// Connector implements connector.Connector, Fetcher, Poller, CursorResetter,
// Lister, Writer, WebhookReceiver and RateLimited.
type Connector struct {
	id       string
	s        Settings
	base     string // .../v3/company/{realm}
	client   *httpx.Client
	clk      clock.Clock
	log      *slog.Logger
	poll     *config.Poll
	verifier []byte // webhook verifier token; nil when webhooks are not configured
	timeout  time.Duration
	specs    []connector.BucketSpec
	buckets  []string
	objects  map[string]objectInfo
	metrics  *telemetry.Metrics
}

var (
	_ connector.Connector       = (*Connector)(nil)
	_ connector.Fetcher         = (*Connector)(nil)
	_ connector.Poller          = (*Connector)(nil)
	_ connector.CursorResetter  = (*Connector)(nil)
	_ connector.Lister          = (*Connector)(nil)
	_ connector.Writer          = (*Connector)(nil)
	_ connector.WebhookReceiver = (*Connector)(nil)
	_ connector.RateLimited     = (*Connector)(nil)
)

// New constructs the connector (connector.Factory).
func New(cfg config.Connection, deps connector.Deps) (connector.Connector, error) {
	if cfg.Kind != Kind {
		return nil, fmt.Errorf("qbo: connection %s has kind %q", cfg.ID, cfg.Kind)
	}
	var s Settings
	if err := cfg.DecodeSettings(&s); err != nil {
		return nil, err
	}
	if err := s.validate(cfg.ID); err != nil {
		return nil, err
	}
	if cfg.Auth.Type != "oauth2" {
		return nil, fmt.Errorf("qbo: connection %s: QuickBooks Online requires auth.type oauth2, got %q", cfg.ID, cfg.Auth.Type)
	}
	if deps.Tokens == nil {
		return nil, fmt.Errorf("qbo: connection %s: no OAuth token source", cfg.ID)
	}
	c := &Connector{
		id: cfg.ID, s: s, poll: cfg.Poll, clk: deps.Clock, log: deps.Logger, metrics: deps.Metrics,
		base:    s.baseURL() + "/v3/company/" + s.RealmID,
		timeout: cfg.RequestTimeout.D,
		objects: map[string]objectInfo{},
	}
	if c.clk == nil {
		c.clk = clock.Real{}
	}
	if c.log == nil {
		c.log = slog.New(slog.DiscardHandler)
	}
	if c.timeout <= 0 {
		c.timeout = 30 * time.Second
	}
	for _, o := range s.Objects {
		c.objects[o] = supportedObjects[o]
	}
	if cfg.Webhook != nil {
		v, err := cfg.Webhook.Secret.Value()
		if err != nil {
			return nil, fmt.Errorf("qbo: connection %s: webhook.secret (verifier token): %w", cfg.ID, err)
		}
		c.verifier = []byte(v)
	}
	c.specs, c.buckets = bucketSpecs(s.RealmID, cfg.RateLimits)
	c.client = httpx.New(httpx.Options{
		Connection:   cfg.ID,
		HTTP:         deps.HTTP,
		Limiter:      deps.Limiter,
		Auth:         httpx.BearerAuth{Tokens: deps.Tokens},
		Tokens:       deps.Tokens,
		Clock:        c.clk,
		Metrics:      deps.Metrics,
		MaxInFlight:  cfg.MaxInFlight,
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
	return connector.Capabilities{
		Fetch:             true,
		Poll:              c.poll != nil,
		Webhooks:          c.verifier != nil,
		List:              true,
		Write:             true,
		Lookup:            true,
		Create:            connector.CreateRequestID,
		ConditionalUpdate: true,
		IdentityMarker:    false,
		DeleteActions:     []string{"deactivate"},
		SettleDelay:       settleDelay,
	}
}

// bucketSpecs returns Intuit's per-realm limits: 500 requests per minute
// and 10 requests per second per realm and app. Overrides use the suffixes
// "minute" and "second".
func bucketSpecs(realm string, over map[string]config.RateLimit) ([]connector.BucketSpec, []string) {
	specs := []connector.BucketSpec{
		{Key: "qbo:" + realm + ":minute", Capacity: 500, RatePerSec: 500.0 / 60},
		{Key: "qbo:" + realm + ":second", Capacity: 10, RatePerSec: 10},
	}
	keys := make([]string, len(specs))
	for i := range specs {
		suffix := specs[i].Key[strings.LastIndexByte(specs[i].Key, ':')+1:]
		if o, ok := over[suffix]; ok {
			if o.Capacity > 0 {
				specs[i].Capacity = o.Capacity
			}
			if o.RatePerSec > 0 {
				specs[i].RatePerSec = o.RatePerSec
			}
		}
		keys[i] = specs[i].Key
	}
	return specs, keys
}

// RateBuckets implements connector.RateLimited.
func (c *Connector) RateBuckets() []connector.BucketSpec {
	return append([]connector.BucketSpec(nil), c.specs...)
}

// rateFeedback pauses both buckets for Intuit's documented 60 s after a 429
// (or longer when Retry-After says so). Intuit sends no remaining-quota
// headers.
func (c *Connector) rateFeedback(buckets []string, resp *httpx.Response) map[string]connector.Feedback {
	if resp.Status != http.StatusTooManyRequests {
		return nil
	}
	wait := throttlePause
	if ra := httpx.RetryAfter(resp.Header, c.clk.Now()); ra > wait {
		wait = ra
	}
	out := make(map[string]connector.Feedback, len(buckets))
	for _, b := range buckets {
		out[b] = connector.Feedback{Throttled: true, RetryAfter: wait}
	}
	return out
}

func (c *Connector) object(op, objectType string) (objectInfo, error) {
	o, ok := c.objects[objectType]
	if !ok {
		return objectInfo{}, &connector.Error{Class: connector.ClassRejected, Connection: c.id, Op: op,
			Message: fmt.Sprintf("object type %q is not configured (settings.objects)", objectType)}
	}
	return o, nil
}

// endpoint builds base/path?params&minorversion=N. Spaces are encoded as
// %20: Intuit's examples use percent-encoding in query strings.
func (c *Connector) endpoint(path string, params url.Values) string {
	if params == nil {
		params = url.Values{}
	}
	params.Set("minorversion", strconv.Itoa(c.s.MinorVersion))
	return c.base + path + "?" + strings.ReplaceAll(params.Encode(), "+", "%20")
}

// do sends one request and classifies failures with Intuit's fault codes.
func (c *Connector) do(ctx context.Context, op, method, u string, body any, write bool) (map[string]any, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req := httpx.Request{Op: op, Method: method, URL: u, Buckets: c.buckets, Write: write,
		Header: http.Header{"Accept": {"application/json"}}}
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, &connector.Error{Class: connector.ClassRejected, Connection: c.id, Op: op, Message: "encode request body", Err: err}
		}
		req.Body = b
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.client.Do(ctx, req)
	if err != nil {
		if resp == nil {
			return nil, err
		}
		return nil, c.classify(op, resp, err, write)
	}
	doc, derr := mapping.DecodeDocument(resp.Body)
	if derr != nil || doc == nil {
		return nil, c.malformed(op, write, "response is not a JSON object", derr)
	}
	if f, ok := faultOf(doc); ok {
		// A fault inside a 2xx response: classify it as if the status were 400.
		return nil, c.classifyFault(op, &httpx.Response{Status: http.StatusBadRequest, Header: resp.Header, Body: resp.Body}, f, 0, write)
	}
	return doc, nil
}

// malformed reports a 2xx response the connector cannot interpret. For a
// write the effect may have happened, so it is uncertain; reads retry.
func (c *Connector) malformed(op string, write bool, msg string, err error) error {
	class := connector.ClassRetryable
	if write {
		class = connector.ClassUncertain
	}
	return &connector.Error{Class: class, Connection: c.id, Op: op, Sent: true, Message: msg, Err: err}
}

// record converts an entity document to a connector record.
func (c *Connector) record(objectType string, doc map[string]any) (connector.Record, error) {
	id, _ := doc["Id"].(string)
	if id == "" {
		return connector.Record{}, fmt.Errorf("%s without Id", objectType)
	}
	rec := connector.Record{ObjectType: objectType, ID: id, PayloadSchema: payloadSchema}
	if st, ok := doc["SyncToken"].(string); ok && st != "" {
		v, err := strconv.ParseInt(st, 10, 64)
		if err != nil {
			return connector.Record{}, fmt.Errorf("%s %s: SyncToken %q is not an integer", objectType, id, st)
		}
		rec.Version = v
	}
	if md, ok := doc["MetaData"].(map[string]any); ok {
		if s, ok := md["LastUpdatedTime"].(string); ok {
			t, err := parseTime(s)
			if err != nil {
				return connector.Record{}, fmt.Errorf("%s %s: MetaData.LastUpdatedTime: %w", objectType, id, err)
			}
			rec.ModifiedAt = t
		}
	}
	status, _ := doc["status"].(string)
	inactive := false
	if a, ok := doc["Active"].(bool); ok && !a {
		inactive = true
	}
	if status == "Deleted" || (inactive && *c.s.InactiveAsDeleted) {
		rec.Deleted = true
		return rec, nil
	}
	rec.Data = doc
	return rec, nil
}

// parseTime accepts Intuit timestamps: RFC 3339 with numeric offsets
// ("2015-07-24T10:33:39-07:00"), with fractional seconds, and the
// colon-less offsets of legacy webhook payloads ("2015-10-05T14:42:19-0700").
func parseTime(s string) (time.Time, error) {
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05.999999999Z0700", "2006-01-02T15:04:05Z0700"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("unrecognised timestamp %q", s)
}

// entities extracts the array of objectType from a QueryResponse object.
func entities(qr map[string]any, objectType string) ([]map[string]any, error) {
	raw, ok := qr[objectType]
	if !ok || raw == nil {
		return nil, nil
	}
	arr, ok := raw.([]any)
	if !ok {
		return nil, fmt.Errorf("%s is %T, want array", objectType, raw)
	}
	out := make([]map[string]any, 0, len(arr))
	for _, a := range arr {
		m, ok := a.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%s element is %T, want object", objectType, a)
		}
		out = append(out, m)
	}
	return out, nil
}

// quote renders a string literal for the Intuit query language: a backslash
// escapes special characters, so backslashes are escaped first, then single
// quotes.
func quote(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `'`, `\'`)
	return "'" + s + "'"
}

// queryTime renders a timestamp for a query filter in UTC with second
// precision, rounded down so the filter never excludes the instant itself.
func queryTime(ms int64) string {
	return time.UnixMilli(ms).UTC().Truncate(time.Second).Format(time.RFC3339)
}
