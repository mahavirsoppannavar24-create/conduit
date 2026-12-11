// Package webhook is the generic signed-webhook ingress connector. It accepts
// notifications from systems Conduit has no dedicated connector for, provided
// that each notification carries the full current record with a monotonic
// version: such a payload is an authoritative snapshot, so the engine needs no
// read-back API (the connector has no Fetcher).
//
// Two signature schemes are supported:
//
//   - standard_webhooks: the Standard Webhooks specification (webhook-id,
//     webhook-timestamp and webhook-signature headers; HMAC-SHA256 over
//     "id.timestamp.body" keyed by the base64-decoded whsec_ secret; any of
//     several space-separated v1 signatures may match, which is how senders
//     rotate secrets; timestamps outside the tolerance are rejected).
//   - hmac_sha256_hex: hex HMAC-SHA256 of the raw body in a configured header,
//     keyed by the secret bytes. The scheme carries no timestamp, so replay
//     protection rests on inbox de-duplication by body hash.
package webhook

import (
	"encoding/base64"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
)

// Kind is the connector kind in configuration.
const Kind = "webhook"

// Scheme names.
const (
	SchemeStandardWebhooks = "standard_webhooks"
	SchemeHMACSHA256Hex    = "hmac_sha256_hex"
)

const defaultTolerance = 5 * time.Minute

type settings struct {
	Scheme string `yaml:"scheme"`
	// SignatureHeader carries the hex signature (hmac_sha256_hex only).
	SignatureHeader string                    `yaml:"signature_header"`
	Objects         map[string]objectSettings `yaml:"objects"`
}

type objectSettings struct {
	// MatchType lists the event types (value at TypePointer) that carry a
	// record of this object type.
	MatchType []string `yaml:"match_type"`
	// TypePointer locates the event type (default "/type").
	TypePointer string `yaml:"type_pointer"`
	// RecordPointer locates the record object (default "": the payload).
	RecordPointer string `yaml:"record_pointer"`
	// IDPointer locates the record id (string or integer).
	IDPointer string `yaml:"id_pointer"`
	// VersionPointer locates the record version: an integer, or an RFC 3339
	// timestamp converted to Unix milliseconds.
	VersionPointer string `yaml:"version_pointer"`
	// ModifiedPointer optionally locates an RFC 3339 modification time.
	ModifiedPointer string `yaml:"modified_pointer"`
	// DeletedTypes are event types that announce a deletion. They match the
	// object type even when not repeated in MatchType.
	DeletedTypes []string `yaml:"deleted_types"`
}

// object is a compiled objectSettings.
type object struct {
	name     string
	typePtr  pointer
	types    map[string]bool
	deleted  map[string]bool
	record   pointer
	id       pointer
	version  pointer
	modified *pointer
}

// Connector is a generic webhook connection.
type Connector struct {
	id        string
	scheme    string
	header    string
	key       []byte
	tolerance time.Duration
	objects   []*object // sorted by name
	clk       clock.Clock
	log       *slog.Logger
}

var (
	_ connector.Connector       = (*Connector)(nil)
	_ connector.WebhookReceiver = (*Connector)(nil)
)

// New constructs a webhook connector. The signing secret is read from the
// environment once, here, so that a missing or malformed secret fails at
// startup with a precise message rather than as 401s at runtime.
func New(cfg config.Connection, deps connector.Deps) (connector.Connector, error) {
	var s settings
	if err := cfg.DecodeSettings(&s); err != nil {
		return nil, err
	}
	fail := func(f string, a ...any) error {
		return fmt.Errorf("webhook connection %s: %s", cfg.ID, fmt.Sprintf(f, a...))
	}
	if cfg.Webhook == nil || cfg.Webhook.Secret.IsZero() {
		return nil, fail("webhook.secret is required: a generic webhook connection has no other capability")
	}
	secret, err := cfg.Webhook.Secret.Value()
	if err != nil {
		return nil, fail("webhook.secret: %v", err)
	}
	c := &Connector{id: cfg.ID, scheme: s.Scheme, tolerance: cfg.Webhook.Tolerance.D, clk: deps.Clock, log: deps.Logger}
	if c.tolerance == 0 {
		c.tolerance = defaultTolerance
	}
	if c.clk == nil {
		c.clk = clock.Real{}
	}
	if c.log == nil {
		c.log = slog.Default()
	}
	switch s.Scheme {
	case SchemeStandardWebhooks:
		if s.SignatureHeader != "" {
			return nil, fail("settings.signature_header applies only to scheme %s", SchemeHMACSHA256Hex)
		}
		if c.key, err = decodeStandardSecret(secret); err != nil {
			return nil, fail("webhook.secret: %v", err)
		}
	case SchemeHMACSHA256Hex:
		if s.SignatureHeader == "" {
			return nil, fail("settings.signature_header is required for scheme %s", SchemeHMACSHA256Hex)
		}
		c.header = http.CanonicalHeaderKey(s.SignatureHeader)
		c.key = []byte(secret)
	case "":
		return nil, fail("settings.scheme is required (%s or %s)", SchemeStandardWebhooks, SchemeHMACSHA256Hex)
	default:
		return nil, fail("settings.scheme %q is not supported (%s or %s)", s.Scheme, SchemeStandardWebhooks, SchemeHMACSHA256Hex)
	}
	if len(s.Objects) == 0 {
		return nil, fail("settings.objects must declare at least one object type")
	}
	names := make([]string, 0, len(s.Objects))
	for n := range s.Objects {
		names = append(names, n)
	}
	sort.Strings(names)
	claimed := map[string]string{} // type pointer + "\x00" + event type -> object
	for _, n := range names {
		o, err := compileObject(n, s.Objects[n])
		if err != nil {
			return nil, fail("%v", err)
		}
		for t := range o.types {
			k := o.typePtr.text + "\x00" + t
			if prev, dup := claimed[k]; dup {
				return nil, fail("event type %q at %q is claimed by objects %q and %q", t, o.typePtr.text, prev, n)
			}
			claimed[k] = n
		}
		c.objects = append(c.objects, o)
	}
	return c, nil
}

// decodeStandardSecret strips the whsec_ prefix and base64-decodes the key,
// as the Standard Webhooks reference libraries do.
func decodeStandardSecret(secret string) ([]byte, error) {
	raw := strings.TrimPrefix(secret, "whsec_")
	key, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		return nil, fmt.Errorf("a Standard Webhooks secret is whsec_ followed by base64: %v", err)
	}
	if len(key) == 0 {
		return nil, fmt.Errorf("empty Standard Webhooks secret")
	}
	return key, nil
}

func compileObject(name string, s objectSettings) (*object, error) {
	where := "settings.objects." + name
	o := &object{name: name, types: map[string]bool{}, deleted: map[string]bool{}}
	var err error
	tp := s.TypePointer
	if tp == "" {
		tp = "/type"
	}
	if o.typePtr, err = parsePointer(tp); err != nil {
		return nil, fmt.Errorf("%s.type_pointer: %w", where, err)
	}
	if len(s.MatchType) == 0 && len(s.DeletedTypes) == 0 {
		return nil, fmt.Errorf("%s.match_type must list at least one event type", where)
	}
	for _, t := range s.MatchType {
		o.types[t] = true
	}
	for _, t := range s.DeletedTypes {
		o.types[t] = true
		o.deleted[t] = true
	}
	if o.record, err = parsePointer(s.RecordPointer); err != nil {
		return nil, fmt.Errorf("%s.record_pointer: %w", where, err)
	}
	if s.IDPointer == "" {
		return nil, fmt.Errorf("%s.id_pointer is required", where)
	}
	if o.id, err = parsePointer(s.IDPointer); err != nil {
		return nil, fmt.Errorf("%s.id_pointer: %w", where, err)
	}
	if s.VersionPointer == "" {
		return nil, fmt.Errorf("%s.version_pointer is required: snapshots without a monotonic version cannot be ordered", where)
	}
	if o.version, err = parsePointer(s.VersionPointer); err != nil {
		return nil, fmt.Errorf("%s.version_pointer: %w", where, err)
	}
	if s.ModifiedPointer != "" {
		p, err := parsePointer(s.ModifiedPointer)
		if err != nil {
			return nil, fmt.Errorf("%s.modified_pointer: %w", where, err)
		}
		o.modified = &p
	}
	return o, nil
}

// ID implements connector.Connector.
func (c *Connector) ID() string { return c.id }

// Kind implements connector.Connector.
func (c *Connector) Kind() string { return Kind }

// Capabilities implements connector.Connector: ingress only.
func (c *Connector) Capabilities() connector.Capabilities {
	return connector.Capabilities{Webhooks: true}
}
