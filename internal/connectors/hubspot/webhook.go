package hubspot

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/telemetry"
)

// ErrSignature is returned (wrapped) for every webhook that fails
// authentication. The wrapped message names the reason for logs; ingress
// answers 401 without echoing it.
var ErrSignature = errors.New("hubspot: webhook signature rejected")

// Signature headers.
const (
	headerSigV3     = "X-HubSpot-Signature-v3"
	headerTimestamp = "X-HubSpot-Request-Timestamp"
	headerSig       = "X-HubSpot-Signature"
	headerSigVer    = "X-HubSpot-Signature-Version"
)

// VerifyWebhook implements connector.WebhookReceiver.
//
// v3: base64(HMAC-SHA256(client secret, method + uri + body + timestamp))
// where uri is the full public URL with the documented percent-encoded
// characters decoded, and the millisecond timestamp header is within the
// tolerance (default 5 minutes). v2: hex(SHA-256(secret + method + uri +
// body)); v1: hex(SHA-256(secret + body)); both only when enabled, because
// they carry no timestamp and a captured request can be replayed.
func (c *Connector) VerifyWebhook(r *http.Request, publicURL string, body []byte) error {
	if c.secret == nil {
		return connector.Unavailable(c.id, "webhook", "webhooks are not configured for this connection")
	}
	if sig := r.Header.Get(headerSigV3); sig != "" && c.versions["v3"] {
		return c.verifyV3(r.Method, publicURL, body, sig, r.Header.Get(headerTimestamp))
	}
	sig := r.Header.Get(headerSig)
	ver := r.Header.Get(headerSigVer)
	if sig == "" || (ver != "v1" && ver != "v2") || !c.versions[ver] {
		return fmt.Errorf("%w: no signature of an enabled version (enabled: %s)", ErrSignature, strings.Join(c.s.WebhookVersions, ", "))
	}
	got, err := hex.DecodeString(strings.TrimSpace(sig))
	if err != nil {
		return fmt.Errorf("%w: %s is not hex", ErrSignature, headerSig)
	}
	var src string
	if ver == "v1" {
		src = string(c.secret) + string(body)
	} else {
		src = string(c.secret) + r.Method + publicURL + string(body)
	}
	want := sha256.Sum256([]byte(src))
	if subtle.ConstantTimeCompare(got, want[:]) != 1 {
		return fmt.Errorf("%w: %s signature mismatch", ErrSignature, ver)
	}
	return nil
}

func (c *Connector) verifyV3(method, publicURL string, body []byte, sig, ts string) error {
	ms, err := strconv.ParseInt(strings.TrimSpace(ts), 10, 64)
	if err != nil {
		return fmt.Errorf("%w: missing or invalid %s", ErrSignature, headerTimestamp)
	}
	age := c.clock.Now().Sub(time.UnixMilli(ms))
	if age > c.tolerance || age < -c.tolerance {
		return fmt.Errorf("%w: timestamp outside tolerance (%s old)", ErrSignature, age.Round(time.Second))
	}
	got, err := base64.StdEncoding.DecodeString(strings.TrimSpace(sig))
	if err != nil {
		return fmt.Errorf("%w: %s is not base64", ErrSignature, headerSigV3)
	}
	if !hmac.Equal(got, SignV3(c.secret, method, publicURL, body, ts)) {
		return fmt.Errorf("%w: v3 signature mismatch", ErrSignature)
	}
	return nil
}

// SignV3 computes the raw v3 HMAC for the given request parts.
func SignV3(secret []byte, method, uri string, body []byte, timestamp string) []byte {
	m := hmac.New(sha256.New, secret)
	m.Write([]byte(method))
	m.Write([]byte(DecodeV3URI(uri)))
	m.Write(body)
	m.Write([]byte(timestamp))
	return m.Sum(nil)
}

// v3Decoded lists the percent-encodings HubSpot decodes before signing a v3
// request URI. Other escapes (for example %20) stay encoded.
var v3Decoded = map[string]byte{
	"3A": ':', "2F": '/', "3F": '?', "40": '@', "21": '!', "24": '$',
	"27": '\'', "28": '(', "29": ')', "2A": '*', "2C": ',', "3B": ';',
}

// DecodeV3URI decodes the characters listed by HubSpot's v3 signature
// documentation in a single left-to-right pass (so a decoded '%' cannot start
// a new escape). Hex digits are matched case-insensitively.
func DecodeV3URI(uri string) string {
	var b strings.Builder
	b.Grow(len(uri))
	for i := 0; i < len(uri); i++ {
		if uri[i] == '%' && i+2 < len(uri) {
			if ch, ok := v3Decoded[strings.ToUpper(uri[i+1:i+3])]; ok {
				b.WriteByte(ch)
				i += 2
				continue
			}
		}
		b.WriteByte(uri[i])
	}
	return b.String()
}

// event is one entry of a webhook batch.
type event struct {
	EventID          json.Number   `json:"eventId"`
	SubscriptionID   json.Number   `json:"subscriptionId"`
	PortalID         json.Number   `json:"portalId"`
	AppID            json.Number   `json:"appId"`
	OccurredAt       json.Number   `json:"occurredAt"`
	SubscriptionType string        `json:"subscriptionType"`
	EventType        string        `json:"eventType"` // same value; some documented examples use this name
	AttemptNumber    json.Number   `json:"attemptNumber"`
	ObjectID         json.Number   `json:"objectId"`
	ObjectTypeID     string        `json:"objectTypeId"`
	PropertyName     string        `json:"propertyName"`
	ChangeSource     string        `json:"changeSource"`
	PrimaryObjectID  json.Number   `json:"primaryObjectId"`
	MergedObjectIDs  []json.Number `json:"mergedObjectIds"`
	NewObjectID      json.Number   `json:"newObjectId"`
}

// Object types of the legacy subscription prefixes ("contact.propertyChange")
// and the objectTypeIds of the standard objects. Generic "object.*"
// subscriptions name the type only by objectTypeId; custom objects have ids
// "2-<n>" that are resolved through settings (ObjectSettings.ObjectTypeID or a
// type configured by id).
var (
	prefixTypes = map[string]string{
		"contact": "contacts", "company": "companies", "deal": "deals", "ticket": "tickets",
		"product": "products", "line_item": "line_items",
	}
	standardTypeIDs = map[string]string{
		"contacts": "0-1", "companies": "0-2", "deals": "0-3", "tickets": "0-5",
		"products": "0-7", "line_items": "0-8",
	}
)

// ParseWebhook implements connector.WebhookReceiver. The body is a JSON
// array of events. Events become hints (the record is fetched); deletion and
// privacyDeletion claim the record is gone; a merge hints the surviving record
// and claims the merged-away ids are gone.
//
// A HubSpot app has one webhook target URL for every account it is installed
// in, and one delivery may batch events of several accounts. Events whose
// portalId is not settings.portal_id belong to another connection (or none)
// and are skipped, not rejected: a 4xx makes HubSpot retry the whole batch
// and finally drop it, losing this portal's events in the same batch.
// Association changes carry no record change and are skipped, as are object
// types this connection does not read. Only a body that is not an event array,
// or an event lacking portalId, subscriptionType or (for object.*)
// objectTypeId, is an error.
func (c *Connector) ParseWebhook(_ *http.Request, body []byte) ([]connector.Hint, error) {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var events []event
	if err := dec.Decode(&events); err != nil {
		return nil, fmt.Errorf("hubspot: webhook body is not an event array: %w", err)
	}
	var hints []connector.Hint
	var foreign, unread int
	for i, e := range events {
		if e.PortalID.String() == "" {
			return nil, fmt.Errorf("hubspot: webhook event %d has no portalId", i)
		}
		if e.PortalID.String() != c.s.PortalID {
			foreign++
			continue
		}
		subType := e.SubscriptionType
		if subType == "" {
			subType = e.EventType
		}
		prefix, action, ok := strings.Cut(subType, ".")
		if !ok {
			return nil, fmt.Errorf("hubspot: webhook event %d has subscriptionType %q", i, subType)
		}
		if action == "associationChange" {
			continue
		}
		if prefix == "object" && e.ObjectTypeID == "" {
			return nil, fmt.Errorf("hubspot: webhook event %d (%s) has no objectTypeId", i, subType)
		}
		typ, ok := c.eventType(prefix, e.ObjectTypeID)
		if !ok {
			unread++
			continue
		}
		var occurred time.Time
		if ms, err := e.OccurredAt.Int64(); err == nil {
			occurred = time.UnixMilli(ms).UTC()
		}
		key := strings.Join([]string{subType, e.ObjectID.String(), e.PropertyName, e.OccurredAt.String(), e.EventID.String()}, "|")
		add := func(id json.Number, deleted bool, suffix string) {
			if id.String() == "" {
				return
			}
			hints = append(hints, connector.Hint{ObjectType: typ, ID: id.String(), DedupeKey: key + suffix, OccurredAt: occurred, Deleted: deleted})
		}
		switch action {
		case "merge":
			primary := e.PrimaryObjectID
			if primary.String() == "" {
				primary = e.ObjectID
			}
			add(primary, false, "")
			if e.NewObjectID.String() != "" && e.NewObjectID.String() != primary.String() {
				add(e.NewObjectID, false, "|new:"+e.NewObjectID.String())
			}
			for _, m := range e.MergedObjectIDs {
				if m.String() != primary.String() && m.String() != e.NewObjectID.String() {
					add(m, true, "|merged:"+m.String())
				}
			}
		default:
			add(e.ObjectID, action == "deletion" || action == "privacyDeletion", "")
		}
	}
	c.skipped(telemetry.SkipForeignAccount, foreign)
	c.skipped(telemetry.SkipUnreadType, unread)
	return hints, nil
}

// eventType resolves an event to a configured object type: legacy prefixes
// through their standard type, generic "object" events through objectTypeId.
// Either way the configured key may be a name or the type's id.
func (c *Connector) eventType(prefix, objectTypeID string) (string, bool) {
	id := objectTypeID
	if prefix != "object" {
		name, ok := prefixTypes[prefix]
		if !ok {
			return "", false
		}
		id = standardTypeIDs[name]
	}
	typ, ok := c.byTypeID[id]
	return typ, ok
}

// skipped counts webhook events skipped on purpose (see ParseWebhook).
func (c *Connector) skipped(reason string, n int) {
	if n > 0 && c.metrics != nil {
		c.metrics.WebhookEventsSkipped.WithLabelValues(c.id, reason).Add(float64(n))
	}
}
