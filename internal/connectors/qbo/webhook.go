package qbo

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/telemetry"
)

// SignatureHeader carries base64(HMAC-SHA256(verifier token, raw body)).
const SignatureHeader = "intuit-signature"

var errBadSignature = errors.New("qbo: webhook signature does not verify")

// VerifyWebhook implements connector.WebhookReceiver. Intuit signs the raw
// body with the app's verifier token and defines no timestamp, so there is
// no replay window to enforce here; replays are absorbed by inbox
// de-duplication and by the fact that notifications only trigger fetches.
func (c *Connector) VerifyWebhook(r *http.Request, _ string, body []byte) error {
	if c.verifier == nil {
		return connector.Unavailable(c.id, "webhook", "webhooks are not configured (webhook.secret)")
	}
	got, err := base64.StdEncoding.DecodeString(strings.TrimSpace(r.Header.Get(SignatureHeader)))
	if err != nil || len(got) == 0 {
		return errBadSignature
	}
	if !hmac.Equal(got, Sign(c.verifier, body)) {
		return errBadSignature
	}
	return nil
}

// Sign computes the intuit-signature value (before base64) of body.
func Sign(verifier, body []byte) []byte {
	h := hmac.New(sha256.New, verifier)
	h.Write(body)
	return h.Sum(nil)
}

// cloudEvent is one element of a CloudEvents-format notification.
type cloudEvent struct {
	SpecVersion     string         `json:"specversion"`
	ID              string         `json:"id"`
	Type            string         `json:"type"`
	Time            string         `json:"time"`
	IntuitEntityID  string         `json:"intuitentityid"`
	IntuitAccountID string         `json:"intuitaccountid"`
	Data            map[string]any `json:"data"`
}

// legacyPayload is the eventNotifications format.
type legacyPayload struct {
	EventNotifications []struct {
		RealmID         string `json:"realmId"`
		DataChangeEvent struct {
			Entities []legacyEntity `json:"entities"`
		} `json:"dataChangeEvent"`
	} `json:"eventNotifications"`
}

type legacyEntity struct {
	Name        string `json:"name"`
	ID          string `json:"id"`
	Operation   string `json:"operation"`
	LastUpdated string `json:"lastUpdated"`
	DeletedID   string `json:"deletedId"`
}

// ParseWebhook implements connector.WebhookReceiver. It accepts the
// CloudEvents format (a JSON array, or a single event object) and the legacy
// eventNotifications format.
//
// One Intuit app has one webhook endpoint, and a notification may carry
// events of several companies. Events of other realms are skipped (they
// belong to another connection, or to none), not rejected: a 4xx would make
// Intuit redeliver the whole notification. Entities the connection does not
// synchronise are skipped as well.
//
// Delete and Merge mark the hint Deleted; a merge's surviving record (when
// the payload names the merged-away id separately) gets an ordinary hint.
// The fetch that every hint triggers is authoritative either way.
func (c *Connector) ParseWebhook(_ *http.Request, body []byte) ([]connector.Hint, error) {
	if c.verifier == nil {
		return nil, connector.Unavailable(c.id, "webhook", "webhooks are not configured (webhook.secret)")
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return nil, fmt.Errorf("qbo: empty webhook body")
	}
	if trimmed[0] == '[' {
		var evs []cloudEvent
		if err := json.Unmarshal(trimmed, &evs); err != nil {
			return nil, fmt.Errorf("qbo: CloudEvents payload: %w", err)
		}
		return c.cloudEventHints(evs)
	}
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &probe); err != nil {
		return nil, fmt.Errorf("qbo: webhook payload: %w", err)
	}
	if _, ok := probe["eventNotifications"]; ok {
		var lp legacyPayload
		if err := json.Unmarshal(trimmed, &lp); err != nil {
			return nil, fmt.Errorf("qbo: eventNotifications payload: %w", err)
		}
		return c.legacyHints(lp)
	}
	if _, ok := probe["specversion"]; ok {
		var ev cloudEvent
		if err := json.Unmarshal(trimmed, &ev); err != nil {
			return nil, fmt.Errorf("qbo: CloudEvent: %w", err)
		}
		return c.cloudEventHints([]cloudEvent{ev})
	}
	return nil, fmt.Errorf("qbo: unrecognised webhook payload (neither CloudEvents nor eventNotifications)")
}

// objectFor maps a case-insensitive entity name to a configured object type.
func (c *Connector) objectFor(name string) (string, bool) {
	for t := range c.objects {
		if strings.EqualFold(t, name) {
			return t, true
		}
	}
	return "", false
}

// cloudEventHints handles types of the form namespace.entitytype.eventname.version
// ("qbo.customer.updated.v1").
func (c *Connector) cloudEventHints(evs []cloudEvent) ([]connector.Hint, error) {
	var hints []connector.Hint
	var foreign, unread int
	for i, ev := range evs {
		if ev.ID == "" || ev.Type == "" || ev.IntuitEntityID == "" || ev.IntuitAccountID == "" {
			return nil, fmt.Errorf("qbo: CloudEvent %d lacks id, type, intuitentityid or intuitaccountid", i)
		}
		if ev.IntuitAccountID != c.s.RealmID {
			foreign++
			continue
		}
		parts := strings.Split(ev.Type, ".")
		if len(parts) < 3 {
			return nil, fmt.Errorf("qbo: CloudEvent %s: type %q is not namespace.entity.event.version", ev.ID, ev.Type)
		}
		objectType, ok := c.objectFor(parts[1])
		if !ok {
			unread++
			continue
		}
		occurred, _ := parseTime(ev.Time)
		event := strings.ToLower(parts[2])
		deleted := event == "deleted" || event == "merged"
		if event == "merged" {
			if gone := dataString(ev.Data, "deletedid"); gone != "" && gone != ev.IntuitEntityID {
				hints = append(hints, connector.Hint{ObjectType: objectType, ID: gone, DedupeKey: ev.ID + "|deleted",
					OccurredAt: occurred, Deleted: true})
				deleted = false
			}
		}
		hints = append(hints, connector.Hint{ObjectType: objectType, ID: ev.IntuitEntityID, DedupeKey: ev.ID,
			OccurredAt: occurred, Deleted: deleted})
	}
	c.skipped(telemetry.SkipForeignAccount, foreign)
	c.skipped(telemetry.SkipUnreadType, unread)
	return hints, nil
}

func (c *Connector) legacyHints(lp legacyPayload) ([]connector.Hint, error) {
	var hints []connector.Hint
	var foreign, unread int
	for _, n := range lp.EventNotifications {
		if n.RealmID == "" {
			return nil, fmt.Errorf("qbo: eventNotification without realmId")
		}
		if n.RealmID != c.s.RealmID {
			foreign += len(n.DataChangeEvent.Entities)
			continue
		}
		for _, e := range n.DataChangeEvent.Entities {
			if e.Name == "" || e.ID == "" || e.Operation == "" {
				return nil, fmt.Errorf("qbo: dataChangeEvent entity lacks name, id or operation")
			}
			objectType, ok := c.objectFor(e.Name)
			if !ok {
				unread++
				continue
			}
			var occurred time.Time
			if e.LastUpdated != "" {
				occurred, _ = parseTime(e.LastUpdated)
			}
			key := strings.Join([]string{n.RealmID, e.Name, e.ID, e.Operation, e.LastUpdated}, "|")
			deleted := strings.EqualFold(e.Operation, "Delete") || strings.EqualFold(e.Operation, "Merge")
			if strings.EqualFold(e.Operation, "Merge") && e.DeletedID != "" && e.DeletedID != e.ID {
				hints = append(hints, connector.Hint{ObjectType: objectType, ID: e.DeletedID, DedupeKey: key + "|deleted",
					OccurredAt: occurred, Deleted: true})
				deleted = false
			}
			hints = append(hints, connector.Hint{ObjectType: objectType, ID: e.ID, DedupeKey: key, OccurredAt: occurred, Deleted: deleted})
		}
	}
	c.skipped(telemetry.SkipForeignAccount, foreign)
	c.skipped(telemetry.SkipUnreadType, unread)
	return hints, nil
}

// dataString reads a string member of a CloudEvent data object,
// case-insensitively (Intuit documents "deletedid"; legacy uses "deletedId").
func dataString(data map[string]any, key string) string {
	for k, v := range data {
		if strings.EqualFold(k, key) {
			switch s := v.(type) {
			case string:
				return s
			case float64:
				return fmt.Sprintf("%.0f", s)
			}
		}
	}
	return ""
}

// skipped counts webhook events skipped on purpose: events of other realms,
// and entities the connection does not synchronise.
func (c *Connector) skipped(reason string, n int) {
	if n > 0 && c.metrics != nil {
		c.metrics.WebhookEventsSkipped.WithLabelValues(c.id, reason).Add(float64(n))
	}
}
