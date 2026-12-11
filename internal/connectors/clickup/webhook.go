package clickup

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/conduitsync/conduit/internal/connector"
)

// ErrSignature is returned (wrapped) for every webhook that fails
// authentication.
var ErrSignature = errors.New("clickup: webhook signature rejected")

// VerifyWebhook implements connector.WebhookReceiver: X-Signature is the hex
// HMAC-SHA256 of the raw body keyed by the secret returned when the webhook
// was created. ClickUp signs no timestamp, so there is no replay window to
// enforce; replays are absorbed by the inbox de-duplication key.
func (c *Connector) VerifyWebhook(r *http.Request, _ string, body []byte) error {
	if c.secret == nil {
		return connector.Unavailable(c.id, "webhook", "webhooks are not configured for this connection")
	}
	sig := strings.TrimSpace(r.Header.Get("X-Signature"))
	if sig == "" {
		return fmt.Errorf("%w: missing X-Signature", ErrSignature)
	}
	got, err := hex.DecodeString(sig)
	if err != nil {
		return fmt.Errorf("%w: X-Signature is not hex", ErrSignature)
	}
	m := hmac.New(sha256.New, c.secret)
	m.Write(body)
	if !hmac.Equal(got, m.Sum(nil)) {
		return fmt.Errorf("%w: signature mismatch", ErrSignature)
	}
	return nil
}

type payload struct {
	WebhookID    string `json:"webhook_id"`
	Event        string `json:"event"`
	TaskID       string `json:"task_id"`
	HistoryItems []struct {
		ID   json.Number `json:"id"`
		Date json.Number `json:"date"`
	} `json:"history_items"`
}

// ParseWebhook implements connector.WebhookReceiver. Task events become
// hints for the task (taskDeleted claims deletion); events without a task
// (list, folder, space, goal events) produce none. The de-duplication key is
// event|task_id|first history item id, or a hash of the body when the event
// has no history items (taskDeleted).
func (c *Connector) ParseWebhook(_ *http.Request, body []byte) ([]connector.Hint, error) {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var p payload
	if err := dec.Decode(&p); err != nil {
		return nil, fmt.Errorf("clickup: webhook body: %w", err)
	}
	if p.Event == "" {
		return nil, fmt.Errorf("clickup: webhook body has no event")
	}
	if p.TaskID == "" {
		return nil, nil
	}
	h := connector.Hint{ObjectType: ObjectType, ID: p.TaskID, Deleted: p.Event == "taskDeleted"}
	if len(p.HistoryItems) > 0 && p.HistoryItems[0].ID.String() != "" {
		h.DedupeKey = p.Event + "|" + p.TaskID + "|" + p.HistoryItems[0].ID.String()
		if ms, err := strconv.ParseInt(p.HistoryItems[0].Date.String(), 10, 64); err == nil {
			h.OccurredAt = time.UnixMilli(ms).UTC()
		}
	} else {
		sum := sha256.Sum256(body)
		h.DedupeKey = p.Event + "|" + p.TaskID + "|sha256:" + hex.EncodeToString(sum[:])
	}
	return []connector.Hint{h}, nil
}
