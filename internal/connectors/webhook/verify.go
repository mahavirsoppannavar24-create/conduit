package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/conduitsync/conduit/internal/connector"
)

// Standard Webhooks header names.
const (
	HeaderID        = "webhook-id"
	HeaderTimestamp = "webhook-timestamp"
	HeaderSignature = "webhook-signature"
)

// Verification failures. They are wrapped in a *connector.Error of class
// Auth; errors.Is matches them.
var (
	ErrMissingHeader       = errors.New("webhook: required signature header missing")
	ErrInvalidTimestamp    = errors.New("webhook: webhook-timestamp is not an integer number of seconds")
	ErrTimestampTooOld     = errors.New("webhook: timestamp older than the tolerance")
	ErrTimestampTooNew     = errors.New("webhook: timestamp further in the future than the tolerance")
	ErrNoMatchingSignature = errors.New("webhook: no signature matches")
)

func (c *Connector) authErr(err error, detail string) error {
	return &connector.Error{Class: connector.ClassAuth, Connection: c.id, Op: "verify_webhook", Message: detail, Err: err}
}

// VerifyWebhook implements connector.WebhookReceiver. publicURL is unused:
// neither scheme signs the URL.
func (c *Connector) VerifyWebhook(r *http.Request, _ string, body []byte) error {
	if c.scheme == SchemeHMACSHA256Hex {
		return c.verifyHex(r, body)
	}
	return c.verifyStandard(r, body)
}

func (c *Connector) verifyStandard(r *http.Request, body []byte) error {
	id := r.Header.Get(HeaderID)
	ts := r.Header.Get(HeaderTimestamp)
	sigs := r.Header.Get(HeaderSignature)
	if id == "" || ts == "" || sigs == "" {
		return c.authErr(ErrMissingHeader, "webhook-id, webhook-timestamp and webhook-signature are required")
	}
	sec, err := strconv.ParseInt(ts, 10, 64)
	if err != nil {
		return c.authErr(ErrInvalidTimestamp, "")
	}
	// The timestamp is checked before the signature so that a stale but
	// validly signed message (a replay) is reported as such.
	now := c.clk.Now()
	sent := time.Unix(sec, 0)
	if now.Sub(sent) > c.tolerance {
		return c.authErr(ErrTimestampTooOld, "")
	}
	if sent.Sub(now) > c.tolerance {
		return c.authErr(ErrTimestampTooNew, "")
	}
	mac := hmac.New(sha256.New, c.key)
	mac.Write([]byte(id))
	mac.Write([]byte{'.'})
	mac.Write([]byte(ts))
	mac.Write([]byte{'.'})
	mac.Write(body)
	expected := mac.Sum(nil)
	// The header is a space-delimited list of "<version>,<base64>". Senders
	// list several during secret rotation, and may add versions this
	// verifier does not implement (v1a/v2a asymmetric signatures): those are
	// skipped, never treated as a failure of the whole header. Every entry
	// is checked (no early exit) so timing does not reveal which matched.
	ok := false
	for _, entry := range strings.Fields(sigs) {
		version, sig, found := strings.Cut(entry, ",")
		if !found || version != "v1" {
			continue
		}
		got, err := base64.StdEncoding.DecodeString(sig)
		if err != nil {
			continue
		}
		if hmac.Equal(got, expected) {
			ok = true
		}
	}
	if !ok {
		return c.authErr(ErrNoMatchingSignature, "")
	}
	return nil
}

func (c *Connector) verifyHex(r *http.Request, body []byte) error {
	h := strings.TrimSpace(r.Header.Get(c.header))
	if h == "" {
		return c.authErr(ErrMissingHeader, c.header+" is required")
	}
	// Accept the common "sha256=<hex>" form as well as bare hex.
	h = strings.TrimPrefix(h, "sha256=")
	got, err := hex.DecodeString(h)
	if err != nil {
		return c.authErr(ErrNoMatchingSignature, "signature is not hex")
	}
	mac := hmac.New(sha256.New, c.key)
	mac.Write(body)
	if !hmac.Equal(got, mac.Sum(nil)) {
		return c.authErr(ErrNoMatchingSignature, "")
	}
	return nil
}
