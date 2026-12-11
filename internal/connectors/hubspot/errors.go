package hubspot

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connector/httpx"
)

// apiError is HubSpot's error body. 429 bodies add errorType RATE_LIMIT and
// policyName naming the exceeded limit.
type apiError struct {
	Status        string `json:"status"`
	Message       string `json:"message"`
	Category      string `json:"category"`
	CorrelationID string `json:"correlationId"`
	ErrorType     string `json:"errorType"`
	PolicyName    string `json:"policyName"`
}

func parseAPIError(b []byte) apiError {
	var e apiError
	_ = json.Unmarshal(b, &e)
	return e
}

// Policy names seen in 429 bodies. HubSpot documents DAILY and refers to the
// ten-second rolling burst limit; SECONDLY appears on the search limit.
const (
	policyDaily       = "DAILY"
	policyTenSecondly = "TEN_SECONDLY_ROLLING"
	policySecondly    = "SECONDLY"
)

// classify refines httpx's default classification with HubSpot's
// documented semantics. Transport errors (no response) keep httpx's class,
// which already distinguishes "not sent" (retryable) from "sent" (uncertain
// for writes).
func (c *Connector) classify(req httpx.Request, resp *httpx.Response, err error) error {
	var ce *connector.Error
	if !errors.As(err, &ce) || resp == nil || ce.Status == 0 {
		return err
	}
	out := *ce
	body := parseAPIError(resp.Body)
	if body.Message != "" {
		out.Message = body.Message
	}
	out.Code = body.Category
	switch status := resp.Status; {
	case status == http.StatusTooManyRequests:
		out.Class = connector.ClassRetryable
		out.Code = body.PolicyName
		if d := c.policyPause(body.PolicyName, resp.Header); d > out.RetryAfter {
			out.RetryAfter = d
		}
	case status == http.StatusBadRequest || status == http.StatusUnprocessableEntity:
		out.Class = connector.ClassRejected
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		// 401: token invalid after httpx's single refresh; 403: missing scopes
		// or a revoked installation. Both need operator action on the grant.
		out.Class = connector.ClassAuth
	case status == http.StatusNotFound:
		out.Class = connector.ClassNotFound
	case status == http.StatusConflict:
		// On upsert a 409 means another record already holds a value of a
		// different unique property: resending cannot succeed. On update it is
		// a concurrent modification (rare).
		if req.Op == "upsert" {
			out.Class = connector.ClassRejected
		} else {
			out.Class = connector.ClassConflict
		}
	case status >= 500:
		if req.Write {
			out.Class = connector.ClassUncertain
		} else {
			out.Class = connector.ClassRetryable
		}
	}
	return &out
}

// categoryClass classifies an error inside a 207 multi-status batch response.
func (c *Connector) categoryClass(category string) connector.Class {
	switch category {
	case "VALIDATION_ERROR", "CONFLICT", "INVALID_EMAIL", "PROPERTY_DOESNT_EXIST":
		return connector.ClassRejected
	case "OBJECT_NOT_FOUND":
		return connector.ClassNotFound
	case "RATE_LIMITS":
		return connector.ClassRetryable
	}
	// Unknown categories may hide a partial effect; verify instead of resending.
	return connector.ClassUncertain
}

// policyPause is how long the limit named in a 429 lasts.
func (c *Connector) policyPause(policy string, h http.Header) time.Duration {
	switch policy {
	case policyDaily:
		now := c.clock.Now()
		return nextUTCMidnight(now).Sub(now)
	case policyTenSecondly:
		if ms, ok := headerFloat(h, "X-HubSpot-RateLimit-Interval-Milliseconds"); ok && ms > 0 {
			return time.Duration(ms) * time.Millisecond
		}
		return 10 * time.Second
	case policySecondly:
		return time.Second
	}
	return 0
}

// nextUTCMidnight approximates the daily reset. HubSpot resets daily limits
// at midnight in the account's time zone, which the connector does not know;
// pausing until UTC midnight can end early or late by the zone offset, and
// the next 429 corrects it.
func nextUTCMidnight(now time.Time) time.Time {
	u := now.UTC()
	return time.Date(u.Year(), u.Month(), u.Day()+1, 0, 0, 0, 0, time.UTC)
}

func headerFloat(h http.Header, name string) (float64, bool) {
	v := h.Get(name)
	if v == "" {
		return 0, false
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil || f < 0 {
		return 0, false
	}
	return f, true
}

// rateFeedback maps HubSpot rate signals to limiter feedback. Responses to
// non-search requests carry X-HubSpot-RateLimit-Max/-Remaining for the
// ten-second window (private apps also -Daily/-Daily-Remaining); search
// responses carry none. A 429 body's policyName says which limit was hit.
func (c *Connector) rateFeedback(buckets []string, resp *httpx.Response) map[string]connector.Feedback {
	has := map[string]bool{}
	for _, b := range buckets {
		has[b] = true
	}
	out := map[string]connector.Feedback{}
	now := c.clock.Now()
	if has[c.burst] {
		var fb connector.Feedback
		set := false
		if v, ok := headerFloat(resp.Header, "X-HubSpot-RateLimit-Max"); ok {
			fb.Limit, set = &v, true
		}
		if v, ok := headerFloat(resp.Header, "X-HubSpot-RateLimit-Remaining"); ok {
			fb.Remaining, set = &v, true
		}
		if v, ok := headerFloat(resp.Header, "X-HubSpot-RateLimit-Daily-Remaining"); ok && v == 0 {
			zero := 0.0
			fb.Remaining, fb.ResetAt, set = &zero, nextUTCMidnight(now), true
		}
		if set {
			out[c.burst] = fb
		}
	}
	if resp.Status != http.StatusTooManyRequests {
		return out
	}
	policy := parseAPIError(resp.Body).PolicyName
	pause := c.policyPause(policy, resp.Header)
	target := ""
	switch policy {
	case policyDaily, policyTenSecondly:
		target = c.burst
	case policySecondly:
		target = c.burst
		if has[c.search] {
			target = c.search
		}
	}
	if target == "" || !has[target] {
		return out // httpx marks every bucket of the request throttled
	}
	fb := out[target]
	fb.Throttled, fb.RetryAfter = true, pause
	if policy == policyDaily {
		zero := 0.0
		fb.Remaining, fb.ResetAt = &zero, nextUTCMidnight(now)
	}
	out[target] = fb
	return out
}
