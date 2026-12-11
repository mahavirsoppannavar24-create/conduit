package clickup

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connector/httpx"
)

// apiError is ClickUp's error body: {"err": "...", "ECODE": "..."}.
type apiError struct {
	Err   string `json:"err"`
	ECode string `json:"ECODE"`
}

// classify refines httpx's default classification with ClickUp's
// semantics. Transport errors keep httpx's sent/not-sent classification.
func (c *Connector) classify(req httpx.Request, resp *httpx.Response, err error) error {
	var ce *connector.Error
	if !errors.As(err, &ce) || resp == nil || ce.Status == 0 {
		return err
	}
	out := *ce
	var body apiError
	if json.Unmarshal(resp.Body, &body) == nil {
		if body.Err != "" {
			out.Message = body.Err
		}
		out.Code = body.ECode
	}
	switch status := resp.Status; {
	case status == http.StatusTooManyRequests:
		out.Class = connector.ClassRetryable
		if reset, ok := resetAt(resp.Header); ok {
			if d := reset.Sub(c.clock.Now()); d > out.RetryAfter {
				out.RetryAfter = d
			}
		}
	case status == http.StatusBadRequest:
		out.Class = connector.ClassRejected
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		out.Class = connector.ClassAuth
	case status == http.StatusNotFound:
		out.Class = connector.ClassNotFound
	case status >= 500:
		if req.Write {
			out.Class = connector.ClassUncertain
		} else {
			out.Class = connector.ClassRetryable
		}
	}
	return &out
}

// resetAt parses X-RateLimit-Reset, documented as a Unix timestamp. Values
// too large for seconds are read as milliseconds.
func resetAt(h http.Header) (time.Time, bool) {
	v := h.Get("X-RateLimit-Reset")
	if v == "" {
		return time.Time{}, false
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n <= 0 {
		return time.Time{}, false
	}
	if n > 1e12 {
		return time.UnixMilli(n), true
	}
	return time.Unix(n, 0), true
}

func headerFloat(h http.Header, name string) (*float64, bool) {
	v := h.Get(name)
	if v == "" {
		return nil, false
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil || f < 0 {
		return nil, false
	}
	return &f, true
}

// rateFeedback forwards X-RateLimit-Limit/-Remaining/-Reset to the limiter.
// When the window is exhausted or a 429 arrives the bucket pauses until the
// reset time.
func (c *Connector) rateFeedback(buckets []string, resp *httpx.Response) map[string]connector.Feedback {
	var fb connector.Feedback
	set := false
	if v, ok := headerFloat(resp.Header, "X-RateLimit-Limit"); ok {
		fb.Limit, set = v, true
	}
	if v, ok := headerFloat(resp.Header, "X-RateLimit-Remaining"); ok {
		fb.Remaining, set = v, true
	}
	if t, ok := resetAt(resp.Header); ok {
		fb.ResetAt, set = t, true
	}
	if resp.Status == http.StatusTooManyRequests {
		fb.Throttled, set = true, true
		if !fb.ResetAt.IsZero() {
			fb.RetryAfter = max(fb.ResetAt.Sub(c.clock.Now()), 0)
		}
	}
	if !set {
		return nil
	}
	out := map[string]connector.Feedback{}
	for _, b := range buckets {
		if b == c.bucket {
			out[b] = fb
		}
	}
	return out
}
