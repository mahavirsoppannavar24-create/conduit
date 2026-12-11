// Package httpx is the HTTP client every SaaS connector uses. It enforces
// the two properties the write-intent protocol depends on:
//
//  1. Sent detection: a transport failure is classified as retryable only if
//     the request was provably not written to the network (httptrace
//     WroteRequest never fired). Otherwise a failed write is uncertain.
//  2. Rate coordination: every request first acquires tokens from the
//     deployment-wide limiter and reports provider throttling signals back.
//
// It also bounds in-flight requests per connection, bounds response sizes,
// applies authentication and records metrics. It never retries a request on
// its own except once after a 401 with a refreshed token, which is safe
// because a 401 means the request was not processed.
package httpx

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"strconv"
	"time"

	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/telemetry"
)

// Auth applies credentials to a request.
type Auth interface {
	Apply(ctx context.Context, r *http.Request) (token string, err error)
}

// BearerAuth authenticates with "Authorization: Bearer <token>" from a TokenSource.
type BearerAuth struct{ Tokens connector.TokenSource }

// Apply implements Auth.
func (b BearerAuth) Apply(ctx context.Context, r *http.Request) (string, error) {
	t, err := b.Tokens.Token(ctx)
	if err != nil {
		return "", err
	}
	r.Header.Set("Authorization", "Bearer "+t)
	return t, nil
}

// RawHeaderAuth sets a header to a static value (ClickUp personal tokens use
// "Authorization: <token>" without a scheme).
type RawHeaderAuth struct {
	Header string
	Value  string
}

// Apply implements Auth.
func (h RawHeaderAuth) Apply(_ context.Context, r *http.Request) (string, error) {
	r.Header.Set(h.Header, h.Value)
	return "", nil
}

// Options configures a Client.
type Options struct {
	Connection string
	HTTP       *http.Client
	Limiter    connector.Limiter
	Auth       Auth
	// Tokens, when set, is invalidated on 401 to force a refresh.
	Tokens      connector.TokenSource
	Clock       clock.Clock
	Metrics     *telemetry.Metrics
	MaxInFlight int
	// MaxRateWait is the longest the client waits for rate tokens inside one
	// call before giving up with a retryable error carrying the wait.
	MaxRateWait time.Duration
	// MaxResponseBytes bounds response bodies (default 32 MiB).
	MaxResponseBytes int64
	// RateFeedback extracts provider rate-limit signals from a response,
	// keyed by bucket. Called for every response, including 429s.
	RateFeedback func(buckets []string, resp *Response) map[string]connector.Feedback
	UserAgent    string
}

// Client is a connector's HTTP client.
type Client struct {
	o   Options
	sem chan struct{}
}

// New returns a Client.
func New(o Options) *Client {
	if o.HTTP == nil {
		o.HTTP = &http.Client{}
	}
	if o.Clock == nil {
		o.Clock = clock.Real{}
	}
	if o.MaxInFlight <= 0 {
		o.MaxInFlight = 4
	}
	if o.MaxRateWait <= 0 {
		o.MaxRateWait = 5 * time.Second
	}
	if o.MaxResponseBytes <= 0 {
		o.MaxResponseBytes = 32 << 20
	}
	if o.UserAgent == "" {
		o.UserAgent = "conduit"
	}
	return &Client{o: o, sem: make(chan struct{}, o.MaxInFlight)}
}

// Request is one HTTP request.
type Request struct {
	// Op names the operation for metrics and errors ("search", "upsert").
	Op     string
	Method string
	URL    string
	Header http.Header
	Body   []byte
	// Buckets are the rate-limit buckets this request draws from.
	Buckets []string
	// Write marks requests with side effects; transport failures after the
	// request was written are then uncertain rather than retryable.
	Write bool
}

// Response is a fully read HTTP response.
type Response struct {
	Status int
	Header http.Header
	Body   []byte
	// usedToken is the access token the request carried, so a 401 handler
	// invalidates exactly that token and not one refreshed concurrently.
	usedToken string
}

// Do sends req. Non-2xx responses are returned as a *connector.Error with a
// default classification (see DefaultClass); connectors refine it by
// inspecting the error's response with their own classifier before
// returning to the engine. The *Response is returned alongside the error
// for non-2xx statuses.
func (c *Client) Do(ctx context.Context, req Request) (*Response, error) {
	if err := c.acquire(ctx, req); err != nil {
		return nil, err
	}
	select {
	case c.sem <- struct{}{}:
	case <-ctx.Done():
		return nil, c.notSent(req, ctx.Err())
	}
	defer func() { <-c.sem }()

	resp, sent, err := c.send(ctx, req)
	if err == nil && resp.Status == http.StatusUnauthorized && c.o.Tokens != nil {
		// The provider did not process the request; refresh and try once more.
		if ierr := c.o.Tokens.Invalidate(ctx, resp.usedToken); ierr != nil {
			return resp, &connector.Error{Class: connector.ClassAuth, Connection: c.o.Connection, Op: req.Op, Status: 401, Err: ierr}
		}
		resp, sent, err = c.send(ctx, req)
	}
	if err != nil {
		if !sent {
			return nil, c.notSent(req, err)
		}
		class := connector.ClassUncertain
		if !req.Write {
			class = connector.ClassRetryable
		}
		return nil, &connector.Error{Class: class, Connection: c.o.Connection, Op: req.Op, Sent: true, Err: err}
	}
	c.feedback(ctx, req, resp)
	if resp.Status >= 200 && resp.Status < 300 {
		return resp, nil
	}
	return resp, &connector.Error{
		Class: DefaultClass(resp.Status, req.Write), Connection: c.o.Connection, Op: req.Op,
		Status: resp.Status, Sent: true, RetryAfter: RetryAfter(resp.Header, c.o.Clock.Now()),
		Message: snippet(resp.Body),
	}
}

func (c *Client) notSent(req Request, err error) error {
	return &connector.Error{Class: connector.ClassRetryable, Connection: c.o.Connection, Op: req.Op, Err: err}
}

func (c *Client) acquire(ctx context.Context, req Request) error {
	if c.o.Limiter == nil || len(req.Buckets) == 0 {
		return nil
	}
	start := c.o.Clock.Now()
	for {
		wait, err := c.o.Limiter.Acquire(ctx, req.Buckets, 1)
		if err != nil {
			return c.notSent(req, fmt.Errorf("rate limiter: %w", err))
		}
		if wait == 0 {
			c.observeWait(req, c.o.Clock.Now().Sub(start))
			return nil
		}
		elapsed := c.o.Clock.Now().Sub(start)
		if elapsed+wait > c.o.MaxRateWait || deadlineBefore(ctx, c.o.Clock.Now().Add(wait)) {
			return &connector.Error{Class: connector.ClassRetryable, Connection: c.o.Connection, Op: req.Op,
				RetryAfter: wait, Message: "rate limit budget exhausted"}
		}
		if err := c.o.Clock.Sleep(ctx, wait); err != nil {
			return c.notSent(req, err)
		}
	}
}

func deadlineBefore(ctx context.Context, t time.Time) bool {
	d, ok := ctx.Deadline()
	return ok && d.Before(t)
}

func (c *Client) observeWait(req Request, d time.Duration) {
	if c.o.Metrics == nil {
		return
	}
	for _, b := range req.Buckets {
		c.o.Metrics.RateLimitWait.WithLabelValues(b).Observe(d.Seconds())
	}
}

func (c *Client) send(ctx context.Context, req Request) (*Response, bool, error) {
	var sent bool
	trace := &httptrace.ClientTrace{
		WroteRequest: func(httptrace.WroteRequestInfo) { sent = true },
	}
	hreq, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), req.Method, req.URL, bytes.NewReader(req.Body))
	if err != nil {
		return nil, false, err
	}
	for k, vs := range req.Header {
		for _, v := range vs {
			hreq.Header.Add(k, v)
		}
	}
	hreq.Header.Set("User-Agent", c.o.UserAgent)
	if len(req.Body) > 0 && hreq.Header.Get("Content-Type") == "" {
		hreq.Header.Set("Content-Type", "application/json")
	}
	var token string
	if c.o.Auth != nil {
		if token, err = c.o.Auth.Apply(ctx, hreq); err != nil {
			var ce *connector.Error
			if errors.As(err, &ce) {
				return nil, false, err
			}
			return nil, false, &connector.Error{Class: connector.ClassAuth, Connection: c.o.Connection, Op: req.Op, Err: err}
		}
	}
	start := c.o.Clock.Now()
	hresp, err := c.o.HTTP.Do(hreq)
	c.observe(req, start, hresp, err)
	if err != nil {
		// Dial, DNS and TLS handshake failures happen before the request is
		// written, so WroteRequest has not fired and sent is false.
		return nil, sent, err
	}
	defer hresp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(hresp.Body, c.o.MaxResponseBytes+1))
	if err != nil {
		// Headers arrived, so the provider processed (or is processing) the request.
		return nil, true, fmt.Errorf("read response: %w", err)
	}
	if int64(len(body)) > c.o.MaxResponseBytes {
		return nil, true, fmt.Errorf("response exceeds %d bytes", c.o.MaxResponseBytes)
	}
	return &Response{Status: hresp.StatusCode, Header: hresp.Header, Body: body, usedToken: token}, true, nil
}

func (c *Client) observe(req Request, start time.Time, resp *http.Response, err error) {
	if c.o.Metrics == nil {
		return
	}
	class := "transport"
	if err == nil {
		class = strconv.Itoa(resp.StatusCode/100) + "xx"
	}
	c.o.Metrics.ProviderRequests.WithLabelValues(c.o.Connection, req.Op, class).Inc()
	c.o.Metrics.ProviderLatency.WithLabelValues(c.o.Connection, req.Op).Observe(c.o.Clock.Now().Sub(start).Seconds())
}

func (c *Client) feedback(ctx context.Context, req Request, resp *Response) {
	if c.o.Limiter == nil || len(req.Buckets) == 0 {
		return
	}
	var fbs map[string]connector.Feedback
	if c.o.RateFeedback != nil {
		fbs = c.o.RateFeedback(req.Buckets, resp)
	}
	if resp.Status == http.StatusTooManyRequests {
		if fbs == nil {
			fbs = map[string]connector.Feedback{}
		}
		ra := RetryAfter(resp.Header, c.o.Clock.Now())
		for _, b := range req.Buckets {
			fb := fbs[b]
			fb.Throttled = true
			if fb.RetryAfter == 0 {
				fb.RetryAfter = ra
			}
			fbs[b] = fb
		}
	}
	for b, fb := range fbs {
		// Feedback failures only degrade rate accuracy; the request outcome stands.
		_ = c.o.Limiter.Feedback(ctx, b, fb)
		if fb.Throttled && c.o.Metrics != nil {
			c.o.Metrics.RateLimitPauses.WithLabelValues(b).Inc()
		}
	}
}

// DefaultClass classifies an HTTP status without provider-specific knowledge.
// 429 is retryable because providers reject before processing. 5xx on writes
// is uncertain: a gateway may have forwarded the request. 409 and 412 are
// left as conflicts for connectors to refine; other 4xx are rejections.
func DefaultClass(status int, write bool) connector.Class {
	switch {
	case status == http.StatusTooManyRequests:
		return connector.ClassRetryable
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return connector.ClassAuth
	case status == http.StatusNotFound:
		return connector.ClassNotFound
	case status == http.StatusConflict || status == http.StatusPreconditionFailed:
		return connector.ClassConflict
	case status >= 500:
		if write {
			return connector.ClassUncertain
		}
		return connector.ClassRetryable
	case status == http.StatusRequestTimeout:
		if write {
			return connector.ClassUncertain
		}
		return connector.ClassRetryable
	}
	return connector.ClassRejected
}

// RetryAfter parses a Retry-After header (seconds or HTTP date).
func RetryAfter(h http.Header, now time.Time) time.Duration {
	v := h.Get("Retry-After")
	if v == "" {
		return 0
	}
	if s, err := strconv.Atoi(v); err == nil && s >= 0 {
		return time.Duration(s) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil && t.After(now) {
		return t.Sub(now)
	}
	return 0
}

func snippet(b []byte) string {
	const max = 512
	if len(b) > max {
		return string(b[:max]) + "..."
	}
	return string(b)
}
