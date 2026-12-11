package httpx

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/conduitsync/conduit/internal/connector"
)

func TestTransportFailureBeforeWriteIsRetryable(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close() // nothing listens: the dial is refused before any byte is written

	c := New(Options{Connection: "c"})
	_, err = c.Do(context.Background(), Request{Op: "create", Method: "POST", URL: "http://" + addr + "/x", Body: []byte(`{}`), Write: true})
	if got := connector.ClassOf(err); got != connector.ClassRetryable {
		t.Fatalf("class = %v (%v), want retryable", got, err)
	}
}

func TestConnectionDroppedAfterWriteIsUncertain(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Error("no hijacker")
			return
		}
		conn, _, _ := hj.Hijack()
		conn.Close() // request fully received, no response
	}))
	defer srv.Close()

	c := New(Options{Connection: "c"})
	_, err := c.Do(context.Background(), Request{Op: "create", Method: "POST", URL: srv.URL, Body: []byte(`{}`), Write: true})
	if got := connector.ClassOf(err); got != connector.ClassUncertain {
		t.Fatalf("write: class = %v (%v), want uncertain", got, err)
	}
	_, err = c.Do(context.Background(), Request{Op: "get", Method: "GET", URL: srv.URL})
	if got := connector.ClassOf(err); got != connector.ClassRetryable {
		t.Fatalf("read: class = %v (%v), want retryable", got, err)
	}
}

func TestStatusClassification(t *testing.T) {
	status := http.StatusTooManyRequests
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if status == http.StatusTooManyRequests {
			w.Header().Set("Retry-After", "7")
		}
		w.WriteHeader(status)
	}))
	defer srv.Close()
	c := New(Options{Connection: "c"})

	cases := []struct {
		status int
		write  bool
		want   connector.Class
	}{
		{429, true, connector.ClassRetryable},
		{502, true, connector.ClassUncertain},
		{502, false, connector.ClassRetryable},
		{400, true, connector.ClassRejected},
		{404, true, connector.ClassNotFound},
	}
	for _, tc := range cases {
		status = tc.status
		_, err := c.Do(context.Background(), Request{Op: "op", Method: "POST", URL: srv.URL, Write: tc.write})
		if got := connector.ClassOf(err); got != tc.want {
			t.Errorf("status %d write=%v: class %v, want %v", tc.status, tc.write, got, tc.want)
		}
		if tc.status == 429 && connector.RetryAfterOf(err) != 7*time.Second {
			t.Errorf("retry-after = %v", connector.RetryAfterOf(err))
		}
	}
}

type countingTokens struct {
	tokens      []string
	invalidated []string
}

func (c *countingTokens) Token(context.Context) (string, error) { return c.tokens[0], nil }
func (c *countingTokens) Invalidate(_ context.Context, tok string) error {
	c.invalidated = append(c.invalidated, tok)
	c.tokens = c.tokens[1:]
	return nil
}

func TestUnauthorizedRefreshesOnce(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fresh" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	tok := &countingTokens{tokens: []string{"stale", "fresh"}}
	c := New(Options{Connection: "c", Auth: BearerAuth{Tokens: tok}, Tokens: tok})
	if _, err := c.Do(context.Background(), Request{Op: "get", Method: "GET", URL: srv.URL}); err != nil {
		t.Fatal(err)
	}
	if len(tok.invalidated) != 1 || tok.invalidated[0] != "stale" {
		t.Fatalf("invalidated = %v", tok.invalidated)
	}
}
