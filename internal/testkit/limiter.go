package testkit

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/conduitsync/conduit/internal/connector"
)

// UnlimitedLimiter grants every acquisition and records feedback, for tests
// that do not exercise rate limiting.
type UnlimitedLimiter struct {
	mu            sync.Mutex
	Acquired      map[string]int
	FeedbackCalls []FeedbackCall
	Specs         []connector.BucketSpec
}

// FeedbackCall records one Feedback invocation.
type FeedbackCall struct {
	Key string
	FB  connector.Feedback
}

var _ connector.Limiter = (*UnlimitedLimiter)(nil)

// Acquire implements connector.Limiter.
func (l *UnlimitedLimiter) Acquire(_ context.Context, keys []string, n int) (time.Duration, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.Acquired == nil {
		l.Acquired = map[string]int{}
	}
	for _, k := range keys {
		l.Acquired[k] += n
	}
	return 0, nil
}

// Feedback implements connector.Limiter.
func (l *UnlimitedLimiter) Feedback(_ context.Context, key string, fb connector.Feedback) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.FeedbackCalls = append(l.FeedbackCalls, FeedbackCall{Key: key, FB: fb})
	return nil
}

// Ensure implements connector.Limiter.
func (l *UnlimitedLimiter) Ensure(_ context.Context, specs []connector.BucketSpec) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.Specs = append(l.Specs, specs...)
	return nil
}

// StaticTokens is a TokenSource over a fixed token list: Invalidate of the
// current token advances to the next one.
type StaticTokens struct {
	mu          sync.Mutex
	tokens      []string
	Invalidated []string
}

// NewStaticTokens returns a token source yielding tokens in order.
func NewStaticTokens(tokens ...string) *StaticTokens {
	return &StaticTokens{tokens: tokens}
}

var _ connector.TokenSource = (*StaticTokens)(nil)

// Token implements connector.TokenSource.
func (s *StaticTokens) Token(context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.tokens) == 0 {
		return "", &connector.Error{Class: connector.ClassAuth, Op: "token", Message: "no token available"}
	}
	return s.tokens[0], nil
}

// Invalidate implements connector.TokenSource.
func (s *StaticTokens) Invalidate(_ context.Context, token string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Invalidated = append(s.Invalidated, token)
	if len(s.tokens) > 0 && s.tokens[0] == token {
		s.tokens = s.tokens[1:]
	}
	if len(s.tokens) == 0 {
		return fmt.Errorf("static tokens exhausted")
	}
	return nil
}
