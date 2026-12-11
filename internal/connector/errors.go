package connector

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Class classifies a connector error by what it implies about the effect.
// The classification drives the intent state machine; getting it wrong in
// the "not applied" direction risks duplicate effects, so connectors must
// only return ClassRetryable when the provider guarantees nothing happened.
type Class uint8

const (
	// ClassUncertain: the request may have been applied (timeout or reset
	// after the request was written, ambiguous 5xx). The intent becomes
	// UNKNOWN and is resolved by verification, never by blind resend.
	ClassUncertain Class = iota
	// ClassRetryable: the request was not applied and may be resent
	// (rate-limited, transport failure before the request was written,
	// provider statuses documented as not applied).
	ClassRetryable
	// ClassRejected: the provider refused the request permanently
	// (validation, permission on the specific object). Resending unchanged
	// will fail again.
	ClassRejected
	// ClassConflict: the update's precondition failed because the record
	// changed since BaseVersion (QuickBooks stale SyncToken, SQL CAS miss).
	ClassConflict
	// ClassDuplicate: the provider reports a uniqueness violation on create
	// (QuickBooks duplicate DisplayName). The record may be ours.
	ClassDuplicate
	// ClassNotFound: the target record does not exist.
	ClassNotFound
	// ClassAuth: credentials are invalid, expired beyond refresh, or revoked.
	ClassAuth
	// ClassUnavailable: the capability is not configured for this connection.
	ClassUnavailable
)

var classNames = [...]string{"uncertain", "retryable", "rejected", "conflict", "duplicate", "not_found", "auth", "unavailable"}

func (c Class) String() string {
	if int(c) < len(classNames) {
		return classNames[c]
	}
	return fmt.Sprintf("class(%d)", uint8(c))
}

// Error is a classified connector error.
type Error struct {
	Class      Class
	Connection string
	Op         string
	// Status is the HTTP status, 0 for non-HTTP failures.
	Status int
	// Code is the provider error code when one exists (QuickBooks "5010").
	Code    string
	Message string
	// RetryAfter is the provider-requested wait for ClassRetryable.
	RetryAfter time.Duration
	// Sent reports whether the request was (at least partially) written to
	// the network. Always false for ClassRetryable transport failures.
	Sent bool
	// AuthorizationRequired reports that the connection has no usable
	// credential and only an operator can supply one (authorize the
	// connection, import a token, or set the configured token). The request
	// was not sent. Such errors are never worth retrying on a timer: callers
	// park the connection's work until the credential is stored.
	AuthorizationRequired bool
	Err                   error
}

func (e *Error) Error() string {
	s := fmt.Sprintf("%s %s: %s", e.Connection, e.Op, e.Class)
	if e.Status != 0 {
		s += fmt.Sprintf(" (HTTP %d", e.Status)
		if e.Code != "" {
			s += " code " + e.Code
		}
		s += ")"
	}
	if e.Message != "" {
		s += ": " + e.Message
	}
	if e.Err != nil {
		s += ": " + e.Err.Error()
	}
	return s
}

func (e *Error) Unwrap() error { return e.Err }

// ErrResyncRequired is returned (wrapped) by Poll and RunCDC when the
// provider can no longer serve changes from the stored position: QuickBooks
// CDC older than its 30-day window, a replication slot that was dropped or
// invalidated. The cursor moves to status resync_required and a full
// reconciliation is requested.
var ErrResyncRequired = errors.New("connector: position no longer available at the source; resynchronization required")

// ClassOf returns the class of err. Context cancellation of the caller is
// reported as uncertain for writes, because cancellation can race with the
// provider applying the request; for reads callers treat it as retryable.
// Errors that are not *Error are uncertain.
func ClassOf(err error) Class {
	var ce *Error
	if errors.As(err, &ce) {
		return ce.Class
	}
	return ClassUncertain
}

// RetryAfterOf returns the provider-requested wait carried by err.
func RetryAfterOf(err error) time.Duration {
	var ce *Error
	if errors.As(err, &ce) {
		return ce.RetryAfter
	}
	return 0
}

// Unavailable returns a ClassUnavailable error for a missing capability or
// configuration. It is the only acceptable response to "not configured":
// connectors never fabricate success.
func Unavailable(connection, op, reason string) error {
	return &Error{Class: ClassUnavailable, Connection: connection, Op: op, Message: reason}
}

// IsAuthorizationRequired reports whether err says that the connection has
// no usable credential: some *Error in its chain has AuthorizationRequired
// set. The HTTP client wraps token failures (a not-sent request is
// retryable at its level), so the whole chain is searched, not only the
// outermost error.
func IsAuthorizationRequired(err error) bool {
	for err != nil {
		var ce *Error
		if !errors.As(err, &ce) {
			return false
		}
		if ce.AuthorizationRequired {
			return true
		}
		err = ce.Err
	}
	return false
}

// IsContextError reports whether err stems from context cancellation or deadline.
func IsContextError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}
