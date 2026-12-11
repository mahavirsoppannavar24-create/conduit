package postgres

import (
	"errors"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/conduitsync/conduit/internal/connector"
)

// classify maps a database error to a connector class.
//
// Every statement this package sends is a single statement in an implicit
// transaction (extended protocol, one Sync). That makes the server's answer
// decisive:
//
//   - An ERROR-severity response means the implicit transaction rolled back,
//     including failures raised at commit (deferred constraints, serializable
//     conflicts). Nothing was applied, so transient conditions (serialization
//     failure, deadlock, lock timeout, statement timeout, resource
//     exhaustion) are Retryable and the rest are permanent (Rejected) or
//     credential problems (Auth).
//   - A FATAL or PANIC response terminates the session. It can arrive after
//     the statement completed but before the commit was acknowledged, so a
//     write's outcome is unknown: Uncertain.
//   - A transport failure before anything was written (pgconn marks these
//     safe to retry, and pool acquisition happens before any send) is
//     Retryable; any other transport failure, including a context deadline
//     while waiting for the reply, is Uncertain for writes.
//
// Reads are never Uncertain: they have no effect, so every transient read
// failure is Retryable.
func classify(conn, op string, err error, write bool) *connector.Error {
	ce := &connector.Error{Connection: conn, Op: op, Err: err}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		ce.Code = pgErr.Code
		ce.Message = pgErr.Message
		if pgErr.ConstraintName != "" {
			ce.Message += " (constraint " + pgErr.ConstraintName + ")"
		}
		ce.Sent = true
		if write && (pgErr.Severity == "FATAL" || pgErr.Severity == "PANIC") {
			ce.Class = connector.ClassUncertain
			return ce
		}
		ce.Class = classOfSQLState(pgErr.Code)
		return ce
	}
	if !write {
		ce.Class = connector.ClassRetryable
		return ce
	}
	if pgconn.SafeToRetry(err) {
		ce.Class = connector.ClassRetryable
		return ce
	}
	ce.Class = connector.ClassUncertain
	ce.Sent = true
	return ce
}

// classOfSQLState classifies a rolled-back statement by SQLSTATE.
func classOfSQLState(code string) connector.Class {
	switch code {
	case "40001", "40P01", // serialization_failure, deadlock_detected
		"55P03", // lock_not_available
		"57014", // query_canceled (statement_timeout)
		"57P01", "57P02", "57P03":
		return connector.ClassRetryable
	}
	switch {
	case strings.HasPrefix(code, "28"): // invalid authorization
		return connector.ClassAuth
	case strings.HasPrefix(code, "08"), // connection exception
		strings.HasPrefix(code, "53"), // insufficient resources
		strings.HasPrefix(code, "58"), // system error
		strings.HasPrefix(code, "40"): // other transaction rollbacks
		return connector.ClassRetryable
	case strings.HasPrefix(code, "22"), // data exception
		strings.HasPrefix(code, "23"), // integrity constraint violation (incl. unique on other columns)
		strings.HasPrefix(code, "42"), // syntax error or access rule violation
		strings.HasPrefix(code, "0A"), // feature not supported
		strings.HasPrefix(code, "2F"), strings.HasPrefix(code, "39"), strings.HasPrefix(code, "P0"):
		return connector.ClassRejected
	}
	// Unknown ERROR-class conditions still rolled back; retrying is safe and
	// the intent fails after MaxAttempts if the condition persists.
	return connector.ClassRetryable
}

// wrapUnavailable returns an Unavailable error for a configuration problem.
func wrapUnavailable(conn, op, msg string) error {
	return &connector.Error{Class: connector.ClassUnavailable, Connection: conn, Op: op, Message: msg}
}

func rejected(conn, op, msg string) error {
	return &connector.Error{Class: connector.ClassRejected, Connection: conn, Op: op, Message: msg}
}
