// Package ingress serves the public HTTP listener: provider webhooks and the
// OAuth authorization callback.
//
// A webhook delivery is acknowledged with 200 only after the capture
// transaction that records it has committed (inbox entry plus fetch task, or
// the snapshot event for providers that deliver authoritative snapshots). Any
// failure before that point answers with a status the provider retries
// (503) or a status that tells the sender the request itself is wrong
// (400, 401, 404, 413). Nothing is acknowledged that is not durable.
package ingress

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/conduitsync/conduit/internal/capture"
	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/intake"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/telemetry"
)

// Defaults.
const (
	DefaultMaxBodyBytes  = 1 << 20
	DefaultIngestTimeout = 3 * time.Second
	// RetryAfterSeconds is sent with 503 responses caused by backpressure.
	RetryAfterSeconds = 30
)

// Webhook outcome label values (conduit_webhook_requests_total).
const (
	OutcomeAccepted             = "accepted"
	OutcomeDuplicate            = "duplicate"
	OutcomeBadSignature         = "bad_signature"
	OutcomeRejectedBackpressure = "rejected_backpressure"
	OutcomeError                = "error"
)

// unknownConnectionLabel replaces path values that name no connection in
// metric labels: the path is attacker-controlled and must not create series.
const unknownConnectionLabel = "_unknown"

// Options configures the handler.
type Options struct {
	Store      store.Store
	Intake     *intake.Intake
	Connectors connector.Resolver
	// Tenants maps connection id to tenant id.
	Tenants map[string]string
	// PublicBaseURL is the externally visible base URL (no trailing slash);
	// schemes that sign the URL are verified against PublicBaseURL + RequestURI.
	PublicBaseURL string
	MaxBodyBytes  int64
	// IngestTimeout bounds the capture transaction of one delivery.
	IngestTimeout time.Duration
	// Gate rejects deliveries under backpressure. Optional.
	Gate *capture.Gate
	// OAuthCallback serves GET /oauth/callback; nil answers 404.
	OAuthCallback http.Handler
	Clock         clock.Clock
	Metrics       *telemetry.Metrics
	Logger        *slog.Logger
}

type handler struct {
	o   Options
	log *slog.Logger
	m   *telemetry.Metrics
}

// New returns the public HTTP handler. Store, Intake, Connectors and Clock
// are required.
func New(o Options) http.Handler {
	if o.Store == nil || o.Intake == nil || o.Connectors == nil || o.Clock == nil {
		panic("ingress: Store, Intake, Connectors and Clock are required")
	}
	if o.MaxBodyBytes <= 0 {
		o.MaxBodyBytes = DefaultMaxBodyBytes
	}
	if o.IngestTimeout <= 0 {
		o.IngestTimeout = DefaultIngestTimeout
	}
	o.PublicBaseURL = strings.TrimRight(o.PublicBaseURL, "/")
	h := &handler{o: o, log: o.Logger, m: o.Metrics}
	if h.log == nil {
		h.log = slog.New(slog.DiscardHandler)
	}
	if h.m == nil {
		h.m = telemetry.NewTestMetrics()
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /webhooks/{connection}", h.webhook)
	mux.HandleFunc("GET /oauth/callback", h.oauthCallback)
	return mux
}

func (h *handler) oauthCallback(w http.ResponseWriter, r *http.Request) {
	if h.o.OAuthCallback == nil {
		http.NotFound(w, r)
		return
	}
	h.o.OAuthCallback.ServeHTTP(w, r)
}

// receiver resolves the connection's webhook receiver; ok is false when the
// connection is unknown or does not accept webhooks.
func (h *handler) receiver(conn string) (connector.WebhookReceiver, string, bool) {
	tenant, ok := h.o.Tenants[conn]
	if !ok {
		return nil, "", false
	}
	c, ok := h.o.Connectors.Connector(conn)
	if !ok {
		return nil, "", false
	}
	recv, ok := c.(connector.WebhookReceiver)
	if !ok || !c.Capabilities().Webhooks {
		return nil, "", false
	}
	return recv, tenant, true
}

func (h *handler) webhook(w http.ResponseWriter, r *http.Request) {
	conn := r.PathValue("connection")
	ctx, span := telemetry.Tracer().Start(r.Context(), "ingress.webhook",
		trace.WithSpanKind(trace.SpanKindServer))
	defer span.End()

	status, outcome := h.serveWebhook(ctx, span, w, r, conn)
	span.SetAttributes(attribute.Int("http.response.status_code", status), attribute.String("outcome", outcome))
	if status >= 500 {
		span.SetStatus(codes.Error, outcome)
	}
}

// serveWebhook handles one delivery and returns the status written and the
// outcome label.
func (h *handler) serveWebhook(ctx context.Context, span trace.Span, w http.ResponseWriter, r *http.Request, conn string) (int, string) {
	recv, tenant, ok := h.receiver(conn)
	if !ok {
		h.count(unknownConnectionLabel, OutcomeError)
		http.NotFound(w, r)
		return http.StatusNotFound, OutcomeError
	}
	span.SetAttributes(attribute.String(telemetry.AttrConnection, conn), attribute.String(telemetry.AttrTenant, tenant))
	log := h.log.With(telemetry.AttrConnection, conn, telemetry.AttrTenant, tenant)

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, h.o.MaxBodyBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			h.count(conn, OutcomeError)
			return h.fail(w, http.StatusRequestEntityTooLarge, "request body too large"), OutcomeError
		}
		h.count(conn, OutcomeError)
		return h.fail(w, http.StatusBadRequest, "unreadable request body"), OutcomeError
	}

	// Signature failures carry no detail in the response and never echo
	// the body; the reason is logged for operators.
	if err := recv.VerifyWebhook(r, h.o.PublicBaseURL+r.URL.RequestURI(), body); err != nil {
		log.Warn("webhook signature rejected", "error", err)
		h.count(conn, OutcomeBadSignature)
		return h.fail(w, http.StatusUnauthorized, "invalid signature"), OutcomeBadSignature
	}

	hints, err := recv.ParseWebhook(r, body)
	if err != nil {
		log.Warn("webhook payload rejected", "error", err)
		h.count(conn, OutcomeError)
		return h.fail(w, http.StatusBadRequest, "malformed notification"), OutcomeError
	}

	// Backpressure is checked after authentication so that unauthenticated
	// requests cannot observe it, and before anything is recorded so that
	// the provider's retry is the only copy.
	if h.o.Gate != nil && h.o.Gate.RejectIngress(tenant) {
		h.count(conn, OutcomeRejectedBackpressure)
		w.Header().Set("Retry-After", strconv.Itoa(RetryAfterSeconds))
		return h.fail(w, http.StatusServiceUnavailable, "ingestion backlog; retry later"), OutcomeRejectedBackpressure
	}

	// A snapshot is observed in this request and becomes entity work at
	// once, bypassing the fetch queue that buffers hints while fetchers are
	// paused. Such deliveries pause with the pollers and CDC runners.
	if h.o.Gate != nil && h.o.Gate.Paused(tenant) && h.carriesSnapshot(conn, hints) {
		h.count(conn, OutcomeRejectedBackpressure)
		w.Header().Set("Retry-After", strconv.Itoa(RetryAfterSeconds))
		return h.fail(w, http.StatusServiceUnavailable, "ingestion backlog; retry later"), OutcomeRejectedBackpressure
	}

	res, err := h.capture(ctx, conn, tenant, hints)
	if err != nil {
		if errors.Is(err, intake.ErrInvalidRecord) {
			log.Warn("webhook snapshot rejected", "error", err)
			h.count(conn, OutcomeError)
			return h.fail(w, http.StatusBadRequest, "invalid record in notification"), OutcomeError
		}
		log.Error("webhook capture failed; provider will retry", "error", err)
		span.RecordError(err)
		h.count(conn, OutcomeError)
		return h.fail(w, http.StatusServiceUnavailable, "temporarily unavailable"), OutcomeError
	}
	span.SetAttributes(attribute.Int("hints", len(hints)), attribute.Int("hints.fresh", res.fresh),
		attribute.Int("hints.duplicate", res.duplicate), attribute.Int("hints.ignored", res.ignored))
	if res.ignored > 0 {
		log.Debug("webhook hints for unmapped object types ignored", "count", res.ignored)
	}
	outcome := OutcomeAccepted
	if res.duplicate > 0 && res.fresh == 0 {
		outcome = OutcomeDuplicate
	}
	h.count(conn, outcome)
	// The capture transaction has committed: acknowledging is now safe.
	w.WriteHeader(http.StatusOK)
	return http.StatusOK, outcome
}

// carriesSnapshot reports whether any hint delivers a snapshot of an object
// type a pipeline maps.
func (h *handler) carriesSnapshot(conn string, hints []connector.Hint) bool {
	for _, hint := range hints {
		if hint.Snapshot == nil {
			continue
		}
		objectType := hint.ObjectType
		if objectType == "" {
			objectType = hint.Snapshot.ObjectType
		}
		if h.o.Intake.Maps(conn, objectType) {
			return true
		}
	}
	return false
}

type captureResult struct{ fresh, duplicate, ignored int }

// capture records every hint of one delivery in one transaction.
func (h *handler) capture(ctx context.Context, conn, tenant string, hints []connector.Hint) (captureResult, error) {
	ctx, cancel := context.WithTimeout(ctx, h.o.IngestTimeout)
	defer cancel()
	var res captureResult
	err := h.o.Store.WithIntake(ctx, func(tx store.IntakeTx) error {
		res = captureResult{}
		now := h.o.Clock.Now()
		for _, hint := range hints {
			objectType := hint.ObjectType
			if hint.Snapshot != nil && objectType == "" {
				objectType = hint.Snapshot.ObjectType
			}
			if !h.o.Intake.Maps(conn, objectType) {
				res.ignored++
				continue
			}
			if hint.DedupeKey != "" {
				fresh, err := tx.InsertInbox(conn, hint.DedupeKey)
				if err != nil {
					return err
				}
				if !fresh {
					res.duplicate++
					continue
				}
			}
			res.fresh++
			if hint.Snapshot != nil {
				rec := *hint.Snapshot
				if rec.ObjectType == "" {
					rec.ObjectType = objectType
				}
				if rec.ID == "" {
					rec.ID = hint.ID
				}
				if _, err := h.o.Intake.Observe(tx, conn, rec, store.OriginWebhook, hint.DedupeKey); err != nil {
					return err
				}
				continue
			}
			if hint.ID == "" {
				return fmt.Errorf("%w: %s/%s hint without record id", intake.ErrInvalidRecord, conn, objectType)
			}
			key := store.RecordKey{Connection: conn, ObjectType: objectType, ExternalID: hint.ID}
			if err := tx.EnqueueFetch(key, tenant, now, capture.ReasonWebhook, hint.Deleted); err != nil {
				return err
			}
		}
		return nil
	})
	return res, err
}

func (h *handler) count(conn, outcome string) {
	h.m.WebhookRequests.WithLabelValues(conn, outcome).Inc()
}

// fail writes a short plain-text error and returns status.
func (h *handler) fail(w http.ResponseWriter, status int, msg string) int {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, msg+"\n")
	return status
}
