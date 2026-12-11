// Package telemetry owns the process-wide observability surface: the
// Prometheus metric set (declared here once so every package reports under
// consistent names and labels), structured logging and OpenTelemetry tracing.
package telemetry

import (
	"github.com/prometheus/client_golang/prometheus"
)

// Metrics is the full metric set. Label values are bounded: connection ids,
// object types, intent kinds and classes come from configuration or closed
// enumerations, never from record data.
type Metrics struct {
	// Capture.
	WebhookRequests *prometheus.CounterVec // connection, outcome (accepted|duplicate|bad_signature|rejected_backpressure|error)
	// WebhookEventsSkipped counts events inside accepted deliveries that a
	// connector skipped on purpose: connection, reason (foreign_account: an
	// event of another provider account sharing the app's single target URL;
	// unread_type: an object type the connection does not read).
	WebhookEventsSkipped *prometheus.CounterVec
	ObservationsTotal    *prometheus.CounterVec   // connection, object_type, origin
	StaleObservations    *prometheus.CounterVec   // connection, object_type (dropped by version)
	UnmatchedRecords     *prometheus.CounterVec   // connection, object_type, reason
	CursorLagSeconds     *prometheus.GaugeVec     // connection, stream (now - cursor position time)
	PollDuration         *prometheus.HistogramVec // connection, stream

	// Work queue and leases.
	QueueDue         *prometheus.GaugeVec   // queue (entity|fetch)
	EntityTurns      *prometheus.CounterVec // outcome (ok|fenced|error)
	TurnDuration     prometheus.Histogram
	FencedCommits    *prometheus.CounterVec // component
	EventApplyLagSec prometheus.Histogram   // captured_at -> applied

	// Intents.
	IntentTransitions *prometheus.CounterVec   // connection, kind, from, to
	IntentAttempts    *prometheus.HistogramVec // connection, kind (attempts at settlement)
	IntentsByState    *prometheus.GaugeVec     // connection, state
	UnknownResolved   *prometheus.CounterVec   // connection, resolution (applied|not_applied|superseded)
	IdentityConflicts *prometheus.CounterVec   // connection, object_type

	// Merge.
	FieldChanges     *prometheus.CounterVec // pipeline, field, source
	EchoesSuppressed *prometheus.CounterVec // connection
	ConflictsOpened  *prometheus.CounterVec // pipeline, field, policy
	ConflictsOpen    *prometheus.GaugeVec   // pipeline

	// Provider calls.
	ProviderRequests *prometheus.CounterVec   // connection, op, status_class (2xx|4xx|5xx|transport)
	ProviderLatency  *prometheus.HistogramVec // connection, op
	RateLimitWait    *prometheus.HistogramVec // bucket
	RateLimitPauses  *prometheus.CounterVec   // bucket
	OAuthRefreshes   *prometheus.CounterVec   // connection, outcome (ok|reused|invalid_grant|error)

	// Operations.
	DeadLetters    *prometheus.GaugeVec   // kind
	ReconcileDrift *prometheus.CounterVec // connection, object_type, kind
	BackpressureOn *prometheus.GaugeVec   // tenant (1 when pollers are paused)
	CDCAckLagBytes *prometheus.GaugeVec   // connection (server WAL end - confirmed flush)
	// AuthorizationRequired is 1 while a connection's work is parked
	// because it has no usable credential (connstate.Tracker).
	AuthorizationRequired *prometheus.GaugeVec // connection
}

// Reasons of WebhookEventsSkipped.
const (
	SkipForeignAccount = "foreign_account"
	SkipUnreadType     = "unread_type"
)

// NewMetrics creates and registers the metric set on reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	f := factory{reg: reg}
	return &Metrics{
		WebhookRequests: f.counter("conduit_webhook_requests_total", "Webhook deliveries by outcome.", "connection", "outcome"),
		WebhookEventsSkipped: f.counter("conduit_webhook_events_skipped_total",
			"Events in accepted webhook deliveries that the connector skipped, by reason.", "connection", "reason"),
		ObservationsTotal: f.counter("conduit_observations_total", "Authoritative record snapshots captured.", "connection", "object_type", "origin"),
		StaleObservations: f.counter("conduit_stale_observations_total", "Observations discarded because a newer version was already applied.", "connection", "object_type"),
		UnmatchedRecords:  f.counter("conduit_unmatched_records_total", "Observed records not linked to any entity.", "connection", "object_type", "reason"),
		CursorLagSeconds:  f.gauge("conduit_cursor_lag_seconds", "Age of the newest change covered by a poll or CDC cursor.", "connection", "stream"),
		PollDuration:      f.histogram("conduit_poll_duration_seconds", "Duration of one poll page including durable capture.", "connection", "stream"),

		QueueDue:         f.gauge("conduit_queue_due", "Work items due now.", "queue"),
		EntityTurns:      f.counter("conduit_entity_turns_total", "Entity turns by outcome.", "outcome"),
		TurnDuration:     f.plainHistogram("conduit_entity_turn_seconds", "Duration of one entity turn."),
		FencedCommits:    f.counter("conduit_fenced_commits_total", "Commits rejected because the lease was taken over.", "component"),
		EventApplyLagSec: f.plainHistogram("conduit_event_apply_lag_seconds", "Delay between capture and application of an event."),

		IntentTransitions: f.counter("conduit_intent_transitions_total", "Write-intent state transitions.", "connection", "kind", "from", "to"),
		IntentAttempts:    f.histogram("conduit_intent_attempts", "Send attempts of settled intents.", "connection", "kind"),
		IntentsByState:    f.gauge("conduit_intents", "Non-terminal intents by state.", "connection", "state"),
		UnknownResolved:   f.counter("conduit_unknown_resolved_total", "Resolutions of uncertain write outcomes.", "connection", "resolution"),
		IdentityConflicts: f.counter("conduit_identity_conflicts_total", "Created records already linked to a different entity.", "connection", "object_type"),

		FieldChanges:     f.counter("conduit_field_changes_total", "Canonical field changes by source.", "pipeline", "field", "source"),
		EchoesSuppressed: f.counter("conduit_echoes_suppressed_total", "Observations equal to shadow state (own writes returning).", "connection"),
		ConflictsOpened:  f.counter("conduit_conflicts_opened_total", "Field conflicts detected.", "pipeline", "field", "policy"),
		ConflictsOpen:    f.gauge("conduit_conflicts_open", "Conflicts awaiting manual resolution.", "pipeline"),

		ProviderRequests: f.counter("conduit_provider_requests_total", "Provider API requests.", "connection", "op", "status_class"),
		ProviderLatency:  f.histogram("conduit_provider_request_seconds", "Provider API request latency.", "connection", "op"),
		RateLimitWait:    f.histogram("conduit_rate_limit_wait_seconds", "Time spent waiting for rate-limit tokens.", "bucket"),
		RateLimitPauses:  f.counter("conduit_rate_limit_pauses_total", "Bucket pauses caused by provider throttling.", "bucket"),
		OAuthRefreshes:   f.counter("conduit_oauth_refreshes_total", "OAuth token refreshes.", "connection", "outcome"),

		DeadLetters:    f.gauge("conduit_dead_letters", "Unresolved dead letters.", "kind"),
		ReconcileDrift: f.counter("conduit_reconcile_drift_total", "Drift found by reconciliation.", "connection", "object_type", "kind"),
		BackpressureOn: f.gauge("conduit_backpressure_active", "1 while ingestion is paused for a tenant.", "tenant"),
		CDCAckLagBytes: f.gauge("conduit_cdc_ack_lag_bytes", "WAL bytes between server end and confirmed flush position.", "connection"),
		AuthorizationRequired: f.gauge("conduit_connection_authorization_required",
			"1 while a connection has no usable credential and its work is parked until an operator authorizes it.", "connection"),
	}
}

type factory struct{ reg prometheus.Registerer }

func (f factory) register(c prometheus.Collector) {
	if f.reg != nil {
		f.reg.MustRegister(c)
	}
}

func (f factory) counter(name, help string, labels ...string) *prometheus.CounterVec {
	c := prometheus.NewCounterVec(prometheus.CounterOpts{Name: name, Help: help}, labels)
	f.register(c)
	return c
}

func (f factory) gauge(name, help string, labels ...string) *prometheus.GaugeVec {
	g := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: name, Help: help}, labels)
	f.register(g)
	return g
}

func (f factory) histogram(name, help string, labels ...string) *prometheus.HistogramVec {
	h := prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: name, Help: help, Buckets: prometheus.ExponentialBuckets(0.005, 2, 14)}, labels)
	f.register(h)
	return h
}

func (f factory) plainHistogram(name, help string) prometheus.Histogram {
	h := prometheus.NewHistogram(prometheus.HistogramOpts{Name: name, Help: help, Buckets: prometheus.ExponentialBuckets(0.005, 2, 16)})
	f.register(h)
	return h
}

// NewTestMetrics returns an unregistered metric set for tests.
func NewTestMetrics() *Metrics { return NewMetrics(nil) }
