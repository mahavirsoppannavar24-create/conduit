// Package connector defines the contract between the engine and the
// external systems it synchronizes. Connectors translate between a
// provider's API and four engine notions: records (authoritative snapshots),
// hints (notifications that something changed), write requests (one intent's
// effect) and classified errors (whether an effect may have happened).
//
// A connector implements Connector plus whichever capability interfaces its
// provider supports. The engine discovers capabilities by type assertion and
// by Capabilities(); configuration validation rejects pipelines that need a
// capability a connector lacks.
package connector

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/telemetry"
)

// Record is an authoritative snapshot of one source record, as read from
// the provider (fetch, poll, CDC, list) or returned by a write.
type Record struct {
	ObjectType string
	ID         string
	// Version is monotonic per record and comparable only within one record:
	// HubSpot hs_lastmodifieddate (ms), QuickBooks SyncToken, ClickUp
	// date_updated (ms), PostgreSQL commit LSN. Equal versions with different
	// content are possible on some providers; the merge treats the later
	// captured snapshot as current in that case.
	Version int64
	// ModifiedAt is the provider-reported modification time of the record,
	// used by last-writer conflict resolution. Zero when unknown.
	ModifiedAt time.Time
	// Deleted marks a tombstone: the record was deleted or archived at the
	// source, or a fetch found it absent.
	Deleted bool
	// Data is the native document (see mapping.DecodeNative); nil when Deleted.
	Data map[string]any
	// PayloadSchema versions the shape of Data for this connector so stored
	// events can be upcast on read after a connector changes its format.
	PayloadSchema int
	// Partial reports that Data omits paths whose values did not change
	// (PostgreSQL unchanged TOAST columns). The merge keeps the shadow of
	// every tracked path absent from Data instead of reading it as null.
	Partial bool
}

// Hint is a change notification. Hints are not trusted for content: the
// engine fetches the authoritative record unless the notification itself
// carries an authoritative snapshot.
type Hint struct {
	ObjectType string
	ID         string
	// DedupeKey identifies the provider event for inbox de-duplication.
	// Empty disables de-duplication for this hint (fetches coalesce anyway).
	DedupeKey  string
	OccurredAt time.Time
	// Deleted is the provider's claim that the record was deleted. The fetch
	// confirms it (a fetch that finds the record overrides the claim).
	Deleted bool
	// Snapshot is set when the notification carries the full current record
	// with a trustworthy Version (generic signed-webhook ingress).
	Snapshot *Record
}

// CreateIdempotency names the mechanism that makes creates safe to retry.
type CreateIdempotency string

const (
	// CreateUpsert: the create is an upsert keyed by the identity marker
	// (HubSpot batch upsert with idProperty; SQL INSERT ... ON CONFLICT).
	CreateUpsert CreateIdempotency = "upsert"
	// CreateRequestID: the provider de-duplicates retries carrying the same
	// request identifier (QuickBooks requestid) for an undocumented window.
	CreateRequestID CreateIdempotency = "request_id"
	// CreateLookup: no provider mechanism; duplicates are prevented by
	// looking up the identity before resending (ClickUp custom-field filter).
	// A residual window exists when the provider's lookup lags behind writes
	// by more than the settle delay.
	CreateLookup CreateIdempotency = "lookup"
)

// Capabilities describes what a connector supports.
type Capabilities struct {
	Fetch    bool
	Poll     bool
	CDC      bool
	Webhooks bool
	List     bool // full listing for reconciliation
	Write    bool
	Lookup   bool // LookupByIdentity
	Create   CreateIdempotency
	// ConditionalUpdate: updates honour WriteRequest.BaseVersion and fail
	// with ClassConflict when the record changed (QuickBooks SyncToken, SQL
	// compare-and-set).
	ConditionalUpdate bool
	// IdentityMarker: the member can store the Conduit entity id in a field.
	IdentityMarker bool
	DeleteActions  []string
	// SettleDelay is the minimum time after an uncertain send before a
	// lookup that finds nothing may be trusted. It covers the provider's
	// maximum request processing time and read-after-write lag.
	SettleDelay time.Duration
}

// Connector is implemented by every connector.
type Connector interface {
	// ID returns the connection id from configuration.
	ID() string
	// Kind returns the connector kind ("hubspot", "qbo", "clickup", "postgres", "webhook").
	Kind() string
	Capabilities() Capabilities
}

// Fetcher reads current records by id. Records that do not exist are
// returned as tombstones (Deleted=true, Data=nil) rather than omitted, so
// the caller can distinguish "absent" from "not returned".
type Fetcher interface {
	Fetch(ctx context.Context, objectType string, ids []string) ([]Record, error)
	// MaxFetchBatch is the largest ids slice Fetch accepts in one call.
	MaxFetchBatch() int
}

// PollPage is one page of an incremental poll.
type PollPage struct {
	Records []Record
	// Cursor is the position to persist, atomically with Records.
	Cursor json.RawMessage
	// More reports that another page is immediately available.
	More bool
}

// Poller reads changes incrementally. A stream is typically one object
// type; the cursor format is private to the connector.
type Poller interface {
	Streams() []string
	// Poll returns changes after cursor. A nil cursor means "start": the
	// connector chooses the initial position from configuration.
	Poll(ctx context.Context, stream string, cursor json.RawMessage) (PollPage, error)
}

// Lister enumerates every record of an object type for reconciliation.
type Lister interface {
	// List returns one page. An empty next token ends the listing.
	List(ctx context.Context, objectType string, pageToken string) (records []Record, next string, err error)
}

// CursorResetter is implemented by pollers that can derive a cursor from a
// point in time. After a full reconciliation started at T has completed, the
// cursor of a stream in status resync_required is reset to CursorAt(T) so
// incremental reading resumes without a gap.
type CursorResetter interface {
	CursorAt(stream string, t time.Time) (json.RawMessage, error)
}

// CDCSink receives committed source transactions from a CDCSource.
type CDCSink interface {
	// Commit durably records the changes of one or more source transactions
	// together with the position after them. It returns only after the
	// changes and the position are committed; the source acknowledges the
	// position upstream only after Commit returns nil.
	//
	// records may be empty: the source then only advances the position past
	// changes it does not deliver (WAL of unrelated tables, a transaction
	// whose only effect was a TRUNCATE), so that upstream retention is not
	// held by a quiet stream.
	Commit(ctx context.Context, records []Record, position json.RawMessage) error
}

// Preflighter is implemented by connectors that can check their remote
// prerequisites before the first operation (an identity property and its
// uniqueness, a table schema, a publication). conduitd runs it at start-up
// and logs failures without stopping: a provider outage must not keep the
// engine from capturing, and every operation re-checks lazily.
type Preflighter interface {
	Preflight(ctx context.Context) error
}

// CDCSource streams changes from a log (PostgreSQL logical replication).
type CDCSource interface {
	// RunCDC streams from position (nil: the source's confirmed position)
	// until ctx ends or a non-retryable error occurs.
	RunCDC(ctx context.Context, position json.RawMessage, sink CDCSink) error
}

// WebhookReceiver verifies and parses provider notifications.
type WebhookReceiver interface {
	// VerifyWebhook authenticates the request. It must use constant-time
	// comparison and enforce the provider's timestamp tolerance where one is
	// defined. publicURL is the externally visible URL of the request, needed
	// by schemes that sign the URL (HubSpot v3).
	VerifyWebhook(r *http.Request, publicURL string, body []byte) error
	// ParseWebhook extracts hints from an authenticated body.
	ParseWebhook(r *http.Request, body []byte) ([]Hint, error)
}

// WriteKind is the kind of effect a write request performs.
type WriteKind string

// Write kinds.
const (
	WriteCreate WriteKind = "create"
	WriteUpdate WriteKind = "update"
	WriteDelete WriteKind = "delete"
)

// PatchOp sets one native path to a value.
type PatchOp struct {
	Path  string
	Value any
}

// Identity carries what a connector needs to make a create idempotent and to
// find a record created by an uncertain send.
type Identity struct {
	// EntityID is the Conduit entity id, written to MarkerPath when set.
	EntityID string
	// MarkerPath is the member's identity path ("" when the member has none).
	MarkerPath string
	// Keys are natural-key paths and their native values, in priority order
	// (QuickBooks DisplayName).
	Keys []KeyValue
}

// KeyValue is a native path and value used for lookup.
type KeyValue struct {
	Path  string
	Value any
}

// WriteRequest is one intent's effect on one target record.
type WriteRequest struct {
	Kind       WriteKind
	ObjectType string
	// ExternalID is the target record id for updates and deletes.
	ExternalID string
	// IntentID is stable across every retry of the intent; connectors that
	// offer request de-duplication derive the request id from it.
	IntentID string
	Identity Identity
	// Patch lists the paths to set. For creates it is the full outbound
	// projection; for updates only the changed paths.
	Patch []PatchOp
	// BaseVersion is the record version the patch was computed against
	// (QuickBooks SyncToken). Zero when unknown.
	BaseVersion int64
	// Base lists, for the paths in Patch, the values Conduit last saw in the
	// record (the shadow). Connectors whose conditional update compares
	// values instead of versions (SQL compare-and-set) use it.
	Base         []PatchOp
	Scope        map[string]string
	DeleteAction string
}

// WriteResult describes a confirmed effect.
type WriteResult struct {
	ExternalID string
	// Record is the post-write state when the provider returns it. Nil when
	// the provider confirms without returning the record.
	Record *Record
}

// Writer applies effects.
type Writer interface {
	// Apply performs the request. Errors must be *Error with a Class; an
	// unclassified error is treated as ClassUncertain for writes.
	Apply(ctx context.Context, req WriteRequest) (WriteResult, error)
	// LookupByIdentity finds the record created for an identity, or returns
	// (nil, nil) when none exists. It is consulted before any create retry
	// whose previous attempt had an uncertain outcome.
	LookupByIdentity(ctx context.Context, objectType string, id Identity) (*Record, error)
}

// PayloadUpcaster upgrades stored record payloads written by an older
// version of the connector.
type PayloadUpcaster interface {
	CurrentPayloadSchema() int
	Upcast(objectType string, from int, data map[string]any) (map[string]any, error)
}

// BucketSpec declares a rate-limit bucket. Keys are global across the
// deployment, so they must embed the provider account (portal, realm,
// token owner) the limit applies to.
type BucketSpec struct {
	Key        string
	Capacity   float64 // burst size in requests
	RatePerSec float64 // sustained refill rate
}

// RateLimited is implemented by connectors that declare buckets.
type RateLimited interface {
	RateBuckets() []BucketSpec
}

// Feedback reports provider rate-limit signals for one bucket.
type Feedback struct {
	// Throttled is set on HTTP 429 (or provider equivalent).
	Throttled bool
	// RetryAfter is the provider's requested pause, zero when not given.
	RetryAfter time.Duration
	// Remaining and Limit mirror provider headers when present.
	Remaining *float64
	Limit     *float64
	// ResetAt is when the provider window resets, zero when unknown.
	ResetAt time.Time
}

// Limiter coordinates request rates across all processes of a deployment.
type Limiter interface {
	// Acquire takes n tokens from every bucket in keys atomically. When the
	// tokens are not available it takes none and returns the time to wait
	// before they may be; a zero wait means granted.
	Acquire(ctx context.Context, keys []string, n int) (wait time.Duration, err error)
	// Feedback adjusts a bucket from provider signals.
	Feedback(ctx context.Context, key string, fb Feedback) error
	// Ensure creates or updates bucket definitions.
	Ensure(ctx context.Context, specs []BucketSpec) error
}

// TokenSource supplies access tokens for one connection.
type TokenSource interface {
	// Token returns a valid access token, refreshing it when it is expired
	// or about to expire.
	Token(ctx context.Context) (string, error)
	// Invalidate reports that the provider rejected token; the next Token
	// call refreshes unless another caller already did.
	Invalidate(ctx context.Context, token string) error
}

// Deps are the runtime services a connector factory receives.
type Deps struct {
	HTTP    *http.Client
	Limiter Limiter
	// Tokens is nil for connectors that authenticate without OAuth.
	Tokens  TokenSource
	Clock   clock.Clock
	Logger  *slog.Logger
	Metrics *telemetry.Metrics
}

// Factory constructs a connector from its connection configuration.
type Factory func(cfg config.Connection, deps Deps) (Connector, error)

// Resolver finds connectors by connection id.
type Resolver interface {
	Connector(connectionID string) (Connector, bool)
}

// Set is a Resolver over a fixed set of connectors.
type Set map[string]Connector

// Connector implements Resolver.
func (s Set) Connector(id string) (Connector, bool) {
	c, ok := s[id]
	return c, ok
}
