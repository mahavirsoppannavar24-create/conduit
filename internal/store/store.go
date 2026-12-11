package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
)

// Errors returned by every implementation. Callers compare with errors.Is.
var (
	// ErrFenced: the caller's lease was taken over (fence mismatch). The
	// caller must abandon the unit of work without further writes.
	ErrFenced = errors.New("store: lease fenced")
	// ErrLeaseHeld: a cursor or operation lease is held by another owner.
	ErrLeaseHeld = errors.New("store: lease held by another owner")
	// ErrNotFound: the addressed row does not exist.
	ErrNotFound = errors.New("store: not found")
	// ErrStale: a compare-and-set lost (entity version or intent state changed).
	ErrStale = errors.New("store: stale write")
	// ErrIdentityConflict: a link insert collided with an existing link of a
	// different entity (record key) or with another record of the same entity
	// in the same member.
	ErrIdentityConflict = errors.New("store: identity conflict")
	// ErrDuplicate: an insert violated a uniqueness invariant (lane order,
	// one create per lane, one open conflict per field, existing entity id).
	ErrDuplicate = errors.New("store: duplicate")
)

// Store is the engine-facing durable substrate.
type Store interface {
	// ClaimEntities leases up to limit entities whose work is due and whose
	// lease is free or expired, oldest due first. Each claim draws a new fence.
	ClaimEntities(ctx context.Context, owner string, limit int, ttl time.Duration) ([]Lease, error)
	// RenewEntity extends a lease. ErrFenced when it was taken over.
	RenewEntity(ctx context.Context, l Lease, ttl time.Duration) (Lease, error)
	// ReleaseEntity ends a lease. If work was enqueued since the claim (Gen
	// changed) the entity becomes due immediately; otherwise it becomes due at
	// next, or is removed from the queue when next is zero. ErrFenced when the
	// lease was taken over (nothing is changed).
	ReleaseEntity(ctx context.Context, l Lease, next time.Time) error
	// WithEntity runs fn in one transaction that first locks the entity's
	// work row and verifies l.Fence. fn's writes commit atomically or not at
	// all; returning an error rolls back. ErrFenced when the fence check fails.
	WithEntity(ctx context.Context, l Lease, fn func(EntityTx) error) error

	// WithIntake runs fn in one transaction for capture: inbox, identity
	// resolution, event append, cursor advance, fetch completion.
	WithIntake(ctx context.Context, fn func(IntakeTx) error) error

	// ClaimFetches leases due fetch tasks, oldest first.
	ClaimFetches(ctx context.Context, owner string, limit int, ttl time.Duration) ([]FetchTask, error)
	// RetryFetch releases a fetch task for a later attempt (attempts+1).
	RetryFetch(ctx context.Context, t FetchTask, at time.Time, cause string) error
	// DeferFetch releases a fetch task until at without counting an attempt:
	// the task was not tried (its connection has no usable credential).
	// Like RetryFetch, a task re-hinted since the claim is due now.
	DeferFetch(ctx context.Context, t FetchTask, at time.Time, cause string) error
	// DeadFetch removes a fetch task and records a dead letter, unless the
	// task was re-hinted since the claim (then it is retried immediately).
	DeadFetch(ctx context.Context, t FetchTask, d *DeadLetter) error

	// ClaimCursor leases a cursor, creating it with a null position if absent.
	// ErrLeaseHeld when another owner holds an unexpired lease.
	ClaimCursor(ctx context.Context, key CursorKey, tenant, owner string, ttl time.Duration) (CursorLease, error)
	// RenewCursor extends a cursor lease. ErrFenced when taken over.
	RenewCursor(ctx context.Context, l CursorLease, ttl time.Duration) (CursorLease, error)
	// ReleaseCursor ends a cursor lease.
	ReleaseCursor(ctx context.Context, l CursorLease) error
	// SetCursorStatus updates a cursor's status under its lease.
	SetCursorStatus(ctx context.Context, l CursorLease, status CursorStatus, detail string) error

	// Backlog reports due work for a tenant.
	Backlog(ctx context.Context, tenant string) (Backlog, error)
	// WaitForWork blocks until work may be available (a notification) or
	// max elapses. Spurious returns are allowed; it is an optimisation only.
	WaitForWork(ctx context.Context, max time.Duration) error

	// ScanLinks pages through the links of a member ordered by external id,
	// starting after afterID.
	ScanLinks(ctx context.Context, connection, objectType, afterID string, limit int) ([]*Link, error)
	// Reconcile run bookkeeping.
	StartReconcileRun(ctx context.Context, run *ReconcileRun) error
	RecordDrift(ctx context.Context, items []DriftItem) error
	FinishReconcileRun(ctx context.Context, run *ReconcileRun) error
}

// EntityTx is a fenced transaction on one entity. All methods use the
// transaction's context.
type EntityTx interface {
	Lease() Lease
	// Snapshot loads the entity, its links, its non-terminal intents (plus
	// the latest create per lane) and its open conflicts.
	Snapshot() (*EntitySnapshot, error)
	// Events returns the entity's events with Seq > afterSeq in Seq order.
	Events(afterSeq int64, limit int) ([]Event, error)
	// SaveEntity writes canonical state with compare-and-set on e.Version and
	// increments it (ErrStale on mismatch).
	SaveEntity(e *Entity) error
	// SaveLink updates an existing link's shadow and deleted flag.
	SaveLink(l *Link) error
	// InsertLink adds a link. On collision it returns the existing link and
	// ErrIdentityConflict (unless the existing link is identical in key and
	// entity, which is not an error and returns the existing link).
	InsertLink(l *Link) (*Link, error)
	// PutMatchKeys replaces the entity's natural-key values.
	PutMatchKeys(entity EntityID, tenant, entityType string, keys []MatchKeyValue) error
	InsertIntent(i *Intent) error
	// TransitionIntent writes every mutable field of i with compare-and-set
	// on the stored state being from (ErrStale otherwise).
	TransitionIntent(i *Intent, from IntentState) error
	// SaveConflict inserts or updates a conflict.
	SaveConflict(c *Conflict) error
	// AppendEvent appends an event of this entity and sets ev.Seq.
	AppendEvent(ev *Event) error
	EnqueueFetch(key RecordKey, tenant string, due time.Time, reason string) error
	DeadLetter(d *DeadLetter) error
	LinkByRecord(key RecordKey) (*Link, error)
}

// IntakeTx is a capture transaction.
//
// Ordering rule: an implementation must take the entity's work-row lock
// before assigning the Seq of an event for that entity (AppendEvent does
// both, in that order). Two concurrent captures for one entity therefore
// commit in Seq order, and a worker that has locked the row sees every event
// with a smaller Seq. This is what makes "process events with Seq greater
// than AppliedSeq" lossless.
type IntakeTx interface {
	// InsertInbox records a provider event id; fresh is false for duplicates.
	InsertInbox(connection, dedupeKey string) (fresh bool, err error)
	// EnqueueFetch creates or re-arms a fetch task (coalescing by record key;
	// a task leased by a worker is re-armed so it runs again after the
	// current attempt).
	EnqueueFetch(key RecordKey, tenant string, due time.Time, reason string, hintDeleted bool) error
	// CompleteFetch removes a fetch task unless it was re-armed since the
	// claim, in which case it becomes due now. ErrFenced if re-claimed.
	CompleteFetch(t FetchTask) error

	LinkByRecord(key RecordKey) (*Link, error)
	EntityHeader(id EntityID) (*EntityHeader, error)
	// LockMatchKeys serializes identity resolution on natural-key values
	// (transaction-scoped advisory locks, acquired in sorted order).
	LockMatchKeys(tenant, entityType string, keys []MatchKeyValue) error
	// FindByMatchKey returns entities of the type holding the key value.
	FindByMatchKey(tenant, entityType string, key MatchKeyValue) ([]EntityID, error)
	// HasLink reports whether the entity already has a record in the member.
	HasLink(entity EntityID, connection, objectType string) (bool, error)
	// InflightCreates counts create intents in SENDING or UNKNOWN for a member.
	InflightCreates(connection, objectType string) (int, error)
	CreateEntity(e *Entity) error
	// InsertLink: see EntityTx.InsertLink.
	InsertLink(l *Link) (*Link, error)
	PutMatchKeys(entity EntityID, tenant, entityType string, keys []MatchKeyValue) error
	// AppendEvent locks the entity's work row (enqueueing it as due now) and
	// then appends the event, setting ev.Seq.
	AppendEvent(ev *Event) error
	// EnqueueEntity makes an entity due at the given time (earliest wins).
	EnqueueEntity(id EntityID, tenant string, due time.Time) error
	// AdvanceCursor stores a new position under the cursor lease (ErrFenced
	// when taken over). It commits with the events of the same transaction.
	AdvanceCursor(l CursorLease, position json.RawMessage) error
	// LatestEvent returns the record's most recent observed or deleted
	// event (highest Seq), or nil. Capture uses it to skip snapshots that are
	// older than, or identical to, what is already in the log.
	LatestEvent(key RecordKey) (*Event, error)
	RecordUnmatched(u *Unmatched) error
	ClearUnmatched(key RecordKey) error
	// DeadLetter records a dead letter in the capture transaction (identity
	// conflicts found by intake, cursor resync, undeliverable fetches), so
	// it commits or rolls back with the evidence that produced it.
	DeadLetter(d *DeadLetter) error
}

// Ops is the operator surface used by conduitctl and the admin endpoints.
// Only the PostgreSQL implementation provides it.
type Ops interface {
	Status(ctx context.Context) (*StatusReport, error)
	Entity(ctx context.Context, id EntityID) (*EntitySnapshot, error)
	EntityByRecord(ctx context.Context, key RecordKey) (*EntitySnapshot, error)
	Events(ctx context.Context, id EntityID, afterSeq int64, limit int) ([]Event, error)

	DeadLetters(ctx context.Context, f DeadLetterFilter) ([]*DeadLetter, error)
	// Requeue returns a dead-lettered item to processing and stamps the
	// dead letter. Intents go FAILED -> PLANNED with attempts reset; fetches
	// are re-enqueued; poison events un-park the entity.
	Requeue(ctx context.Context, id uuid.UUID, by string) error

	Conflicts(ctx context.Context, f ConflictFilter) ([]*Conflict, error)
	// ResolveConflict appends a resolution event to the entity's log; the
	// engine applies it in order under the entity lease.
	ResolveConflict(ctx context.Context, r Resolution) error

	Unmatched(ctx context.Context, f UnmatchedFilter) ([]*Unmatched, error)
	// LinkUnmatched links an unmatched record to an existing entity (or a new
	// one when entity is nil) and appends its snapshot as an event.
	LinkUnmatched(ctx context.Context, key RecordKey, entity *EntityID, by string) (EntityID, error)

	// ReplayLog appends, for every link in scope, a replay event carrying the
	// latest stored observation, and enqueues the entities. It returns the
	// number of events appended.
	ReplayLog(ctx context.Context, scope ReplayScope, by string) (int64, error)
	// RewindCursor sets a cursor position (source replay). It takes the
	// cursor lease itself and fails with ErrLeaseHeld while a poller holds it.
	RewindCursor(ctx context.Context, key CursorKey, position json.RawMessage, by string) error

	// Operations are long-running operator requests executed by conduitd.
	RequestOperation(ctx context.Context, op *Operation) error
	ClaimOperation(ctx context.Context, owner string, ttl time.Duration) (*Operation, error)
	// RenewOperation extends the lease of a running operation held under
	// op.Fence and op.Owner. ErrFenced when it was claimed again by another
	// owner (or completed); the holder must then stop without completing.
	RenewOperation(ctx context.Context, op *Operation, ttl time.Duration) error
	CompleteOperation(ctx context.Context, op *Operation) error
	Operation(ctx context.Context, id uuid.UUID) (*Operation, error)

	ReconcileRuns(ctx context.Context, f ReconcileFilter) ([]*ReconcileRun, error)
	DriftItems(ctx context.Context, runID uuid.UUID, limit int) ([]DriftItem, error)

	// RecordMapping stores a deployed pipeline version; it fails when the
	// same version was recorded with a different digest.
	RecordMapping(ctx context.Context, m MappingVersion) error
	Mappings(ctx context.Context, tenant, pipeline string) ([]MappingVersion, error)

	Audit(ctx context.Context, a AuditEntry) error
	Heartbeat(ctx context.Context, n NodeInfo) error
	// Prune deletes history older than the retention bounds, keeping the
	// latest event per record, and records an audit entry (action "retention.prune",
	// actor p.By) with the counts.
	Prune(ctx context.Context, p PruneSpec) (PruneResult, error)
	// UpsertConnections records configured connections (for foreign keys
	// and status display).
	UpsertConnections(ctx context.Context, conns []ConnectionInfo) error
	SetConnectionState(ctx context.Context, id string, state ConnectionState, detail string) error
	// ClearReauthRequired moves the listed connections from reauth_required
	// to active (other states are left alone) and returns the ids it
	// changed. conduitd calls it at start for the configured connections
	// that do not keep a credential in the database (not auth.type oauth2):
	// for them nothing else could ever clear the state, which an earlier
	// configuration of the same id left behind.
	ClearReauthRequired(ctx context.Context, ids []string) ([]string, error)
	// ResumeDeferred makes the queued work of a connection that was deferred
	// because the connection had no usable credential (PLANNED and UNKNOWN
	// intents and unleased fetch tasks whose last error starts with
	// DeferredForAuthorization) due now, and makes the entities of those
	// intents due (a leased entity becomes due when it is released). It
	// returns the number of intents and fetch tasks made due. Attempts,
	// states and protocol markers are not touched. Idempotent.
	//
	// This never shortens a protocol wait (the settle delay of an UNKNOWN
	// intent, the spacing of a confirming lookup): the engine defers an
	// intent for authorization only when the intent is due, so its
	// protocol due time has passed when the marker is written, and every
	// later protocol transition replaces the marker. Only the deferral
	// added on top is cut short.
	ResumeDeferred(ctx context.Context, connection string) (intents, fetches int64, err error)
}

// StatusReport is the operator summary.
type StatusReport struct {
	GeneratedAt time.Time
	Connections []ConnectionStatus
	Queues      QueueStatus
	Nodes       []NodeInfo
}

// ConnectionStatus summarizes one connection.
type ConnectionStatus struct {
	ConnectionInfo
	State         ConnectionState
	StateDetail   string
	Cursors       []CursorStatusInfo
	Intents       map[IntentState]int64
	OldestUnknown time.Time
	DeadLetters   int64
	Unmatched     int64
}

// CursorStatusInfo describes one cursor.
type CursorStatusInfo struct {
	Stream       string
	Status       CursorStatus
	StatusDetail string
	Position     json.RawMessage
	AdvancedAt   time.Time
	LeaseOwner   string
}

// QueueStatus summarizes the queues.
type QueueStatus struct {
	DueEntities       int64
	LeasedEntities    int64
	OldestDueEntity   time.Time
	DueFetches        int64
	OldestUnapplied   time.Time // oldest captured_at among events not yet applied
	OpenConflicts     int64
	PendingOperations int64
}

// ConnectionState is the health of a connection.
type ConnectionState string

// Connection states.
const (
	ConnectionActive ConnectionState = "active"
	// ConnectionReauthRequired: the OAuth grant is invalid; an operator must
	// re-authorize. Requests fail with connector.ClassAuth until then.
	ConnectionReauthRequired ConnectionState = "reauth_required"
	ConnectionDisabled       ConnectionState = "disabled"
)

// DeferredForAuthorization starts the last error of queued work (an intent
// or a fetch task) that was deferred, not tried, because its connection has
// no usable credential. Ops.ResumeDeferred selects that work by it.
const DeferredForAuthorization = "authorization required: "

// ConnectionInfo identifies a configured connection.
type ConnectionInfo struct {
	ID     string
	Tenant string
	Kind   string
}

// DeadLetterFilter selects dead letters.
type DeadLetterFilter struct {
	Tenant     string
	Connection string
	Kind       DeadLetterKind
	// IncludeRequeued includes items already requeued.
	IncludeRequeued bool
	Limit           int
}

// ConflictFilter selects conflicts.
type ConflictFilter struct {
	Tenant   string
	Pipeline string
	Entity   *EntityID
	State    ConflictState
	Limit    int
}

// UnmatchedFilter selects unmatched records.
type UnmatchedFilter struct {
	Tenant     string
	Connection string
	Reason     UnmatchedReason
	Limit      int
}

// ReplayScope selects entities for log replay.
type ReplayScope struct {
	Tenant   string
	Pipeline string
	// Entity limits replay to one entity when non-nil.
	Entity *EntityID
	// BelowMappingVersion limits replay to entities derived with an older
	// mapping version; zero means all.
	BelowMappingVersion int
}

// OperationKind names an operator request.
type OperationKind string

// Operation kinds.
const (
	OpReconcile OperationKind = "reconcile"
	OpReplay    OperationKind = "replay"
)

// Operation is a long-running operator request.
type Operation struct {
	ID          uuid.UUID
	Kind        OperationKind
	Args        json.RawMessage
	State       string // pending | running | done | failed | skipped (not run; Error says why)
	RequestedBy string
	RequestedAt time.Time
	Owner       string
	Fence       int64
	StartedAt   time.Time
	FinishedAt  time.Time
	Result      json.RawMessage
	Error       string
}

// ReconcileFilter selects reconciliation runs.
type ReconcileFilter struct {
	Tenant     string
	Connection string
	Limit      int
}

// MappingVersion is a deployed pipeline version.
type MappingVersion struct {
	Tenant      string
	Pipeline    string
	Version     int
	Digest      string
	Document    []byte
	ActivatedAt time.Time
}

// AuditEntry records an operator action.
type AuditEntry struct {
	At     time.Time
	Actor  string
	Action string
	Target string
	Detail json.RawMessage
}

// NodeInfo describes a running conduitd process.
type NodeInfo struct {
	ID          string
	Version     string
	Hostname    string
	StartedAt   time.Time
	HeartbeatAt time.Time
}

// PruneSpec bounds retention.
type PruneSpec struct {
	// By is the actor recorded in the audit log.
	By            string
	EventsBefore  time.Time
	InboxBefore   time.Time
	IntentsBefore time.Time
	BatchSize     int
}

// PruneResult counts deleted rows.
type PruneResult struct {
	Events, Inbox, Intents int64
}
