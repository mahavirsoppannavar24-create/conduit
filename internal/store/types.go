// Package store defines the durable state of the engine and the
// transactional contract every implementation provides.
//
// PostgreSQL is the only production implementation (internal/store/pgstore).
// An in-memory implementation for tests and deterministic simulation lives in
// internal/testkit/memstore; both must pass internal/store/storetest.
//
// The central property: a state transition and the intents it produces
// commit atomically. Every write performed on behalf of an entity happens in
// a transaction that first verifies the caller's lease fence while holding
// the entity's work-row lock (see EntityTx).
package store

import (
	"crypto/sha256"
	"encoding/json"
	"sort"
	"time"

	"github.com/google/uuid"
)

// EntityID identifies a canonical entity.
type EntityID = uuid.UUID

// RecordKey identifies one record in one system.
type RecordKey struct {
	Connection string `json:"connection"`
	ObjectType string `json:"object_type"`
	ExternalID string `json:"external_id"`
}

// String renders "connection/objectType/externalID".
func (k RecordKey) String() string { return k.Connection + "/" + k.ObjectType + "/" + k.ExternalID }

// EventKind distinguishes event payloads.
type EventKind string

// Event kinds.
const (
	// EventObserved carries an authoritative snapshot of a record.
	EventObserved EventKind = "observed"
	// EventDeleted records that a record was deleted at its source.
	EventDeleted EventKind = "deleted"
	// EventResolution carries an operator's conflict resolution.
	EventResolution EventKind = "resolution"
)

// Origin records how an event entered the log.
type Origin string

// Event origins.
const (
	OriginWebhook   Origin = "webhook"   // fetch triggered by a webhook hint, or a webhook snapshot
	OriginPoll      Origin = "poll"      // incremental poll
	OriginCDC       Origin = "cdc"       // logical replication
	OriginVerify    Origin = "verify"    // read performed to resolve an uncertain write
	OriginReconcile Origin = "reconcile" // full comparison run
	OriginReplay    Origin = "replay"    // re-derivation after a mapping change
	OriginOperator  Origin = "operator"  // conduitctl action
)

// Event is one entry of the per-entity log. Seq is assigned at insert and is
// strictly increasing in commit order for any single entity (see IntakeTx).
type Event struct {
	Seq        int64
	Tenant     string
	Entity     EntityID
	Key        RecordKey
	Kind       EventKind
	Origin     Origin
	Version    int64
	ModifiedAt time.Time
	// PayloadSchema versions Payload (connector record format).
	PayloadSchema int
	// Partial mirrors connector.Record.Partial.
	Partial bool
	// Payload is the record document for observed events, a Resolution for
	// resolution events, and null for deleted events.
	Payload    json.RawMessage
	Causation  string
	CapturedAt time.Time
}

// Resolution is the payload of an EventResolution.
type Resolution struct {
	ConflictID uuid.UUID `json:"conflict_id"`
	Field      string    `json:"field"`
	// TakeFrom selects a candidate by source connection; exclusive with Value.
	TakeFrom string `json:"take_from,omitempty"`
	// Value is an explicit canonical storage-form value.
	Value json.RawMessage `json:"value,omitempty"`
	By    string          `json:"by"`
}

// EntityState is the lifecycle state of an entity.
type EntityState string

// Entity states.
const (
	EntityActive EntityState = "active"
	// EntityDeleted: every link is tombstoned.
	EntityDeleted EntityState = "deleted"
)

// FieldMeta records where the current canonical value of a field came from.
type FieldMeta struct {
	// Source is the connection id, or "operator".
	Source     string    `json:"s"`
	Version    int64     `json:"v"`
	ModifiedAt time.Time `json:"t"`
}

// Entity is the canonical state of one entity.
type Entity struct {
	ID       EntityID
	Tenant   string
	Type     string
	Pipeline string
	// Fields holds storage-form canonical values (canon.Value JSON) by field
	// name, as of SchemaVersion. Decoding and upcasting need the schema.
	Fields         map[string]json.RawMessage
	Meta           map[string]FieldMeta
	SchemaVersion  int
	MappingVersion int
	// AppliedSeq is the highest event Seq folded into this state.
	AppliedSeq int64
	// Version increments on every SaveEntity; SaveEntity is a compare-and-set
	// on it.
	Version   int64
	State     EntityState
	CreatedAt time.Time
	UpdatedAt time.Time
}

// EntityHeader is the identity part of an entity.
type EntityHeader struct {
	ID       EntityID
	Tenant   string
	Type     string
	Pipeline string
	State    EntityState
}

// ShadowField is the shadow of one native path.
type ShadowField struct {
	// Value is the canonical JSON of the native value Conduit last observed
	// in the system or that the system confirmed for a write of ours.
	Value json.RawMessage `json:"v"`
	// Written is the canonical JSON of the native value Conduit asked the
	// system to store in the confirmed write that produced Value. It differs
	// from Value when the provider normalizes input. Nil when Value came from
	// an observation of a change not made by Conduit.
	Written json.RawMessage `json:"w,omitempty"`
}

// Shadow maps native path text to its shadow. It is the base of the
// three-way merge for one record.
type Shadow map[string]ShadowField

// Clone returns a copy of s.
func (s Shadow) Clone() Shadow {
	out := make(Shadow, len(s))
	for k, v := range s {
		out[k] = v
	}
	return out
}

// Hash returns a content hash of the shadow values (not Written), used by
// reconciliation to compare a system record with what Conduit last saw.
func (s Shadow) Hash() []byte {
	keys := make([]string, 0, len(s))
	for k := range s {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	h := sha256.New()
	for _, k := range keys {
		h.Write([]byte(k))
		h.Write([]byte{0})
		v := s[k].Value
		if len(v) == 0 {
			v = json.RawMessage("null")
		}
		h.Write(v)
		h.Write([]byte{0})
	}
	return h.Sum(nil)
}

// HashValues hashes a path->value map the same way Shadow.Hash does.
func HashValues(values map[string]json.RawMessage) []byte {
	s := make(Shadow, len(values))
	for k, v := range values {
		s[k] = ShadowField{Value: v}
	}
	return s.Hash()
}

// LinkOrigin records how a link was established.
type LinkOrigin string

// Link origins.
const (
	LinkObserved LinkOrigin = "observed" // identity resolution of an observed record
	LinkCreated  LinkOrigin = "created"  // a Conduit create was confirmed
	LinkOperator LinkOrigin = "operator" // manual link
)

// Link binds a system record to an entity and carries the record's shadow.
type Link struct {
	Key    RecordKey
	Entity EntityID
	Tenant string
	Shadow Shadow
	// ShadowVersion is the record version the shadow reflects.
	ShadowVersion    int64
	ShadowModifiedAt time.Time
	// Deleted tombstones the link: the record is gone at the source.
	Deleted   bool
	Origin    LinkOrigin
	CreatedAt time.Time
	UpdatedAt time.Time
}

// IntentKind is the kind of effect.
type IntentKind string

// Intent kinds.
const (
	IntentCreate IntentKind = "create"
	IntentUpdate IntentKind = "update"
	IntentDelete IntentKind = "delete"
)

// IntentState is a state of the write-intent state machine. See
// the engine package for the transition table.
type IntentState string

// Intent states.
const (
	IntentPlanned    IntentState = "planned"
	IntentSending    IntentState = "sending"
	IntentUnknown    IntentState = "unknown"
	IntentApplied    IntentState = "applied"
	IntentFailed     IntentState = "failed"
	IntentSuperseded IntentState = "superseded"
)

// Terminal reports whether no further transition is automatic.
func (s IntentState) Terminal() bool {
	return s == IntentApplied || s == IntentFailed || s == IntentSuperseded
}

// PatchOp is one outbound path assignment in canonical JSON.
type PatchOp struct {
	Path  string          `json:"path"`
	Value json.RawMessage `json:"value"`
}

// KeyValue is a natural-key path and its canonical JSON value.
type KeyValue struct {
	Path  string          `json:"path"`
	Value json.RawMessage `json:"value"`
}

// IdentitySpec is the stored identity of a create intent.
type IdentitySpec struct {
	MarkerPath string     `json:"marker_path,omitempty"`
	Keys       []KeyValue `json:"keys,omitempty"`
}

// Intent is a recorded write intent: one effect on one target record.
//
// Lane: intents of one (entity, connection, object type) form a lane, ordered
// by LaneSeq, executed strictly in order, one at a time.
type Intent struct {
	ID         uuid.UUID
	Tenant     string
	Entity     EntityID
	Connection string
	ObjectType string
	// ExternalID is the target record (empty for creates until applied).
	ExternalID string
	Kind       IntentKind
	LaneSeq    int64
	State      IntentState
	// Patch is the desired native state of the covered paths.
	Patch []PatchOp
	// Base holds the shadow values of the patched paths at planning time
	// (passed to connectors that compare values for conditional updates).
	Base []PatchOp
	// Fields are the canonical fields the patch covers.
	Fields       []string
	Identity     IdentitySpec
	BaseVersion  int64
	DeleteAction string
	Scope        map[string]string
	Attempts     int
	// NextAttemptAt is when the executor may act on the intent next.
	NextAttemptAt time.Time
	// SentAt is when the most recent send began; zero if never sent.
	SentAt    time.Time
	LastError string
	LastClass string
	// Fence of the lease under which the intent last transitioned. An intent
	// found in SENDING with a fence below the current lease's fence belongs to
	// a dead holder and is treated as UNKNOWN.
	Fence            int64
	ResultExternalID string
	ResultVersion    int64
	CreatedAt        time.Time
	UpdatedAt        time.Time
	SettledAt        time.Time
}

// Lane returns the intent's lane key.
func (i *Intent) Lane() LaneKey {
	return LaneKey{Entity: i.Entity, Connection: i.Connection, ObjectType: i.ObjectType}
}

// LaneKey identifies a lane.
type LaneKey struct {
	Entity     EntityID
	Connection string
	ObjectType string
}

// ConflictState is open or resolved.
type ConflictState string

// Conflict states.
const (
	ConflictOpen     ConflictState = "open"
	ConflictResolved ConflictState = "resolved"
)

// ConflictCandidate is one system's competing value.
type ConflictCandidate struct {
	Source     string          `json:"source"`
	Value      json.RawMessage `json:"value"`
	Version    int64           `json:"version"`
	ModifiedAt time.Time       `json:"modified_at"`
}

// Conflict is a field held for manual resolution. While open, the field is
// excluded from outbound planning for every member.
type Conflict struct {
	ID         uuid.UUID
	Tenant     string
	Entity     EntityID
	Field      string
	State      ConflictState
	Base       json.RawMessage
	Candidates []ConflictCandidate
	Resolution json.RawMessage
	OpenedAt   time.Time
	ResolvedAt time.Time
	ResolvedBy string
}

// EntitySnapshot is everything a reduce step needs about one entity.
type EntitySnapshot struct {
	Entity *Entity
	Links  []*Link
	// Intents holds every non-terminal intent of the entity plus, for each
	// lane, the most recent create intent in any state and the most recent
	// FAILED intent. Ordered by lane, then LaneSeq.
	Intents   []*Intent
	Conflicts []*Conflict // open conflicts, ordered by field
	// MaxLaneSeq is the highest LaneSeq ever used per lane, terminal intents
	// included; new intents take MaxLaneSeq+1.
	MaxLaneSeq map[LaneKey]int64
}

// Lease is an entity work lease. Fence values come from one global
// sequence and are never reused.
type Lease struct {
	Entity    EntityID
	Tenant    string
	Owner     string
	Fence     int64
	ExpiresAt time.Time
	// Gen is the work generation observed at claim; release compares it to
	// detect work enqueued during the turn.
	Gen int64
}

// FetchTask is a leased request to fetch the current state of a record.
type FetchTask struct {
	Key         RecordKey
	Tenant      string
	Owner       string
	Fence       int64
	Gen         int64
	Attempts    int
	Reason      string
	HintDeleted bool
	DueAt       time.Time
}

// CursorKey identifies an incremental read position.
type CursorKey struct {
	Connection string
	Stream     string
}

// CursorStatus is the health of a cursor.
type CursorStatus string

// Cursor statuses.
const (
	CursorActive CursorStatus = "active"
	CursorPaused CursorStatus = "paused"
	// CursorResyncRequired: the source can no longer serve changes from the
	// stored position (QuickBooks CDC beyond 30 days, dropped replication
	// slot). A reconciliation run is required before the cursor resumes.
	CursorResyncRequired CursorStatus = "resync_required"
	CursorFailed         CursorStatus = "failed"
)

// CursorLease is a leased cursor.
type CursorLease struct {
	Key          CursorKey
	Tenant       string
	Owner        string
	Fence        int64
	Position     json.RawMessage
	Status       CursorStatus
	StatusDetail string
	ExpiresAt    time.Time
	AdvancedAt   time.Time
}

// UnmatchedReason says why an observed record is not linked.
type UnmatchedReason string

// Unmatched reasons.
const (
	// UnmatchedOutOfScope: the member filter rejected the record.
	UnmatchedOutOfScope UnmatchedReason = "out_of_scope"
	// UnmatchedAmbiguous: natural keys matched more than one entity.
	UnmatchedAmbiguous UnmatchedReason = "ambiguous"
	// UnmatchedNoOrigin: nothing matched and the member may not originate entities.
	UnmatchedNoOrigin UnmatchedReason = "no_origin"
	// UnmatchedInvalid: the record could not be projected (mapping error).
	UnmatchedInvalid UnmatchedReason = "invalid"
)

// Unmatched is the latest snapshot of a record that is not linked.
type Unmatched struct {
	Key        RecordKey
	Tenant     string
	Pipeline   string
	Reason     UnmatchedReason
	Detail     string
	Candidates []EntityID
	Version    int64
	Payload    json.RawMessage
	ObservedAt time.Time
}

// DeadLetterKind names what a dead letter refers to.
type DeadLetterKind string

// Dead-letter kinds.
const (
	DeadIntent   DeadLetterKind = "intent"   // Ref = intent id
	DeadFetch    DeadLetterKind = "fetch"    // Ref = record key
	DeadEvent    DeadLetterKind = "event"    // Ref = event seq; poison event
	DeadCursor   DeadLetterKind = "cursor"   // Ref = connection/stream
	DeadIdentity DeadLetterKind = "identity" // Ref = intent id; created record linked elsewhere
)

// DeadLetter is an item needing operator attention.
type DeadLetter struct {
	ID         uuid.UUID
	Tenant     string
	Kind       DeadLetterKind
	Ref        string
	Entity     *EntityID
	Connection string
	Class      string
	Message    string
	Detail     json.RawMessage
	CreatedAt  time.Time
	RequeuedAt time.Time
	RequeuedBy string
}

// MatchKeyValue is a natural-key value of an entity.
type MatchKeyValue struct {
	Key   string
	Value string
}

// Backlog summarizes due work for backpressure decisions.
type Backlog struct {
	DueEntities int64
	DueFetches  int64
}

// ReconcileRun records one reconciliation pass over a member.
type ReconcileRun struct {
	ID              uuid.UUID
	Tenant          string
	Connection      string
	ObjectType      string
	State           string // running | done | failed
	StartedAt       time.Time
	FinishedAt      time.Time
	Scanned         int64
	InSync          int64
	Drifted         int64
	MissingInSource int64
	Unlinked        int64
	Repaired        int64
	Error           string
}

// DriftKind classifies one reconciliation finding.
type DriftKind string

// Drift kinds.
const (
	DriftField           DriftKind = "field_drift"       // record content differs from shadow
	DriftMissingInSource DriftKind = "missing_in_source" // linked record no longer listed
	DriftUnlinked        DriftKind = "unlinked"          // listed record has no link
)

// DriftItem is one reconciliation finding.
type DriftItem struct {
	RunID    uuid.UUID
	Key      RecordKey
	Entity   *EntityID
	Kind     DriftKind
	Paths    []string // differing paths for DriftField
	Repaired bool
}
