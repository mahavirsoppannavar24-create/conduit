// Package core is the pure convergence logic: three-way field merge against
// shadow state, echo suppression, conflict policy, and planning of write
// intents. It performs no I/O; the engine loads a snapshot, calls Reduce,
// and persists the Output in one fenced transaction.
//
// This file is the contract between the engine (internal/engine) and the
// implementation in this package.
package core

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
)

// Observation is one decoded event presented to Reduce.
type Observation struct {
	Seq    int64
	Kind   store.EventKind
	Origin store.Origin
	Key    store.RecordKey
	// Record is the decoded, upcast snapshot for observed and deleted events.
	Record connector.Record
	// Resolution is set for resolution events.
	Resolution *store.Resolution
	CapturedAt time.Time
}

// Input is one reduce step.
type Input struct {
	Pipeline *mapping.Pipeline
	Snapshot *store.EntitySnapshot
	// Observations are the entity's unapplied events in Seq order. Empty
	// means "plan only" (re-evaluate after intents settled or a timer fired).
	Observations []Observation
	// Capabilities of each member connection, by connection id.
	Capabilities map[string]connector.Capabilities
	Now          time.Time
	// Fence is the lease fence of the turn; new intents carry it
	// (section 10 rule 9).
	Fence int64
}

// Settlement confirms that an in-flight intent's effect is visible in an
// observation, settling it as applied without a separate verification read.
type Settlement struct {
	Intent  uuid.UUID
	From    store.IntentState
	Version int64
	// ExternalID is the confirmed record's id. For an UNKNOWN create settled
	// because intake linked our record by its identity marker, it is the
	// linked record's id and becomes the intent's ResultExternalID.
	ExternalID string
}

// Output is the complete effect of a reduce step. The engine persists all
// of it in one transaction, in this order: supersede intents, save entity,
// save links, put match keys, save conflicts, settle intents, insert new
// intents, append dead letters, enqueue fetches.
type Output struct {
	// Entity is the updated entity (AppliedSeq advanced past every
	// observation in the input). Never nil.
	Entity *store.Entity
	// Links whose shadow or tombstone changed.
	Links []*store.Link
	// MatchKeys is the entity's complete natural-key set when it changed,
	// nil when unchanged.
	MatchKeys []store.MatchKeyValue
	// Superseded lists PLANNED intents replaced by newer plans, and
	// UNKNOWN/SENDING intents that are moot (their lane was tombstoned).
	Superseded []uuid.UUID
	// Settled lists in-flight intents confirmed by observations.
	Settled []Settlement
	// NewIntents are PLANNED intents to insert.
	NewIntents []*store.Intent
	// Conflicts are new or updated conflicts.
	Conflicts []*store.Conflict
	// DeadLetters record poison observations (the observation is skipped,
	// AppliedSeq still advances past it).
	DeadLetters []*store.DeadLetter
	// Fetch lists records to re-read (for example after a partial CDC tuple).
	Fetch []store.RecordKey
	// Changes summarizes canonical field changes for metrics and audit.
	Changes []FieldChange
}

// FieldChange describes one canonical field change.
type FieldChange struct {
	Field  string
	Source string
	// Conflict is set when the change resolved a concurrent edit.
	Conflict mapping.PolicyKind
}

// WriteOutcome is a confirmed effect of one intent.
type WriteOutcome struct {
	Pipeline *mapping.Pipeline
	Entity   *store.Entity
	// Link is the existing link for updates and deletes; nil for creates.
	Link   *store.Link
	Intent *store.Intent
	// Result is the connector's confirmation. For an UNKNOWN create resolved
	// by lookup, Result.Record is the record found.
	Result connector.WriteResult
	// ReadBack is set when Result.Record was not produced by the write itself
	// but read afterwards (verification lookup or fetch of an UNKNOWN
	// intent), or may be a response the provider replayed from an earlier
	// attempt of the same request id. Such a record can include changes
	// other actors made after our write, so a patched path whose value
	// differs from the patch is not taken as provider normalisation.
	ReadBack bool
	Now      time.Time
}

// Reducer folds observations into canonical state and plans intents.
// Implementations must be deterministic given their inputs and id source.
type Reducer interface {
	// Reduce folds observations and plans intents.
	Reduce(ctx context.Context, in Input) (Output, error)
	// AfterWrite returns the link reflecting a confirmed effect: a new link
	// (origin created) for creates, the updated link otherwise. The shadow of
	// every patched path becomes {Value: value in Result.Record, or the
	// patch value when no record was returned or ReadBack is set; Written:
	// patch value}. When Result.Record is present, untouched tracked paths
	// are refreshed from it too, and ShadowVersion becomes max(current,
	// Record.Version). Deletes tombstone the link.
	//
	// AfterWrite only derives the link. The caller decides which refreshed
	// paths it may keep: a record that differs from the previous shadow on
	// an untouched path, or (ReadBack) from the patch on a patched path,
	// carries someone else's change, which must reach the merge as an
	// observation rather than be absorbed into the shadow (the engine keeps
	// the previous shadow for those paths and appends the record as an
	// observation with origin verify).
	AfterWrite(o WriteOutcome) (*store.Link, error)
	// Matches reports whether rec shows the effect of an update intent:
	// every patched path holds the patch value (canonical JSON equality).
	Matches(p *mapping.Pipeline, in *store.Intent, rec connector.Record) (bool, error)
}
