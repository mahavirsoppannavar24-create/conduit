package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/conduitsync/conduit/internal/canon"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/ids"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/telemetry"
)

// Options configures the reducer.
type Options struct {
	// IDs is the only source of identifiers for intents, conflicts and dead
	// letters. Nil selects UUIDv7; simulations inject a seeded source.
	IDs ids.Source
	// Metrics is optional.
	Metrics *telemetry.Metrics
	// Logger is optional.
	Logger *slog.Logger
}

// New returns the reducer. It is stateless apart from its dependencies and
// safe for concurrent use.
func New(o Options) Reducer {
	r := &reducer{ids: o.IDs, metrics: o.Metrics, log: o.Logger}
	if r.ids == nil {
		r.ids = ids.V7()
	}
	if r.log == nil {
		r.log = slog.New(slog.DiscardHandler)
	}
	return r
}

type reducer struct {
	ids     ids.Source
	metrics *telemetry.Metrics
	log     *slog.Logger
}

// ErrSchemaAhead is returned when an entity was stored under a newer
// canonical schema than the pipeline this process runs. Folding it would
// silently drop fields the older schema does not know, so the entity is left
// untouched until a process with the newer schema picks it up.
var ErrSchemaAhead = errors.New("core: entity schema version is newer than the pipeline schema")

// Reduce implements Reducer.
func (r *reducer) Reduce(ctx context.Context, in Input) (Output, error) {
	return r.reduce(ctx, in, false)
}

// reduce is Reduce with an option used by DryRun: assumeCapable plans
// creates without consulting Input.Capabilities, on the premise that the
// configuration passed ValidateCapabilities (which rejects create members
// whose connector cannot create).
func (r *reducer) reduce(ctx context.Context, in Input, assumeCapable bool) (Output, error) {
	if in.Pipeline == nil || in.Pipeline.Type == nil {
		return Output{}, errors.New("core: input has no compiled pipeline")
	}
	if in.Snapshot == nil || in.Snapshot.Entity == nil {
		return Output{}, errors.New("core: input has no entity snapshot")
	}
	if err := ctx.Err(); err != nil {
		return Output{}, err
	}
	st, err := r.load(in, assumeCapable)
	if err != nil {
		return Output{}, err
	}
	for i := range in.Observations {
		if err := ctx.Err(); err != nil {
			return Output{}, err
		}
		o := &in.Observations[i]
		if o.Seq > st.appliedSeq {
			st.appliedSeq = o.Seq
		}
		st.observe(o)
	}
	st.plan()
	return st.output(), nil
}

// state is the working copy of one entity during a Reduce.
type state struct {
	r             *reducer
	p             *mapping.Pipeline
	now           time.Time
	fence         int64
	caps          map[string]connector.Capabilities
	assumeCapable bool

	entity     *store.Entity
	fields     canon.Fields
	meta       map[string]store.FieldMeta
	appliedSeq int64
	// upcast is set when stored fields were rewritten to the pipeline's
	// schema version; match keys are then re-published unconditionally.
	upcast bool
	// prevKeys is the natural-key set derived from the fields at load.
	prevKeys []mapping.MatchKeyValue
	// loadedMappingVersion is the mapping version the entity was last
	// derived with.
	loadedMappingVersion int

	// links holds the working link of each member by member key; orig the
	// unmodified copy used to report changed links. Links of connections that
	// are no longer pipeline members are carried in orig only and never
	// changed.
	links map[string]*store.Link
	orig  map[string]*store.Link

	// intents are deep copies of the snapshot's intents in snapshot order.
	intents    []*store.Intent
	superseded map[uuid.UUID]bool
	settled    map[uuid.UUID]bool
	maxLane    map[store.LaneKey]int64

	// conflicts holds every conflict known in this step (open ones from the
	// snapshot plus those opened here) by id; open indexes the open ones by
	// field. changedConflicts preserves first-change order.
	conflicts        map[uuid.UUID]*store.Conflict
	open             map[string]*store.Conflict
	changedConflicts []uuid.UUID
	conflictChanged  map[uuid.UUID]bool

	// deleteFrom lists members whose deletion was observed in this step
	// under delete_policy propagate.
	deleteFrom map[string]bool

	out   Output
	fetch map[store.RecordKey]bool
}

// load builds the working state: deep copies, field decoding and upcast.
func (r *reducer) load(in Input, assumeCapable bool) (*state, error) {
	p, snap := in.Pipeline, in.Snapshot
	e := cloneEntity(snap.Entity)
	if e.SchemaVersion > p.SchemaVersion {
		return nil, fmt.Errorf("%w: entity %s at schema %d, pipeline %s at %d",
			ErrSchemaAhead, e.ID, e.SchemaVersion, p.Name, p.SchemaVersion)
	}
	st := &state{
		r: r, p: p, now: in.Now, fence: in.Fence, caps: in.Capabilities, assumeCapable: assumeCapable,
		entity: e, meta: e.Meta, appliedSeq: e.AppliedSeq, loadedMappingVersion: e.MappingVersion,
		links: map[string]*store.Link{}, orig: map[string]*store.Link{},
		superseded: map[uuid.UUID]bool{}, settled: map[uuid.UUID]bool{},
		maxLane:   map[store.LaneKey]int64{},
		conflicts: map[uuid.UUID]*store.Conflict{}, open: map[string]*store.Conflict{},
		conflictChanged: map[uuid.UUID]bool{},
		deleteFrom:      map[string]bool{}, fetch: map[store.RecordKey]bool{},
	}
	for _, c := range snap.Conflicts {
		cc := cloneConflict(c)
		st.conflicts[cc.ID] = cc
		if cc.State == store.ConflictOpen {
			st.open[cc.Field] = cc
		}
	}
	if err := st.decodeFields(); err != nil {
		return nil, err
	}
	st.prevKeys = p.PipelineMatchKeys(st.fields)
	for _, l := range snap.Links {
		key := l.Key.Connection + "/" + l.Key.ObjectType
		st.orig[key] = l
		if _, ok := p.Member(l.Key.Connection, l.Key.ObjectType); ok {
			st.links[key] = cloneLink(l)
		}
	}
	for lane, seq := range snap.MaxLaneSeq {
		st.maxLane[lane] = seq
	}
	for _, it := range snap.Intents {
		c := cloneIntent(it)
		st.intents = append(st.intents, c)
		if c.LaneSeq > st.maxLane[c.Lane()] {
			st.maxLane[c.Lane()] = c.LaneSeq
		}
	}
	return st, nil
}

// decodeFields decodes the stored fields and upcasts them from the entity's
// schema version to the pipeline's (section 17): values stored under a name
// listed in renamed_from move to the current name, fields that did not exist
// when the entity was stored take their declared default, and fields the
// schema no longer declares are dropped.
//
// A field is considered to have existed before when the entity carries Meta
// for it (a value was once set, possibly to null); such a field is never
// defaulted, so an explicit clear survives a schema upgrade.
func (st *state) decodeFields() error {
	t := st.p.Type
	e := st.entity
	upcasting := e.SchemaVersion < st.p.SchemaVersion
	st.fields = canon.Fields{}
	known := map[string]bool{}
	for i := range t.Fields {
		fd := &t.Fields[i]
		known[fd.Name] = true
		raw, ok := e.Fields[fd.Name]
		if _, hasMeta := st.meta[fd.Name]; upcasting && !ok && !hasMeta {
			st.renameFrom(fd, &raw, &ok)
		}
		if !ok {
			if _, hasMeta := st.meta[fd.Name]; upcasting && !hasMeta && !fd.Default.IsNull() {
				st.fields[fd.Name] = fd.Default
				st.upcast = true
			}
			continue
		}
		v, err := canon.DecodeJSON(fd.Kind, raw)
		if err != nil {
			return fmt.Errorf("core: entity %s field %s: stored value %s: %w", e.ID, fd.Name, raw, err)
		}
		if !v.IsNull() {
			st.fields[fd.Name] = v
		}
	}
	for name := range st.meta {
		if !known[name] {
			delete(st.meta, name)
		}
	}
	// Conflicts on fields the schema dropped can never be resolved through a
	// resolution event (the value has no kind to validate against); close
	// them so the operator queue does not keep dead entries.
	for _, field := range sortedKeys(st.open) {
		if !known[field] {
			c := st.open[field]
			c.State = store.ConflictResolved
			c.ResolvedAt = st.now
			c.ResolvedBy = "schema"
			delete(st.open, field)
			st.markConflict(c)
		}
	}
	if upcasting {
		st.upcast = true
	}
	return nil
}

func (st *state) markConflict(c *store.Conflict) {
	if !st.conflictChanged[c.ID] {
		st.conflictChanged[c.ID] = true
		st.changedConflicts = append(st.changedConflicts, c.ID)
	}
}

// output assembles the Output in deterministic order.
func (st *state) output() Output {
	out := st.out
	e := st.entity
	e.AppliedSeq = st.appliedSeq
	e.MappingVersion = st.p.Version
	e.SchemaVersion = st.p.SchemaVersion
	e.Fields = st.fields.Encode()
	e.Meta = st.meta
	e.State = st.entityState()
	e.UpdatedAt = st.now
	out.Entity = e

	for _, key := range sortedKeys(st.links) {
		l := st.links[key]
		if o, ok := st.orig[key]; !ok || !linkEqual(o, l) {
			l.UpdatedAt = st.now
			out.Links = append(out.Links, l)
		}
	}

	keys := st.p.PipelineMatchKeys(st.fields)
	mappingMoved := st.loadedMappingVersion != st.p.Version
	if st.upcast || mappingMoved || !slices.Equal(keys, st.prevKeys) {
		out.MatchKeys = make([]store.MatchKeyValue, len(keys))
		for i, k := range keys {
			out.MatchKeys[i] = store.MatchKeyValue{Key: k.Key, Value: k.Value}
		}
	}

	for _, in := range st.intents {
		if st.superseded[in.ID] {
			out.Superseded = append(out.Superseded, in.ID)
		}
	}
	for _, id := range st.changedConflicts {
		out.Conflicts = append(out.Conflicts, st.conflicts[id])
	}
	fetch := make([]store.RecordKey, 0, len(st.fetch))
	for k := range st.fetch {
		fetch = append(fetch, k)
	}
	sort.Slice(fetch, func(i, j int) bool { return fetch[i].String() < fetch[j].String() })
	if len(fetch) > 0 {
		out.Fetch = fetch
	}
	return out
}

// renameFrom finds the value of a renamed field under its earlier names,
// newest name first, so a field renamed twice keeps the most recent stored
// value. Meta and an open conflict move with the value.
func (st *state) renameFrom(fd *canon.FieldDef, raw *json.RawMessage, ok *bool) {
	for j := len(fd.RenamedFrom) - 1; j >= 0; j-- {
		old := fd.RenamedFrom[j]
		v, hasValue := st.entity.Fields[old]
		m, hasMeta := st.meta[old]
		if !hasValue && !hasMeta {
			continue
		}
		if hasValue {
			*raw, *ok = v, true
		}
		if hasMeta {
			st.meta[fd.Name] = m
		}
		if c := st.open[old]; c != nil {
			delete(st.open, old)
			c.Field = fd.Name
			st.open[fd.Name] = c
			st.markConflict(c)
		}
		return
	}
}

// entityState derives the lifecycle state from the member links: an entity
// is deleted exactly when it has member links and every one is tombstoned.
func (st *state) entityState() store.EntityState {
	if len(st.links) == 0 {
		if st.entity.State == "" {
			return store.EntityActive
		}
		return st.entity.State
	}
	for _, l := range st.links {
		if !l.Deleted {
			return store.EntityActive
		}
	}
	return store.EntityDeleted
}

// deadLetter records a per-observation problem. The observation's other
// effects proceed; the entity is never blocked by one bad value.
func (st *state) deadLetter(o *Observation, class, msg string, detail map[string]any) {
	eid := st.entity.ID
	d := &store.DeadLetter{
		ID:         st.r.ids.New(),
		Tenant:     st.entity.Tenant,
		Kind:       store.DeadEvent,
		Ref:        strconv.FormatInt(o.Seq, 10),
		Entity:     &eid,
		Connection: o.Key.Connection,
		Class:      class,
		Message:    msg,
		CreatedAt:  st.now,
	}
	if detail != nil {
		detail["record"] = o.Key.String()
		if b, err := json.Marshal(detail); err == nil {
			d.Detail = b
		}
	}
	st.out.DeadLetters = append(st.out.DeadLetters, d)
	st.r.log.Warn("core: observation problem", slog.String("entity", eid.String()),
		slog.Int64("seq", o.Seq), slog.String("record", o.Key.String()),
		slog.String("class", class), slog.String("error", msg))
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
