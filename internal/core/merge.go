package core

import (
	"encoding/json"
	"log/slog"
	"strings"

	"github.com/google/uuid"

	"github.com/conduitsync/conduit/internal/canon"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
)

// observe folds one observation (section 9).
func (st *state) observe(o *Observation) {
	if o.Kind == store.EventResolution {
		st.resolve(o)
		return
	}
	m, ok := st.p.Member(o.Key.Connection, o.Key.ObjectType)
	if !ok {
		// The member was removed from the pipeline after the event was
		// captured. Nothing maps it any more; the event is consumed.
		st.r.log.Debug("core: observation for a connection that is not a pipeline member",
			slog.String("record", o.Key.String()), slog.String("pipeline", st.p.Name))
		return
	}
	l := st.links[m.Key()]
	if l == nil || l.Key.ExternalID != o.Key.ExternalID {
		// Intake appends events only for linked records, so this means the
		// link was replaced (operator relink) after capture. Merging another
		// record's content into this lane's shadow would corrupt it.
		st.deadLetter(o, "unlinked_record", "observed record is not the entity's linked record in its member",
			map[string]any{"connection": o.Key.Connection, "object_type": o.Key.ObjectType})
		return
	}
	rec := &o.Record

	// 9.1 staleness. Version 0 means unknown: never stale, never lowers
	// ShadowVersion, compared by content only.
	if rec.Version != 0 && rec.Version < l.ShadowVersion {
		if mt := st.r.metrics; mt != nil {
			mt.StaleObservations.WithLabelValues(m.Connection, m.ObjectType).Inc()
		}
		return
	}

	if o.Kind == store.EventDeleted || rec.Deleted {
		st.observeDeleted(m, l, rec)
		return
	}

	nv, present, pathErrs := nativeValues(m, rec)
	ours := st.provesOwnRecord(m, nv, present)
	if ours {
		st.seedFromCreate(m, l)
	}
	for p, err := range pathErrs {
		st.deadLetter(o, "native_value", "tracked path holds a value that is not native JSON",
			map[string]any{"connection": m.Connection, "path": p, "error": err.Error()})
	}
	replay := o.Origin == store.OriginReplay

	// 9.1 duplicates: same version (or unknown version) and the content the
	// shadow already holds. A replay is never a duplicate: its purpose is to
	// re-derive fields from content the shadow already reflects.
	if !replay && !l.Deleted && (rec.Version == 0 || rec.Version == l.ShadowVersion) &&
		shadowHolds(l.Shadow, nv, present, rec.Partial) {
		// Settlement is still checked: an in-flight patch can equal content
		// the shadow already holds (an earlier observation of the same
		// version folded before the intent was marked UNKNOWN).
		st.settleByObservation(m, l, rec, nv, present, ours)
		if mt := st.r.metrics; mt != nil {
			mt.EchoesSuppressed.WithLabelValues(m.Connection).Inc()
		}
		return
	}

	if l.Deleted {
		// 9.2: a live record on a tombstoned link (QuickBooks reactivation,
		// a restored row) brings the link back; the shadow kept from before
		// the deletion is the merge base.
		l.Deleted = false
	}

	// Settle first: an UNKNOWN update whose patch the record shows is our
	// write coming back. Its patch becomes the base for the patched paths,
	// exactly the shadow AfterWrite would have produced, so the merge below
	// sees those values as echoes rather than as changes by the member.
	for _, in := range st.settleByObservation(m, l, rec, nv, present, ours) {
		for _, op := range in.Patch {
			v := canonRaw(op.Value)
			l.Shadow[op.Path] = store.ShadowField{Value: v, Written: v}
		}
	}
	inflight := st.inflightValues(m)
	prior := cloneShadow(l.Shadow)

	failed := map[string]bool{}
	for p := range pathErrs {
		failed[p] = true
	}
	for i := range m.Bindings {
		b := &m.Bindings[i]
		if !b.Direction.Inbound() {
			continue
		}
		p := b.Path.String()
		if failed[p] {
			continue
		}
		if rec.Partial && !present[p] {
			if _, tracked := l.Shadow[p]; !tracked {
				// The record omits an unchanged value we have never seen:
				// there is no base to keep, so read the full record.
				st.fetch[o.Key] = true
			}
			continue
		}
		raw, _ := b.Path.Get(rec.Data)
		st.mergeField(o, m, l, b, raw, nv[p], inflight[p], replay, failed)
	}

	st.updateShadow(m, l, rec, nv, present, failed)
	if mt := st.r.metrics; mt != nil && shadowValuesEqual(prior, l.Shadow) {
		// The record holds exactly what the shadow did (our own write
		// returning, or a no-op change): suppressed by content.
		mt.EchoesSuppressed.WithLabelValues(m.Connection).Inc()
	}
}

func shadowValuesEqual(a, b store.Shadow) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		w, ok := b[k]
		if !ok || !jeq(v.Value, w.Value) {
			return false
		}
	}
	return true
}

// seedFromCreate gives paths missing from the shadow the base our own sent
// create established. Intake links a created record by its identity marker
// with an empty shadow when it observes the record before the create's
// outcome is recorded (lost response, crash before the outcome commit).
// Without this base every value the provider normalised would look like a
// concurrent change. The caller establishes that the record is the create's
// product (provesOwnRecord), so this is the shadow AfterWrite would have
// produced without a returned record. Seeding a record someone else made
// would turn its differing values into fast-forwards over the canonical
// fields, so it is never done without that proof.
func (st *state) seedFromCreate(m *mapping.Member, l *store.Link) {
	lane := st.lane(m)
	var c *store.Intent
	for _, in := range st.intents {
		if in.Lane() == lane && in.Kind == store.IntentCreate && in.Attempts > 0 &&
			in.State != store.IntentSuperseded && in.State != store.IntentFailed &&
			!st.superseded[in.ID] && (c == nil || in.LaneSeq > c.LaneSeq) {
			c = in
		}
	}
	if c == nil {
		return
	}
	for _, op := range c.Patch {
		if _, ok := l.Shadow[op.Path]; !ok {
			if l.Shadow == nil {
				l.Shadow = store.Shadow{}
			}
			v := canonRaw(op.Value)
			l.Shadow[op.Path] = store.ShadowField{Value: v, Written: v}
		}
	}
}

// observeDeleted applies a tombstone (9.2).
func (st *state) observeDeleted(m *mapping.Member, l *store.Link, rec *connector.Record) {
	if rec.Version > l.ShadowVersion {
		l.ShadowVersion = rec.Version
	}
	if l.Deleted {
		return
	}
	l.Deleted = true
	lane := st.lane(m)
	for _, in := range st.intents {
		if in.Lane() != lane || in.State.Terminal() || st.superseded[in.ID] || st.settled[in.ID] {
			continue
		}
		if in.Kind == store.IntentDelete && in.State == store.IntentUnknown {
			// Our uncertain delete is what the observation shows.
			st.settle(in, rec.Version, l.Key.ExternalID)
			continue
		}
		// Every other pending effect on a deleted record is moot.
		st.superseded[in.ID] = true
	}
	if st.p.DeletePolicy == mapping.DeletePropagate {
		st.deleteFrom[m.Key()] = true
	}
}

// mergeField runs the three-way merge for one inbound binding and reports
// whether the canonical value changed.
func (st *state) mergeField(o *Observation, m *mapping.Member, l *store.Link, b *mapping.Binding,
	raw any, n json.RawMessage, inflight []json.RawMessage, replay bool, failed map[string]bool) bool {
	f := b.Field
	p := b.Path.String()
	base, hasBase := l.Shadow[p]
	echo := hasBase && (jeq(n, base.Value) || (base.Written != nil && jeq(n, base.Written)))
	for _, w := range inflight {
		// The value an in-flight write of ours puts at this path: our own
		// write observed before its outcome is known (or a user who made
		// the same edit, which converges the same way).
		if jeq(n, w) {
			echo = true
		}
	}

	if c := st.open[f]; c != nil {
		// The field is held: observations only maintain this member's
		// candidate until an operator resolves the conflict.
		if echo {
			return false
		}
		v, ok := st.convert(o, m, b, raw, failed)
		if !ok {
			return false
		}
		st.putCandidate(c, m.Connection, v, &o.Record)
		return false
	}

	if replay {
		// 9.5: re-derive only fields that came from this record. Values that
		// came from other systems are not overwritten by a mapping change.
		if hasBase {
			if st.meta[f].Source != m.Connection {
				return false
			}
			v, ok := st.convert(o, m, b, raw, failed)
			if !ok || v.Equal(st.fields.Get(f)) {
				return false
			}
			st.take(f, v, m, &o.Record, "")
			return true
		}
		// An untracked path is a new binding: the base-absent rules apply.
	} else if echo {
		return false
	}

	v, ok := st.convert(o, m, b, raw, failed)
	if !ok {
		return false
	}
	if hasBase && canonicalNoop(b, base, v) {
		// The native value changed but not its canonical meaning (a lossy
		// inbound transform: " C.com " and "c.com" are both "c.com"). The
		// member made no change to the field; treating it as one would let
		// a formatting edit win a last_writer tie or open a conflict, and
		// make the outcome depend on fold order. The planner rewrites the
		// native value to out(C).
		return false
	}
	cur := st.fields.Get(f)
	switch {
	case !hasBase:
		if cur.IsNull() {
			if v.IsNull() {
				return false
			}
			st.take(f, v, m, &o.Record, "")
			return true
		}
		if v.Equal(cur) {
			return false
		}
		return st.concurrent(o, m, l, b, v, nil)
	case st.outInSync(b, cur, base):
		// Fast-forward: only this member changed since the base.
		if v.Equal(cur) {
			return false
		}
		st.take(f, v, m, &o.Record, "")
		return true
	case v.Equal(cur):
		// Both sides made the same change.
		return false
	default:
		return st.concurrent(o, m, l, b, v, &base)
	}
}

// concurrent applies the field's conflict policy.
func (st *state) concurrent(o *Observation, m *mapping.Member, l *store.Link, b *mapping.Binding,
	v canon.Value, base *store.ShadowField) bool {
	f := b.Field
	pol := st.p.PolicyFor(f)
	rec := &o.Record
	switch pol.Kind {
	case mapping.PolicyAuthoritative:
		if m.Connection == pol.System {
			st.take(f, v, m, rec, pol.Kind)
			return true
		}
		// The authoritative value stays; the planner rewrites this member.
		return false
	case mapping.PolicyLastWriter:
		if st.observationWins(f, m.Connection, rec) {
			st.take(f, v, m, rec, pol.Kind)
			return true
		}
		return false
	default:
		st.openConflict(o, m, b, v, base)
		return false
	}
}

// observationWins decides last_writer: the later provider modification time
// wins; when the times are equal or either is unknown, the value from the
// connection id that sorts first wins. A current value that no system
// supplied (a schema default) always yields.
func (st *state) observationWins(f, conn string, rec *connector.Record) bool {
	meta, ok := st.meta[f]
	if !ok || meta.Source == "" {
		return true
	}
	if meta.Source == conn {
		return true
	}
	if !rec.ModifiedAt.IsZero() && !meta.ModifiedAt.IsZero() && !rec.ModifiedAt.Equal(meta.ModifiedAt) {
		return rec.ModifiedAt.After(meta.ModifiedAt)
	}
	return conn < meta.Source
}

// openConflict opens a conflict for the field or, when one is already open
// (only possible through an earlier observation in this step), records this
// member's candidate on it.
func (st *state) openConflict(o *Observation, m *mapping.Member, b *mapping.Binding, v canon.Value, base *store.ShadowField) {
	f := b.Field
	if c := st.open[f]; c != nil {
		st.putCandidate(c, m.Connection, v, &o.Record)
		return
	}
	c := &store.Conflict{
		ID:       st.r.ids.New(),
		Tenant:   st.entity.Tenant,
		Entity:   st.entity.ID,
		Field:    f,
		State:    store.ConflictOpen,
		OpenedAt: st.now,
	}
	if base != nil {
		if raw, err := mapping.DecodeNative(base.Value); err == nil {
			if bv, err := b.Codec.Inbound(raw); err == nil {
				c.Base = storageJSON(bv)
			}
		}
	}
	cur := st.fields.Get(f)
	meta := st.meta[f]
	c.Candidates = append(c.Candidates, store.ConflictCandidate{
		Source: meta.Source, Value: storageJSON(cur), Version: meta.Version, ModifiedAt: meta.ModifiedAt,
	})
	st.putCandidate(c, m.Connection, v, &o.Record)
	st.conflicts[c.ID] = c
	st.open[f] = c
	st.markConflict(c)
	if mt := st.r.metrics; mt != nil {
		mt.ConflictsOpened.WithLabelValues(st.p.Name, f, string(mapping.PolicyManual)).Inc()
	}
}

// putCandidate adds or replaces the candidate of source on an open conflict.
func (st *state) putCandidate(c *store.Conflict, source string, v canon.Value, rec *connector.Record) {
	cand := store.ConflictCandidate{Source: source, Value: storageJSON(v), Version: rec.Version, ModifiedAt: rec.ModifiedAt}
	for i := range c.Candidates {
		if c.Candidates[i].Source == source {
			old := c.Candidates[i]
			if jeq(old.Value, cand.Value) && old.Version == cand.Version && old.ModifiedAt.Equal(cand.ModifiedAt) {
				return
			}
			c.Candidates[i] = cand
			st.markConflict(c)
			return
		}
	}
	c.Candidates = append(c.Candidates, cand)
	st.markConflict(c)
}

// take sets a canonical value with provenance.
func (st *state) take(f string, v canon.Value, m *mapping.Member, rec *connector.Record, resolved mapping.PolicyKind) {
	if v.IsNull() {
		delete(st.fields, f)
	} else {
		st.fields[f] = v
	}
	st.meta[f] = store.FieldMeta{Source: m.Connection, Version: rec.Version, ModifiedAt: rec.ModifiedAt}
	st.out.Changes = append(st.out.Changes, FieldChange{Field: f, Source: m.Connection, Conflict: resolved})
	if mt := st.r.metrics; mt != nil {
		mt.FieldChanges.WithLabelValues(st.p.Name, f, m.Connection).Inc()
	}
}

// convert runs the inbound codec and the schema's value check. A failure is
// a field error: the canonical value is kept, the path is marked failed (its
// shadow is not advanced) and a dead letter names connection, path and error.
func (st *state) convert(o *Observation, m *mapping.Member, b *mapping.Binding, raw any, failed map[string]bool) (canon.Value, bool) {
	v, err := b.Codec.Inbound(raw)
	if err == nil {
		if fd, ok := st.p.Type.Field(b.Field); ok {
			err = fd.CheckValue(v)
		}
	}
	if err != nil {
		failed[b.Path.String()] = true
		st.deadLetter(o, "field_conversion", err.Error(), map[string]any{
			"connection": m.Connection, "object_type": m.ObjectType,
			"field": b.Field, "path": b.Path.String(), "error": err.Error(),
		})
		return canon.Value{}, false
	}
	return v, true
}

// canonicalNoop reports whether v equals in(base.Value).
func canonicalNoop(b *mapping.Binding, base store.ShadowField, v canon.Value) bool {
	raw, err := mapping.DecodeNative(canonRaw(base.Value))
	if err != nil {
		return false
	}
	bv, err := b.Codec.Inbound(raw)
	return err == nil && bv.Equal(v)
}

// outInSync reports whether out(C) is in sync with a shadow entry: the
// member already holds what Conduit would write.
func (st *state) outInSync(b *mapping.Binding, cur canon.Value, base store.ShadowField) bool {
	d, err := outJSON(b, cur)
	if err != nil {
		return false
	}
	return jeq(d, base.Value) || (base.Written != nil && jeq(d, base.Written))
}

// updateShadow records the observed content for every tracked path (9.3).
//
// Written survives while the observed value still equals Value or Written:
// clearing it on our own echo would make the planner see a normalised value
// (" Acme " written, "Acme" stored) as drift and rewrite it forever. A path
// whose conversion failed keeps its old shadow, so the planner does not
// overwrite a value it could not read and the next observation re-reports
// it. Paths the member no longer tracks are pruned so the shadow hash used
// by reconciliation covers exactly the tracked paths.
func (st *state) updateShadow(m *mapping.Member, l *store.Link, rec *connector.Record,
	nv map[string]json.RawMessage, present map[string]bool, failed map[string]bool) {
	next := store.Shadow{}
	for _, p := range m.Paths() {
		old, has := l.Shadow[p]
		if failed[p] || (rec.Partial && !present[p]) {
			if has {
				next[p] = old
			}
			continue
		}
		n := nv[p]
		switch {
		case has && jeq(n, old.Value):
			next[p] = old
		case has && old.Written != nil && jeq(n, old.Written):
			next[p] = store.ShadowField{Value: n, Written: old.Written}
		default:
			next[p] = store.ShadowField{Value: n}
		}
	}
	l.Shadow = next
	if rec.Version > l.ShadowVersion {
		l.ShadowVersion = rec.Version
	}
	if !rec.ModifiedAt.IsZero() {
		l.ShadowModifiedAt = rec.ModifiedAt
	}
}

// inflightValues collects, per path, the patch values of the lane's
// unsettled SENDING and UNKNOWN intents.
func (st *state) inflightValues(m *mapping.Member) map[string][]json.RawMessage {
	lane := st.lane(m)
	var out map[string][]json.RawMessage
	for _, in := range st.intents {
		if in.Lane() != lane || (in.State != store.IntentUnknown && in.State != store.IntentSending) ||
			st.superseded[in.ID] || st.settled[in.ID] {
			continue
		}
		for _, op := range in.Patch {
			if out == nil {
				out = map[string][]json.RawMessage{}
			}
			out[op.Path] = append(out[op.Path], op.Value)
		}
	}
	return out
}

// provesOwnRecord reports whether the observed record can be taken as the
// product of this entity's create in the member.
//
// A member with an identity marker has proof available: our create writes the
// entity id at the marker path. A linked record without that marker (intake
// matched a user's record by natural key while our create was uncertain), or
// with another entity's id, is someone else's record, whatever it shares with
// ours; so is a partial record that does not show the marker, for want of
// proof. A member without a marker has no such proof at all: its creates are
// verified by natural-key lookup, so the record intake linked by natural key
// is the record verification would find and adopt. That adoption is the
// documented identity rule for those members (QuickBooks DisplayName is
// unique), and is kept.
func (st *state) provesOwnRecord(m *mapping.Member, nv map[string]json.RawMessage, present map[string]bool) bool {
	if m.Identity == nil {
		return true
	}
	p := m.Identity.String()
	raw, ok := nv[p]
	if !ok || !present[p] {
		return false
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return false
	}
	id, err := uuid.Parse(strings.TrimSpace(s))
	return err == nil && id == st.entity.ID
}

// settleByObservation confirms UNKNOWN intents of the member's lane whose
// effect the observation shows (9.3, settlement by observation) and returns
// the settled updates. ours is provesOwnRecord for the observation.
func (st *state) settleByObservation(m *mapping.Member, l *store.Link, rec *connector.Record,
	nv map[string]json.RawMessage, present map[string]bool, ours bool) []*store.Intent {
	var updates []*store.Intent
	lane := st.lane(m)
	for _, in := range st.intents {
		if in.Lane() != lane || in.State != store.IntentUnknown || st.superseded[in.ID] || st.settled[in.ID] {
			continue
		}
		switch in.Kind {
		case store.IntentCreate:
			// A linked record settles an uncertain create only when it is
			// provably the create's product. Otherwise the create stays
			// UNKNOWN and verification resolves it by lookup: if the write
			// landed, our own record exists besides the linked one, and
			// recording the linked record as the create's result would hide
			// that duplicate and attribute a stranger's record to our write.
			if ours {
				st.settle(in, rec.Version, l.Key.ExternalID)
			}
		case store.IntentUpdate:
			if patchVisible(in.Patch, rec, nv, present) {
				st.settle(in, rec.Version, l.Key.ExternalID)
				updates = append(updates, in)
			}
		}
	}
	return updates
}

func patchVisible(patch []store.PatchOp, rec *connector.Record, nv map[string]json.RawMessage, present map[string]bool) bool {
	if len(patch) == 0 {
		return false
	}
	for _, op := range patch {
		v, ok := nv[op.Path]
		if !ok {
			// Not a tracked path (the mapping changed after planning): read
			// it from the record directly.
			path, err := mapping.ParsePath(op.Path)
			if err != nil {
				return false
			}
			raw, found := path.Get(rec.Data)
			if !found && rec.Partial {
				return false
			}
			if v, err = mapping.CanonicalJSON(raw); err != nil {
				return false
			}
		} else if rec.Partial && !present[op.Path] {
			return false
		}
		if !jeq(v, op.Value) {
			return false
		}
	}
	return true
}

func (st *state) settle(in *store.Intent, version int64, externalID string) {
	st.settled[in.ID] = true
	st.out.Settled = append(st.out.Settled, Settlement{Intent: in.ID, From: in.State, Version: version, ExternalID: externalID})
}

func (st *state) lane(m *mapping.Member) store.LaneKey {
	return store.LaneKey{Entity: st.entity.ID, Connection: m.Connection, ObjectType: m.ObjectType}
}

// resolve applies an operator resolution (9.4).
func (st *state) resolve(o *Observation) {
	res := o.Resolution
	if res == nil {
		st.deadLetter(o, "resolution", "resolution event without payload", nil)
		return
	}
	c := st.conflicts[res.ConflictID]
	if c == nil || c.State != store.ConflictOpen {
		// Unknown or already resolved: resolving twice is a no-op.
		return
	}
	fd, ok := st.p.Type.Field(c.Field)
	if !ok {
		return
	}
	var v canon.Value
	var err error
	switch {
	case res.TakeFrom != "":
		found := false
		for _, cand := range c.Candidates {
			if cand.Source == res.TakeFrom {
				v, err = canon.DecodeJSON(fd.Kind, cand.Value)
				found = true
				break
			}
		}
		if !found {
			st.deadLetter(o, "resolution", "resolution names a source that is not a candidate",
				map[string]any{"conflict": c.ID.String(), "field": c.Field, "take_from": res.TakeFrom})
			return
		}
	default:
		v, err = canon.DecodeJSON(fd.Kind, res.Value)
	}
	if err == nil {
		err = fd.CheckValue(v)
	}
	if err != nil {
		st.deadLetter(o, "resolution", err.Error(),
			map[string]any{"conflict": c.ID.String(), "field": c.Field, "error": err.Error()})
		return
	}
	if v.IsNull() {
		delete(st.fields, c.Field)
	} else {
		st.fields[c.Field] = v
	}
	at := o.CapturedAt
	if at.IsZero() {
		at = st.now
	}
	st.meta[c.Field] = store.FieldMeta{Source: "operator", ModifiedAt: at}
	c.State = store.ConflictResolved
	c.Resolution = storageJSON(v)
	c.ResolvedAt = st.now
	c.ResolvedBy = res.By
	delete(st.open, c.Field)
	st.markConflict(c)
	st.out.Changes = append(st.out.Changes, FieldChange{Field: c.Field, Source: "operator", Conflict: mapping.PolicyManual})
	if mt := st.r.metrics; mt != nil {
		mt.FieldChanges.WithLabelValues(st.p.Name, c.Field, "operator").Inc()
	}
}

// nativeValues returns the canonical JSON of every tracked path (absent
// paths are null), which paths the record carries (relevant for Partial
// records), and per-path encoding errors.
func nativeValues(m *mapping.Member, rec *connector.Record) (map[string]json.RawMessage, map[string]bool, map[string]error) {
	nv := map[string]json.RawMessage{}
	present := map[string]bool{}
	var errs map[string]error
	add := func(path mapping.Path) {
		p := path.String()
		raw, ok := path.Get(rec.Data)
		present[p] = ok
		b, err := mapping.CanonicalJSON(raw)
		if err != nil {
			if errs == nil {
				errs = map[string]error{}
			}
			errs[p] = err
			return
		}
		nv[p] = b
	}
	for i := range m.Bindings {
		add(m.Bindings[i].Path)
	}
	if m.Identity != nil {
		add(*m.Identity)
	}
	return nv, present, errs
}

// shadowHolds reports whether every tracked path the record carries equals
// the shadow (absent paths of a full record read as null).
func shadowHolds(s store.Shadow, nv map[string]json.RawMessage, present map[string]bool, partial bool) bool {
	for p, v := range nv {
		if partial && !present[p] {
			continue
		}
		sf, ok := s[p]
		if !ok || !jeq(sf.Value, v) {
			return false
		}
	}
	return true
}

// outJSON is canonicalJSON(out(v)) for a binding.
func outJSON(b *mapping.Binding, v canon.Value) (json.RawMessage, error) {
	nat, err := b.Codec.Outbound(v)
	if err != nil {
		return nil, err
	}
	return mapping.CanonicalJSON(nat)
}

// storageJSON is the canonical storage form of a value.
func storageJSON(v canon.Value) json.RawMessage {
	b, err := v.MarshalJSON()
	if err != nil {
		return nullJSON
	}
	return b
}
