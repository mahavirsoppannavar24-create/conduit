package core

import (
	"log/slog"
	"maps"
	"sort"

	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
)

// effect is a planned write before it becomes an intent.
type effect struct {
	kind         store.IntentKind
	externalID   string
	patch        []store.PatchOp
	base         []store.PatchOp
	baseVersion  int64
	fields       []string
	identity     store.IdentitySpec
	deleteAction string
}

// laneView is the planner's view of one lane's intents.
type laneView struct {
	// pending are non-terminal intents not settled or superseded in this
	// step, in lane order.
	pending []*store.Intent
	planned []*store.Intent
	// inflight are SENDING and UNKNOWN intents; planning assumes they land.
	inflight     []*store.Intent
	createActive *store.Intent
	deleteActive *store.Intent
	latestCreate *store.Intent
	latestFailed *store.Intent
}

func (st *state) laneView(lane store.LaneKey) laneView {
	var v laneView
	for _, in := range st.intents {
		if in.Lane() != lane {
			continue
		}
		if in.Kind == store.IntentCreate && (v.latestCreate == nil || in.LaneSeq > v.latestCreate.LaneSeq) {
			v.latestCreate = in
		}
		if in.State == store.IntentFailed && (v.latestFailed == nil || in.LaneSeq > v.latestFailed.LaneSeq) {
			v.latestFailed = in
		}
		if in.State.Terminal() || st.superseded[in.ID] || st.settled[in.ID] {
			continue
		}
		v.pending = append(v.pending, in)
	}
	sort.SliceStable(v.pending, func(i, j int) bool { return v.pending[i].LaneSeq < v.pending[j].LaneSeq })
	for _, in := range v.pending {
		switch in.State {
		case store.IntentPlanned:
			v.planned = append(v.planned, in)
		case store.IntentSending, store.IntentUnknown:
			v.inflight = append(v.inflight, in)
		}
		switch in.Kind {
		case store.IntentCreate:
			v.createActive = in
		case store.IntentDelete:
			v.deleteActive = in
		}
	}
	return v
}

// replaceableCreate reports whether a create intent may still be replaced
// by a newer plan: it is PLANNED and was never sent. A create that was sent
// keeps its intent id forever, because QuickBooks requestid de-duplication
// and lookup verification are keyed by it.
func replaceableCreate(in *store.Intent) bool {
	return in.State == store.IntentPlanned && in.Attempts == 0
}

// plan is the reconcile-style diff of section 10, run for every member.
func (st *state) plan() {
	if st.entityState() == store.EntityDeleted {
		return
	}
	for _, m := range st.p.Members {
		st.planLane(m)
	}
}

func (st *state) planLane(m *mapping.Member) {
	l := st.links[m.Key()]
	if l != nil && l.Deleted {
		// Rule 1: never write to, or recreate in, a tombstoned member.
		return
	}
	lane := st.lane(m)
	v := st.laneView(lane)
	if v.deleteActive != nil {
		// The record is being deleted: anything planned after the delete
		// would race it, and a PLANNED update ahead of it would supersede it.
		return
	}
	if v.createActive != nil && !replaceableCreate(v.createActive) {
		// Rule 7: nothing is added while a create that may have reached the
		// target is unresolved.
		return
	}

	var want *effect
	switch {
	case l != nil && len(st.deleteFrom) > 0 && !st.deleteFrom[m.Key()] && m.OnDelete != mapping.DeleteNone:
		want = &effect{kind: store.IntentDelete, externalID: l.Key.ExternalID,
			baseVersion: l.ShadowVersion, deleteAction: string(m.OnDelete)}
	case l != nil:
		want = st.updateEffect(m, l, v.inflight)
	default:
		want = st.createEffect(m, v.latestCreate)
	}

	if want != nil && len(v.planned) == 1 && sameEffect(v.planned[0], want) {
		return
	}
	for _, in := range v.planned {
		st.superseded[in.ID] = true
	}
	if want == nil {
		return
	}
	if f := v.latestFailed; f != nil && f.LaneSeq >= st.maxLane[lane] && sameOutcome(f, want) {
		// Rule 8: the identical effect failed last time and nothing was
		// planned in the lane since. It needs an operator requeue or a data
		// change; replanning it would fail again and add a dead letter per
		// fold.
		return
	}
	st.insert(m, lane, want)
}

// updateEffect diffs desired native values against the effective base.
func (st *state) updateEffect(m *mapping.Member, l *store.Link, inflight []*store.Intent) *effect {
	// Rule 3: effective base = shadow overlaid with in-flight patches in
	// lane order. The shadow itself never advances for unconfirmed writes.
	eb := make(store.Shadow, len(l.Shadow))
	maps.Copy(eb, l.Shadow)
	for _, in := range inflight {
		for _, op := range in.Patch {
			eb[op.Path] = store.ShadowField{Value: op.Value}
		}
	}
	e := &effect{kind: store.IntentUpdate, externalID: l.Key.ExternalID, baseVersion: l.ShadowVersion}
	for i := range m.Bindings {
		b := &m.Bindings[i]
		d, ok := st.desired(m, b)
		if !ok {
			continue
		}
		p := b.Path.String()
		if sf, has := eb[p]; has {
			if jeq(d, sf.Value) || (sf.Written != nil && jeq(d, sf.Written)) {
				continue
			}
		} else if jeq(d, nullJSON) {
			continue
		}
		base := nullJSON
		if sf, has := l.Shadow[p]; has && sf.Value != nil {
			base = sf.Value
		}
		e.patch = append(e.patch, store.PatchOp{Path: p, Value: d})
		e.base = append(e.base, store.PatchOp{Path: p, Value: cloneRaw(base)})
		e.fields = append(e.fields, b.Field)
	}
	if len(e.patch) == 0 {
		return nil
	}
	return e
}

// desired returns canonicalJSON(out(C[f])) for an outbound binding, or false
// when the binding contributes nothing: inbound-only, held by an open
// conflict, never set (null without Meta; a null with Meta is an explicit
// clear and is written), or not convertible.
func (st *state) desired(m *mapping.Member, b *mapping.Binding) ([]byte, bool) {
	if !b.Direction.Outbound() || st.open[b.Field] != nil {
		return nil, false
	}
	v := st.fields.Get(b.Field)
	if v.IsNull() {
		if _, set := st.meta[b.Field]; !set {
			return nil, false
		}
	}
	d, err := outJSON(b, v)
	if err != nil {
		// A mapping gap (for example a canonical enum value without a
		// reverse mapping). The field is not written; the log names it on
		// every fold until the mapping is fixed or the value changes.
		st.r.log.Warn("core: outbound conversion failed; field not written",
			slog.String("pipeline", st.p.Name), slog.String("member", m.Key()),
			slog.String("field", b.Field), slog.String("path", b.Path.String()),
			slog.String("entity", st.entity.ID.String()), slog.String("error", err.Error()))
		return nil, false
	}
	return d, true
}

// createEffect applies the create rules (rule 6).
func (st *state) createEffect(m *mapping.Member, latestCreate *store.Intent) *effect {
	if m.Create == nil {
		return nil
	}
	if !st.assumeCapable {
		if caps, ok := st.caps[m.Connection]; !ok || caps.Create == "" {
			return nil
		}
	}
	if latestCreate != nil && latestCreate.State != store.IntentSuperseded &&
		!st.superseded[latestCreate.ID] && !replaceableCreate(latestCreate) {
		// One non-superseded create per lane, in any state, forever (the
		// intents_one_create index). An APPLIED create without a link (11.4)
		// or a FAILED one needs an operator.
		return nil
	}
	if st.p.DeletePolicy == mapping.DeletePropagate {
		for _, l := range st.links {
			if l.Deleted {
				// The entity is being deleted everywhere; creating new
				// records for it would undo the propagation.
				return nil
			}
		}
	}
	if !m.Create.When.Eval(st.fields) {
		return nil
	}
	e := &effect{kind: store.IntentCreate}
	for i := range m.Bindings {
		b := &m.Bindings[i]
		if !b.Direction.Outbound() {
			continue
		}
		required := false
		if fd, ok := st.p.Type.Field(b.Field); ok {
			required = fd.Required
		}
		d, ok := st.desired(m, b)
		if !ok || jeq(d, nullJSON) {
			if required {
				return nil
			}
			continue
		}
		e.patch = append(e.patch, store.PatchOp{Path: b.Path.String(), Value: d})
		e.fields = append(e.fields, b.Field)
	}
	if len(e.patch) == 0 {
		return nil
	}
	if m.Identity != nil {
		e.identity.MarkerPath = m.Identity.String()
	}
	for _, rule := range m.Match {
		b, ok := m.Binding(rule.Field)
		if !ok {
			continue
		}
		v := st.fields.Get(rule.Field)
		if v.IsNull() {
			continue
		}
		d, err := outJSON(b, v)
		if err != nil || jeq(d, nullJSON) {
			continue
		}
		e.identity.Keys = append(e.identity.Keys, store.KeyValue{Path: b.Path.String(), Value: d})
	}
	return e
}

// insert adds a PLANNED intent at the end of the lane.
func (st *state) insert(m *mapping.Member, lane store.LaneKey, e *effect) {
	seq := st.maxLane[lane] + 1
	st.maxLane[lane] = seq
	sortPatch(e.patch)
	sortPatch(e.base)
	sort.Strings(e.fields)
	in := &store.Intent{
		ID:            st.r.ids.New(),
		Tenant:        st.entity.Tenant,
		Entity:        st.entity.ID,
		Connection:    m.Connection,
		ObjectType:    m.ObjectType,
		ExternalID:    e.externalID,
		Kind:          e.kind,
		LaneSeq:       seq,
		State:         store.IntentPlanned,
		Patch:         e.patch,
		Base:          e.base,
		Fields:        e.fields,
		Identity:      e.identity,
		BaseVersion:   e.baseVersion,
		DeleteAction:  e.deleteAction,
		Scope:         maps.Clone(m.Scope),
		NextAttemptAt: st.now,
		Fence:         st.fence,
		CreatedAt:     st.now,
		UpdatedAt:     st.now,
	}
	st.out.NewIntents = append(st.out.NewIntents, in)
}

func sortPatch(ops []store.PatchOp) {
	sort.Slice(ops, func(i, j int) bool { return ops[i].Path < ops[j].Path })
}

// sameEffect reports whether a PLANNED intent already carries exactly the
// planned effect, including the base it was computed against: a kept intent
// whose base went stale would fail a conditional update.
func sameEffect(in *store.Intent, e *effect) bool {
	if !sameOutcome(in, e) || in.BaseVersion != e.baseVersion || !patchEqual(in.Base, e.base) {
		return false
	}
	if in.Identity.MarkerPath != e.identity.MarkerPath || len(in.Identity.Keys) != len(e.identity.Keys) {
		return false
	}
	for i, k := range in.Identity.Keys {
		if k.Path != e.identity.Keys[i].Path || !jeq(k.Value, e.identity.Keys[i].Value) {
			return false
		}
	}
	return true
}

// sameOutcome compares what an intent does to the target: kind, record,
// delete action and patch.
func sameOutcome(in *store.Intent, e *effect) bool {
	return in.Kind == e.kind && in.ExternalID == e.externalID &&
		in.DeleteAction == e.deleteAction && patchEqual(in.Patch, e.patch)
}

// patchEqual compares patches as path->value sets.
func patchEqual(a, b []store.PatchOp) bool {
	if len(a) != len(b) {
		return false
	}
	m := make(map[string][]byte, len(a))
	for _, op := range a {
		m[op.Path] = op.Value
	}
	for _, op := range b {
		v, ok := m[op.Path]
		if !ok || !jeq(v, op.Value) {
			return false
		}
	}
	return true
}
