package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sort"

	"github.com/google/uuid"

	"github.com/conduitsync/conduit/internal/canon"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/core"
	"github.com/conduitsync/conduit/internal/ids"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
)

// testReducer is a small reducer used only by the engine tests, so the
// protocol can be exercised independently of the production merge in
// internal/core. Inbound changes are taken last-observation-wins (no
// conflict policies). Planning follows ARCHITECTURE section 10 in reduced
// form: a create when a create-capable member has no link and no create
// intent exists in the lane; otherwise an update of the outbound paths whose
// desired value is not in sync with the shadow overlaid with in-flight
// patches; one PLANNED update per lane, superseded when the plan changes;
// nothing added to a lane with a non-terminal create or delete. AfterWrite
// and Matches follow the core.Reducer contract exactly.
type testReducer struct{ ids ids.Source }

var _ core.Reducer = (*testReducer)(nil)

func memberKey(conn, obj string) string { return conn + "/" + obj }

func rawEq(a, b json.RawMessage) bool {
	x, err1 := mapping.CanonicalizeRaw(a)
	y, err2 := mapping.CanonicalizeRaw(b)
	return err1 == nil && err2 == nil && bytes.Equal(x, y)
}

func (r *testReducer) Reduce(_ context.Context, in core.Input) (core.Output, error) {
	p, snap := in.Pipeline, in.Snapshot
	e := *snap.Entity
	e.Meta = map[string]store.FieldMeta{}
	for k, v := range snap.Entity.Meta {
		e.Meta[k] = v
	}
	fields := canon.Fields{}
	for name, raw := range snap.Entity.Fields {
		fd, ok := p.Type.Field(name)
		if !ok {
			continue
		}
		v, err := canon.DecodeJSON(fd.Kind, raw)
		if err != nil {
			return core.Output{}, fmt.Errorf("field %s: %w", name, err)
		}
		fields[name] = v
	}
	out := core.Output{Entity: &e}
	links := map[string]*store.Link{}
	for _, l := range snap.Links {
		links[memberKey(l.Key.Connection, l.Key.ObjectType)] = cloneLink(l)
	}
	changed := map[string]bool{}
	done := map[uuid.UUID]bool{}
	live := func(i *store.Intent) bool { return !i.State.Terminal() && !done[i.ID] }

	for _, ob := range in.Observations {
		if ob.Seq > e.AppliedSeq {
			e.AppliedSeq = ob.Seq
		}
		if ob.Kind == store.EventResolution {
			continue
		}
		m, ok := p.Member(ob.Key.Connection, ob.Key.ObjectType)
		if !ok {
			continue
		}
		mk := m.Key()
		l := links[mk]
		if l == nil || l.Key != ob.Key {
			continue
		}
		rec := ob.Record
		if rec.Version != 0 && rec.Version < l.ShadowVersion {
			continue
		}
		if rec.Deleted {
			if !l.Deleted {
				l.Deleted, changed[mk] = true, true
			}
			continue
		}
		nv, err := m.NativeValues(rec.Data)
		if err != nil {
			return core.Output{}, err
		}
		for _, b := range m.Bindings {
			if !b.Direction.Inbound() {
				continue
			}
			ps := b.Path.String()
			n := nv[ps]
			sf, has := l.Shadow[ps]
			if has && (rawEq(n, sf.Value) || rawEq(n, sf.Written)) {
				continue
			}
			native, err := mapping.DecodeNative(n)
			if err != nil {
				return core.Output{}, err
			}
			v, err := b.Codec.Inbound(native)
			if err != nil {
				continue
			}
			if cur := fields.Get(b.Field); !has && !cur.IsNull() && !v.Equal(cur) {
				// First observation of a path (base absent) adopts only into
				// a null field (9.3); a differing value is a concurrent
				// change, which the production merge resolves by policy and
				// this reducer resolves in favour of canonical state.
				continue
			}
			fields[b.Field] = v
			e.Meta[b.Field] = store.FieldMeta{Source: m.Connection, Version: rec.Version, ModifiedAt: rec.ModifiedAt}
		}
		sh := store.Shadow{}
		for ps, v := range nv {
			sh[ps] = store.ShadowField{Value: v}
		}
		l.Shadow, l.Deleted, l.ShadowModifiedAt = sh, false, rec.ModifiedAt
		l.ShadowVersion = max(l.ShadowVersion, rec.Version)
		changed[mk] = true
		for _, i := range snap.Intents {
			if !live(i) || i.State != store.IntentUnknown || i.Connection != m.Connection || i.ObjectType != m.ObjectType {
				continue
			}
			match := i.Kind == store.IntentCreate
			if i.Kind == store.IntentUpdate {
				match = true
				for _, op := range i.Patch {
					if !rawEq(nv[op.Path], op.Value) {
						match = false
					}
				}
			}
			if match {
				out.Settled = append(out.Settled, core.Settlement{Intent: i.ID, From: i.State, Version: rec.Version, ExternalID: l.Key.ExternalID})
				done[i.ID] = true
			}
		}
	}
	e.Fields = fields.Encode()
	e.MappingVersion = p.Version
	keys := make([]string, 0, len(changed))
	for k := range changed {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		out.Links = append(out.Links, links[k])
	}

	for _, m := range p.Members {
		if err := r.plan(in, &out, m, fields, links[m.Key()], live, done); err != nil {
			return core.Output{}, err
		}
	}
	return out, nil
}

func (r *testReducer) plan(in core.Input, out *core.Output, m *mapping.Member, fields canon.Fields, l *store.Link,
	live func(*store.Intent) bool, done map[uuid.UUID]bool) error {
	e, snap := out.Entity, in.Snapshot
	desired := map[string]json.RawMessage{}
	var paths []string
	for _, b := range m.Bindings {
		if !b.Direction.Outbound() {
			continue
		}
		v := fields.Get(b.Field)
		if _, set := e.Meta[b.Field]; v.IsNull() && !set {
			continue
		}
		nat, err := b.Codec.Outbound(v)
		if err != nil {
			return err
		}
		raw, err := mapping.CanonicalJSON(nat)
		if err != nil {
			return err
		}
		desired[b.Path.String()] = raw
		paths = append(paths, b.Path.String())
	}
	if len(paths) == 0 {
		return nil
	}
	sort.Strings(paths)
	var lane []*store.Intent
	var planned *store.Intent
	busy := false
	for _, i := range snap.Intents {
		if i.Connection != m.Connection || i.ObjectType != m.ObjectType || !live(i) {
			continue
		}
		lane = append(lane, i)
		if i.State == store.IntentPlanned && i.Kind == store.IntentUpdate {
			planned = i
		} else if i.Kind != store.IntentUpdate {
			busy = true
		}
	}
	supersede := func() {
		if planned != nil {
			out.Superseded = append(out.Superseded, planned.ID)
			done[planned.ID] = true
		}
	}
	lk := store.LaneKey{Entity: e.ID, Connection: m.Connection, ObjectType: m.ObjectType}
	newIntent := func(kind store.IntentKind, patch, base []store.PatchOp) *store.Intent {
		return &store.Intent{
			ID: r.ids.New(), Tenant: e.Tenant, Entity: e.ID, Connection: m.Connection, ObjectType: m.ObjectType,
			Kind: kind, LaneSeq: snap.MaxLaneSeq[lk] + 1, State: store.IntentPlanned, Patch: patch, Base: base,
			Scope: m.Scope, NextAttemptAt: in.Now,
		}
	}
	if l != nil {
		if l.Deleted || busy {
			return nil
		}
		base := l.Shadow.Clone()
		for _, i := range lane {
			if i.State == store.IntentSending || i.State == store.IntentUnknown {
				for _, op := range i.Patch {
					base[op.Path] = store.ShadowField{Value: op.Value}
				}
			}
		}
		var patch, prior []store.PatchOp
		for _, p := range paths {
			d := desired[p]
			if sf, ok := base[p]; ok && (rawEq(d, sf.Value) || rawEq(d, sf.Written)) {
				continue
			}
			patch = append(patch, store.PatchOp{Path: p, Value: d})
			pv := json.RawMessage("null")
			if sf, ok := l.Shadow[p]; ok {
				pv = sf.Value
			}
			prior = append(prior, store.PatchOp{Path: p, Value: pv})
		}
		if len(patch) == 0 {
			supersede()
			return nil
		}
		// Failed suppression (rule 8): the patch of the lane's latest FAILED
		// intent is not planned again until an operator requeues it.
		var failed *store.Intent
		for _, i := range snap.Intents {
			if i.Connection == m.Connection && i.ObjectType == m.ObjectType && i.State == store.IntentFailed &&
				(failed == nil || i.LaneSeq > failed.LaneSeq) {
				failed = i
			}
		}
		if failed != nil && samePatch(failed.Patch, patch) {
			supersede()
			return nil
		}
		if planned != nil && samePatch(planned.Patch, patch) {
			return nil
		}
		supersede()
		ni := newIntent(store.IntentUpdate, patch, prior)
		ni.ExternalID, ni.BaseVersion = l.Key.ExternalID, l.ShadowVersion
		out.NewIntents = append(out.NewIntents, ni)
		return nil
	}
	if m.Create == nil || in.Capabilities[m.Connection].Create == "" || !m.Create.When.Eval(fields) {
		return nil
	}
	for _, b := range m.Bindings {
		if fd, _ := in.Pipeline.Type.Field(b.Field); b.Direction.Outbound() && fd != nil && fd.Required && fields.Get(b.Field).IsNull() {
			return nil
		}
	}
	for _, i := range snap.Intents {
		if i.Connection == m.Connection && i.ObjectType == m.ObjectType && i.Kind == store.IntentCreate &&
			i.State != store.IntentSuperseded {
			return nil
		}
	}
	var patch []store.PatchOp
	for _, p := range paths {
		patch = append(patch, store.PatchOp{Path: p, Value: desired[p]})
	}
	ni := newIntent(store.IntentCreate, patch, nil)
	if m.Identity != nil {
		ni.Identity.MarkerPath = m.Identity.String()
	}
	for _, mr := range m.Match {
		if b, ok := m.Binding(mr.Field); ok && b.Direction.Outbound() {
			if v, ok := desired[b.Path.String()]; ok {
				ni.Identity.Keys = append(ni.Identity.Keys, store.KeyValue{Path: b.Path.String(), Value: v})
			}
		}
	}
	out.NewIntents = append(out.NewIntents, ni)
	return nil
}

func samePatch(a, b []store.PatchOp) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Path != b[i].Path || !rawEq(a[i].Value, b[i].Value) {
			return false
		}
	}
	return true
}

// AfterWrite implements the core.Reducer contract: the shadow of every
// patched path becomes {Value: value in Result.Record, or the patch value
// when no record was returned or ReadBack is set; Written: patch value};
// with a record,
// untouched tracked paths are refreshed too and ShadowVersion becomes
// max(current, Record.Version); deletes tombstone the link.
func (r *testReducer) AfterWrite(o core.WriteOutcome) (*store.Link, error) {
	in := o.Intent
	m, ok := o.Pipeline.Member(in.Connection, in.ObjectType)
	if !ok {
		return nil, fmt.Errorf("no member %s/%s", in.Connection, in.ObjectType)
	}
	rec := o.Result.Record
	var l *store.Link
	if o.Link != nil {
		l = cloneLink(o.Link)
	} else {
		ext := o.Result.ExternalID
		if ext == "" && rec != nil {
			ext = rec.ID
		}
		l = &store.Link{Key: store.RecordKey{Connection: in.Connection, ObjectType: in.ObjectType, ExternalID: ext},
			Entity: in.Entity, Tenant: in.Tenant, Origin: store.LinkCreated}
	}
	if l.Shadow == nil {
		l.Shadow = store.Shadow{}
	}
	var nv map[string]json.RawMessage
	if rec != nil && !rec.Deleted {
		var err error
		if nv, err = m.NativeValues(rec.Data); err != nil {
			return nil, err
		}
	}
	patched := map[string]bool{}
	for _, op := range in.Patch {
		v := op.Value
		if nv != nil && !o.ReadBack {
			v = nv[op.Path]
		}
		l.Shadow[op.Path] = store.ShadowField{Value: v, Written: op.Value}
		patched[op.Path] = true
	}
	if nv != nil {
		for p, v := range nv {
			if !patched[p] {
				l.Shadow[p] = store.ShadowField{Value: v}
			}
		}
		l.ShadowVersion = max(l.ShadowVersion, rec.Version)
		l.ShadowModifiedAt = rec.ModifiedAt
	}
	if in.Kind == store.IntentDelete {
		l.Deleted = true
	}
	return l, nil
}

// Matches implements the core.Reducer contract.
func (r *testReducer) Matches(p *mapping.Pipeline, in *store.Intent, rec connector.Record) (bool, error) {
	m, ok := p.Member(in.Connection, in.ObjectType)
	if !ok {
		return false, fmt.Errorf("no member %s/%s", in.Connection, in.ObjectType)
	}
	if rec.Deleted {
		return false, nil
	}
	nv, err := m.NativeValues(rec.Data)
	if err != nil {
		return false, err
	}
	for _, op := range in.Patch {
		if !rawEq(nv[op.Path], op.Value) {
			return false, nil
		}
	}
	return true, nil
}
