package core

import (
	"encoding/json"
	"fmt"
	"maps"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"pgregory.net/rapid"

	"github.com/conduitsync/conduit/internal/canon"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
)

// This file drives the reducer against simulated systems (test code only):
// each member holds one record that users edit and that intents write; the
// simulation applies the engine's protocol (lane heads, AfterWrite, lost
// responses verified by read) and feeds records back as observations.

type simRecord struct {
	id       string
	version  int64
	modified time.Time
	doc      map[string]any
}

type world struct {
	f   *fx
	t   *rapid.T
	now time.Time
	lsn int64
	ext int
	// recs holds each member's record by connection id.
	recs map[string]*simRecord
	// trims: the system trims string values on write (provider
	// normalisation). lossy: the system may apply a write and lose the
	// response. Disjoint by construction (section 25 limitation).
	trims map[string]bool
	lossy map[string]bool
	// versionZero: verification reads of ops carry version 0 (PostgreSQL
	// fetch).
	versionZero bool
	queue       []Observation
	lastBatch   []Observation
}

var simNames = []string{"Acme", "Beta", "Gamma Co", " Spaced ", "Delta"}
var simDomains = []string{"a.com", "B.com", " c.com ", "d.org"}
var simStages = []string{"lead", "customer", "churned"}

const simPolicies = "policies:\n  name: {conflict: authoritative, system: crm}\n  domain: {conflict: last_writer}\n  active: {conflict: last_writer}"

func newWorld(t *rapid.T, policies string, versionZero bool) *world {
	f := newFx(t, buildPipeline(t, pipeOpts{policies: policies}))
	w := &world{
		f: f, t: t, now: t0, lsn: 1000,
		recs:        map[string]*simRecord{},
		trims:       map[string]bool{"books": true},
		lossy:       map[string]bool{"ops": true, "crm": true},
		versionZero: versionZero,
	}
	f.now = w.now
	name := rapid.SampledFrom(simNames).Draw(t, "init-name")
	domain := rapid.SampledFrom(simDomains).Draw(t, "init-domain")
	w.recs["crm"] = &simRecord{id: "c1", doc: f.crmDoc(name, domain, "customer")}
	w.bump("crm")
	f.addLink("crm", "c1")
	w.observe("crm", store.OriginPoll)
	return w
}

func (w *world) tick(d time.Duration) {
	w.now = w.now.Add(d)
	w.f.now = w.now
}

// bump advances a record's version as its provider would.
func (w *world) bump(conn string) {
	r := w.recs[conn]
	switch conn {
	case "crm":
		v := w.now.UnixMilli()
		if v <= r.version {
			v = r.version + 1
		}
		r.version = v
	case "books":
		r.version++
	default:
		w.lsn++
		r.version = w.lsn
	}
	r.modified = w.now
}

func (w *world) observe(conn string, origin store.Origin) {
	r := w.recs[conn]
	o := w.f.obs(conn, r.id, r.version, r.modified, deepCopyDoc(r.doc))
	o.Origin = origin
	if w.versionZero && conn == "ops" && origin == store.OriginVerify {
		o.Record.Version = 0
	}
	w.queue = append(w.queue, o)
}

func deepCopyDoc(d map[string]any) map[string]any {
	b := mapping.MustCanonicalJSON(d)
	out, err := mapping.DecodeDocument(b)
	if err != nil {
		panic(err)
	}
	return out
}

// edit is a user change in one system.
func (w *world) edit(conn string) {
	r := w.recs[conn]
	if r == nil {
		return
	}
	w.tick(time.Duration(rapid.IntRange(0, 3).Draw(w.t, "edit-gap")) * time.Second)
	set := func(path string, v any) {
		if err := mapping.MustParsePath(path).Set(r.doc, v); err != nil {
			w.t.Fatal(err)
		}
	}
	switch conn {
	case "crm":
		switch rapid.IntRange(0, 2).Draw(w.t, "crm-field") {
		case 0:
			set("properties.name", rapid.SampledFrom(simNames).Draw(w.t, "crm-name"))
		case 1:
			set("properties.domain", rapid.SampledFrom(simDomains).Draw(w.t, "crm-domain"))
		default:
			set("properties.is_active", rapid.SampledFrom([]string{"true", "false"}).Draw(w.t, "crm-active"))
		}
	case "books":
		if rapid.Bool().Draw(w.t, "books-field") {
			set("DisplayName", strings.TrimSpace(rapid.SampledFrom(simNames).Draw(w.t, "books-name")))
		} else {
			set("Active", rapid.Bool().Draw(w.t, "books-active"))
		}
	case "ops":
		switch rapid.IntRange(0, 2).Draw(w.t, "ops-field") {
		case 0:
			set("name", rapid.SampledFrom(simNames).Draw(w.t, "ops-name"))
		case 1:
			set("domain", rapid.SampledFrom(simDomains).Draw(w.t, "ops-domain"))
		default:
			set("stage", rapid.SampledFrom(simStages).Draw(w.t, "ops-stage"))
		}
	}
	w.bump(conn)
	w.observe(conn, store.OriginPoll)
}

// fold reduces the queued observations in one or more batches.
func (w *world) fold() Output {
	batch := w.queue
	w.queue = nil
	w.lastBatch = batch
	return w.f.reduce(batch...)
}

func (w *world) heads() []*store.Intent {
	best := map[store.LaneKey]*store.Intent{}
	for _, in := range w.f.snap.Intents {
		if in.State.Terminal() {
			continue
		}
		if b := best[in.Lane()]; b == nil || in.LaneSeq < b.LaneSeq {
			best[in.Lane()] = in
		}
	}
	out := make([]*store.Intent, 0, len(best))
	for _, in := range best {
		out = append(out, in)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Connection < out[j].Connection })
	return out
}

// execute runs every lane head once, like one EXECUTE phase.
func (w *world) execute() bool {
	progressed := false
	for _, in := range w.heads() {
		switch in.State {
		case store.IntentPlanned:
			w.send(in)
			progressed = true
		case store.IntentUnknown:
			w.verify(in)
			progressed = true
		}
	}
	return progressed
}

func (w *world) applyPatch(conn string, r *simRecord, patch []store.PatchOp) {
	for _, op := range patch {
		v, err := mapping.DecodeNative(op.Value)
		if err != nil {
			w.t.Fatal(err)
		}
		if s, ok := v.(string); ok && w.trims[conn] {
			v = strings.TrimSpace(s)
		}
		if err := mapping.MustParsePath(op.Path).Set(r.doc, v); err != nil {
			w.t.Fatal(err)
		}
	}
}

func (w *world) send(in *store.Intent) {
	w.tick(time.Duration(rapid.IntRange(0, 2).Draw(w.t, "send-gap")) * time.Second)
	in.Attempts++
	conn := in.Connection
	switch in.Kind {
	case store.IntentCreate:
		w.ext++
		r := &simRecord{id: fmt.Sprintf("%s-%d", conn, w.ext), doc: map[string]any{}}
		w.applyPatch(conn, r, in.Patch)
		if in.Identity.MarkerPath != "" {
			_ = mapping.MustParsePath(in.Identity.MarkerPath).Set(r.doc, in.Entity.String())
		}
		w.recs[conn] = r
		w.bump(conn)
	case store.IntentUpdate:
		r := w.recs[conn]
		w.applyPatch(conn, r, in.Patch)
		w.bump(conn)
	default:
		w.t.Fatalf("unexpected intent kind %s", in.Kind)
	}
	r := w.recs[conn]
	if w.lossy[conn] && rapid.IntRange(0, 3).Draw(w.t, "lost-response") == 0 {
		in.State = store.IntentUnknown
		if in.Kind == store.IntentCreate && in.Identity.MarkerPath != "" && rapid.Bool().Draw(w.t, "intake-links-first") {
			// Intake observes the created record and links it by marker.
			w.f.addLink(conn, r.id)
			w.observe(conn, store.OriginPoll)
		} else if in.Kind == store.IntentUpdate && rapid.Bool().Draw(w.t, "echo-before-verify") {
			w.observe(conn, store.OriginPoll)
		}
		return
	}
	res := connector.WriteResult{ExternalID: r.id}
	if rapid.Bool().Draw(w.t, "returns-record") {
		res.Record = &connector.Record{ObjectType: in.ObjectType, ID: r.id, Version: r.version, ModifiedAt: r.modified, Data: deepCopyDoc(r.doc)}
	}
	w.confirm(in, res)
	if rapid.Bool().Draw(w.t, "echo") {
		w.observe(conn, store.OriginWebhook)
	}
}

func (w *world) confirm(in *store.Intent, res connector.WriteResult) {
	var link *store.Link
	if in.Kind != store.IntentCreate {
		link = w.f.link(in.Connection)
	}
	l, err := w.f.r.AfterWrite(WriteOutcome{Pipeline: w.f.p, Entity: w.f.snap.Entity, Link: link, Intent: in, Result: res, Now: w.now})
	if err != nil {
		w.t.Fatal(err)
	}
	if in.Kind == store.IntentCreate {
		if existing := w.f.link(in.Connection); existing != nil {
			// 11.4: intake linked the record first; keep that link.
			if existing.Key != l.Key {
				w.t.Fatalf("created record %s but entity links %s", l.Key, existing.Key)
			}
			in.State = store.IntentApplied
			return
		}
	}
	w.f.putLink(l)
	in.State = store.IntentApplied
}

// verify resolves an UNKNOWN intent by reading the target (11.3).
func (w *world) verify(in *store.Intent) {
	r := w.recs[in.Connection]
	rec := connector.Record{ObjectType: in.ObjectType, ID: r.id, Version: r.version, ModifiedAt: r.modified, Data: deepCopyDoc(r.doc)}
	if in.Kind == store.IntentCreate {
		// Lookup by identity finds the record the lost create made.
		w.confirm(in, connector.WriteResult{ExternalID: r.id, Record: &rec})
		return
	}
	ok, err := w.f.r.Matches(w.f.p, in, rec)
	if err != nil {
		w.t.Fatal(err)
	}
	if ok {
		w.confirm(in, connector.WriteResult{ExternalID: r.id, Record: &rec})
		return
	}
	in.State = store.IntentSuperseded
	w.observe(in.Connection, store.OriginVerify)
}

// drain runs fold/execute until nothing is queued and nothing is pending.
func (w *world) drain() {
	for round := 0; round < 60; round++ {
		w.fold()
		if !w.execute() && len(w.queue) == 0 {
			if out := w.f.reduce(); len(out.NewIntents) == 0 && len(w.pendingAll()) == 0 {
				return
			}
		}
	}
	w.t.Fatalf("no quiescence after 60 rounds; pending %d: %s", len(w.pendingAll()), w.dump())
}

func (w *world) pendingAll() []*store.Intent {
	var out []*store.Intent
	for _, in := range w.f.snap.Intents {
		if !in.State.Terminal() {
			out = append(out, in)
		}
	}
	return out
}

func (w *world) dump() string {
	var b strings.Builder
	fmt.Fprintf(&b, "fields %s\n", mapping.MustCanonicalJSON(rawFields(w.f.snap.Entity.Fields)))
	for _, in := range w.pendingAll() {
		fmt.Fprintf(&b, "  %s %s %s seq=%d %v\n", in.Kind, in.State, in.Connection, in.LaneSeq, patchMap(in.Patch))
	}
	for c, r := range w.recs {
		fmt.Fprintf(&b, "  %s %s\n", c, mapping.MustCanonicalJSON(r.doc))
	}
	return b.String()
}

func rawFields(m map[string]json.RawMessage) map[string]any {
	out := map[string]any{}
	for k, v := range m {
		out[k] = string(v)
	}
	return out
}

// checkConverged asserts section 19 property 5 at quiescence: every live
// link's outbound paths hold out(C) in the record and in the shadow, except
// fields held by open conflicts.
func (w *world) checkConverged() {
	f := w.f
	held := map[string]bool{}
	for _, c := range f.snap.Conflicts {
		held[c.Field] = true
	}
	st, err := f.r.(*reducer).load(Input{Pipeline: f.p, Snapshot: cloneSnapshot(f.snap), Capabilities: f.caps, Now: w.now}, false)
	if err != nil {
		w.t.Fatal(err)
	}
	for _, m := range f.p.Members {
		l := f.link(m.Connection)
		if l == nil || l.Deleted {
			if m.Create != nil && m.Create.When.Eval(st.fields) && st.fields.Get("name") != (canon.Value{}) {
				w.t.Fatalf("member %s has no record although a create is due: %s", m.Key(), w.dump())
			}
			continue
		}
		r := w.recs[m.Connection]
		for i := range m.Bindings {
			b := &m.Bindings[i]
			d, ok := st.desired(m, b)
			if !ok || held[b.Field] {
				continue
			}
			sf := l.Shadow[b.Path.String()]
			if !jeq(d, sf.Value) && !(sf.Written != nil && jeq(d, sf.Written)) {
				w.t.Fatalf("%s %s shadow %s / %s, desired %s\n%s", m.Key(), b.Path, sf.Value, sf.Written, d, w.dump())
			}
			raw, _ := b.Path.Get(r.doc)
			got := mapping.MustCanonicalJSON(raw)
			want := d
			if w.trims[m.Connection] {
				if v, err := mapping.DecodeNative(d); err == nil {
					if s, ok := v.(string); ok {
						want = mapping.MustCanonicalJSON(strings.TrimSpace(s))
					}
				}
			}
			if !jeq(got, want) {
				w.t.Fatalf("%s %s record holds %s, desired %s\n%s", m.Key(), b.Path, got, want, w.dump())
			}
		}
	}
}

// scenario runs random edits interleaved with folds and lane execution.
func (w *world) scenario(steps int) {
	for i := 0; i < steps; i++ {
		switch rapid.IntRange(0, 4).Draw(w.t, "step") {
		case 0, 1:
			w.edit(rapid.SampledFrom([]string{"crm", "books", "ops"}).Draw(w.t, "editor"))
		case 2:
			if len(w.queue) > 0 && rapid.Bool().Draw(w.t, "duplicate") {
				w.queue = append(w.queue, w.queue[len(w.queue)-1])
				w.queue[len(w.queue)-1].Seq = w.f.seq + 1
				w.f.seq++
			}
			w.fold()
		default:
			w.fold()
			w.execute()
		}
	}
}

// (c) Applying planned writes and observing them leads to quiescence and
// convergence; resolving any conflicts keeps it that way.
func TestPropertyQuiescence(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		w := newWorld(t, rapid.SampledFrom([]string{simPolicies, ""}).Draw(t, "policies"), rapid.Bool().Draw(t, "v0"))
		w.drain()
		w.scenario(rapid.IntRange(0, 25).Draw(t, "steps"))
		w.drain()
		w.checkConverged()
		// An operator resolves every open conflict; the world converges
		// again with no field held.
		for _, c := range append([]*store.Conflict(nil), w.f.snap.Conflicts...) {
			src := rapid.SampledFrom(c.Candidates).Draw(t, "take").Source
			w.queue = append(w.queue, w.f.resolution(c.ID, c.Field, src, ""))
		}
		w.drain()
		if len(w.f.snap.Conflicts) != 0 {
			c := w.f.snap.Conflicts[0]
			t.Fatalf("conflicts left after resolution: %d (field %s base %s candidates %+v)\n%s",
				len(w.f.snap.Conflicts), c.Field, c.Base, c.Candidates, w.dump())
		}
		w.checkConverged()
	})
}

// (a) Re-folding the same observations changes nothing.
func TestPropertyRefoldIdempotent(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		w := newWorld(t, rapid.SampledFrom([]string{simPolicies, ""}).Draw(t, "policies"), false)
		w.drain()
		w.scenario(rapid.IntRange(0, 15).Draw(t, "steps"))
		for i := rapid.IntRange(1, 4).Draw(t, "edits"); i > 0; i-- {
			w.edit(rapid.SampledFrom([]string{"crm", "books", "ops"}).Draw(t, "editor"))
		}
		w.fold()
		fields := maps.Clone(w.f.snap.Entity.Fields)
		again := make([]Observation, len(w.lastBatch))
		copy(again, w.lastBatch)
		out := w.f.reduce(again...)
		if len(out.NewIntents) != 0 || len(out.Superseded) != 0 || len(out.Links) != 0 ||
			len(out.Conflicts) != 0 || len(out.Settled) != 0 || len(out.Changes) != 0 {
			t.Fatalf("refold had effects: intents %s superseded %d links %d conflicts %d settled %d changes %v",
				describe(out), len(out.Superseded), len(out.Links), len(out.Conflicts), len(out.Settled), out.Changes)
		}
		if !maps.EqualFunc(fields, w.f.snap.Entity.Fields, func(a, b json.RawMessage) bool { return string(a) == string(b) }) {
			t.Fatal("refold changed canonical fields")
		}
	})
}

// (d) Planning twice without observations adds nothing.
func TestPropertyPlanIdempotent(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		w := newWorld(t, rapid.SampledFrom([]string{simPolicies, ""}).Draw(t, "policies"), rapid.Bool().Draw(t, "v0"))
		w.scenario(rapid.IntRange(0, 25).Draw(t, "steps"))
		w.fold()
		w.f.reduce()
		out := w.f.reduce()
		if len(out.NewIntents) != 0 || len(out.Superseded) != 0 || len(out.Links) != 0 || len(out.Conflicts) != 0 {
			t.Fatalf("second plan had effects: %s superseded %v", describe(out), out.Superseded)
		}
	})
}

// (b) After an observation from the only changed system, every other member
// gets an update whose patch is out(C) for exactly the paths not in sync.
// Together with quiescence this is echo suppression: the written values
// return without producing intents.
func TestPropertyEchoSuppressionPropagation(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		w := newWorld(t, simPolicies, false)
		w.drain()
		w.checkConverged()
		if len(w.f.snap.Conflicts) != 0 {
			t.Fatal("initial convergence opened a conflict")
		}
		changer := rapid.SampledFrom([]string{"crm", "books", "ops"}).Draw(t, "changer")
		for i := rapid.IntRange(1, 3).Draw(t, "edits"); i > 0; i-- {
			w.edit(changer)
		}
		// Only the newest observation of the changed record matters.
		w.queue = w.queue[len(w.queue)-1:]
		out := w.fold()
		if len(out.Conflicts) != 0 {
			t.Fatalf("single-system change opened a conflict")
		}
		st, err := w.f.r.(*reducer).load(Input{Pipeline: w.f.p, Snapshot: cloneSnapshot(w.f.snap), Now: w.now}, false)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range w.f.p.Members {
			if m.Connection == changer {
				continue
			}
			var intent *store.Intent
			for _, in := range out.NewIntents {
				if in.Connection == m.Connection {
					intent = in
				}
			}
			got := map[string]string{}
			if intent != nil {
				if intent.Kind != store.IntentUpdate {
					t.Fatalf("%s: %s intent", m.Key(), intent.Kind)
				}
				got = patchMap(intent.Patch)
			}
			l := w.f.link(m.Connection)
			want := map[string]string{}
			for i := range m.Bindings {
				b := &m.Bindings[i]
				d, ok := st.desired(m, b)
				if !ok {
					continue
				}
				sf := l.Shadow[b.Path.String()]
				if !jeq(d, sf.Value) && !(sf.Written != nil && jeq(d, sf.Written)) {
					want[b.Path.String()] = string(canonRaw(d))
				}
			}
			if !maps.Equal(got, want) {
				t.Fatalf("%s patch %v, want out(C) %v", m.Key(), got, want)
			}
		}
		// Writes land, echoes return: nothing further is planned.
		w.drain()
		w.checkConverged()
	})
}

// (e) authoritative and last_writer outcomes do not depend on the order in
// which concurrent observations are folded.
func TestPropertyPolicyCommutative(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		w := newWorld(t, simPolicies, false)
		w.drain()
		field := rapid.SampledFrom([]string{"name", "domain"}).Draw(t, "field")
		a := rapid.SampledFrom([]string{"crm", "ops"}).Draw(t, "a")
		b := map[string]string{"crm": "ops", "ops": "crm"}[a]
		edit := func(conn string) Observation {
			r := w.recs[conn]
			path := map[string]map[string]string{
				"crm": {"name": "properties.name", "domain": "properties.domain"},
				"ops": {"name": "name", "domain": "domain"},
			}[conn][field]
			pool := simNames
			if field == "domain" {
				pool = simDomains
			}
			_ = mapping.MustParsePath(path).Set(r.doc, rapid.SampledFrom(pool).Draw(t, "value-"+conn))
			w.tick(time.Duration(rapid.IntRange(0, 2).Draw(t, "gap-"+conn)) * time.Second)
			w.bump(conn)
			w.observe(conn, store.OriginPoll)
			o := w.queue[len(w.queue)-1]
			w.queue = nil
			return o
		}
		oa, ob := edit(a), edit(b)
		run := func(order ...Observation) (canon.Value, string) {
			g := *w.f
			g.snap = cloneSnapshot(w.f.snap)
			g.intents = map[uuid.UUID]*store.Intent{}
			for _, in := range g.snap.Intents {
				g.intents[in.ID] = in
			}
			separate := rapid.Bool().Draw(t, "separate-folds")
			if separate {
				for _, o := range order {
					g.reduce(o)
				}
			} else {
				g.reduce(order...)
			}
			return g.field(field), g.snap.Entity.Meta[field].Source
		}
		v1, s1 := run(oa, ob)
		v2, s2 := run(ob, oa)
		// When both systems made the same change, the provenance of the
		// (identical) value is legitimately the first one folded.
		if v1 != v2 || (s1 != s2 && !sameValue(w.f.p, oa, ob, field)) {
			t.Fatalf("%s: order a,b gives %v from %s; b,a gives %v from %s", field, v1, s1, v2, s2)
		}
	})
}

// sameValue reports whether two observations carry the same canonical value
// for a field (through their members' inbound codecs).
func sameValue(p *mapping.Pipeline, a, b Observation, field string) bool {
	return valueOf(p, a, field) == valueOf(p, b, field)
}

func valueOf(p *mapping.Pipeline, o Observation, field string) canon.Value {
	m, _ := p.Member(o.Key.Connection, o.Key.ObjectType)
	b, _ := m.Binding(field)
	raw, _ := b.Path.Get(o.Record.Data)
	v, _ := b.Codec.Inbound(raw)
	return v
}
