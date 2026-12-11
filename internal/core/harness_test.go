package core

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"maps"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/conduitsync/conduit/internal/canon"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/telemetry"
	"github.com/conduitsync/conduit/internal/testkit"
)

func mustSetFlag(name, value string) {
	if flag.Lookup(name) == nil {
		return
	}
	if err := flag.Set(name, value); err != nil {
		panic(err)
	}
}

// TestMain raises rapid's default to 1000 checks per property unless the
// caller chose a count with -rapid.checks or RAPID_CHECKS.
func TestMain(m *testing.M) {
	flag.Parse()
	set := map[string]bool{}
	flag.Visit(func(f *flag.Flag) { set[f.Name] = true })
	if !set["rapid.checks"] && os.Getenv("RAPID_CHECKS") == "" {
		mustSetFlag("rapid.checks", "1000")
	}
	// Failing seeds are printed with a one-line repro; do not write fail
	// files into the source tree.
	if !set["rapid.nofailfile"] {
		mustSetFlag("rapid.nofailfile", "true")
	}
	os.Exit(m.Run())
}

const testSchemaYAML = `
apiVersion: conduit/v1
kind: CanonicalSchema
version: 2
entities:
  client:
    fields:
      name:    {type: string, required: true}
      domain:  {type: string}
      stage:   {type: string, enum: [lead, customer, churned]}
      balance: {type: decimal}
      active:  {type: bool}
      tier:    {type: string, default: standard}
`

// Three members modelled on the agency pipeline: a CRM origin with an
// identity marker and lossy transforms, an accounting system without a
// marker (natural-key verification), and an operations table with a marker.
const testPipelineTmpl = `
apiVersion: conduit/v1
kind: Pipeline
name: clients
tenant: t1
version: %d
entity: client
delete_policy: %s
default_policy: {conflict: %s}
%s
members:
  - connection: crm
    object: companies
    origin: true
    identity: {path: properties.conduit_id}
    match: [{key: domain, field: domain}]
    delete_action: archive
    fields:
      - {field: name, path: properties.name}
      - {field: domain, path: properties.domain, transform: [trim, lower]}
      - {field: stage, path: properties.lifecyclestage, transform: [{map: {customer: customer, lead: lead, churned: churned, opportunity: lead}, reverse: {lead: lead, customer: customer, churned: churned}}]}
      - {field: active, path: properties.is_active, native: string, transform: [bool_string]}
  - connection: books
    object: Customer
    create: {when: {field: stage, op: eq, value: customer}}
    delete_action: deactivate
    match: [{key: name, field: name}]
    fields:
      - {field: name, path: DisplayName}
      - {field: balance, path: Balance, direction: in}
      - {field: active, path: Active}
  - connection: ops
    object: clients
    create: {}
    identity: {path: conduit_id}
    delete_action: delete
    fields:
      - {field: name, path: name}
      - {field: domain, path: domain}
      - {field: stage, path: stage}
      - {field: tier, path: tier, direction: out}
`

type pipeOpts struct {
	version       int
	deletePolicy  string
	defaultPolicy string
	policies      string // YAML "policies:" block or ""
}

func testSchema(t tb) *canon.Schema {
	t.Helper()
	s, err := canon.ParseSchema([]byte(testSchemaYAML))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func buildPipeline(t tb, o pipeOpts) *mapping.Pipeline {
	t.Helper()
	return buildPipelineWith(t, o, nil)
}

func buildPipelineWith(t tb, o pipeOpts, edit func(string) string) *mapping.Pipeline {
	t.Helper()
	return compileDoc(t, testSchema(t), o, edit)
}

func compileWith(t tb, s *canon.Schema, o pipeOpts) *mapping.Pipeline {
	t.Helper()
	return compileDoc(t, s, o, nil)
}

func compileDoc(t tb, s *canon.Schema, o pipeOpts, edit func(string) string) *mapping.Pipeline {
	t.Helper()
	if o.version == 0 {
		o.version = 1
	}
	if o.deletePolicy == "" {
		o.deletePolicy = "tombstone"
	}
	if o.defaultPolicy == "" {
		o.defaultPolicy = "manual"
	}
	doc := fmt.Sprintf(testPipelineTmpl, o.version, o.deletePolicy, o.defaultPolicy, o.policies)
	if edit != nil {
		doc = edit(doc)
	}
	p, err := mapping.CompilePipeline(s, []byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func allCaps() map[string]connector.Capabilities {
	return map[string]connector.Capabilities{
		"crm":   {Fetch: true, Poll: true, Webhooks: true, Write: true, Lookup: true, Create: connector.CreateUpsert, IdentityMarker: true, DeleteActions: []string{"archive"}},
		"books": {Fetch: true, Poll: true, Write: true, Lookup: true, Create: connector.CreateRequestID, ConditionalUpdate: true, DeleteActions: []string{"deactivate"}},
		"ops":   {Fetch: true, CDC: true, Write: true, Lookup: true, Create: connector.CreateUpsert, ConditionalUpdate: true, IdentityMarker: true, DeleteActions: []string{"delete"}},
	}
}

var t0 = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

// fx is an entity under test plus a minimal persistence model that applies
// an Output the way the engine does (section 6, Output order).
type fx struct {
	t    tb
	p    *mapping.Pipeline
	r    Reducer
	caps map[string]connector.Capabilities
	snap *store.EntitySnapshot
	now  time.Time
	seq  int64
	ids  *testkit.SeqIDs
	// all intents ever inserted, by id (the snapshot holds them too).
	intents map[uuid.UUID]*store.Intent
}

func newFx(t tb, p *mapping.Pipeline) *fx {
	ids := testkit.NewSeqIDs(7)
	e := &store.Entity{
		ID: ids.New(), Tenant: "t1", Type: "client", Pipeline: p.Name,
		Fields: map[string]json.RawMessage{}, Meta: map[string]store.FieldMeta{},
		SchemaVersion: p.SchemaVersion, MappingVersion: p.Version, State: store.EntityActive,
	}
	return &fx{
		t: t, p: p, caps: allCaps(), now: t0, ids: ids,
		r:       New(Options{IDs: ids, Metrics: telemetry.NewTestMetrics()}),
		snap:    &store.EntitySnapshot{Entity: e, MaxLaneSeq: map[store.LaneKey]int64{}},
		intents: map[uuid.UUID]*store.Intent{},
	}
}

func (f *fx) id() uuid.UUID { return f.snap.Entity.ID }

func memberKey(conn string) (string, string) {
	switch conn {
	case "crm":
		return "crm", "companies"
	case "books":
		return "books", "Customer"
	case "ops":
		return "ops", "clients"
	}
	panic("unknown member " + conn)
}

func rk(conn, ext string) store.RecordKey {
	c, o := memberKey(conn)
	return store.RecordKey{Connection: c, ObjectType: o, ExternalID: ext}
}

// addLink inserts a link the way intake does (empty shadow, version 0).
func (f *fx) addLink(conn, ext string) *store.Link {
	l := &store.Link{Key: rk(conn, ext), Entity: f.id(), Tenant: "t1", Shadow: store.Shadow{}, Origin: store.LinkObserved}
	f.snap.Links = append(f.snap.Links, l)
	sort.Slice(f.snap.Links, func(i, j int) bool { return f.snap.Links[i].Key.String() < f.snap.Links[j].Key.String() })
	return l
}

func (f *fx) link(conn string) *store.Link {
	c, o := memberKey(conn)
	for _, l := range f.snap.Links {
		if l.Key.Connection == c && l.Key.ObjectType == o {
			return l
		}
	}
	return nil
}

// doc builds a native document from dotted-path assignments.
func doc(t tb, kv ...any) map[string]any {
	t.Helper()
	d := map[string]any{}
	for i := 0; i+1 < len(kv); i += 2 {
		p := mapping.MustParsePath(kv[i].(string))
		v := kv[i+1]
		switch x := v.(type) {
		case int:
			v = json.Number(fmt.Sprint(x))
		case float64:
			v = json.Number(fmt.Sprint(x))
		}
		if err := p.Set(d, v); err != nil {
			t.Fatal(err)
		}
	}
	return d
}

func (f *fx) obs(conn, ext string, version int64, modified time.Time, data map[string]any) Observation {
	f.seq++
	_, o := memberKey(conn)
	return Observation{
		Seq: f.seq, Kind: store.EventObserved, Origin: store.OriginPoll, Key: rk(conn, ext),
		Record:     connector.Record{ObjectType: o, ID: ext, Version: version, ModifiedAt: modified, Data: data, PayloadSchema: 1},
		CapturedAt: f.now,
	}
}

func (f *fx) deletedObs(conn, ext string, version int64) Observation {
	f.seq++
	_, o := memberKey(conn)
	return Observation{
		Seq: f.seq, Kind: store.EventDeleted, Origin: store.OriginPoll, Key: rk(conn, ext),
		Record: connector.Record{ObjectType: o, ID: ext, Version: version, Deleted: true}, CapturedAt: f.now,
	}
}

func (f *fx) resolution(c uuid.UUID, field, takeFrom string, value string) Observation {
	f.seq++
	res := &store.Resolution{ConflictID: c, Field: field, TakeFrom: takeFrom, By: "op"}
	if value != "" {
		res.Value = json.RawMessage(value)
	}
	return Observation{Seq: f.seq, Kind: store.EventResolution, Origin: store.OriginOperator, Resolution: res, CapturedAt: f.now}
}

// reduce runs Reduce, checks that the input snapshot was not mutated, and
// applies the output.
func (f *fx) reduce(obs ...Observation) Output {
	f.t.Helper()
	before := cloneSnapshot(f.snap)
	out, err := f.r.Reduce(context.Background(), Input{
		Pipeline: f.p, Snapshot: f.snap, Observations: obs, Capabilities: f.caps, Now: f.now,
	})
	if err != nil {
		f.t.Fatalf("reduce: %v", err)
	}
	if !snapshotsEqual(before, f.snap) {
		f.t.Fatalf("Reduce mutated its input snapshot")
	}
	f.apply(out)
	return out
}

// apply persists an Output in the documented order.
func (f *fx) apply(out Output) {
	for _, id := range out.Superseded {
		in := f.intents[id]
		if in == nil {
			f.t.Fatalf("superseded unknown intent %s", id)
		}
		if in.State.Terminal() {
			f.t.Fatalf("superseded terminal intent %s in state %s", id, in.State)
		}
		in.State = store.IntentSuperseded
	}
	ev := out.Entity.Version
	f.snap.Entity = cloneEntity(out.Entity)
	f.snap.Entity.Version = ev + 1
	for _, l := range out.Links {
		f.putLink(cloneLink(l))
	}
	for _, c := range out.Conflicts {
		f.putConflict(cloneConflict(c))
	}
	for _, s := range out.Settled {
		in := f.intents[s.Intent]
		if in == nil || in.State != s.From {
			f.t.Fatalf("settlement %+v does not match stored intent %+v", s, in)
		}
		in.State = store.IntentApplied
		in.ResultVersion = s.Version
	}
	for _, in := range out.NewIntents {
		c := cloneIntent(in)
		lane := c.Lane()
		if c.LaneSeq != f.snap.MaxLaneSeq[lane]+1 {
			f.t.Fatalf("new intent lane seq %d, max %d", c.LaneSeq, f.snap.MaxLaneSeq[lane])
		}
		if c.Kind == store.IntentCreate {
			for _, o := range f.snap.Intents {
				if o.Lane() == lane && o.Kind == store.IntentCreate && o.State != store.IntentSuperseded {
					f.t.Fatalf("second non-superseded create in lane %v (intents_one_create)", lane)
				}
			}
		}
		f.snap.MaxLaneSeq[lane] = c.LaneSeq
		f.snap.Intents = append(f.snap.Intents, c)
		f.intents[c.ID] = c
	}
	sort.SliceStable(f.snap.Intents, func(i, j int) bool {
		a, b := f.snap.Intents[i], f.snap.Intents[j]
		if a.Connection+"/"+a.ObjectType != b.Connection+"/"+b.ObjectType {
			return a.Connection+"/"+a.ObjectType < b.Connection+"/"+b.ObjectType
		}
		return a.LaneSeq < b.LaneSeq
	})
	// per lane at most one PLANNED intent
	planned := map[store.LaneKey]int{}
	for _, in := range f.snap.Intents {
		if in.State == store.IntentPlanned {
			planned[in.Lane()]++
			if planned[in.Lane()] > 1 {
				f.t.Fatalf("more than one PLANNED intent in lane %v", in.Lane())
			}
		}
	}
}

func (f *fx) putLink(l *store.Link) {
	for i, o := range f.snap.Links {
		if o.Key == l.Key {
			f.snap.Links[i] = l
			return
		}
	}
	f.snap.Links = append(f.snap.Links, l)
	sort.Slice(f.snap.Links, func(i, j int) bool { return f.snap.Links[i].Key.String() < f.snap.Links[j].Key.String() })
}

func (f *fx) putConflict(c *store.Conflict) {
	var keep []*store.Conflict
	for _, o := range f.snap.Conflicts {
		if o.ID != c.ID {
			keep = append(keep, o)
		}
	}
	if c.State == store.ConflictOpen {
		for _, o := range keep {
			if o.Field == c.Field {
				f.t.Fatalf("two open conflicts on field %s", c.Field)
			}
		}
		keep = append(keep, c)
	}
	sort.Slice(keep, func(i, j int) bool { return keep[i].Field < keep[j].Field })
	f.snap.Conflicts = keep
}

func (f *fx) field(name string) canon.Value {
	f.t.Helper()
	fd, ok := f.p.Type.Field(name)
	if !ok {
		f.t.Fatalf("no field %s", name)
	}
	v, err := canon.DecodeJSON(fd.Kind, f.snap.Entity.Fields[name])
	if err != nil {
		f.t.Fatal(err)
	}
	return v
}

func (f *fx) pending(conn string) []*store.Intent {
	c, o := memberKey(conn)
	var out []*store.Intent
	for _, in := range f.snap.Intents {
		if in.Connection == c && in.ObjectType == o && !in.State.Terminal() {
			out = append(out, in)
		}
	}
	return out
}

func patchMap(ops []store.PatchOp) map[string]string {
	m := map[string]string{}
	for _, op := range ops {
		m[op.Path] = string(canonRaw(op.Value))
	}
	return m
}

// snapshotsEqual compares snapshots deeply. MaxLaneSeq has struct keys,
// which encoding/json cannot marshal, so it is compared separately.
func snapshotsEqual(a, b *store.EntitySnapshot) bool {
	if !maps.Equal(a.MaxLaneSeq, b.MaxLaneSeq) {
		return false
	}
	type body struct {
		Entity    *store.Entity
		Links     []*store.Link
		Intents   []*store.Intent
		Conflicts []*store.Conflict
	}
	x, err := json.Marshal(body{a.Entity, a.Links, a.Intents, a.Conflicts})
	if err != nil {
		panic(err)
	}
	y, err := json.Marshal(body{b.Entity, b.Links, b.Intents, b.Conflicts})
	if err != nil {
		panic(err)
	}
	return string(x) == string(y)
}

// js renders a Go value as canonical JSON.
func js(v any) string {
	switch x := v.(type) {
	case int:
		v = json.Number(fmt.Sprint(x))
	}
	return string(mapping.MustCanonicalJSON(v))
}

func newIntentsFor(out Output, conn string) []*store.Intent {
	c, _ := memberKey(conn)
	var r []*store.Intent
	for _, in := range out.NewIntents {
		if in.Connection == c {
			r = append(r, in)
		}
	}
	return r
}

func describe(out Output) string {
	var b strings.Builder
	for _, in := range out.NewIntents {
		fmt.Fprintf(&b, "%s %s/%s %v; ", in.Kind, in.Connection, in.ExternalID, patchMap(in.Patch))
	}
	return b.String()
}

func mustJSON(t tb, v any) json.RawMessage {
	t.Helper()
	b, err := mapping.CanonicalJSON(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func replaceOnce(s, old, repl string) string { return strings.Replace(s, old, repl, 1) }

// tb is the subset of testing.TB the harness needs; *rapid.T provides it.
type tb interface {
	Helper()
	Fatal(args ...any)
	Fatalf(format string, args ...any)
}
