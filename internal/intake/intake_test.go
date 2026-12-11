package intake_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/conduitsync/conduit/internal/canon"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/intake"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/telemetry"
	"github.com/conduitsync/conduit/internal/testkit"
	"github.com/conduitsync/conduit/internal/testkit/memstore"
)

const testSchema = `
apiVersion: conduit/v1
kind: CanonicalSchema
version: 3
entities:
  client:
    fields:
      name: {type: string, required: true}
      domain: {type: string}
      stage: {type: string, enum: [lead, customer]}
      balance: {type: decimal}
`

const clientsPipeline = `
apiVersion: conduit/v1
kind: Pipeline
name: clients
tenant: example-tenant
version: 2
entity: client
members:
  - connection: crm
    object: companies
    origin: true
    filter: {field: stage, op: eq, value: customer}
    identity: {path: properties.conduit_id}
    match: [{key: domain, field: domain}]
    fields:
      - {field: name, path: properties.name}
      - {field: domain, path: properties.domain, transform: [trim, lower]}
      - {field: stage, path: properties.lifecyclestage, direction: in}
  - connection: books
    object: Customer
    create: {}
    match: [{key: name, field: name}]
    fields:
      - {field: name, path: DisplayName}
      - {field: balance, path: Balance, direction: in}
  - connection: ops
    object: clients
    origin: true
    identity: {path: conduit_id}
    match: [{key: domain, field: domain}]
    fields:
      - {field: name, path: name}
      - {field: domain, path: domain}
`

const legacyPipeline = `
apiVersion: conduit/v1
kind: Pipeline
name: legacy
tenant: example-tenant
version: 1
entity: client
members:
  - connection: legacy
    object: accounts
    origin: true
    fields:
      - {field: name, path: name}
`

type env struct {
	t   *testing.T
	clk *testkit.FakeClock
	st  *memstore.Store
	set *mapping.Set
	in  *intake.Intake
	m   *telemetry.Metrics
}

func newEnv(t *testing.T, conns connector.Set) *env {
	t.Helper()
	schema, err := canon.ParseSchema([]byte(testSchema))
	if err != nil {
		t.Fatal(err)
	}
	var ps []*mapping.Pipeline
	for _, doc := range []string{clientsPipeline, legacyPipeline} {
		p, err := mapping.CompilePipeline(schema, []byte(doc))
		if err != nil {
			t.Fatal(err)
		}
		ps = append(ps, p)
	}
	set, err := mapping.NewSet(schema, ps)
	if err != nil {
		t.Fatal(err)
	}
	clk := testkit.NewFakeClock(time.Time{})
	ids := testkit.NewSeqIDs(7)
	m := telemetry.NewTestMetrics()
	if conns == nil {
		conns = connector.Set{}
	}
	e := &env{t: t, clk: clk, st: memstore.New(clk, ids), set: set, m: m}
	e.in = intake.New(intake.Options{Pipelines: set, Connectors: conns, IDs: ids, Clock: clk, Metrics: m})
	return e
}

func (e *env) observe(conn string, rec connector.Record, origin store.Origin) intake.Result {
	e.t.Helper()
	res, err := e.tryObserve(conn, rec, origin)
	if err != nil {
		e.t.Fatalf("observe %s/%s/%s: %v", conn, rec.ObjectType, rec.ID, err)
	}
	return res
}

func (e *env) tryObserve(conn string, rec connector.Record, origin store.Origin) (intake.Result, error) {
	var res intake.Result
	err := e.st.WithIntake(context.Background(), func(tx store.IntakeTx) error {
		var err error
		res, err = e.in.Observe(tx, conn, rec, origin, "test")
		return err
	})
	return res, err
}

func company(id string, version int64, name, domain, stage string) connector.Record {
	return connector.Record{ObjectType: "companies", ID: id, Version: version, PayloadSchema: 1,
		Data: native(map[string]any{"properties": map[string]any{"name": name, "domain": domain, "lifecyclestage": stage}})}
}

func customer(id string, version int64, name string) connector.Record {
	return connector.Record{ObjectType: "Customer", ID: id, Version: version, PayloadSchema: 1,
		Data: native(map[string]any{"DisplayName": name, "Balance": "10.50"})}
}

func opsRow(id, name, domain, marker string) connector.Record {
	d := map[string]any{"id": id, "name": name, "domain": domain}
	if marker != "" {
		d["conduit_id"] = marker
	}
	return connector.Record{ObjectType: "clients", ID: id, Data: native(d)}
}

func native(m map[string]any) map[string]any {
	b, err := json.Marshal(m)
	if err != nil {
		panic(err)
	}
	v, err := mapping.DecodeDocument(b)
	if err != nil {
		panic(err)
	}
	return v
}

func (e *env) linkOf(conn, objectType, id string) *store.Link {
	for _, l := range e.st.AllLinks() {
		if l.Key == (store.RecordKey{Connection: conn, ObjectType: objectType, ExternalID: id}) {
			return l
		}
	}
	return nil
}

func (e *env) eventsFor(key store.RecordKey) []store.Event {
	var out []store.Event
	for _, ev := range e.st.AllEvents() {
		if ev.Key == key {
			out = append(out, ev)
		}
	}
	return out
}

func (e *env) unmatched(key store.RecordKey) *store.Unmatched {
	for _, u := range e.st.Unmatched() {
		if u.Key == key {
			return u
		}
	}
	return nil
}

func mustAppended(t *testing.T, res intake.Result) store.EntityID {
	t.Helper()
	if res.Outcome != intake.OutcomeAppended || res.Entity == nil {
		t.Fatalf("outcome = %+v, want appended with entity", res)
	}
	return *res.Entity
}

func TestUnmappedObjectTypeIsIgnored(t *testing.T) {
	e := newEnv(t, nil)
	res := e.observe("crm", connector.Record{ObjectType: "deals", ID: "1", Data: map[string]any{}}, store.OriginPoll)
	if res.Outcome != intake.OutcomeIgnored {
		t.Fatalf("outcome = %s, want ignored", res.Outcome)
	}
	if n := len(e.st.AllEvents()); n != 0 {
		t.Fatalf("%d events written", n)
	}
}

func TestOriginMemberCreatesEntity(t *testing.T) {
	e := newEnv(t, nil)
	rec := company("c1", 100, "Acme", "  Acme.COM ", "customer")
	rec.Partial = true
	rec.ModifiedAt = testkit.Epoch.Add(-time.Minute)
	id := mustAppended(t, e.observe("crm", rec, store.OriginWebhook))

	ents := e.st.AllEntities()
	if len(ents) != 1 || ents[0].ID != id {
		t.Fatalf("entities = %+v", ents)
	}
	ent := ents[0]
	if ent.Pipeline != "clients" || ent.Type != "client" || ent.Tenant != "example-tenant" ||
		ent.SchemaVersion != 3 || ent.MappingVersion != 2 || ent.State != store.EntityActive || len(ent.Fields) != 0 {
		t.Fatalf("entity = %+v", ent)
	}
	l := e.linkOf("crm", "companies", "c1")
	if l == nil || l.Entity != id || l.Origin != store.LinkObserved || l.ShadowVersion != 0 || len(l.Shadow) != 0 {
		t.Fatalf("link = %+v", l)
	}
	evs := e.st.AllEvents()
	if len(evs) != 1 {
		t.Fatalf("events = %d", len(evs))
	}
	ev := evs[0]
	want := `{"properties":{"domain":"  Acme.COM ","lifecyclestage":"customer","name":"Acme"}}`
	if ev.Entity != id || ev.Kind != store.EventObserved || ev.Origin != store.OriginWebhook || ev.Version != 100 ||
		!ev.ModifiedAt.Equal(rec.ModifiedAt) || ev.PayloadSchema != 1 || !ev.Partial || string(ev.Payload) != want ||
		ev.Causation != "test" || ev.Tenant != "example-tenant" {
		t.Fatalf("event = %+v payload %s", ev, ev.Payload)
	}
	// The match keys of every member are stored immediately: the domain key
	// (crm, ops) and the name key (books).
	var got []string
	for _, k := range []store.MatchKeyValue{{Key: "domain", Value: `"acme.com"`}, {Key: "name", Value: `"Acme"`}} {
		err := e.st.WithIntake(context.Background(), func(tx store.IntakeTx) error {
			ids, err := tx.FindByMatchKey("example-tenant", "client", k)
			for _, x := range ids {
				got = append(got, k.Key+"="+x.String())
			}
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(got) != 2 {
		t.Fatalf("match keys = %v, want domain and name for %s", got, id)
	}
	if v := metricValue(e.m.ObservationsTotal.WithLabelValues("crm", "companies", "webhook")); v != 1 {
		t.Fatalf("observations metric = %v", v)
	}
}

func TestLinkedRecordAppendsToItsEntity(t *testing.T) {
	e := newEnv(t, nil)
	id := mustAppended(t, e.observe("crm", company("c1", 100, "Acme", "acme.com", "customer"), store.OriginPoll))
	// A linked record is appended even when it no longer matches the
	// filter: the filter gates entry only.
	id2 := mustAppended(t, e.observe("crm", company("c1", 200, "Acme Inc", "acme.com", "lead"), store.OriginPoll))
	if id2 != id {
		t.Fatalf("appended to %s, want %s", id2, id)
	}
	if n := len(e.st.AllEntities()); n != 1 {
		t.Fatalf("%d entities", n)
	}
	if n := len(e.eventsFor(store.RecordKey{Connection: "crm", ObjectType: "companies", ExternalID: "c1"})); n != 2 {
		t.Fatalf("%d events", n)
	}
}

func TestStaleAndDuplicateSnapshotsAreDropped(t *testing.T) {
	e := newEnv(t, nil)
	key := store.RecordKey{Connection: "crm", ObjectType: "companies", ExternalID: "c1"}
	mustAppended(t, e.observe("crm", company("c1", 100, "Acme", "acme.com", "customer"), store.OriginPoll))

	if res := e.observe("crm", company("c1", 99, "Older", "acme.com", "customer"), store.OriginWebhook); res.Outcome != intake.OutcomeStale {
		t.Fatalf("older version: %s, want stale", res.Outcome)
	}
	if res := e.observe("crm", company("c1", 100, "Acme", "acme.com", "customer"), store.OriginWebhook); res.Outcome != intake.OutcomeDuplicate {
		t.Fatalf("same version and content: %s, want duplicate", res.Outcome)
	}
	// Equal versions with different content happen on some providers; the
	// later snapshot is captured.
	mustAppended(t, e.observe("crm", company("c1", 100, "Acme 2", "acme.com", "customer"), store.OriginWebhook))
	if v := metricValue(e.m.StaleObservations.WithLabelValues("crm", "companies")); v != 1 {
		t.Fatalf("stale metric = %v", v)
	}
	if n := len(e.eventsFor(key)); n != 2 {
		t.Fatalf("%d events, want 2", n)
	}

	// Version 0 is never stale, and is compared by content only.
	mustAppended(t, e.observe("crm", company("c1", 0, "Acme 3", "acme.com", "customer"), store.OriginPoll))
	if res := e.observe("crm", company("c1", 0, "Acme 3", "acme.com", "customer"), store.OriginPoll); res.Outcome != intake.OutcomeDuplicate {
		t.Fatalf("identical version-0 snapshot: %s, want duplicate", res.Outcome)
	}
	mustAppended(t, e.observe("crm", company("c1", 0, "Acme 4", "acme.com", "customer"), store.OriginPoll))
	// A versioned snapshot older than an earlier versioned one is compared
	// with the latest event (version 0), so it is not stale.
	mustAppended(t, e.observe("crm", company("c1", 50, "Acme 5", "acme.com", "customer"), store.OriginPoll))
}

func TestTombstones(t *testing.T) {
	e := newEnv(t, nil)
	// A non-origin record that matches nothing is unmatched...
	key := store.RecordKey{Connection: "books", ObjectType: "Customer", ExternalID: "b9"}
	if res := e.observe("books", customer("b9", 1, "Nobody"), store.OriginPoll); res.Reason != store.UnmatchedNoOrigin {
		t.Fatalf("outcome = %+v, want unmatched no_origin", res)
	}
	if e.unmatched(key) == nil {
		t.Fatal("unmatched record missing")
	}
	// ...and its deletion clears the unmatched entry without an event.
	res := e.observe("books", connector.Record{ObjectType: "Customer", ID: "b9", Version: 2, Deleted: true}, store.OriginPoll)
	if res.Outcome != intake.OutcomeIgnored {
		t.Fatalf("tombstone without link: %s, want ignored", res.Outcome)
	}
	if e.unmatched(key) != nil {
		t.Fatal("unmatched record not cleared")
	}
	if n := len(e.st.AllEvents()); n != 0 {
		t.Fatalf("%d events written", n)
	}

	// A tombstone of a linked record becomes a deleted event with a null payload.
	id := mustAppended(t, e.observe("crm", company("c1", 1, "Acme", "acme.com", "customer"), store.OriginPoll))
	got := mustAppended(t, e.observe("crm", connector.Record{ObjectType: "companies", ID: "c1", Version: 2, Deleted: true}, store.OriginPoll))
	if got != id {
		t.Fatalf("tombstone appended to %s, want %s", got, id)
	}
	evs := e.eventsFor(store.RecordKey{Connection: "crm", ObjectType: "companies", ExternalID: "c1"})
	last := evs[len(evs)-1]
	if last.Kind != store.EventDeleted || string(last.Payload) != "null" {
		t.Fatalf("event = %+v payload %s", last, last.Payload)
	}
	// A repeated tombstone at the same version is a duplicate.
	if res := e.observe("crm", connector.Record{ObjectType: "companies", ID: "c1", Version: 2, Deleted: true}, store.OriginPoll); res.Outcome != intake.OutcomeDuplicate {
		t.Fatalf("repeated tombstone: %s", res.Outcome)
	}
}

func TestIdentityMarkerLinksToNamedEntity(t *testing.T) {
	e := newEnv(t, nil)
	id := mustAppended(t, e.observe("crm", company("c1", 1, "Acme", "acme.com", "customer"), store.OriginPoll))
	// The ops row carries the marker but a different domain: the marker
	// wins over natural keys and the origin rule.
	got := mustAppended(t, e.observe("ops", opsRow("o1", "Acme", "other.example", id.String()), store.OriginCDC))
	if got != id {
		t.Fatalf("linked to %s, want %s", got, id)
	}
	if n := len(e.st.AllEntities()); n != 1 {
		t.Fatalf("%d entities, want 1", n)
	}
	l := e.linkOf("ops", "clients", "o1")
	if l == nil || l.Origin != store.LinkObserved || l.Entity != id {
		t.Fatalf("link = %+v", l)
	}
}

func TestIdentityMarkerOutsidePipelineIsNotTrusted(t *testing.T) {
	e := newEnv(t, nil)
	legacy := mustAppended(t, e.observe("legacy", connector.Record{ObjectType: "accounts", ID: "l1", Data: map[string]any{"name": "Old"}}, store.OriginPoll))
	cases := map[string]string{
		"entity of another pipeline": legacy.String(),
		"unknown entity":             "0b6f3c8e-58a4-4f1e-9a51-4d1c2f1a7e10",
		"not a uuid":                 "not-a-uuid",
	}
	i := 0
	for name, marker := range cases {
		i++
		t.Run(name, func(t *testing.T) {
			id := mustAppended(t, e.observe("ops", opsRow(fmt.Sprintf("x%d", i), "N", fmt.Sprintf("d%d.example", i), marker), store.OriginCDC))
			if id == legacy {
				t.Fatal("linked to an entity of another pipeline")
			}
			if dead := e.st.DeadLetters(); len(dead) != 0 {
				t.Fatalf("dead letters: %+v", dead)
			}
		})
	}
}

func TestIdentityConflictIsUnmatchedAndDeadLettered(t *testing.T) {
	e := newEnv(t, nil)
	id := mustAppended(t, e.observe("ops", opsRow("o1", "Acme", "acme.com", ""), store.OriginCDC))
	// A second ops row copies the marker of an entity that already owns o1.
	res := e.observe("ops", opsRow("o2", "Acme copy", "copy.example", id.String()), store.OriginCDC)
	if res.Outcome != intake.OutcomeUnmatched || res.Reason != store.UnmatchedAmbiguous {
		t.Fatalf("outcome = %+v, want unmatched ambiguous", res)
	}
	key := store.RecordKey{Connection: "ops", ObjectType: "clients", ExternalID: "o2"}
	u := e.unmatched(key)
	if u == nil || len(u.Candidates) != 1 || u.Candidates[0] != id || u.Detail == "" || u.Pipeline != "clients" {
		t.Fatalf("unmatched = %+v", u)
	}
	if e.linkOf("ops", "clients", "o2") != nil {
		t.Fatal("conflicting record was linked")
	}
	dead := e.st.DeadLetters()
	if len(dead) != 1 || dead[0].Kind != store.DeadIdentity || dead[0].Ref != key.String() ||
		dead[0].Entity == nil || *dead[0].Entity != id || dead[0].Connection != "ops" {
		t.Fatalf("dead letters = %+v", dead)
	}
	if v := metricValue(e.m.IdentityConflicts.WithLabelValues("ops", "clients")); v != 1 {
		t.Fatalf("identity conflict metric = %v", v)
	}
	if n := len(e.st.AllEntities()); n != 1 {
		t.Fatalf("%d entities", n)
	}
}

func TestInvalidProjectionOfMatchOrFilterField(t *testing.T) {
	e := newEnv(t, nil)
	rec := company("c1", 1, "Acme", "x", "customer")
	rec.Data["properties"].(map[string]any)["domain"] = true // a bool cannot be a string
	res := e.observe("crm", rec, store.OriginPoll)
	if res.Outcome != intake.OutcomeUnmatched || res.Reason != store.UnmatchedInvalid {
		t.Fatalf("outcome = %+v, want unmatched invalid", res)
	}
	u := e.unmatched(store.RecordKey{Connection: "crm", ObjectType: "companies", ExternalID: "c1"})
	if u == nil || u.Detail == "" || len(u.Payload) == 0 {
		t.Fatalf("unmatched = %+v", u)
	}
	if v := metricValue(e.m.UnmatchedRecords.WithLabelValues("crm", "companies", "invalid")); v != 1 {
		t.Fatalf("unmatched metric = %v", v)
	}

	// A conversion error on a field identity resolution does not read is
	// left to the merge: the record still enters the pipeline.
	rec2 := company("c2", 1, "x", "two.example", "customer")
	rec2.Data["properties"].(map[string]any)["name"] = true
	mustAppended(t, e.observe("crm", rec2, store.OriginPoll))
}

func TestFilterRejectsUntilRecordQualifies(t *testing.T) {
	e := newEnv(t, nil)
	key := store.RecordKey{Connection: "crm", ObjectType: "companies", ExternalID: "c1"}
	res := e.observe("crm", company("c1", 1, "Acme", "acme.com", "lead"), store.OriginPoll)
	if res.Outcome != intake.OutcomeUnmatched || res.Reason != store.UnmatchedOutOfScope {
		t.Fatalf("outcome = %+v, want out_of_scope", res)
	}
	if e.unmatched(key) == nil || len(e.st.AllEntities()) != 0 {
		t.Fatal("out-of-scope record must be recorded as unmatched without an entity")
	}
	mustAppended(t, e.observe("crm", company("c1", 2, "Acme", "acme.com", "customer"), store.OriginPoll))
	if e.unmatched(key) != nil {
		t.Fatal("unmatched entry not cleared after linking")
	}
}

func TestNaturalKeyLinksRecordOfAnotherMember(t *testing.T) {
	e := newEnv(t, nil)
	id := mustAppended(t, e.observe("crm", company("c1", 1, "Acme", "acme.com", "customer"), store.OriginPoll))
	// books matches on name; the key was stored by the crm create.
	got := mustAppended(t, e.observe("books", customer("b1", 1, "Acme"), store.OriginPoll))
	if got != id {
		t.Fatalf("books linked to %s, want %s", got, id)
	}
	// ops (origin) matches on domain and links instead of creating.
	got = mustAppended(t, e.observe("ops", opsRow("o1", "Acme Ltd", "acme.com", ""), store.OriginCDC))
	if got != id {
		t.Fatalf("ops linked to %s, want %s", got, id)
	}
	if n := len(e.st.AllEntities()); n != 1 {
		t.Fatalf("%d entities", n)
	}
	// An entity that already has a books record is no candidate for a
	// second books record with the same name.
	res := e.observe("books", customer("b2", 1, "Acme"), store.OriginPoll)
	if res.Outcome != intake.OutcomeUnmatched || res.Reason != store.UnmatchedNoOrigin {
		t.Fatalf("second books record: %+v, want unmatched no_origin", res)
	}
}

func TestAmbiguousNaturalKey(t *testing.T) {
	e := newEnv(t, nil)
	a := mustAppended(t, e.observe("crm", company("c1", 1, "Acme", "acme.com", "customer"), store.OriginPoll))
	b := mustAppended(t, e.observe("crm", company("c2", 1, "Acme", "acme.example", "customer"), store.OriginPoll))
	res := e.observe("books", customer("b1", 1, "Acme"), store.OriginPoll)
	if res.Outcome != intake.OutcomeUnmatched || res.Reason != store.UnmatchedAmbiguous {
		t.Fatalf("outcome = %+v, want ambiguous", res)
	}
	u := e.unmatched(store.RecordKey{Connection: "books", ObjectType: "Customer", ExternalID: "b1"})
	if u == nil || len(u.Candidates) != 2 {
		t.Fatalf("unmatched = %+v", u)
	}
	want := map[store.EntityID]bool{a: true, b: true}
	for _, c := range u.Candidates {
		if !want[c] {
			t.Fatalf("unexpected candidate %s", c)
		}
	}
	if e.linkOf("books", "Customer", "b1") != nil {
		t.Fatal("ambiguous record linked")
	}
}

// startCreate records a create intent in the given state for the lane
// (connection, objectType) of entity id, as the engine does before an
// uncertain send. It returns the lease that holds the entity and the intent.
func (e *env) startCreate(id store.EntityID, connection, objectType string, state store.IntentState) (store.Lease, *store.Intent) {
	e.t.Helper()
	ctx := context.Background()
	leases, err := e.st.ClaimEntities(ctx, "worker", 10, time.Minute)
	if err != nil {
		e.t.Fatal(err)
	}
	for _, l := range leases {
		if l.Entity != id {
			continue
		}
		in := &store.Intent{
			ID: testkit.NewSeqIDs(99).New(), Tenant: "example-tenant", Entity: id, Connection: connection,
			ObjectType: objectType, Kind: store.IntentCreate, LaneSeq: 1, State: state, Fence: l.Fence,
		}
		if err := e.st.WithEntity(ctx, l, func(tx store.EntityTx) error { return tx.InsertIntent(in) }); err != nil {
			e.t.Fatal(err)
		}
		return l, in
	}
	e.t.Fatalf("entity %s not claimable", id)
	return store.Lease{}, nil
}

// settleCreate moves an intent started by startCreate to a terminal state.
func (e *env) settleCreate(l store.Lease, in *store.Intent, to store.IntentState) {
	e.t.Helper()
	from := in.State
	in.State = to
	if err := e.st.WithEntity(context.Background(), l, func(tx store.EntityTx) error { return tx.TransitionIntent(in, from) }); err != nil {
		e.t.Fatal(err)
	}
}

func TestDeferralWhileCreateInFlight(t *testing.T) {
	e := newEnv(t, nil)
	id := mustAppended(t, e.observe("crm", company("c1", 1, "Acme", "acme.com", "customer"), store.OriginPoll))
	e.startCreate(id, "books", "Customer", store.IntentUnknown)

	// books has no identity marker: a record that matches nothing may be
	// the one our uncertain create produced, so resolution waits.
	key := store.RecordKey{Connection: "books", ObjectType: "Customer", ExternalID: "b7"}
	res := e.observe("books", customer("b7", 1, "Acme Renamed"), store.OriginWebhook)
	if res.Outcome != intake.OutcomeDeferred {
		t.Fatalf("outcome = %+v, want deferred", res)
	}
	if e.unmatched(key) != nil || len(e.eventsFor(key)) != 0 || e.linkOf("books", "Customer", "b7") != nil {
		t.Fatal("deferred record must leave no trace besides the fetch task")
	}
	ctx := context.Background()
	if ts, _ := e.st.ClaimFetches(ctx, "f", 10, time.Minute); len(ts) != 0 {
		t.Fatalf("deferred fetch due early: %+v", ts)
	}
	e.clk.Advance(intake.DefaultCreateDeferral)
	ts, err := e.st.ClaimFetches(ctx, "f", 10, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(ts) != 1 || ts[0].Key != key || ts[0].Reason != intake.ReasonDeferredIdentity || ts[0].HintDeleted {
		t.Fatalf("fetch tasks = %+v", ts)
	}

	// Members with an identity marker are never deferred: the marker tells
	// our records apart. ops is an origin member and creates the entity.
	mustAppended(t, e.observe("ops", opsRow("o5", "Other", "other.example", ""), store.OriginCDC))
}

// In a member with an identity marker, an unmarked record whose natural key
// matches an entity is not linked while a create of ours in that member is
// uncertain: the create may be for that entity, and linking the unmarked
// record first would make our own marked record an identity conflict.
func TestMarkerMemberNaturalKeyLinkWaitsForInflightCreate(t *testing.T) {
	e := newEnv(t, nil)
	id := mustAppended(t, e.observe("crm", company("c1", 1, "Acme", "acme.com", "customer"), store.OriginPoll))
	l, create := e.startCreate(id, "ops", "clients", store.IntentUnknown)

	key := store.RecordKey{Connection: "ops", ObjectType: "clients", ExternalID: "o9"}
	eventsBefore := len(e.st.AllEvents())
	res := e.observe("ops", opsRow("o9", "Acme Ops", "acme.com", ""), store.OriginCDC)
	if res.Outcome != intake.OutcomeDeferred {
		t.Fatalf("outcome = %+v, want deferred", res)
	}
	if e.linkOf("ops", "clients", "o9") != nil {
		t.Fatal("unmarked record linked while a create in its member is uncertain")
	}
	if n := len(e.st.AllEvents()); n != eventsBefore {
		t.Fatalf("%d events appended by a deferred observation", n-eventsBefore)
	}
	if e.unmatched(key) != nil || len(e.st.AllEntities()) != 1 {
		t.Fatal("deferred record must leave no unmatched entry and create no entity")
	}
	ctx := context.Background()
	e.clk.Advance(intake.DefaultCreateDeferral)
	ts, err := e.st.ClaimFetches(ctx, "f", 10, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(ts) != 1 || ts[0].Key != key || ts[0].Reason != intake.ReasonDeferredIdentity {
		t.Fatalf("fetch tasks = %+v", ts)
	}

	// Once the create has settled (here: verification found nothing and the
	// intent failed), the same record links to the entity by natural key.
	e.settleCreate(l, create, store.IntentFailed)
	if got := mustAppended(t, e.observe("ops", opsRow("o9", "Acme Ops", "acme.com", ""), store.OriginCDC)); got != id {
		t.Fatalf("linked to %s, want %s", got, id)
	}
	if lk := e.linkOf("ops", "clients", "o9"); lk == nil || lk.Entity != id {
		t.Fatalf("link = %+v", lk)
	}
}

// A marker member does not defer an unmarked record that matches no entity:
// it cannot be ours, and the origin rule applies at once.
func TestMarkerMemberUnmatchedRecordIsNotDeferred(t *testing.T) {
	e := newEnv(t, nil)
	id := mustAppended(t, e.observe("crm", company("c1", 1, "Acme", "acme.com", "customer"), store.OriginPoll))
	e.startCreate(id, "ops", "clients", store.IntentSending)
	got := mustAppended(t, e.observe("ops", opsRow("o5", "Other", "other.example", ""), store.OriginCDC))
	if got == id {
		t.Fatal("unrelated record linked to the entity being created")
	}
}

func TestNoOriginWithoutInflightCreate(t *testing.T) {
	e := newEnv(t, nil)
	res := e.observe("books", customer("b1", 1, "Acme"), store.OriginPoll)
	if res.Outcome != intake.OutcomeUnmatched || res.Reason != store.UnmatchedNoOrigin {
		t.Fatalf("outcome = %+v", res)
	}
	u := e.unmatched(store.RecordKey{Connection: "books", ObjectType: "Customer", ExternalID: "b1"})
	if u == nil || u.Version != 1 || string(u.Payload) != `{"Balance":"10.50","DisplayName":"Acme"}` {
		t.Fatalf("unmatched = %+v payload %s", u, u.Payload)
	}
	if v := metricValue(e.m.UnmatchedRecords.WithLabelValues("books", "Customer", "no_origin")); v != 1 {
		t.Fatalf("metric = %v", v)
	}
}

func TestConcurrentMembersResolveToOneEntity(t *testing.T) {
	for round := 0; round < 20; round++ {
		e := newEnv(t, nil)
		domain := fmt.Sprintf("r%d.example", round)
		var wg sync.WaitGroup
		errs := make(chan error, 64)
		for g := 0; g < 8; g++ {
			wg.Add(2)
			go func() {
				defer wg.Done()
				_, err := e.tryObserve("crm", company("c1", 1, "Acme", domain, "customer"), store.OriginWebhook)
				errs <- err
			}()
			go func() {
				defer wg.Done()
				_, err := e.tryObserve("ops", opsRow("o1", "Acme", domain, ""), store.OriginCDC)
				errs <- err
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
		ents := e.st.AllEntities()
		if len(ents) != 1 {
			t.Fatalf("round %d: %d entities, want 1", round, len(ents))
		}
		c, o := e.linkOf("crm", "companies", "c1"), e.linkOf("ops", "clients", "o1")
		if c == nil || o == nil || c.Entity != ents[0].ID || o.Entity != ents[0].ID {
			t.Fatalf("round %d: links crm=%+v ops=%+v", round, c, o)
		}
		// One event per record: concurrent duplicates were dropped.
		if n := len(e.st.AllEvents()); n != 2 {
			t.Fatalf("round %d: %d events, want 2", round, n)
		}
	}
}

func TestInvalidRecordIsRejectedBeforeWriting(t *testing.T) {
	e := newEnv(t, nil)
	_, err := e.tryObserve("crm", connector.Record{ObjectType: "companies", ID: "", Data: map[string]any{}}, store.OriginPoll)
	if err == nil {
		t.Fatal("record without id accepted")
	}
	_, err = e.tryObserve("crm", connector.Record{ObjectType: "companies", ID: "c1", Data: map[string]any{"x": make(chan int)}}, store.OriginPoll)
	if err == nil {
		t.Fatal("non-native document accepted")
	}
	_, err = e.tryObserve("crm", connector.Record{ObjectType: "companies", ID: "c1"}, store.OriginPoll)
	if err == nil {
		t.Fatal("live record without data accepted")
	}
}

type upcastingConnector struct{}

func (upcastingConnector) ID() string                           { return "crm" }
func (upcastingConnector) Kind() string                         { return "test" }
func (upcastingConnector) Capabilities() connector.Capabilities { return connector.Capabilities{} }
func (upcastingConnector) CurrentPayloadSchema() int            { return 3 }
func (upcastingConnector) Upcast(string, int, map[string]any) (map[string]any, error) {
	return nil, nil
}

func TestPayloadSchemaDefaultsToConnectorCurrent(t *testing.T) {
	e := newEnv(t, connector.Set{"crm": upcastingConnector{}})
	rec := company("c1", 1, "Acme", "acme.com", "customer")
	rec.PayloadSchema = 0
	mustAppended(t, e.observe("crm", rec, store.OriginPoll))
	if ps := e.st.AllEvents()[0].PayloadSchema; ps != 3 {
		t.Fatalf("payload schema = %d, want 3", ps)
	}
	// Connectors without an upcaster default to schema 1.
	rec2 := customer("b1", 1, "Acme")
	rec2.PayloadSchema = 0
	mustAppended(t, e.observe("books", rec2, store.OriginPoll))
	if ps := e.st.AllEvents()[1].PayloadSchema; ps != 1 {
		t.Fatalf("payload schema = %d, want 1", ps)
	}
}

func TestDeadLetterUnsupportedStillRecordsUnmatched(t *testing.T) {
	e := newEnv(t, nil)
	id := mustAppended(t, e.observe("ops", opsRow("o1", "Acme", "acme.com", ""), store.OriginCDC))
	// Use the bare memstore transaction (no DeadLetter method).
	var res intake.Result
	err := e.st.WithIntake(context.Background(), func(tx store.IntakeTx) error {
		var err error
		res, err = e.in.Observe(tx, "ops", opsRow("o2", "Copy", "copy.example", id.String()), store.OriginCDC, "test")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Reason != store.UnmatchedAmbiguous || e.unmatched(store.RecordKey{Connection: "ops", ObjectType: "clients", ExternalID: "o2"}) == nil {
		t.Fatalf("outcome = %+v", res)
	}
}

// metricValue reads a counter or gauge.
func metricValue(c prometheus.Collector) float64 {
	ch := make(chan prometheus.Metric, 1)
	c.Collect(ch)
	m := <-ch
	var d dto.Metric
	if err := m.Write(&d); err != nil {
		panic(err)
	}
	if d.Counter != nil {
		return d.Counter.GetValue()
	}
	return d.Gauge.GetValue()
}

// lateLinkTx hides the record's link from the first LinkByRecord call, as a
// READ COMMITTED statement does when the link commits after it ran.
type lateLinkTx struct {
	store.IntakeTx
	calls int
}

func (t *lateLinkTx) LinkByRecord(key store.RecordKey) (*store.Link, error) {
	t.calls++
	if t.calls == 1 {
		return nil, nil
	}
	return t.IntakeTx.LinkByRecord(key)
}

func TestMarkerRecordLinkedConcurrentlyIsNotAConflict(t *testing.T) {
	e := newEnv(t, nil)
	id := mustAppended(t, e.observe("crm", company("c1", 1, "Acme", "acme.com", "customer"), store.OriginPoll))
	// o1 is linked to the entity (in production: by a confirmed create).
	mustAppended(t, e.observe("ops", opsRow("o1", "Acme", "acme.com", id.String()), store.OriginCDC))
	// The echo of the same row is observed by a transaction whose first
	// lookup ran before that link committed.
	var res intake.Result
	err := e.st.WithIntake(context.Background(), func(tx store.IntakeTx) error {
		var err error
		res, err = e.in.Observe(&lateLinkTx{IntakeTx: tx}, "ops", opsRow("o1", "Acme Ltd", "acme.com", id.String()), store.OriginCDC, "test")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Outcome != intake.OutcomeAppended || res.Entity == nil || *res.Entity != id {
		t.Fatalf("outcome = %+v, want appended to %s", res, id)
	}
	if dead := e.st.DeadLetters(); len(dead) != 0 {
		t.Fatalf("dead letters: %+v", dead)
	}
}
