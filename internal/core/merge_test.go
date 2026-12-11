package core

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/conduitsync/conduit/internal/canon"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/testkit"
)

// converged returns an entity linked in all three members whose records
// agree: crm c1 at version 10, books b1 at version 1, ops o1 at LSN 100.
func converged(t *testing.T, o pipeOpts) *fx {
	t.Helper()
	f := newFx(t, buildPipeline(t, o))
	f.addLink("crm", "c1")
	f.addLink("books", "b1")
	f.addLink("ops", "o1")
	out := f.reduce(
		f.obs("crm", "c1", 10, t0, f.crmDoc("Acme", "acme.com", "customer")),
		f.obs("books", "b1", 1, t0, doc(t, "DisplayName", "Acme", "Balance", 10, "Active", true)),
		f.obs("ops", "o1", 100, t0, f.opsDoc("Acme", "acme.com", "customer")),
	)
	if len(out.NewIntents) != 0 || len(out.Conflicts) != 0 || len(out.DeadLetters) != 0 {
		t.Fatalf("setup not converged: intents %s conflicts %d dead %d", describe(out), len(out.Conflicts), len(out.DeadLetters))
	}
	return f
}

func (f *fx) crmDoc(name, domain, stage string) map[string]any {
	return doc(f.t, "properties.name", name, "properties.domain", domain,
		"properties.lifecyclestage", stage, "properties.is_active", "true",
		"properties.conduit_id", f.id().String())
}

func (f *fx) opsDoc(name, domain, stage string) map[string]any {
	return doc(f.t, "name", name, "domain", domain, "stage", stage, "conduit_id", f.id().String(), "tier", nil)
}

func TestMergeEchoSuppression(t *testing.T) {
	f := converged(t, pipeOpts{})
	out := f.reduce(f.obs("crm", "c1", 11, t0, f.crmDoc("Acme", "acme.com", "customer")))
	if len(out.Changes) != 0 || len(out.NewIntents) != 0 {
		t.Fatalf("echo produced changes %v intents %s", out.Changes, describe(out))
	}
	if f.link("crm").ShadowVersion != 11 {
		t.Fatalf("shadow version %d, want 11", f.link("crm").ShadowVersion)
	}
	// Same version, same content: duplicate, nothing at all changes.
	out = f.reduce(f.obs("crm", "c1", 11, t0, f.crmDoc("Acme", "acme.com", "customer")))
	if len(out.Links) != 0 || len(out.Changes) != 0 || len(out.NewIntents) != 0 {
		t.Fatalf("duplicate changed state: %+v", out)
	}
	if out.Entity.AppliedSeq != f.seq {
		t.Fatalf("AppliedSeq %d, want %d", out.Entity.AppliedSeq, f.seq)
	}
}

func TestMergeWrittenNormalisation(t *testing.T) {
	f := converged(t, pipeOpts{})
	// The CRM value carries a trailing space; the name binding has no trim.
	f.reduce(f.obs("crm", "c1", 11, t0, f.crmDoc("Acme Corp ", "acme.com", "customer")))
	books := f.pending("books")
	if len(books) != 1 || patchMap(books[0].Patch)["DisplayName"] != js("Acme Corp ") {
		t.Fatalf("books plan %+v", books)
	}
	// The accounting system trims on store and returns the record.
	link, err := f.r.AfterWrite(WriteOutcome{
		Pipeline: f.p, Entity: f.snap.Entity, Link: f.link("books"), Intent: books[0], Now: f.now,
		Result: connector.WriteResult{ExternalID: "b1", Record: &connector.Record{
			ObjectType: "Customer", ID: "b1", Version: 2,
			Data: doc(t, "DisplayName", "Acme Corp", "Balance", 10, "Active", true),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	sf := link.Shadow["DisplayName"]
	if string(sf.Value) != js("Acme Corp") || string(sf.Written) != js("Acme Corp ") {
		t.Fatalf("shadow after normalising write: %s / %s", sf.Value, sf.Written)
	}
	books[0].State = store.IntentApplied
	f.putLink(link)
	// Planning sees the normalised value as in sync (d == Written).
	if out := f.reduce(); len(out.NewIntents) != 0 {
		t.Fatalf("normalised write replanned: %s", describe(out))
	}
	// The echo (value == Value) keeps Written; still no rewrite.
	out := f.reduce(f.obs("books", "b1", 3, t0, doc(t, "DisplayName", "Acme Corp", "Balance", 10, "Active", true)))
	if len(out.NewIntents) != 0 || len(out.Changes) != 0 {
		t.Fatalf("echo of normalised write: changes %v intents %s", out.Changes, describe(out))
	}
	if w := f.link("books").Shadow["DisplayName"].Written; string(w) != js("Acme Corp ") {
		t.Fatalf("Written lost on echo: %s", w)
	}
	// A real change by someone else clears Written.
	f.reduce(f.obs("books", "b1", 4, t0, doc(t, "DisplayName", "Other", "Balance", 10, "Active", true)))
	if w := f.link("books").Shadow["DisplayName"].Written; w != nil {
		t.Fatalf("Written kept after foreign change: %s", w)
	}
}

func TestMergeFastForward(t *testing.T) {
	f := converged(t, pipeOpts{})
	out := f.reduce(f.obs("crm", "c1", 11, t0.Add(time.Minute), f.crmDoc("Acme", " NEW.com ", "customer")))
	if got := f.field("domain"); got != canon.String("new.com") {
		t.Fatalf("domain %v", got)
	}
	if m := f.snap.Entity.Meta["domain"]; m.Source != "crm" || m.Version != 11 || !m.ModifiedAt.Equal(t0.Add(time.Minute)) {
		t.Fatalf("meta %+v", m)
	}
	if len(out.Changes) != 1 || out.Changes[0].Field != "domain" || out.Changes[0].Conflict != "" {
		t.Fatalf("changes %+v", out.Changes)
	}
	ops := newIntentsFor(out, "ops")
	if len(ops) != 1 || patchMap(ops[0].Patch)["domain"] != js("new.com") || ops[0].Kind != store.IntentUpdate {
		t.Fatalf("ops plan %s", describe(out))
	}
	if patchMap(ops[0].Base)["domain"] != js("acme.com") || ops[0].BaseVersion != 100 || ops[0].ExternalID != "o1" {
		t.Fatalf("ops base %+v version %d", ops[0].Base, ops[0].BaseVersion)
	}
	// The lossy inbound transform makes the CRM record differ from out(C):
	// the canonical form is written back.
	crm := newIntentsFor(out, "crm")
	if len(crm) != 1 || patchMap(crm[0].Patch)["properties.domain"] != js("new.com") {
		t.Fatalf("crm plan %s", describe(out))
	}
	if len(newIntentsFor(out, "books")) != 0 {
		t.Fatalf("books has no domain binding: %s", describe(out))
	}
	if len(out.MatchKeys) == 0 {
		t.Fatalf("match keys not republished after domain change")
	}
}

func TestMergeConvergedConcurrentEqualChange(t *testing.T) {
	f := converged(t, pipeOpts{})
	out := f.reduce(
		f.obs("crm", "c1", 11, t0, f.crmDoc("Beta", "acme.com", "customer")),
		f.obs("ops", "o1", 101, t0, f.opsDoc("Beta", "acme.com", "customer")),
	)
	if len(out.Conflicts) != 0 || f.field("name") != canon.String("Beta") {
		t.Fatalf("conflicts %d name %v", len(out.Conflicts), f.field("name"))
	}
	if len(newIntentsFor(out, "ops")) != 0 || len(newIntentsFor(out, "crm")) != 0 {
		t.Fatalf("converged members rewritten: %s", describe(out))
	}
	if b := newIntentsFor(out, "books"); len(b) != 1 || patchMap(b[0].Patch)["DisplayName"] != js("Beta") {
		t.Fatalf("books plan %s", describe(out))
	}
}

func TestMergeAuthoritative(t *testing.T) {
	opts := pipeOpts{policies: "policies:\n  name: {conflict: authoritative, system: crm}"}
	for _, order := range []string{"crm-first", "ops-first"} {
		t.Run(order, func(t *testing.T) {
			f := converged(t, opts)
			c := f.obs("crm", "c1", 11, t0, f.crmDoc("CrmName", "acme.com", "customer"))
			o := f.obs("ops", "o1", 101, t0, f.opsDoc("OpsName", "acme.com", "customer"))
			obs := []Observation{c, o}
			if order == "ops-first" {
				obs = []Observation{o, c}
			}
			out := f.reduce(obs...)
			if f.field("name") != canon.String("CrmName") || f.snap.Entity.Meta["name"].Source != "crm" {
				t.Fatalf("name %v meta %+v", f.field("name"), f.snap.Entity.Meta["name"])
			}
			if len(out.Conflicts) != 0 {
				t.Fatal("authoritative opened a conflict")
			}
			if p := newIntentsFor(out, "ops"); len(p) != 1 || patchMap(p[0].Patch)["name"] != js("CrmName") {
				t.Fatalf("ops not rewritten: %s", describe(out))
			}
		})
	}
	t.Run("non-authoritative-alone-fast-forwards", func(t *testing.T) {
		f := converged(t, opts)
		f.reduce(f.obs("ops", "o1", 101, t0, f.opsDoc("OpsName", "acme.com", "customer")))
		if f.field("name") != canon.String("OpsName") {
			t.Fatalf("name %v", f.field("name"))
		}
	})
}

func TestMergeLastWriter(t *testing.T) {
	opts := pipeOpts{policies: "policies:\n  domain: {conflict: last_writer}"}
	cases := []struct {
		name         string
		crmAt, opsAt time.Time
		want         string
	}{
		{"crm-later", t0.Add(10 * time.Second), t0.Add(5 * time.Second), "crm.com"},
		{"ops-later", t0.Add(5 * time.Second), t0.Add(10 * time.Second), "ops.com"},
		// Equal times: the connection id that sorts first wins.
		{"tie", t0.Add(time.Second), t0.Add(time.Second), "crm.com"},
		// Unknown time on one side: tie rule.
		{"zero", time.Time{}, t0.Add(time.Second), "crm.com"},
	}
	for _, tc := range cases {
		for _, order := range []string{"crm-first", "ops-first"} {
			t.Run(tc.name+"/"+order, func(t *testing.T) {
				f := converged(t, opts)
				c := f.obs("crm", "c1", 11, tc.crmAt, f.crmDoc("Acme", "crm.com", "customer"))
				o := f.obs("ops", "o1", 101, tc.opsAt, f.opsDoc("Acme", "ops.com", "customer"))
				obs := []Observation{c, o}
				if order == "ops-first" {
					obs = []Observation{o, c}
				}
				out := f.reduce(obs...)
				if got := f.field("domain"); got != canon.String(tc.want) {
					t.Fatalf("domain %v, want %s", got, tc.want)
				}
				if len(out.Conflicts) != 0 {
					t.Fatal("last_writer opened a conflict")
				}
			})
		}
	}
}

func TestMergeManualConflictLifecycle(t *testing.T) {
	f := converged(t, pipeOpts{})
	out := f.reduce(
		f.obs("crm", "c1", 11, t0, f.crmDoc("A2", "acme.com", "customer")),
		f.obs("ops", "o1", 101, t0, f.opsDoc("O2", "acme.com", "customer")),
	)
	if len(out.Conflicts) != 1 {
		t.Fatalf("conflicts %d", len(out.Conflicts))
	}
	c := out.Conflicts[0]
	if c.Field != "name" || c.State != store.ConflictOpen || string(c.Base) != js("Acme") || len(c.Candidates) != 2 {
		t.Fatalf("conflict %+v", c)
	}
	cands := map[string]string{}
	for _, cd := range c.Candidates {
		cands[cd.Source] = string(cd.Value)
	}
	if cands["crm"] != js("A2") || cands["ops"] != js("O2") {
		t.Fatalf("candidates %v", cands)
	}
	// The held field is excluded from planning everywhere.
	if len(out.NewIntents) != 0 {
		t.Fatalf("held field planned: %s", describe(out))
	}
	if f.field("name") != canon.String("A2") {
		t.Fatalf("current value %v", f.field("name"))
	}

	// Further observations update candidates only; no second conflict.
	out = f.reduce(f.obs("ops", "o1", 102, t0, f.opsDoc("O3", "acme.com", "customer")))
	if len(out.Conflicts) != 1 || out.Conflicts[0].ID != c.ID || len(out.NewIntents) != 0 {
		t.Fatalf("candidate update: %+v %s", out.Conflicts, describe(out))
	}
	if f.field("name") != canon.String("A2") {
		t.Fatal("held field changed by observation")
	}
	// Other fields keep flowing while name is held.
	out = f.reduce(f.obs("crm", "c1", 12, t0, f.crmDoc("A2", "flow.com", "customer")))
	if p := newIntentsFor(out, "ops"); len(p) != 1 || len(p[0].Patch) != 1 || p[0].Patch[0].Path != "domain" {
		t.Fatalf("unheld field not planned alone: %s", describe(out))
	}

	// Invalid explicit value: dead letter, conflict stays open.
	out = f.reduce(f.resolution(c.ID, "name", "", `42`))
	if len(out.DeadLetters) != 1 || len(f.snap.Conflicts) != 1 {
		t.Fatalf("invalid resolution: dead %d open %d", len(out.DeadLetters), len(f.snap.Conflicts))
	}
	// Unknown conflict ids are ignored.
	out = f.reduce(f.resolution(f.ids.New(), "name", "ops", ""))
	if len(out.Conflicts) != 0 || len(out.DeadLetters) != 0 {
		t.Fatalf("unknown conflict id: %+v", out)
	}

	// Resolution takes the ops candidate; the field is released and planned.
	out = f.reduce(f.resolution(c.ID, "name", "ops", ""))
	if f.field("name") != canon.String("O3") || f.snap.Entity.Meta["name"].Source != "operator" {
		t.Fatalf("resolved name %v meta %+v", f.field("name"), f.snap.Entity.Meta["name"])
	}
	if len(out.Conflicts) != 1 || out.Conflicts[0].State != store.ConflictResolved || out.Conflicts[0].ResolvedBy != "op" {
		t.Fatalf("conflict not resolved: %+v", out.Conflicts)
	}
	if len(f.snap.Conflicts) != 0 {
		t.Fatal("conflict still open in store")
	}
	plannedName := func(conn string) string {
		for _, in := range f.pending(conn) {
			if v, ok := patchMap(in.Patch)[map[string]string{"crm": "properties.name", "books": "DisplayName", "ops": "name"}[conn]]; ok {
				return v
			}
		}
		return ""
	}
	if plannedName("crm") != js("O3") || plannedName("books") != js("O3") || plannedName("ops") != "" {
		t.Fatalf("after resolution: crm %q books %q ops %q", plannedName("crm"), plannedName("books"), plannedName("ops"))
	}
	if len(out.Changes) != 1 || out.Changes[0].Source != "operator" {
		t.Fatalf("changes %+v", out.Changes)
	}
	// Resolving again is a no-op.
	if out = f.reduce(f.resolution(c.ID, "name", "crm", "")); len(out.Changes) != 0 {
		t.Fatal("second resolution applied")
	}
}

func TestMergeResolutionExplicitValue(t *testing.T) {
	f := converged(t, pipeOpts{})
	f.reduce(
		f.obs("crm", "c1", 11, t0, f.crmDoc("A2", "acme.com", "customer")),
		f.obs("ops", "o1", 101, t0, f.opsDoc("O2", "acme.com", "customer")),
	)
	id := f.snap.Conflicts[0].ID
	f.reduce(f.resolution(id, "name", "", `"Chosen"`))
	if f.field("name") != canon.String("Chosen") {
		t.Fatalf("name %v", f.field("name"))
	}
}

func TestMergeStaleAndVersionZero(t *testing.T) {
	f := converged(t, pipeOpts{})
	before := f.field("name")
	out := f.reduce(f.obs("crm", "c1", 9, t0, f.crmDoc("Old", "acme.com", "customer")))
	if len(out.Changes) != 0 || len(out.Links) != 0 || f.field("name") != before {
		t.Fatalf("stale observation applied: %+v", out.Changes)
	}
	if out.Entity.AppliedSeq != f.seq {
		t.Fatal("stale observation did not advance AppliedSeq")
	}
	// Version 0 (PostgreSQL fetch): never stale, compared by content, never
	// lowers the shadow version.
	out = f.reduce(f.obs("ops", "o1", 0, time.Time{}, f.opsDoc("FromFetch", "acme.com", "customer")))
	if f.field("name") != canon.String("FromFetch") {
		t.Fatalf("version 0 observation ignored")
	}
	if f.link("ops").ShadowVersion != 100 {
		t.Fatalf("shadow version lowered to %d", f.link("ops").ShadowVersion)
	}
	// The same content again at version 0 is a duplicate.
	out = f.reduce(f.obs("ops", "o1", 0, time.Time{}, f.opsDoc("FromFetch", "acme.com", "customer")))
	if len(out.Links) != 0 || len(out.Changes) != 0 {
		t.Fatal("version 0 duplicate changed state")
	}
}

func TestMergePartialRecord(t *testing.T) {
	f := converged(t, pipeOpts{})
	o := f.obs("ops", "o1", 101, t0, doc(t, "name", "Renamed"))
	o.Record.Partial = true
	out := f.reduce(o)
	if f.field("name") != canon.String("Renamed") || f.field("domain") != canon.String("acme.com") {
		t.Fatalf("partial merge: name %v domain %v", f.field("name"), f.field("domain"))
	}
	sh := f.link("ops").Shadow
	if string(sh["domain"].Value) != js("acme.com") || string(sh["stage"].Value) != js("customer") {
		t.Fatalf("partial record cleared absent paths: %+v", sh)
	}
	if len(out.Fetch) != 0 {
		t.Fatalf("fetch requested although every absent path has a base: %v", out.Fetch)
	}

	// A partial record that omits a path with no base asks for a fetch.
	g := newFx(t, buildPipeline(t, pipeOpts{}))
	g.addLink("ops", "o1")
	p := g.obs("ops", "o1", 5, t0, doc(t, "name", "N"))
	p.Record.Partial = true
	out = g.reduce(p)
	if len(out.Fetch) != 1 || out.Fetch[0] != rk("ops", "o1") {
		t.Fatalf("fetch %v", out.Fetch)
	}
	if _, ok := g.link("ops").Shadow["domain"]; ok {
		t.Fatal("absent path entered the shadow")
	}
}

func TestMergeDeleteTombstoneAndUndelete(t *testing.T) {
	f := converged(t, pipeOpts{})
	// A pending update in the books lane becomes moot on deletion.
	f.reduce(f.obs("crm", "c1", 11, t0, f.crmDoc("Beta", "acme.com", "customer")))
	pend := f.pending("books")
	if len(pend) != 1 {
		t.Fatalf("books pending %d", len(pend))
	}
	out := f.reduce(f.deletedObs("books", "b1", 2))
	if !f.link("books").Deleted || len(out.Superseded) != 1 || out.Superseded[0] != pend[0].ID {
		t.Fatalf("tombstone: deleted=%v superseded %v", f.link("books").Deleted, out.Superseded)
	}
	if len(out.NewIntents) != 0 || out.Entity.State != store.EntityActive {
		t.Fatalf("tombstone policy planned %s / state %s", describe(out), out.Entity.State)
	}
	// Tombstoned lanes are never written.
	out = f.reduce(f.obs("crm", "c1", 12, t0, f.crmDoc("Gamma", "acme.com", "customer")))
	if len(newIntentsFor(out, "books")) != 0 {
		t.Fatalf("tombstoned lane planned: %s", describe(out))
	}
	// Reactivation: a live record un-tombstones the link and merges against
	// the shadow kept from before the deletion; the record is unchanged, so
	// it is brought up to date with the current canonical value.
	out = f.reduce(f.obs("books", "b1", 3, t0, doc(t, "DisplayName", "Acme", "Balance", 10, "Active", true)))
	if f.link("books").Deleted {
		t.Fatal("link still tombstoned")
	}
	if b := newIntentsFor(out, "books"); len(b) != 1 || patchMap(b[0].Patch)["DisplayName"] != js("Gamma") {
		t.Fatalf("reactivated record not brought up to date: %s", describe(out))
	}
}

func TestMergeDeletePropagate(t *testing.T) {
	f := converged(t, pipeOpts{deletePolicy: "propagate"})
	out := f.reduce(f.deletedObs("crm", "c1", 11))
	kinds := map[string]string{}
	for _, in := range out.NewIntents {
		kinds[in.Connection] = string(in.Kind) + ":" + in.DeleteAction + ":" + in.ExternalID
	}
	if kinds["books"] != "delete:deactivate:b1" || kinds["ops"] != "delete:delete:o1" || len(kinds) != 2 {
		t.Fatalf("propagated deletes %v", kinds)
	}
	if out = f.reduce(); len(out.NewIntents) != 0 {
		t.Fatalf("delete planned twice: %s", describe(out))
	}
	// An observation while the delete is pending does not plan updates
	// that would race it.
	out = f.reduce(f.obs("ops", "o1", 101, t0, f.opsDoc("Late", "acme.com", "customer")))
	if len(out.NewIntents) != 0 || len(out.Superseded) != 0 {
		t.Fatalf("planned around a pending delete: %s superseded %v", describe(out), out.Superseded)
	}
	// books' delete is confirmed by AfterWrite; ops' outcome was uncertain
	// and the deletion observation settles it.
	bd, od := f.pending("books")[0], f.pending("ops")[0]
	l, err := f.r.AfterWrite(WriteOutcome{Pipeline: f.p, Entity: f.snap.Entity, Link: f.link("books"), Intent: bd, Now: f.now,
		Result: connector.WriteResult{ExternalID: "b1"}})
	if err != nil || !l.Deleted {
		t.Fatalf("AfterWrite delete: %v %+v", err, l)
	}
	bd.State = store.IntentApplied
	f.putLink(l)
	od.State = store.IntentUnknown
	out = f.reduce(f.deletedObs("ops", "o1", 102))
	if len(out.Settled) != 1 || out.Settled[0].Intent != od.ID || out.Settled[0].From != store.IntentUnknown {
		t.Fatalf("delete not settled by observation: %+v", out.Settled)
	}
	if out.Entity.State != store.EntityDeleted {
		t.Fatalf("entity state %s", out.Entity.State)
	}
	if out = f.reduce(); len(out.NewIntents) != 0 {
		t.Fatalf("deleted entity planned %s", describe(out))
	}
}

func TestMergeReplay(t *testing.T) {
	f := converged(t, pipeOpts{})
	// The CRM domain value carries case; v1 lowers it.
	f.reduce(f.obs("crm", "c1", 11, t0, f.crmDoc("Acme", "ACME.com", "customer")))
	if f.field("domain") != canon.String("acme.com") {
		t.Fatalf("domain %v", f.field("domain"))
	}
	f.reduce(f.obs("books", "b1", 2, t0, doc(t, "DisplayName", "Acme", "Balance", 99, "Active", true)))
	// Pipeline v2 keeps case and adds an inbound binding on books.
	p2 := buildPipelineWith(t, pipeOpts{version: 2}, func(s string) string {
		s = strings.Replace(s, "transform: [trim, lower]", "transform: [trim]", 1)
		return strings.Replace(s, "- {field: active, path: Active}", "- {field: active, path: Active}\n      - {field: tier, path: Tier, direction: in}", 1)
	})
	f.p = p2
	replay := func(o Observation) Observation { o.Origin = store.OriginReplay; return o }
	out := f.reduce(
		replay(f.obs("crm", "c1", 11, t0, f.crmDoc("Acme", "ACME.com", "customer"))),
		replay(f.obs("books", "b1", 2, t0, doc(t, "DisplayName", "Acme", "Balance", 99, "Active", true, "Tier", "gold"))),
	)
	// domain came from crm: re-derived under the new transform.
	if f.field("domain") != canon.String("ACME.com") {
		t.Fatalf("domain not re-derived: %v", f.field("domain"))
	}
	// name's meta source is crm; books' replay leaves it alone.
	if f.field("balance").Str() != "99" {
		t.Fatalf("balance %v", f.field("balance"))
	}
	// Tier is a new inbound path: base absent, current null: adopted.
	if f.field("tier") != canon.String("gold") {
		t.Fatalf("new binding not adopted: %v", f.field("tier"))
	}
	if out.Entity.MappingVersion != 2 {
		t.Fatalf("mapping version %d", out.Entity.MappingVersion)
	}
	if out.MatchKeys == nil {
		t.Fatal("match keys not republished after a mapping version change")
	}
	// A replay never counts as a duplicate, but replaying unchanged state
	// under the same mapping changes nothing.
	out = f.reduce(replay(f.obs("crm", "c1", 11, t0, f.crmDoc("Acme", "ACME.com", "customer"))))
	if len(out.Changes) != 0 {
		t.Fatalf("idle replay changed %+v", out.Changes)
	}
}

func TestMergeReplayLeavesForeignValues(t *testing.T) {
	f := converged(t, pipeOpts{})
	// ops changes name; meta source becomes ops.
	f.reduce(f.obs("ops", "o1", 101, t0, f.opsDoc("FromOps", "acme.com", "customer")))
	o := f.obs("crm", "c1", 10, t0, f.crmDoc("Acme", "acme.com", "customer"))
	o.Origin = store.OriginReplay
	f.reduce(o)
	if f.field("name") != canon.String("FromOps") {
		t.Fatalf("replay of crm overwrote a value from ops: %v", f.field("name"))
	}
}

func TestMergeConversionErrorDeadLetter(t *testing.T) {
	f := converged(t, pipeOpts{})
	d := f.crmDoc("Renamed", "acme.com", "customer")
	d["properties"].(map[string]any)["lifecyclestage"] = "unmapped"
	out := f.reduce(f.obs("crm", "c1", 11, t0, d))
	if len(out.DeadLetters) != 1 {
		t.Fatalf("dead letters %d", len(out.DeadLetters))
	}
	dl := out.DeadLetters[0]
	var detail map[string]string
	if err := json.Unmarshal(dl.Detail, &detail); err != nil {
		t.Fatal(err)
	}
	if dl.Kind != store.DeadEvent || dl.Connection != "crm" || detail["path"] != "properties.lifecyclestage" ||
		!strings.Contains(detail["error"], "unmapped") || dl.Entity == nil || *dl.Entity != f.id() {
		t.Fatalf("dead letter %+v detail %v", dl, detail)
	}
	if f.field("stage") != canon.String("customer") || f.field("name") != canon.String("Renamed") {
		t.Fatalf("stage %v name %v", f.field("stage"), f.field("name"))
	}
	// The failed path's shadow is kept, so the unreadable value is not
	// overwritten by the planner.
	if v := f.link("crm").Shadow["properties.lifecyclestage"].Value; string(v) != js("customer") {
		t.Fatalf("failed path shadow advanced to %s", v)
	}
	for _, in := range f.pending("crm") {
		if _, ok := patchMap(in.Patch)["properties.lifecyclestage"]; ok {
			t.Fatal("planner overwrote the unreadable value")
		}
	}
	// Enum validation is a conversion error too.
	out = f.reduce(f.obs("ops", "o1", 101, t0, f.opsDoc("Renamed", "acme.com", "prospect")))
	if len(out.DeadLetters) != 1 || f.field("stage") != canon.String("customer") {
		t.Fatalf("enum violation: dead %d stage %v", len(out.DeadLetters), f.field("stage"))
	}
}

func TestMergeSettlementByObservation(t *testing.T) {
	f := converged(t, pipeOpts{})
	f.reduce(f.obs("crm", "c1", 11, t0, f.crmDoc("Beta", "acme.com", "customer")))
	in := f.pending("ops")[0]
	in.State = store.IntentUnknown
	in.Attempts = 1
	// Content without the patch: not settled.
	out := f.reduce(f.obs("ops", "o1", 101, t0, f.opsDoc("Acme", "acme.com", "customer")))
	if len(out.Settled) != 0 {
		t.Fatal("settled without the effect")
	}
	out = f.reduce(f.obs("ops", "o1", 102, t0, f.opsDoc("Beta", "acme.com", "customer")))
	if len(out.Settled) != 1 || out.Settled[0].Intent != in.ID || out.Settled[0].Version != 102 {
		t.Fatalf("settled %+v", out.Settled)
	}
	if len(newIntentsFor(out, "ops")) != 0 {
		t.Fatalf("replanned after settlement: %s", describe(out))
	}
	// A stale observation never settles.
	f.reduce(f.obs("crm", "c1", 12, t0, f.crmDoc("Gamma", "acme.com", "customer")))
	in = f.pending("ops")[0]
	in.State = store.IntentUnknown
	out = f.reduce(f.obs("ops", "o1", 50, t0, f.opsDoc("Gamma", "acme.com", "customer")))
	if len(out.Settled) != 0 {
		t.Fatal("stale observation settled an intent")
	}
}

func TestMergeUnknownCreateSettledByMarkerLink(t *testing.T) {
	f := newFx(t, buildPipeline(t, pipeOpts{}))
	f.addLink("crm", "c1")
	f.reduce(f.obs("crm", "c1", 10, t0, f.crmDoc("Acme Corp", "acme.com", "lead")))
	create := f.pending("ops")
	if len(create) != 1 || create[0].Kind != store.IntentCreate {
		t.Fatalf("ops create not planned: %+v", create)
	}
	create[0].State = store.IntentUnknown
	create[0].Attempts = 1
	// Intake found our record by its marker and linked it with an empty
	// shadow before the create's outcome was recorded.
	f.addLink("ops", "o9")
	out := f.reduce(f.obs("ops", "o9", 7, t0, doc(t, "name", "Acme Corp", "domain", "acme.com", "stage", "lead", "conduit_id", f.id().String(), "tier", nil)))
	if len(out.Settled) != 1 || out.Settled[0].Intent != create[0].ID {
		t.Fatalf("create not settled: %+v", out.Settled)
	}
	if len(out.Conflicts) != 0 || len(newIntentsFor(out, "ops")) != 0 {
		t.Fatalf("own create looked like a concurrent change: conflicts %d %s", len(out.Conflicts), describe(out))
	}
}

// A record intake linked to the lane without our marker is not evidence that
// the uncertain create happened: the INSERT that timed out may still have
// landed, and its row would surface later as a duplicate. The create stays
// UNKNOWN for verification, and the stranger's values are merged as a
// concurrent change against no base, not fast-forwarded over the canonical
// fields from a base seeded with our own create.
func TestMergeUnknownCreateNotSettledByForeignRecord(t *testing.T) {
	other := testkit.NewSeqIDs(99).New()
	cases := []struct {
		name    string
		partial bool
		data    func(f *fx) map[string]any
	}{
		{"no marker", false, func(f *fx) map[string]any {
			return doc(t, "name", "ACME Holdings", "domain", "acme.com", "stage", "lead", "tier", nil)
		}},
		{"empty marker", false, func(f *fx) map[string]any {
			return doc(t, "name", "ACME Holdings", "domain", "acme.com", "stage", "lead", "conduit_id", " ", "tier", nil)
		}},
		{"another entity's marker", false, func(f *fx) map[string]any {
			return doc(t, "name", "ACME Holdings", "domain", "acme.com", "stage", "lead", "conduit_id", other.String(), "tier", nil)
		}},
		{"partial without marker", true, func(f *fx) map[string]any {
			return doc(t, "name", "ACME Holdings", "domain", "acme.com", "stage", "lead")
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFx(t, buildPipeline(t, pipeOpts{}))
			f.addLink("crm", "c1")
			f.reduce(f.obs("crm", "c1", 10, t0, f.crmDoc("Acme Corp", "acme.com", "lead")))
			create := f.pending("ops")
			if len(create) != 1 || create[0].Kind != store.IntentCreate {
				t.Fatalf("ops create not planned: %+v", create)
			}
			create[0].State = store.IntentUnknown
			create[0].Attempts = 1
			// Intake linked a user's row to the lane by natural key while
			// the create was uncertain.
			f.addLink("ops", "o-user")
			o := f.obs("ops", "o-user", 7, t0.Add(time.Minute), tc.data(f))
			o.Record.Partial = tc.partial
			out := f.reduce(o)
			if len(out.Settled) != 0 {
				t.Fatalf("create settled by a record that is not ours: %+v", out.Settled)
			}
			if create[0].State != store.IntentUnknown {
				t.Fatalf("create state %s, want unknown", create[0].State)
			}
			if got := f.field("name"); got != canon.String("Acme Corp") {
				t.Fatalf("canonical name %v: the stranger's value was fast-forwarded", got)
			}
			if len(out.Conflicts) != 1 || out.Conflicts[0].Field != "name" {
				t.Fatalf("differing name not held as a conflict under manual policy: %+v", out.Conflicts)
			}
			for _, in := range newIntentsFor(out, "crm") {
				if _, ok := patchMap(in.Patch)["properties.name"]; ok {
					t.Fatalf("stranger's name propagated to the crm: %s", describe(out))
				}
			}
			// Seeding pairs every create path with Written; a foreign
			// record's shadow holds only what was observed.
			for p, s := range f.link("ops").Shadow {
				if s.Written != nil {
					t.Fatalf("shadow path %s seeded from our create on a foreign record: %+v", p, s)
				}
			}
		})
	}
}

func TestMergeUnlinkedRecordAndRemovedMember(t *testing.T) {
	f := converged(t, pipeOpts{})
	out := f.reduce(f.obs("books", "other", 5, t0, doc(t, "DisplayName", "X")))
	if len(out.DeadLetters) != 1 || f.field("name") != canon.String("Acme") {
		t.Fatalf("record of another entity merged: dead %d", len(out.DeadLetters))
	}
	o := f.obs("crm", "c1", 11, t0, nil)
	o.Key.ObjectType = "contacts"
	out = f.reduce(o)
	if len(out.DeadLetters) != 0 || out.Entity.AppliedSeq != f.seq {
		t.Fatal("observation of a non-member not consumed silently")
	}
}

func TestUpcast(t *testing.T) {
	schemaV3 := strings.Replace(testSchemaYAML, "version: 2", "version: 3", 1)
	schemaV3 = strings.Replace(schemaV3, "      tier:    {type: string, default: standard}",
		"      tier:    {type: string, default: standard}\n      region:  {type: string, renamed_from: [area, zone]}\n      seats:   {type: int, default: 5}", 1)
	s, err := canon.ParseSchema([]byte(schemaV3))
	if err != nil {
		t.Fatal(err)
	}
	p := compileWith(t, s, pipeOpts{})
	f := newFx(t, p)
	e := f.snap.Entity
	e.SchemaVersion = 2
	e.Fields = map[string]json.RawMessage{
		"name":   json.RawMessage(`"Acme"`),
		"zone":   json.RawMessage(`"emea"`),
		"area":   json.RawMessage(`"old"`),
		"legacy": json.RawMessage(`1`),
	}
	e.Meta = map[string]store.FieldMeta{
		"name": {Source: "crm"}, "zone": {Source: "crm", Version: 3}, "legacy": {Source: "ops"},
		"tier": {Source: "ops"}, // explicitly cleared before: no default
	}
	f.snap.Conflicts = []*store.Conflict{{ID: f.ids.New(), Entity: e.ID, Field: "zone", State: store.ConflictOpen},
		{ID: f.ids.New(), Entity: e.ID, Field: "legacy", State: store.ConflictOpen}}
	out := f.reduce()
	if out.Entity.SchemaVersion != 3 {
		t.Fatalf("schema version %d", out.Entity.SchemaVersion)
	}
	if string(out.Entity.Fields["region"]) != `"emea"` || out.Entity.Meta["region"].Version != 3 {
		t.Fatalf("rename: %s meta %+v", out.Entity.Fields["region"], out.Entity.Meta["region"])
	}
	if string(out.Entity.Fields["seats"]) != `5` {
		t.Fatalf("default not filled: %v", out.Entity.Fields)
	}
	if _, ok := out.Entity.Fields["tier"]; ok {
		t.Fatal("default overwrote an explicit clear")
	}
	for _, k := range []string{"zone", "area", "legacy"} {
		if _, ok := out.Entity.Fields[k]; ok {
			t.Fatalf("field %s not dropped", k)
		}
		if _, ok := out.Entity.Meta[k]; ok {
			t.Fatalf("meta %s not dropped", k)
		}
	}
	if out.MatchKeys == nil {
		t.Fatal("match keys not republished after upcast")
	}
	states := map[string]store.ConflictState{}
	for _, c := range out.Conflicts {
		states[c.Field] = c.State
	}
	if states["region"] != store.ConflictOpen || states["legacy"] != store.ConflictResolved {
		t.Fatalf("conflicts after upcast %v", states)
	}

	// An entity stored under a newer schema is refused, not truncated.
	g := newFx(t, p)
	g.snap.Entity.SchemaVersion = 4
	_, err = g.r.Reduce(context.Background(), Input{Pipeline: p, Snapshot: g.snap, Now: t0})
	if !errors.Is(err, ErrSchemaAhead) {
		t.Fatalf("err %v", err)
	}
	// Corrupt stored values are an error naming the field.
	h := newFx(t, p)
	h.snap.Entity.Fields["seats"] = json.RawMessage(`"many"`)
	if _, err := h.r.Reduce(context.Background(), Input{Pipeline: p, Snapshot: h.snap, Now: t0}); err == nil || !strings.Contains(err.Error(), "seats") {
		t.Fatalf("corrupt field: %v", err)
	}
}
