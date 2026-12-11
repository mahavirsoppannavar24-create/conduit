package core

import (
	"testing"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/store"
)

// fresh returns an entity just created by intake from a CRM record.
func fresh(t *testing.T, o pipeOpts, name, domain, stage string) (*fx, Output) {
	t.Helper()
	f := newFx(t, buildPipeline(t, o))
	f.addLink("crm", "c1")
	var d map[string]any
	if name == "" {
		d = doc(t, "properties.domain", domain, "properties.lifecyclestage", stage, "properties.conduit_id", f.id().String())
	} else {
		d = f.crmDoc(name, domain, stage)
	}
	out := f.reduce(f.obs("crm", "c1", 10, t0, d))
	return f, out
}

func TestPlanCreateGating(t *testing.T) {
	t.Run("when-predicate", func(t *testing.T) {
		f, out := fresh(t, pipeOpts{}, "Acme", "acme.com", "lead")
		if len(newIntentsFor(out, "books")) != 0 {
			t.Fatalf("books create despite stage lead: %s", describe(out))
		}
		ops := newIntentsFor(out, "ops")
		if len(ops) != 1 || ops[0].Kind != store.IntentCreate || ops[0].Identity.MarkerPath != "conduit_id" || ops[0].ExternalID != "" {
			t.Fatalf("ops create %s", describe(out))
		}
		if got := patchMap(ops[0].Patch); got["name"] != js("Acme") || got["domain"] != js("acme.com") || got["stage"] != js("lead") || len(got) != 3 {
			t.Fatalf("create patch %v", got)
		}
		// Becoming a customer enables the accounting create, with the
		// natural key mapped to its outbound path.
		out = f.reduce(f.obs("crm", "c1", 11, t0, f.crmDoc("Acme", "acme.com", "customer")))
		b := newIntentsFor(out, "books")
		if len(b) != 1 || b[0].Kind != store.IntentCreate {
			t.Fatalf("books create %s", describe(out))
		}
		if b[0].Identity.MarkerPath != "" || len(b[0].Identity.Keys) != 1 || b[0].Identity.Keys[0].Path != "DisplayName" ||
			string(b[0].Identity.Keys[0].Value) != js("Acme") {
			t.Fatalf("books identity %+v", b[0].Identity)
		}
		if got := patchMap(b[0].Patch); got["DisplayName"] != js("Acme") || got["Active"] != js(true) {
			t.Fatalf("books patch %v", got)
		}
	})
	t.Run("required-missing", func(t *testing.T) {
		_, out := fresh(t, pipeOpts{}, "", "acme.com", "customer")
		if len(out.NewIntents) != 0 {
			t.Fatalf("create without required name: %s", describe(out))
		}
	})
	t.Run("capability-missing", func(t *testing.T) {
		f := newFx(t, buildPipeline(t, pipeOpts{}))
		caps := allCaps()
		c := caps["ops"]
		c.Create = ""
		caps["ops"] = c
		delete(caps, "books")
		f.caps = caps
		f.addLink("crm", "c1")
		out := f.reduce(f.obs("crm", "c1", 10, t0, f.crmDoc("Acme", "acme.com", "customer")))
		if len(out.NewIntents) != 0 {
			t.Fatalf("create without capability: %s", describe(out))
		}
	})
	t.Run("one-create-per-lane", func(t *testing.T) {
		f, out := fresh(t, pipeOpts{}, "Acme", "acme.com", "lead")
		cr := newIntentsFor(out, "ops")[0]
		f.intents[cr.ID].State = store.IntentFailed
		out = f.reduce(f.obs("crm", "c1", 11, t0, f.crmDoc("Other", "acme.com", "lead")))
		if len(newIntentsFor(out, "ops")) != 0 {
			t.Fatalf("second create after a failed one: %s", describe(out))
		}
	})
	t.Run("planned-create-replaced-before-send", func(t *testing.T) {
		f, out := fresh(t, pipeOpts{}, "Acme", "acme.com", "lead")
		first := newIntentsFor(out, "ops")[0]
		out = f.reduce(f.obs("crm", "c1", 11, t0, f.crmDoc("Acme2", "acme.com", "lead")))
		n := newIntentsFor(out, "ops")
		if len(out.Superseded) != 1 || out.Superseded[0] != first.ID || len(n) != 1 || n[0].Kind != store.IntentCreate {
			t.Fatalf("unsent create not replaced: superseded %v new %s", out.Superseded, describe(out))
		}
		if n[0].LaneSeq != first.LaneSeq+1 {
			t.Fatalf("lane seq %d after %d", n[0].LaneSeq, first.LaneSeq)
		}
	})
	t.Run("sent-create-never-superseded", func(t *testing.T) {
		f, out := fresh(t, pipeOpts{}, "Acme", "acme.com", "lead")
		first := f.intents[newIntentsFor(out, "ops")[0].ID]
		first.Attempts = 1 // back in PLANNED after a retryable error
		out = f.reduce(f.obs("crm", "c1", 11, t0, f.crmDoc("Acme2", "acme.com", "lead")))
		if len(out.Superseded) != 0 || len(newIntentsFor(out, "ops")) != 0 {
			t.Fatalf("sent create touched: superseded %v new %s", out.Superseded, describe(out))
		}
		first.State = store.IntentUnknown
		out = f.reduce(f.obs("crm", "c1", 12, t0, f.crmDoc("Acme3", "acme.com", "lead")))
		if len(out.Superseded) != 0 || len(newIntentsFor(out, "ops")) != 0 {
			t.Fatalf("lane grew behind an unknown create: %s", describe(out))
		}
	})
	t.Run("tombstoned-member-not-recreated", func(t *testing.T) {
		f := converged(t, pipeOpts{})
		f.reduce(f.deletedObs("ops", "o1", 101))
		out := f.reduce(f.obs("crm", "c1", 11, t0, f.crmDoc("New", "acme.com", "customer")))
		if len(newIntentsFor(out, "ops")) != 0 {
			t.Fatalf("tombstoned member written: %s", describe(out))
		}
	})
	t.Run("no-create-while-propagating-delete", func(t *testing.T) {
		f := newFx(t, buildPipeline(t, pipeOpts{deletePolicy: "propagate"}))
		f.addLink("crm", "c1")
		f.addLink("ops", "o1")
		f.reduce(
			f.obs("crm", "c1", 10, t0, f.crmDoc("Acme", "acme.com", "lead")),
			f.obs("ops", "o1", 100, t0, f.opsDoc("Acme", "acme.com", "lead")),
		)
		out := f.reduce(f.deletedObs("ops", "o1", 101), f.obs("crm", "c1", 11, t0, f.crmDoc("Acme", "acme.com", "customer")))
		if len(newIntentsFor(out, "books")) != 0 {
			t.Fatalf("create planned for an entity being deleted: %s", describe(out))
		}
	})
}

func TestPlanLaneSeqAndSupersession(t *testing.T) {
	f := converged(t, pipeOpts{})
	lane := store.LaneKey{Entity: f.id(), Connection: "ops", ObjectType: "clients"}
	f.snap.MaxLaneSeq[lane] = 41 // earlier, pruned intents
	out := f.reduce(f.obs("crm", "c1", 11, t0, f.crmDoc("B", "acme.com", "customer")))
	first := newIntentsFor(out, "ops")[0]
	if first.LaneSeq != 42 || first.State != store.IntentPlanned || !first.NextAttemptAt.Equal(f.now) {
		t.Fatalf("intent %+v", first)
	}
	if first.Fields[0] != "name" || first.Tenant != "t1" || first.Entity != f.id() {
		t.Fatalf("intent metadata %+v", first)
	}
	// Same desired state: the PLANNED intent is kept.
	if out = f.reduce(); len(out.NewIntents) != 0 || len(out.Superseded) != 0 {
		t.Fatalf("identical plan replaced: %v %s", out.Superseded, describe(out))
	}
	// New desired state: superseded and replaced at the lane end.
	out = f.reduce(f.obs("crm", "c1", 12, t0, f.crmDoc("C", "acme.com", "customer")))
	n := newIntentsFor(out, "ops")
	if len(n) != 1 || n[0].LaneSeq != 43 || !contains(out.Superseded, first.ID) {
		t.Fatalf("supersession: %v %s", out.Superseded, describe(out))
	}
	// Desired state back in sync: only supersede.
	out = f.reduce(f.obs("crm", "c1", 13, t0, f.crmDoc("Acme", "acme.com", "customer")))
	if len(newIntentsFor(out, "ops")) != 0 || !contains(out.Superseded, n[0].ID) {
		t.Fatalf("in-sync lane kept a plan: %v %s", out.Superseded, describe(out))
	}
}

func contains[T comparable](s []T, v T) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

func TestPlanInflightOverlay(t *testing.T) {
	f := converged(t, pipeOpts{})
	f.reduce(f.obs("crm", "c1", 11, t0, f.crmDoc("B", "acme.com", "customer")))
	inflight := f.pending("ops")[0]
	inflight.State = store.IntentUnknown
	inflight.Attempts = 1
	// Planning assumes the in-flight write lands: nothing new.
	if out := f.reduce(); len(newIntentsFor(out, "ops")) != 0 {
		t.Fatalf("in-flight patch replanned: %s", describe(out))
	}
	// A further change is placed after the in-flight intent; its base is the
	// real shadow, never the unconfirmed patch.
	out := f.reduce(f.obs("crm", "c1", 12, t0, f.crmDoc("C", "acme.com", "customer")))
	n := newIntentsFor(out, "ops")
	if len(n) != 1 || n[0].LaneSeq != inflight.LaneSeq+1 || patchMap(n[0].Patch)["name"] != js("C") {
		t.Fatalf("overlay plan %s", describe(out))
	}
	if patchMap(n[0].Base)["name"] != js("Acme") || n[0].BaseVersion != 100 {
		t.Fatalf("base %v version %d", n[0].Base, n[0].BaseVersion)
	}
	if contains(out.Superseded, inflight.ID) {
		t.Fatal("in-flight intent superseded")
	}
	if f.link("ops").Shadow["name"].Value == nil || string(f.link("ops").Shadow["name"].Value) != js("Acme") {
		t.Fatal("shadow advanced by an unconfirmed write")
	}
}

func TestPlanFailedSuppression(t *testing.T) {
	f := converged(t, pipeOpts{})
	f.reduce(f.obs("crm", "c1", 11, t0, f.crmDoc("Rejected", "acme.com", "customer")))
	bad := f.pending("ops")[0]
	bad.State = store.IntentFailed
	if out := f.reduce(); len(newIntentsFor(out, "ops")) != 0 {
		t.Fatalf("failed patch replanned: %s", describe(out))
	}
	// A data change plans again.
	out := f.reduce(f.obs("crm", "c1", 12, t0, f.crmDoc("Accepted", "acme.com", "customer")))
	ok := newIntentsFor(out, "ops")
	if len(ok) != 1 {
		t.Fatalf("data change after failure not planned: %s", describe(out))
	}
	// Once something was planned after the failure, the old patch is a
	// legitimate new decision again.
	f.intents[ok[0].ID].State = store.IntentApplied
	f.link("ops").Shadow["name"] = store.ShadowField{Value: []byte(js("Accepted"))}
	out = f.reduce(f.obs("crm", "c1", 13, t0, f.crmDoc("Rejected", "acme.com", "customer")))
	if n := newIntentsFor(out, "ops"); len(n) != 1 || patchMap(n[0].Patch)["name"] != js("Rejected") {
		t.Fatalf("patch equal to an older failure suppressed forever: %s", describe(out))
	}
}

func TestPlanHeldFieldsAndNulls(t *testing.T) {
	f := converged(t, pipeOpts{})
	f.reduce(
		f.obs("crm", "c1", 11, t0, f.crmDoc("A2", "acme.com", "customer")),
		f.obs("ops", "o1", 101, t0, f.opsDoc("O2", "acme.com", "customer")),
	)
	// Explicit clear of domain in the CRM: null with Meta is written.
	d := f.crmDoc("A2", "", "customer")
	delete(d["properties"].(map[string]any), "domain")
	out := f.reduce(f.obs("crm", "c1", 12, t0, d))
	ops := newIntentsFor(out, "ops")
	if len(ops) != 1 || len(ops[0].Patch) != 1 || patchMap(ops[0].Patch)["domain"] != "null" {
		t.Fatalf("explicit clear not planned alone (name is held): %s", describe(out))
	}
	// tier was never set (null without Meta): not written even though the
	// ops binding is outbound.
	for _, in := range f.pending("ops") {
		if _, ok := patchMap(in.Patch)["tier"]; ok {
			t.Fatal("never-set field written as null")
		}
	}
}

func TestPlanOutOnlyDriftRewritten(t *testing.T) {
	f := converged(t, pipeOpts{})
	f.snap.Entity.Fields["tier"] = []byte(`"gold"`)
	f.snap.Entity.Meta["tier"] = store.FieldMeta{Source: "operator"}
	out := f.reduce()
	if n := newIntentsFor(out, "ops"); len(n) != 1 || patchMap(n[0].Patch)["tier"] != js("gold") {
		t.Fatalf("out-only binding not written: %s", describe(out))
	}
	// A member-side edit of an out-only path never changes C and is
	// rewritten.
	f.pending("ops")[0].State = store.IntentApplied
	f.link("ops").Shadow["tier"] = store.ShadowField{Value: []byte(js("gold")), Written: []byte(js("gold"))}
	d := f.opsDoc("Acme", "acme.com", "customer")
	d["tier"] = "bronze"
	out = f.reduce(f.obs("ops", "o1", 101, t0, d))
	if string(f.snap.Entity.Fields["tier"]) != `"gold"` {
		t.Fatal("out-only binding changed canonical state")
	}
	if n := newIntentsFor(out, "ops"); len(n) != 1 || patchMap(n[0].Patch)["tier"] != js("gold") {
		t.Fatalf("drift on out-only path not repaired: %s", describe(out))
	}
}

func TestAfterWriteAndMatches(t *testing.T) {
	f := converged(t, pipeOpts{})
	f.reduce(f.obs("crm", "c1", 11, t0, f.crmDoc("B ", "acme.com", "customer")))
	in := f.pending("ops")[0]

	t.Run("no-record", func(t *testing.T) {
		l, err := f.r.AfterWrite(WriteOutcome{Pipeline: f.p, Entity: f.snap.Entity, Link: f.link("ops"), Intent: in, Now: f.now,
			Result: connector.WriteResult{ExternalID: "o1"}})
		if err != nil {
			t.Fatal(err)
		}
		if sf := l.Shadow["name"]; string(sf.Value) != js("B ") || string(sf.Written) != js("B ") {
			t.Fatalf("shadow %+v", sf)
		}
		if l.ShadowVersion != 100 || string(l.Shadow["domain"].Value) != js("acme.com") {
			t.Fatalf("untouched paths changed: %+v", l)
		}
		if string(f.link("ops").Shadow["name"].Value) != js("Acme") {
			t.Fatal("AfterWrite mutated the input link")
		}
	})
	t.Run("record-refreshes", func(t *testing.T) {
		rec := &connector.Record{ObjectType: "clients", ID: "o1", Version: 140,
			Data: doc(t, "name", "B", "domain", "changed.com", "stage", "customer", "conduit_id", f.id().String())}
		l, err := f.r.AfterWrite(WriteOutcome{Pipeline: f.p, Entity: f.snap.Entity, Link: f.link("ops"), Intent: in, Now: f.now,
			Result: connector.WriteResult{ExternalID: "o1", Record: rec}})
		if err != nil {
			t.Fatal(err)
		}
		if sf := l.Shadow["name"]; string(sf.Value) != js("B") || string(sf.Written) != js("B ") {
			t.Fatalf("patched path %+v", sf)
		}
		if sf := l.Shadow["domain"]; string(sf.Value) != js("changed.com") || sf.Written != nil {
			t.Fatalf("refreshed path %+v", sf)
		}
		if l.ShadowVersion != 140 {
			t.Fatalf("version %d", l.ShadowVersion)
		}
		// Lower record versions never lower the shadow version.
		rec.Version = 5
		l, _ = f.r.AfterWrite(WriteOutcome{Pipeline: f.p, Link: f.link("ops"), Intent: in, Now: f.now,
			Result: connector.WriteResult{Record: rec}})
		if l.ShadowVersion != 100 {
			t.Fatalf("version lowered to %d", l.ShadowVersion)
		}
	})
	t.Run("read-back", func(t *testing.T) {
		// A record read after the write (verification) shows another actor's
		// later edit of the patched path: it is not normalisation, so the
		// shadow keeps the patch and the merge sees the edit.
		rec := &connector.Record{ObjectType: "clients", ID: "o1", Version: 150,
			Data: doc(t, "name", "Edited", "domain", "acme.com", "stage", "customer", "conduit_id", f.id().String())}
		l, err := f.r.AfterWrite(WriteOutcome{Pipeline: f.p, Entity: f.snap.Entity, Link: f.link("ops"), Intent: in, Now: f.now,
			Result: connector.WriteResult{ExternalID: "o1", Record: rec}, ReadBack: true})
		if err != nil {
			t.Fatal(err)
		}
		if sf := l.Shadow["name"]; string(sf.Value) != js("B ") || string(sf.Written) != js("B ") {
			t.Fatalf("patched path %+v, want the patch", sf)
		}
		if l.ShadowVersion != 150 {
			t.Fatalf("version %d", l.ShadowVersion)
		}
	})
	t.Run("create", func(t *testing.T) {
		g, out := fresh(t, pipeOpts{}, "Acme", "acme.com", "lead")
		cr := newIntentsFor(out, "ops")[0]
		l, err := g.r.AfterWrite(WriteOutcome{Pipeline: g.p, Entity: g.snap.Entity, Intent: cr, Now: g.now,
			Result: connector.WriteResult{ExternalID: "o77"}})
		if err != nil {
			t.Fatal(err)
		}
		if l.Key != rk("ops", "o77") || l.Origin != store.LinkCreated || l.Entity != g.id() || l.Tenant != "t1" {
			t.Fatalf("link %+v", l)
		}
		if sf := l.Shadow["conduit_id"]; string(sf.Value) != js(g.id().String()) {
			t.Fatalf("marker shadow %+v", sf)
		}
		if _, err := g.r.AfterWrite(WriteOutcome{Pipeline: g.p, Intent: cr, Now: g.now}); err == nil {
			t.Fatal("create without external id accepted")
		}
	})
	t.Run("matches", func(t *testing.T) {
		yes := connector.Record{Data: doc(t, "name", "B ", "domain", "x")}
		no := connector.Record{Data: doc(t, "name", "B", "domain", "x")}
		partial := connector.Record{Data: doc(t, "domain", "x"), Partial: true}
		for _, c := range []struct {
			rec  connector.Record
			want bool
		}{{yes, true}, {no, false}, {partial, false}, {connector.Record{Deleted: true}, false}} {
			got, err := f.r.Matches(f.p, in, c.rec)
			if err != nil || got != c.want {
				t.Fatalf("Matches(%v) = %v, %v; want %v", c.rec.Data, got, err, c.want)
			}
		}
		num := &store.Intent{Kind: store.IntentUpdate, Patch: []store.PatchOp{{Path: "Balance", Value: []byte(`10`)}}}
		if ok, _ := f.r.Matches(f.p, num, connector.Record{Data: doc(t, "Balance", 10.0)}); !ok {
			t.Fatal("1.0 and 1 compared unequal")
		}
		del := &store.Intent{Kind: store.IntentDelete}
		if ok, _ := f.r.Matches(f.p, del, connector.Record{Deleted: true}); !ok {
			t.Fatal("delete not matched by tombstone")
		}
	})
}

func TestDryRunDoesNotMutate(t *testing.T) {
	f := converged(t, pipeOpts{})
	f.reduce(f.obs("crm", "c1", 11, t0, f.crmDoc("Acme", "ACME.com", "customer")))
	f.pending("crm")[0].State = store.IntentApplied
	snap := cloneSnapshot(f.snap)
	before := cloneSnapshot(f.snap)
	latest := []store.Event{{
		Seq: 9, Entity: f.id(), Tenant: "t1", Key: rk("crm", "c1"), Kind: store.EventObserved, Origin: store.OriginPoll,
		Version: 11, ModifiedAt: t0, PayloadSchema: 1,
		Payload: mustJSON(t, f.crmDoc("Acme", "ACME.com", "customer")),
	}}
	p2 := buildPipelineWith(t, pipeOpts{version: 2}, func(s string) string {
		return replaceOnce(s, "transform: [trim, lower]", "transform: [trim]")
	})
	out, err := DryRun(t.Context(), f.r, p2, snap, latest, f.now)
	if err != nil {
		t.Fatal(err)
	}
	if !snapshotsEqual(before, snap) {
		t.Fatal("DryRun mutated the snapshot")
	}
	if out.Entity.AppliedSeq != before.Entity.AppliedSeq {
		t.Fatalf("AppliedSeq moved to %d", out.Entity.AppliedSeq)
	}
	if string(out.Entity.Fields["domain"]) != `"ACME.com"` || len(out.Changes) != 1 {
		t.Fatalf("dry run changes %+v fields %v", out.Changes, out.Entity.Fields)
	}
	if n := newIntentsFor(out, "ops"); len(n) != 1 || patchMap(n[0].Patch)["domain"] != js("ACME.com") {
		t.Fatalf("dry run plan %s", describe(out))
	}
	// Creates are previewed without capabilities.
	g, _ := fresh(t, pipeOpts{}, "Acme", "acme.com", "lead")
	g.snap.Intents = nil
	out, err = DryRun(t.Context(), g.r, g.p, g.snap, nil, g.now)
	if err != nil || len(newIntentsFor(out, "ops")) != 1 {
		t.Fatalf("create not previewed: %v %s", err, describe(out))
	}
	// Corrupt payloads are reported, not skipped silently.
	latest[0].Payload = []byte(`{`)
	if _, err := DryRun(t.Context(), f.r, p2, snap, latest, f.now); err == nil {
		t.Fatal("corrupt payload accepted")
	}
}
