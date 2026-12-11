package storetest

import (
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/conduitsync/conduit/internal/store"
)

// An error returned by fn rolls back every write of the transaction.
func testRollback(h *harness) {
	t := h.t
	boom := errors.New("boom")
	k := key("crm", "company", "1")
	id := h.newEntity("t")
	h.observed("t", id, k, 1, `{"name":"a"}`)
	l := h.claimOne("w", longTTL, id)
	before := h.snapshot(l)
	at := h.now()

	err := h.with(l, func(tx store.EntityTx) error {
		snap, err := tx.Snapshot()
		if err != nil {
			return err
		}
		e := snap.Entity
		e.Fields = map[string]json.RawMessage{"name": canon(t, `"changed"`)}
		e.AppliedSeq = 1
		if err := tx.SaveEntity(e); err != nil {
			return err
		}
		if _, err := tx.InsertLink(&store.Link{Key: k, Entity: id, Tenant: "t", Shadow: store.Shadow{}}); err != nil {
			return err
		}
		in := &store.Intent{ID: h.ids.New(), Tenant: "t", Entity: id, Connection: "books", ObjectType: "Customer",
			Kind: store.IntentCreate, LaneSeq: 1, State: store.IntentPlanned, NextAttemptAt: at, Fence: l.Fence}
		if err := tx.InsertIntent(in); err != nil {
			return err
		}
		if err := tx.SaveConflict(&store.Conflict{ID: h.ids.New(), Tenant: "t", Entity: id, Field: "name",
			State: store.ConflictOpen, Candidates: []store.ConflictCandidate{{Source: "crm", Value: canon(t, `"x"`)}}}); err != nil {
			return err
		}
		if err := tx.AppendEvent(&store.Event{Tenant: "t", Entity: id, Key: k, Kind: store.EventObserved,
			Origin: store.OriginVerify, Version: 2, Payload: canon(t, `{}`)}); err != nil {
			return err
		}
		if err := tx.DeadLetter(&store.DeadLetter{Tenant: "t", Kind: store.DeadEvent, Ref: "1", Message: "x"}); err != nil {
			return err
		}
		if err := tx.EnqueueFetch(key("books", "Customer", "9"), "t", time.Time{}, "verify"); err != nil {
			return err
		}
		return boom
	})
	wantErr(t, "entity tx", err, boom)
	after := h.snapshot(l)
	if after.Entity.Version != before.Entity.Version || after.Entity.AppliedSeq != 0 || len(after.Links) != 0 ||
		len(after.Intents) != 0 || len(after.Conflicts) != 0 || len(after.MaxLaneSeq) != 0 {
		t.Fatalf("rolled-back writes visible: %+v", after)
	}
	if evs := h.eventsOf(l, 0, 0); len(evs) != 1 {
		t.Fatalf("events after rollback = %d, want 1", len(evs))
	}
	if fs := h.claimFetches("f", longTTL); len(fs) != 0 {
		t.Fatalf("rolled-back fetch enqueued: %+v", fs)
	}
	if h.ins.deadLetters != nil && len(h.ins.deadLetters(t)) != 0 {
		t.Fatal("rolled-back dead letter recorded")
	}
	// The rolled-back AppendEvent did not move the generation either.
	noErr(t, "release", h.s.ReleaseEntity(h.ctx, l, time.Time{}))
	h.claimNone("w")

	// Intake rollback.
	nid := h.ids.New()
	k2 := key("crm", "company", "2")
	err = h.intake(func(tx store.IntakeTx) error {
		if err := tx.CreateEntity(&store.Entity{ID: nid, Tenant: "t", Type: "client", Pipeline: "p", SchemaVersion: 1,
			MappingVersion: 1}); err != nil {
			return err
		}
		if _, err := tx.InsertLink(&store.Link{Key: k2, Entity: nid, Tenant: "t", Shadow: store.Shadow{}}); err != nil {
			return err
		}
		if err := tx.PutMatchKeys(nid, "t", "client", []store.MatchKeyValue{{Key: "domain", Value: "a.com"}}); err != nil {
			return err
		}
		if err := tx.AppendEvent(&store.Event{Tenant: "t", Entity: nid, Key: k2, Kind: store.EventObserved,
			Origin: store.OriginWebhook, Version: 1, Payload: canon(t, `{}`)}); err != nil {
			return err
		}
		if fresh, err := tx.InsertInbox("crm", "evt-1"); err != nil || !fresh {
			return errors.Join(err, errors.New("inbox not fresh"))
		}
		if err := tx.EnqueueFetch(key("crm", "company", "3"), "t", time.Time{}, "webhook", false); err != nil {
			return err
		}
		if err := tx.RecordUnmatched(&store.Unmatched{Key: key("crm", "company", "4"), Tenant: "t", Pipeline: "p",
			Reason: store.UnmatchedNoOrigin, Payload: canon(t, `{}`)}); err != nil {
			return err
		}
		return boom
	})
	wantErr(t, "intake tx", err, boom)
	h.mustIntake(func(tx store.IntakeTx) error {
		if hd, err := tx.EntityHeader(nid); err != nil || hd != nil {
			t.Errorf("entity header after rollback = %+v, %v", hd, err)
		}
		if lk, err := tx.LinkByRecord(k2); err != nil || lk != nil {
			t.Errorf("link after rollback = %+v, %v", lk, err)
		}
		if ids, err := tx.FindByMatchKey("t", "client", store.MatchKeyValue{Key: "domain", Value: "a.com"}); err != nil || len(ids) != 0 {
			t.Errorf("match keys after rollback = %v, %v", ids, err)
		}
		return nil
	})
	err = h.intake(func(tx store.IntakeTx) error {
		fresh, err := tx.InsertInbox("crm", "evt-1")
		if err == nil && !fresh {
			t.Error("inbox entry of a rolled-back transaction persisted")
		}
		return boom
	})
	wantErr(t, "inbox probe", err, boom)
	if b := h.backlog("t"); b != (store.Backlog{}) {
		t.Fatalf("backlog after rollback = %+v", b)
	}
	if h.ins.unmatched != nil && len(h.ins.unmatched(t)) != 0 {
		t.Fatal("rolled-back unmatched record persisted")
	}
}

// Seq is strictly increasing in append order; Events pages by Seq.
func testEventOrder(h *harness) {
	t := h.t
	a, b := h.newEntity("t"), h.newEntity("t")
	ka, kb := key("crm", "company", "a"), key("crm", "company", "b")
	a1 := h.observed("t", a, ka, 1, `{"v":1}`)
	b1 := h.observed("t", b, kb, 1, `{"v":1}`)
	a2 := h.observed("t", a, ka, 2, `{"v":2}`)
	mod := time.Date(2026, 1, 5, 8, 30, 15, 123000000, time.UTC)
	a3 := store.Event{Tenant: "t", Entity: a, Key: ka, Kind: store.EventObserved, Origin: store.OriginCDC, Version: 3,
		ModifiedAt: mod, PayloadSchema: 3, Partial: true, Causation: "lsn:0/16B3748",
		Payload: canon(t, `{"b":2,"ab":{"z":[1,2.5,"x<y>&"],"a":null},"name":"Acmé"}`)}
	a4 := store.Event{Tenant: "t", Entity: a, Key: ka, Kind: store.EventDeleted, Origin: store.OriginCDC, Version: 4}
	h.mustIntake(func(tx store.IntakeTx) error {
		if err := tx.AppendEvent(&a3); err != nil {
			return err
		}
		return tx.AppendEvent(&a4)
	})
	seqs := []int64{a1.Seq, b1.Seq, a2.Seq, a3.Seq, a4.Seq}
	for i := 1; i < len(seqs); i++ {
		if seqs[i] <= seqs[i-1] {
			t.Fatalf("seq not increasing in append order: %v", seqs)
		}
	}
	if a3.CapturedAt.IsZero() {
		t.Fatal("CapturedAt not set by AppendEvent")
	}
	l := h.claimFor("w", longTTL, a)
	all := h.eventsOf(l, 0, 0)
	if len(all) != 4 || all[0].Seq != a1.Seq || all[1].Seq != a2.Seq || all[2].Seq != a3.Seq || all[3].Seq != a4.Seq {
		t.Fatalf("events of a = %+v", all)
	}
	got := all[2]
	if got.Key != ka || got.Kind != store.EventObserved || got.Origin != store.OriginCDC || got.Version != 3 ||
		!got.ModifiedAt.Equal(mod) || got.PayloadSchema != 3 || !got.Partial || got.Causation != a3.Causation ||
		!jsonEq(got.Payload, a3.Payload) || got.Tenant != "t" || got.Entity != a || got.CapturedAt.IsZero() {
		t.Fatalf("round trip:\n got %+v\nwant %+v", got, a3)
	}
	if all[3].Kind != store.EventDeleted || (len(all[3].Payload) != 0 && string(all[3].Payload) != "null") {
		t.Fatalf("deleted event = %+v", all[3])
	}
	if page := h.eventsOf(l, a2.Seq, 0); len(page) != 2 || page[0].Seq != a3.Seq {
		t.Fatalf("events after %d = %+v", a2.Seq, page)
	}
	if page := h.eventsOf(l, 0, 2); len(page) != 2 || page[1].Seq != a2.Seq {
		t.Fatalf("events limit 2 = %+v", page)
	}
	if page := h.eventsOf(l, a4.Seq, 0); len(page) != 0 {
		t.Fatalf("events after last = %+v", page)
	}

	// EntityTx.AppendEvent appends under the lease and moves the generation.
	var v store.Event
	h.mustWith(l, func(tx store.EntityTx) error {
		v = store.Event{Tenant: "t", Entity: a, Key: ka, Kind: store.EventObserved, Origin: store.OriginVerify,
			Version: 5, Payload: canon(t, `{"v":5}`)}
		return tx.AppendEvent(&v)
	})
	if v.Seq <= a4.Seq {
		t.Fatalf("verify event seq %d not after %d", v.Seq, a4.Seq)
	}
	err := h.with(l, func(tx store.EntityTx) error {
		return tx.AppendEvent(&store.Event{Tenant: "t", Entity: b, Key: kb, Kind: store.EventObserved,
			Origin: store.OriginVerify, Payload: canon(t, `{}`)})
	})
	wantErr(t, "append for another entity under a lease", err, errAny)
	noErr(t, "release", h.s.ReleaseEntity(h.ctx, l, time.Time{}))
	h.claimOne("w", longTTL, a)

	err = h.intake(func(tx store.IntakeTx) error {
		return tx.AppendEvent(&store.Event{Tenant: "t", Entity: h.ids.New(), Key: ka, Kind: store.EventObserved,
			Origin: store.OriginPoll, Payload: canon(t, `{}`)})
	})
	wantErr(t, "append for unknown entity", err, store.ErrNotFound)
}

// SaveEntity is a compare-and-set on Version.
func testSaveEntityCAS(h *harness) {
	t := h.t
	id := h.newEntity("t")
	h.observed("t", id, key("crm", "company", "1"), 1, `{}`)
	l := h.claimOne("w", longTTL, id)
	snap := h.snapshot(l)
	e := snap.Entity
	if e.ID != id || e.Tenant != "t" || e.Type != "client" || e.Pipeline != "p" || e.State != store.EntityActive ||
		e.SchemaVersion != 1 || e.MappingVersion != 1 || e.AppliedSeq != 0 || e.CreatedAt.IsZero() {
		t.Fatalf("created entity = %+v", e)
	}
	v0 := e.Version
	mod := time.Date(2026, 1, 4, 10, 0, 0, 250000000, time.UTC)
	e.Fields = map[string]json.RawMessage{"name": canon(t, `"Acme <EU>"`), "balance": canon(t, `"12.50"`),
		"n": canon(t, `42`), "ok": canon(t, `true`)}
	e.Meta = map[string]store.FieldMeta{"name": {Source: "crm", Version: 7, ModifiedAt: mod}}
	e.AppliedSeq, e.MappingVersion, e.SchemaVersion, e.State = 1, 2, 3, store.EntityDeleted
	stale := *e
	h.mustWith(l, func(tx store.EntityTx) error { return tx.SaveEntity(e) })
	if e.Version != v0+1 {
		t.Fatalf("version after save = %d, want %d", e.Version, v0+1)
	}
	err := h.with(l, func(tx store.EntityTx) error { return tx.SaveEntity(&stale) })
	wantErr(t, "stale save", err, store.ErrStale)
	got := h.snapshot(l).Entity
	if got.Version != v0+1 || got.AppliedSeq != 1 || got.MappingVersion != 2 || got.SchemaVersion != 3 ||
		got.State != store.EntityDeleted || len(got.Fields) != 4 || !jsonEq(got.Fields["name"], e.Fields["name"]) ||
		!jsonEq(got.Fields["balance"], e.Fields["balance"]) || !jsonEq(got.Fields["n"], e.Fields["n"]) ||
		got.Meta["name"].Source != "crm" || got.Meta["name"].Version != 7 || !got.Meta["name"].ModifiedAt.Equal(mod) {
		t.Fatalf("saved entity = %+v", got)
	}
	err = h.with(l, func(tx store.EntityTx) error {
		return tx.SaveEntity(&store.Entity{ID: h.ids.New(), Tenant: "t", Type: "client", Pipeline: "p"})
	})
	wantErr(t, "save unknown entity", err, store.ErrNotFound)
}

// intentFor builds an intent of the lease's entity. It must not touch the
// store (it is called inside transactions, and the in-memory store
// serializes everything on one lock), so NextAttemptAt is the last probed
// store time.
func intentFor(h *harness, l store.Lease, conn, obj string, kind store.IntentKind, seq int64, state store.IntentState) *store.Intent {
	return &store.Intent{ID: h.ids.New(), Tenant: "t", Entity: l.Entity, Connection: conn, ObjectType: obj, Kind: kind,
		LaneSeq: seq, State: state, NextAttemptAt: h.lastNow, Fence: l.Fence,
		Patch: []store.PatchOp{{Path: "DisplayName", Value: canon(h.t, `"Acme"`)}}, Fields: []string{"name"}}
}

// TransitionIntent is a compare-and-set on the stored state and writes
// every mutable field.
func testIntentCAS(h *harness) {
	t := h.t
	id := h.newEntity("t")
	h.observed("t", id, key("crm", "company", "1"), 1, `{}`)
	l := h.claimOne("w", longTTL, id)
	now := h.now()
	in := intentFor(h, l, "books", "Customer", store.IntentCreate, 1, store.IntentPlanned)
	in.Base = []store.PatchOp{{Path: "DisplayName", Value: canon(t, `null`)}}
	in.Identity = store.IdentitySpec{MarkerPath: "PrivateNote", Keys: []store.KeyValue{{Path: "DisplayName",
		Value: canon(t, `"Acme"`)}}}
	in.Scope = map[string]string{"realm": "123"}
	in.BaseVersion, in.DeleteAction = 4, "deactivate"
	h.mustWith(l, func(tx store.EntityTx) error { return tx.InsertIntent(in) })

	sending := *in
	sending.State, sending.Attempts, sending.SentAt, sending.LastClass = store.IntentSending, 1, now, "uncertain"
	sending.NextAttemptAt = now.Add(time.Minute)
	h.mustWith(l, func(tx store.EntityTx) error { return tx.TransitionIntent(&sending, store.IntentPlanned) })
	err := h.with(l, func(tx store.EntityTx) error { return tx.TransitionIntent(&sending, store.IntentPlanned) })
	wantErr(t, "CAS from wrong state", err, store.ErrStale)
	ghost := sending
	ghost.ID = h.ids.New()
	err = h.with(l, func(tx store.EntityTx) error { return tx.TransitionIntent(&ghost, store.IntentPlanned) })
	wantErr(t, "transition unknown intent", err, store.ErrNotFound)

	snap := h.snapshot(l)
	if len(snap.Intents) != 1 {
		t.Fatalf("intents = %+v", snap.Intents)
	}
	got := snap.Intents[0]
	if got.ID != in.ID || got.State != store.IntentSending || got.Attempts != 1 || !got.SentAt.Equal(now) ||
		!got.NextAttemptAt.Equal(now.Add(time.Minute)) || got.LastClass != "uncertain" || got.Fence != l.Fence ||
		got.Kind != store.IntentCreate || got.LaneSeq != 1 || got.BaseVersion != 4 || got.DeleteAction != "deactivate" ||
		got.Scope["realm"] != "123" || got.Identity.MarkerPath != "PrivateNote" || len(got.Identity.Keys) != 1 ||
		!jsonEq(got.Identity.Keys[0].Value, canon(t, `"Acme"`)) || len(got.Patch) != 1 ||
		!jsonEq(got.Patch[0].Value, canon(t, `"Acme"`)) || len(got.Base) != 1 || !jsonEq(got.Base[0].Value, canon(t, `null`)) ||
		!slices.Equal(got.Fields, []string{"name"}) || got.CreatedAt.IsZero() {
		t.Fatalf("transitioned intent = %+v", got)
	}

	applied := *got
	applied.State, applied.ResultExternalID, applied.ResultVersion, applied.ExternalID = store.IntentApplied, "58", 0, "58"
	h.mustWith(l, func(tx store.EntityTx) error { return tx.TransitionIntent(&applied, store.IntentSending) })
	snap = h.snapshot(l)
	if len(snap.Intents) != 1 || snap.Intents[0].State != store.IntentApplied || snap.Intents[0].ResultExternalID != "58" ||
		snap.Intents[0].SettledAt.IsZero() {
		t.Fatalf("applied create (latest create stays in the snapshot, settled time stamped) = %+v", snap.Intents)
	}
}

// Storage-level invariants: one non-superseded create per lane, unique lane
// order and intent id, one open conflict per field, unique entity id. A
// violation is ErrDuplicate and leaves the transaction usable.
func testUniqueness(h *harness) {
	t := h.t
	id := h.newEntity("t")
	h.observed("t", id, key("crm", "company", "1"), 1, `{}`)
	l := h.claimOne("w", longTTL, id)
	c1 := intentFor(h, l, "books", "Customer", store.IntentCreate, 1, store.IntentPlanned)
	u2 := intentFor(h, l, "books", "Customer", store.IntentUpdate, 2, store.IntentPlanned)
	h.mustWith(l, func(tx store.EntityTx) error {
		noErr(t, "first create", tx.InsertIntent(c1))
		wantErr(t, "second create in lane", tx.InsertIntent(intentFor(h, l, "books", "Customer", store.IntentCreate, 2,
			store.IntentPlanned)), store.ErrDuplicate)
		noErr(t, "update after rejected create", tx.InsertIntent(u2))
		wantErr(t, "same lane seq", tx.InsertIntent(intentFor(h, l, "books", "Customer", store.IntentUpdate, 2,
			store.IntentPlanned)), store.ErrDuplicate)
		dup := *u2
		dup.LaneSeq = 9
		wantErr(t, "same intent id", tx.InsertIntent(&dup), store.ErrDuplicate)
		noErr(t, "create in another lane", tx.InsertIntent(intentFor(h, l, "tasks", "task", store.IntentCreate, 1,
			store.IntentPlanned)))
		// A superseded create frees the lane for a new create; the old one
		// cannot be revived while the new one exists.
		sup := *c1
		sup.State = store.IntentSuperseded
		noErr(t, "supersede create", tx.TransitionIntent(&sup, store.IntentPlanned))
		noErr(t, "create after supersede", tx.InsertIntent(intentFor(h, l, "books", "Customer", store.IntentCreate, 3,
			store.IntentPlanned)))
		revive := sup
		revive.State = store.IntentPlanned
		wantErr(t, "revive superseded create", tx.TransitionIntent(&revive, store.IntentSuperseded), store.ErrDuplicate)
		noErr(t, "update after rejected revive", tx.InsertIntent(intentFor(h, l, "books", "Customer", store.IntentUpdate,
			4, store.IntentPlanned)))
		return nil
	})
	snap := h.snapshot(l)
	if snap.MaxLaneSeq[store.LaneKey{Entity: id, Connection: "books", ObjectType: "Customer"}] != 4 ||
		snap.MaxLaneSeq[store.LaneKey{Entity: id, Connection: "tasks", ObjectType: "task"}] != 1 {
		t.Fatalf("max lane seq = %v", snap.MaxLaneSeq)
	}
	var creates int
	for _, in := range snap.Intents {
		if in.Kind == store.IntentCreate && in.State != store.IntentSuperseded && in.Connection == "books" {
			creates++
		}
	}
	if creates != 1 {
		t.Fatalf("non-superseded creates in lane = %d, want 1: %+v", creates, snap.Intents)
	}

	// Conflicts.
	k1, k2 := h.ids.New(), h.ids.New()
	conflict := func(cid uuid.UUID, state store.ConflictState) *store.Conflict {
		return &store.Conflict{ID: cid, Tenant: "t", Entity: id, Field: "name", State: state,
			Base: canon(t, `"Acme"`), Candidates: []store.ConflictCandidate{
				{Source: "crm", Value: canon(t, `"Acme Ltd"`), Version: 3},
				{Source: "books", Value: canon(t, `"ACME"`), Version: 9}}}
	}
	h.mustWith(l, func(tx store.EntityTx) error {
		noErr(t, "open conflict", tx.SaveConflict(conflict(k1, store.ConflictOpen)))
		wantErr(t, "second open conflict on field", tx.SaveConflict(conflict(k2, store.ConflictOpen)), store.ErrDuplicate)
		upd := conflict(k1, store.ConflictOpen)
		upd.Candidates[1].Value = canon(t, `"ACME Inc"`)
		noErr(t, "update open conflict", tx.SaveConflict(upd))
		return nil
	})
	snap = h.snapshot(l)
	if len(snap.Conflicts) != 1 || snap.Conflicts[0].ID != k1 || !jsonEq(snap.Conflicts[0].Candidates[1].Value, canon(t, `"ACME Inc"`)) ||
		snap.Conflicts[0].OpenedAt.IsZero() {
		t.Fatalf("conflicts = %+v", snap.Conflicts)
	}
	resolvedAt := h.now()
	h.mustWith(l, func(tx store.EntityTx) error {
		res := conflict(k1, store.ConflictResolved)
		res.ResolvedBy, res.ResolvedAt, res.Resolution = "ops", resolvedAt, canon(t, `{"take_from":"crm"}`)
		noErr(t, "resolve", tx.SaveConflict(res))
		return tx.SaveConflict(conflict(k2, store.ConflictOpen))
	})
	snap = h.snapshot(l)
	if len(snap.Conflicts) != 1 || snap.Conflicts[0].ID != k2 {
		t.Fatalf("open conflicts after resolve = %+v", snap.Conflicts)
	}

	err := h.intake(func(tx store.IntakeTx) error {
		return tx.CreateEntity(&store.Entity{ID: id, Tenant: "t", Type: "client", Pipeline: "p"})
	})
	wantErr(t, "duplicate entity id", err, store.ErrDuplicate)
}

// InsertLink: fresh insert returns (nil, nil); the same key on the same
// entity returns the existing link without error; a key linked elsewhere
// or a second record in the member returns the existing link and
// ErrIdentityConflict. The transaction stays usable.
func testInsertLink(h *harness) {
	t := h.t
	a, b := h.newEntity("t"), h.newEntity("t")
	k1, k2, k3 := key("crm", "company", "1"), key("crm", "company", "2"), key("books", "Customer", "1")
	mod := time.Date(2026, 1, 5, 7, 0, 0, 0, time.UTC)
	la := &store.Link{Key: k1, Entity: a, Tenant: "t", ShadowVersion: 5, ShadowModifiedAt: mod, Origin: store.LinkObserved,
		Shadow: store.Shadow{
			"properties.name":   {Value: canon(t, `"Acme"`), Written: canon(t, `" Acme "`)},
			"properties.domain": {Value: canon(t, `null`)},
			"properties.tags":   {Value: canon(t, `{"b":[1,2],"a":"x&y"}`)},
		}}
	h.mustIntake(func(tx store.IntakeTx) error {
		ex, err := tx.InsertLink(la)
		if err != nil || ex != nil {
			t.Fatalf("fresh insert = %+v, %v", ex, err)
		}
		ex, err = tx.InsertLink(&store.Link{Key: k1, Entity: a, Tenant: "t", Shadow: store.Shadow{}})
		if err != nil || ex == nil || ex.Entity != a || ex.ShadowVersion != 5 {
			t.Fatalf("same key, same entity = %+v, %v", ex, err)
		}
		ex, err = tx.InsertLink(&store.Link{Key: k1, Entity: b, Tenant: "t", Shadow: store.Shadow{}})
		wantErr(t, "key linked to another entity", err, store.ErrIdentityConflict)
		if ex == nil || ex.Entity != a || ex.Key != k1 {
			t.Fatalf("existing link on key collision = %+v", ex)
		}
		ex, err = tx.InsertLink(&store.Link{Key: k2, Entity: a, Tenant: "t", Shadow: store.Shadow{}})
		wantErr(t, "second record in member", err, store.ErrIdentityConflict)
		if ex == nil || ex.Key != k1 || ex.Entity != a {
			t.Fatalf("existing link on member collision = %+v", ex)
		}
		ex, err = tx.InsertLink(&store.Link{Key: k3, Entity: a, Tenant: "t", Shadow: store.Shadow{}, Origin: store.LinkCreated})
		if err != nil || ex != nil {
			t.Fatalf("link in another member = %+v, %v", ex, err)
		}
		return nil
	})
	h.mustIntake(func(tx store.IntakeTx) error {
		got, err := tx.LinkByRecord(k1)
		if err != nil || got == nil {
			t.Fatalf("link k1 = %+v, %v", got, err)
		}
		if got.Entity != a || got.Tenant != "t" || got.ShadowVersion != 5 || !got.ShadowModifiedAt.Equal(mod) ||
			got.Origin != store.LinkObserved || got.Deleted || len(got.Shadow) != 3 || got.CreatedAt.IsZero() {
			t.Fatalf("link k1 = %+v", got)
		}
		for p, f := range la.Shadow {
			g := got.Shadow[p]
			if !jsonEq(g.Value, f.Value) || !jsonEq(g.Written, f.Written) {
				t.Fatalf("shadow %s = {%s %s}, want {%s %s}", p, g.Value, g.Written, f.Value, f.Written)
			}
		}
		if got.Shadow["properties.domain"].Written != nil {
			t.Fatalf("absent Written became %q", got.Shadow["properties.domain"].Written)
		}
		if lk, _ := tx.LinkByRecord(k2); lk != nil {
			t.Fatalf("rejected link persisted: %+v", lk)
		}
		for _, c := range []struct {
			e    store.EntityID
			conn string
			obj  string
			want bool
		}{{a, "crm", "company", true}, {a, "books", "Customer", true}, {b, "crm", "company", false}, {a, "tasks", "task", false}} {
			if ok, err := tx.HasLink(c.e, c.conn, c.obj); err != nil || ok != c.want {
				t.Fatalf("HasLink(%s,%s,%s) = %v, %v", c.e, c.conn, c.obj, ok, err)
			}
		}
		return nil
	})

	// EntityTx: same collision semantics; SaveLink updates shadow and
	// tombstone but keeps origin and creation time.
	h.observed("t", b, key("crm", "company", "9"), 1, `{}`)
	l := h.claimOne("w", longTTL, b)
	h.mustWith(l, func(tx store.EntityTx) error {
		ex, err := tx.InsertLink(&store.Link{Key: k1, Entity: b, Tenant: "t", Shadow: store.Shadow{}})
		wantErr(t, "entity tx key collision", err, store.ErrIdentityConflict)
		if ex == nil || ex.Entity != a {
			t.Fatalf("entity tx existing = %+v", ex)
		}
		if ex, err := tx.InsertLink(&store.Link{Key: k2, Entity: b, Tenant: "t", Shadow: store.Shadow{},
			Origin: store.LinkCreated}); err != nil || ex != nil {
			t.Fatalf("entity tx fresh link = %+v, %v", ex, err)
		}
		cur, err := tx.LinkByRecord(k2)
		if err != nil || cur == nil {
			t.Fatalf("link k2 = %+v, %v", cur, err)
		}
		cur.Shadow = store.Shadow{"properties.name": {Value: canon(t, `"B"`)}}
		cur.ShadowVersion, cur.Deleted, cur.Origin = 11, true, store.LinkOperator
		if err := tx.SaveLink(cur); err != nil {
			return err
		}
		wantErr(t, "save unknown link", tx.SaveLink(&store.Link{Key: key("crm", "company", "404"), Entity: b,
			Shadow: store.Shadow{}}), store.ErrNotFound)
		return nil
	})
	snap := h.snapshot(l)
	if len(snap.Links) != 1 || snap.Links[0].Key != k2 || !snap.Links[0].Deleted || snap.Links[0].ShadowVersion != 11 ||
		snap.Links[0].Origin != store.LinkCreated || !jsonEq(snap.Links[0].Shadow["properties.name"].Value, canon(t, `"B"`)) {
		t.Fatalf("saved link = %+v", snap.Links)
	}
}

// Snapshot: entity, links in key order, every non-terminal intent plus the
// latest create and latest FAILED intent per lane (ordered by lane, then
// LaneSeq), MaxLaneSeq over all intents, open conflicts by field.
func testSnapshotShape(h *harness) {
	t := h.t
	id := h.newEntity("t")
	h.mustIntake(func(tx store.IntakeTx) error {
		for _, k := range []store.RecordKey{key("tasks", "task", "x"), key("crm", "company", "1"), key("books", "Customer", "7")} {
			if _, err := tx.InsertLink(&store.Link{Key: k, Entity: id, Tenant: "t", Shadow: store.Shadow{}}); err != nil {
				return err
			}
		}
		return nil
	})
	h.observed("t", id, key("crm", "company", "1"), 1, `{}`)
	l := h.claimOne("w", longTTL, id)
	A := func(kind store.IntentKind, seq int64, st store.IntentState) *store.Intent {
		return intentFor(h, l, "books", "Customer", kind, seq, st)
	}
	B := func(kind store.IntentKind, seq int64, st store.IntentState) *store.Intent {
		return intentFor(h, l, "tasks", "task", kind, seq, st)
	}
	createA := A(store.IntentCreate, 1, store.IntentApplied)
	failed2 := A(store.IntentUpdate, 2, store.IntentFailed)
	super3 := A(store.IntentUpdate, 3, store.IntentSuperseded)
	failed4 := A(store.IntentUpdate, 4, store.IntentFailed)
	applied5 := A(store.IntentUpdate, 5, store.IntentApplied)
	unknown6 := A(store.IntentUpdate, 6, store.IntentUnknown)
	planned7 := A(store.IntentUpdate, 7, store.IntentPlanned)
	superB := B(store.IntentUpdate, 9, store.IntentSuperseded)
	supCreateB := B(store.IntentCreate, 2, store.IntentSuperseded)
	h.mustWith(l, func(tx store.EntityTx) error {
		for _, in := range []*store.Intent{planned7, createA, failed2, super3, unknown6, failed4, applied5, superB, supCreateB} {
			if err := tx.InsertIntent(in); err != nil {
				return err
			}
		}
		for _, f := range []string{"zeta", "alpha"} {
			if err := tx.SaveConflict(&store.Conflict{ID: h.ids.New(), Tenant: "t", Entity: id, Field: f,
				State: store.ConflictOpen, Candidates: []store.ConflictCandidate{}}); err != nil {
				return err
			}
		}
		return tx.SaveConflict(&store.Conflict{ID: h.ids.New(), Tenant: "t", Entity: id, Field: "mid",
			State: store.ConflictResolved, Candidates: []store.ConflictCandidate{}})
	})
	snap := h.snapshot(l)
	var keys []string
	for _, lk := range snap.Links {
		keys = append(keys, lk.Key.String())
	}
	if !slices.Equal(keys, []string{"books/Customer/7", "crm/company/1", "tasks/task/x"}) {
		t.Fatalf("links = %v", keys)
	}
	var got []uuid.UUID
	for _, in := range snap.Intents {
		got = append(got, in.ID)
	}
	want := []uuid.UUID{createA.ID, failed4.ID, unknown6.ID, planned7.ID, supCreateB.ID}
	if !slices.Equal(got, want) {
		t.Fatalf("snapshot intents:\n got %v\nwant %v (create, latest failed, unknown, planned; lane B latest create)", got, want)
	}
	if snap.MaxLaneSeq[store.LaneKey{Entity: id, Connection: "books", ObjectType: "Customer"}] != 7 ||
		snap.MaxLaneSeq[store.LaneKey{Entity: id, Connection: "tasks", ObjectType: "task"}] != 9 || len(snap.MaxLaneSeq) != 2 {
		t.Fatalf("MaxLaneSeq = %v", snap.MaxLaneSeq)
	}
	if len(snap.Conflicts) != 2 || snap.Conflicts[0].Field != "alpha" || snap.Conflicts[1].Field != "zeta" {
		t.Fatalf("open conflicts = %+v", snap.Conflicts)
	}
}

// Inbox de-duplicates per connection.
func testInbox(h *harness) {
	t := h.t
	h.mustIntake(func(tx store.IntakeTx) error {
		for _, c := range []struct {
			conn, key string
			fresh     bool
		}{{"crm", "e1", true}, {"crm", "e1", false}, {"crm", "e2", true}, {"books", "e1", true}} {
			got, err := tx.InsertInbox(c.conn, c.key)
			if err != nil || got != c.fresh {
				t.Fatalf("InsertInbox(%s,%s) = %v, %v, want %v", c.conn, c.key, got, err, c.fresh)
			}
		}
		return nil
	})
	h.mustIntake(func(tx store.IntakeTx) error {
		if fresh, err := tx.InsertInbox("crm", "e1"); err != nil || fresh {
			t.Fatalf("committed inbox entry not deduplicated: %v, %v", fresh, err)
		}
		return nil
	})
}

// Unmatched records are upserted per record key and cleared.
func testUnmatched(h *harness) {
	t := h.t
	e1, e2 := h.newEntity("t"), h.newEntity("t")
	k := key("books", "Customer", "3")
	h.mustIntake(func(tx store.IntakeTx) error {
		return tx.RecordUnmatched(&store.Unmatched{Key: k, Tenant: "t", Pipeline: "p", Reason: store.UnmatchedAmbiguous,
			Detail: "2 candidates", Candidates: []store.EntityID{e1, e2}, Version: 4, Payload: canon(t, `{"DisplayName":"A"}`)})
	})
	h.mustIntake(func(tx store.IntakeTx) error {
		return tx.RecordUnmatched(&store.Unmatched{Key: k, Tenant: "t", Pipeline: "p", Reason: store.UnmatchedNoOrigin,
			Version: 5, Payload: canon(t, `{"DisplayName":"B"}`)})
	})
	h.mustIntake(func(tx store.IntakeTx) error {
		return tx.RecordUnmatched(&store.Unmatched{Key: key("books", "Customer", "4"), Tenant: "t", Pipeline: "p",
			Reason: store.UnmatchedOutOfScope, Version: 1, Payload: canon(t, `{}`)})
	})
	if h.ins.unmatched != nil {
		us := h.ins.unmatched(t)
		if len(us) != 2 || us[0].Key != k || us[0].Reason != store.UnmatchedNoOrigin || us[0].Version != 5 ||
			len(us[0].Candidates) != 0 || !jsonEq(us[0].Payload, canon(t, `{"DisplayName":"B"}`)) || us[0].ObservedAt.IsZero() {
			t.Fatalf("unmatched = %+v", us)
		}
	}
	h.mustIntake(func(tx store.IntakeTx) error {
		if err := tx.ClearUnmatched(k); err != nil {
			return err
		}
		return tx.ClearUnmatched(key("books", "Customer", "404"))
	})
	if h.ins.unmatched == nil {
		t.Log("subject exposes no unmatched inspection; contents not checked")
		return
	}
	if us := h.ins.unmatched(t); len(us) != 1 || us[0].Key.ExternalID != "4" {
		t.Fatalf("unmatched after clear = %+v", us)
	}
}

// PutMatchKeys replaces an entity's natural keys; FindByMatchKey is scoped
// by tenant and type and returns ids in order.
func testMatchKeys(h *harness) {
	t := h.t
	a, b, c := h.newEntity("t"), h.newEntity("t"), h.newEntity("t2")
	h.mustIntake(func(tx store.IntakeTx) error {
		if err := tx.LockMatchKeys("t", "client", []store.MatchKeyValue{{Key: "name", Value: "A"},
			{Key: "domain", Value: "a.com"}, {Key: "name", Value: "A"}}); err != nil {
			return err
		}
		if err := tx.PutMatchKeys(a, "t", "client", []store.MatchKeyValue{{Key: "domain", Value: "a.com"},
			{Key: "name", Value: "A"}}); err != nil {
			return err
		}
		if err := tx.PutMatchKeys(b, "t", "client", []store.MatchKeyValue{{Key: "domain", Value: "a.com"}}); err != nil {
			return err
		}
		return tx.PutMatchKeys(c, "t2", "client", []store.MatchKeyValue{{Key: "domain", Value: "a.com"}})
	})
	find := func(tenant, typ, k, v string) []store.EntityID {
		var out []store.EntityID
		h.mustIntake(func(tx store.IntakeTx) error {
			var err error
			out, err = tx.FindByMatchKey(tenant, typ, store.MatchKeyValue{Key: k, Value: v})
			return err
		})
		return out
	}
	ab := []store.EntityID{a, b}
	slices.SortFunc(ab, func(x, y store.EntityID) int {
		return compareStrings(x.String(), y.String())
	})
	if got := find("t", "client", "domain", "a.com"); !slices.Equal(got, ab) {
		t.Fatalf("domain a.com = %v, want %v", got, ab)
	}
	if got := find("t", "client", "name", "A"); !slices.Equal(got, []store.EntityID{a}) {
		t.Fatalf("name A = %v", got)
	}
	if got := find("t2", "client", "domain", "a.com"); !slices.Equal(got, []store.EntityID{c}) {
		t.Fatalf("tenant isolation: %v", got)
	}
	if got := find("t", "project", "domain", "a.com"); len(got) != 0 {
		t.Fatalf("type isolation: %v", got)
	}
	h.mustIntake(func(tx store.IntakeTx) error {
		return tx.PutMatchKeys(a, "t", "client", []store.MatchKeyValue{{Key: "domain", Value: "b.com"}})
	})
	if got := find("t", "client", "domain", "a.com"); !slices.Equal(got, []store.EntityID{b}) {
		t.Fatalf("replaced keys still found: %v", got)
	}
	if got := find("t", "client", "name", "A"); len(got) != 0 {
		t.Fatalf("dropped key still found: %v", got)
	}
	if got := find("t", "client", "domain", "b.com"); !slices.Equal(got, []store.EntityID{a}) {
		t.Fatalf("new key = %v", got)
	}
	// EntityTx.PutMatchKeys (the reducer's path) behaves the same.
	h.observed("t", a, key("crm", "company", "a"), 1, `{}`)
	l := h.claimOne("w", longTTL, a)
	h.mustWith(l, func(tx store.EntityTx) error { return tx.PutMatchKeys(a, "t", "client", nil) })
	if got := find("t", "client", "domain", "b.com"); len(got) != 0 {
		t.Fatalf("cleared keys still found: %v", got)
	}
}

func compareStrings(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// InflightCreates counts creates in SENDING or UNKNOWN for one member.
func testInflightCreates(h *harness) {
	t := h.t
	count := func(conn, obj string) int {
		var n int
		h.mustIntake(func(tx store.IntakeTx) error {
			var err error
			n, err = tx.InflightCreates(conn, obj)
			return err
		})
		return n
	}
	states := []store.IntentState{store.IntentPlanned, store.IntentSending, store.IntentUnknown, store.IntentApplied,
		store.IntentFailed, store.IntentSuperseded}
	for i, st := range states {
		id := h.newEntity("t")
		h.observed("t", id, key("crm", "company", string(rune('a'+i))), 1, `{}`)
		l := h.claimOne("w", longTTL, id)
		h.mustWith(l, func(tx store.EntityTx) error {
			if err := tx.InsertIntent(intentFor(h, l, "books", "Customer", store.IntentCreate, 1, st)); err != nil {
				return err
			}
			return tx.InsertIntent(intentFor(h, l, "books", "Customer", store.IntentUpdate, 2, store.IntentSending))
		})
		noErr(t, "release", h.s.ReleaseEntity(h.ctx, l, time.Time{}))
	}
	id := h.newEntity("t")
	h.observed("t", id, key("crm", "company", "z"), 1, `{}`)
	l := h.claimOne("w", longTTL, id)
	h.mustWith(l, func(tx store.EntityTx) error {
		return tx.InsertIntent(intentFor(h, l, "tasks", "task", store.IntentCreate, 1, store.IntentUnknown))
	})
	if n := count("books", "Customer"); n != 2 {
		t.Fatalf("inflight creates books/Customer = %d, want 2 (sending + unknown)", n)
	}
	if n := count("tasks", "task"); n != 1 {
		t.Fatalf("inflight creates tasks/task = %d, want 1", n)
	}
	if n := count("crm", "company"); n != 0 {
		t.Fatalf("inflight creates crm/company = %d", n)
	}
}

// LatestEvent returns the record's highest-Seq observed or deleted event.
func testLatestEvent(h *harness) {
	t := h.t
	id := h.newEntity("t")
	k, other := key("crm", "company", "1"), key("crm", "company", "2")
	latest := func(k store.RecordKey) *store.Event {
		var ev *store.Event
		h.mustIntake(func(tx store.IntakeTx) error {
			var err error
			ev, err = tx.LatestEvent(k)
			return err
		})
		return ev
	}
	if ev := latest(k); ev != nil {
		t.Fatalf("latest of empty log = %+v", ev)
	}
	h.observed("t", id, k, 5, `{"v":5}`)
	e7 := h.observed("t", id, k, 7, `{"v":7}`)
	h.observed("t", id, other, 9, `{"v":9}`)
	h.mustIntake(func(tx store.IntakeTx) error {
		return tx.AppendEvent(&store.Event{Tenant: "t", Entity: id, Key: k, Kind: store.EventResolution,
			Origin: store.OriginOperator, Payload: canon(t, `{"field":"name"}`)})
	})
	ev := latest(k)
	if ev == nil || ev.Seq != e7.Seq || ev.Version != 7 || !jsonEq(ev.Payload, canon(t, `{"v":7}`)) {
		t.Fatalf("latest = %+v, want seq %d (resolution events ignored)", ev, e7.Seq)
	}
	var del store.Event
	h.mustIntake(func(tx store.IntakeTx) error {
		del = store.Event{Tenant: "t", Entity: id, Key: k, Kind: store.EventDeleted, Origin: store.OriginWebhook, Version: 3}
		return tx.AppendEvent(&del)
	})
	if ev := latest(k); ev == nil || ev.Seq != del.Seq || ev.Kind != store.EventDeleted {
		t.Fatalf("latest after delete = %+v (highest seq wins, not highest version)", ev)
	}
}

// Reconciliation bookkeeping and link scanning.
func testReconcile(h *harness) {
	t := h.t
	ctx := h.ctx
	id := h.newEntity("t")
	h.mustIntake(func(tx store.IntakeTx) error {
		for _, x := range []string{"03", "01", "05"} {
			e := id
			if x != "01" {
				e = h.ids.New()
				if err := tx.CreateEntity(&store.Entity{ID: e, Tenant: "t", Type: "client", Pipeline: "p"}); err != nil {
					return err
				}
			}
			if _, err := tx.InsertLink(&store.Link{Key: key("books", "Customer", x), Entity: e, Tenant: "t",
				Shadow: store.Shadow{}}); err != nil {
				return err
			}
		}
		_, err := tx.InsertLink(&store.Link{Key: key("crm", "company", "02"), Entity: id, Tenant: "t", Shadow: store.Shadow{}})
		return err
	})
	ids := func(ls []*store.Link) []string {
		var out []string
		for _, l := range ls {
			out = append(out, l.Key.ExternalID)
		}
		return out
	}
	page, err := h.s.ScanLinks(ctx, "books", "Customer", "", 2)
	noErr(t, "scan", err)
	if got := ids(page); !slices.Equal(got, []string{"01", "03"}) {
		t.Fatalf("first page = %v", got)
	}
	page, err = h.s.ScanLinks(ctx, "books", "Customer", "03", 2)
	noErr(t, "scan", err)
	if got := ids(page); !slices.Equal(got, []string{"05"}) {
		t.Fatalf("second page = %v", got)
	}
	page, err = h.s.ScanLinks(ctx, "books", "Customer", "", 0)
	noErr(t, "scan unlimited", err)
	if len(page) != 3 {
		t.Fatalf("unlimited scan = %v", ids(page))
	}

	run := &store.ReconcileRun{Tenant: "t", Connection: "books", ObjectType: "Customer"}
	noErr(t, "start run", h.s.StartReconcileRun(ctx, run))
	if run.ID == uuid.Nil || run.State != "running" || run.StartedAt.IsZero() {
		t.Fatalf("started run = %+v", run)
	}
	items := []store.DriftItem{
		{RunID: run.ID, Key: key("books", "Customer", "01"), Entity: ptr(id), Kind: store.DriftField,
			Paths: []string{"DisplayName", "Balance"}, Repaired: true},
		{RunID: run.ID, Key: key("books", "Customer", "09"), Kind: store.DriftUnlinked},
	}
	noErr(t, "record drift", h.s.RecordDrift(ctx, items))
	wantErr(t, "drift for unknown run", h.s.RecordDrift(ctx, []store.DriftItem{{RunID: h.ids.New(),
		Key: key("books", "Customer", "1"), Kind: store.DriftUnlinked}}), store.ErrNotFound)
	run.Scanned, run.InSync, run.Drifted, run.Unlinked, run.Repaired = 3, 1, 1, 1, 1
	noErr(t, "finish run", h.s.FinishReconcileRun(ctx, run))
	if run.State != "done" || run.FinishedAt.IsZero() {
		t.Fatalf("finished run = %+v", run)
	}
	wantErr(t, "finish unknown run", h.s.FinishReconcileRun(ctx, &store.ReconcileRun{ID: h.ids.New()}), store.ErrNotFound)
	failed := &store.ReconcileRun{Tenant: "t", Connection: "books", ObjectType: "Customer"}
	noErr(t, "start second run", h.s.StartReconcileRun(ctx, failed))
	failed.Error = "list: 503"
	noErr(t, "finish failed run", h.s.FinishReconcileRun(ctx, failed))
	if failed.State != "failed" {
		t.Fatalf("run finished with an error has state %q", failed.State)
	}

	if h.ins.drift != nil {
		ds := h.ins.drift(t, run.ID)
		if len(ds) != 2 {
			t.Fatalf("drift items = %+v", ds)
		}
		slices.SortFunc(ds, func(a, b store.DriftItem) int { return compareStrings(a.Key.ExternalID, b.Key.ExternalID) })
		if ds[0].Entity == nil || *ds[0].Entity != id || ds[0].Kind != store.DriftField ||
			!slices.Equal(ds[0].Paths, []string{"DisplayName", "Balance"}) || !ds[0].Repaired ||
			ds[1].Entity != nil || ds[1].Kind != store.DriftUnlinked {
			t.Fatalf("drift items = %+v", ds)
		}
	}
	if h.ins.runs != nil {
		var got *store.ReconcileRun
		for _, r := range h.ins.runs(t) {
			if r.ID == run.ID {
				got = r
			}
		}
		if got == nil || got.State != "done" || got.Scanned != 3 || got.InSync != 1 || got.Drifted != 1 ||
			got.Unlinked != 1 || got.Repaired != 1 || got.FinishedAt.IsZero() {
			t.Fatalf("stored run = %+v", got)
		}
	}
}

// EntityTx helpers: dead letters get ids, fetches are enqueued, links read.
func testEntityTxHelpers(h *harness) {
	t := h.t
	id := h.newEntity("t")
	k := key("crm", "company", "1")
	h.mustIntake(func(tx store.IntakeTx) error {
		_, err := tx.InsertLink(&store.Link{Key: k, Entity: id, Tenant: "t", Shadow: store.Shadow{}})
		return err
	})
	h.observed("t", id, k, 1, `{}`)
	l := h.claimOne("w", longTTL, id)
	if l2 := func() store.Lease {
		var got store.Lease
		h.mustWith(l, func(tx store.EntityTx) error { got = tx.Lease(); return nil })
		return got
	}(); l2 != l {
		t.Fatalf("tx.Lease() = %+v, want %+v", l2, l)
	}
	d := &store.DeadLetter{Tenant: "t", Kind: store.DeadIntent, Ref: h.ids.New().String(), Entity: ptr(id),
		Connection: "books", Class: "rejected", Message: "400 Duplicate Name Exists Error"}
	h.mustWith(l, func(tx store.EntityTx) error {
		lk, err := tx.LinkByRecord(k)
		if err != nil || lk == nil || lk.Entity != id {
			t.Fatalf("LinkByRecord = %+v, %v", lk, err)
		}
		if lk, err := tx.LinkByRecord(key("crm", "company", "404")); err != nil || lk != nil {
			t.Fatalf("LinkByRecord missing = %+v, %v", lk, err)
		}
		if err := tx.DeadLetter(d); err != nil {
			return err
		}
		return tx.EnqueueFetch(key("books", "Customer", "58"), "t", time.Time{}, "verify")
	})
	if d.ID == uuid.Nil {
		t.Fatal("dead letter id not assigned")
	}
	fs := h.claimFetches("f", longTTL)
	if len(fs) != 1 || fs[0].Key != key("books", "Customer", "58") || fs[0].Reason != "verify" || fs[0].HintDeleted {
		t.Fatalf("fetch enqueued under entity tx = %+v", fs)
	}
	if h.ins.deadLetters != nil {
		ds := h.ins.deadLetters(t)
		if len(ds) != 1 || ds[0].ID != d.ID || ds[0].Entity == nil || *ds[0].Entity != id || ds[0].Kind != store.DeadIntent ||
			ds[0].Message != d.Message || !ds[0].RequeuedAt.IsZero() {
			t.Fatalf("dead letters = %+v", ds)
		}
	}
}
