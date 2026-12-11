package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/conduitsync/conduit/internal/store"
)

// opsEnv is a store with helpers for setting up state through the public
// interfaces.
type opsEnv struct {
	t   *testing.T
	s   *Store
	ctx context.Context
}

func newOpsEnv(t *testing.T) *opsEnv {
	s, _ := openTest(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	return &opsEnv{t: t, s: s, ctx: ctx}
}

func rk(conn, obj, id string) store.RecordKey {
	return store.RecordKey{Connection: conn, ObjectType: obj, ExternalID: id}
}

func (e *opsEnv) intake(fn func(tx store.IntakeTx) error) {
	e.t.Helper()
	if err := e.s.WithIntake(e.ctx, fn); err != nil {
		e.t.Fatalf("intake: %v", err)
	}
}

// entity creates an entity (optionally with a mapping version) and links
// keys to it.
func (e *opsEnv) entity(tenant, pipeline string, mappingVersion int, keys ...store.RecordKey) store.EntityID {
	e.t.Helper()
	id := e.s.ids.New()
	e.intake(func(tx store.IntakeTx) error {
		if err := tx.CreateEntity(&store.Entity{ID: id, Tenant: tenant, Type: "client", Pipeline: pipeline,
			SchemaVersion: 1, MappingVersion: mappingVersion}); err != nil {
			return err
		}
		for _, k := range keys {
			if _, err := tx.InsertLink(&store.Link{Key: k, Entity: id, Tenant: tenant, Shadow: store.Shadow{}}); err != nil {
				return err
			}
		}
		return nil
	})
	return id
}

func (e *opsEnv) event(tenant string, id store.EntityID, k store.RecordKey, kind store.EventKind, payload string) store.Event {
	e.t.Helper()
	ev := store.Event{Tenant: tenant, Entity: id, Key: k, Kind: kind, Origin: store.OriginPoll, Version: 1}
	if payload != "" {
		ev.Payload = json.RawMessage(payload)
	}
	e.intake(func(tx store.IntakeTx) error { return tx.AppendEvent(&ev) })
	return ev
}

// with claims id (it must be due) and runs fn under the lease, then
// releases it with zero next.
func (e *opsEnv) with(id store.EntityID, fn func(tx store.EntityTx) error) {
	e.t.Helper()
	var lease *store.Lease
	for range 3 {
		ls, err := e.s.ClaimEntities(e.ctx, "ops-test", 100, time.Minute)
		if err != nil {
			e.t.Fatal(err)
		}
		for _, l := range ls {
			if l.Entity == id {
				lease = &l
				continue
			}
			if err := e.s.ReleaseEntity(e.ctx, l, time.Now().Add(-time.Second)); err != nil {
				e.t.Fatal(err)
			}
		}
		if lease != nil {
			break
		}
		e.intake(func(tx store.IntakeTx) error { return tx.EnqueueEntity(id, "t", time.Time{}) })
	}
	if lease == nil {
		e.t.Fatalf("entity %s not claimable", id)
	}
	if err := e.s.WithEntity(e.ctx, *lease, fn); err != nil {
		e.t.Fatalf("with entity: %v", err)
	}
	if err := e.s.ReleaseEntity(e.ctx, *lease, time.Time{}); err != nil {
		e.t.Fatal(err)
	}
}

// due reports whether id is claimable now, leaving it unleased and due.
func (e *opsEnv) due(id store.EntityID) bool {
	e.t.Helper()
	ls, err := e.s.ClaimEntities(e.ctx, "probe", 100, time.Minute)
	if err != nil {
		e.t.Fatal(err)
	}
	found := false
	for _, l := range ls {
		found = found || l.Entity == id
		if err := e.s.ReleaseEntity(e.ctx, l, time.Now().Add(-time.Second)); err != nil {
			e.t.Fatal(err)
		}
	}
	return found
}

func (e *opsEnv) drain() {
	e.t.Helper()
	ls, err := e.s.ClaimEntities(e.ctx, "drain", 1000, time.Minute)
	if err != nil {
		e.t.Fatal(err)
	}
	for _, l := range ls {
		if err := e.s.ReleaseEntity(e.ctx, l, time.Time{}); err != nil {
			e.t.Fatal(err)
		}
	}
}

type auditRow struct{ actor, action, target string }

func (e *opsEnv) audit() []auditRow {
	e.t.Helper()
	rows, err := e.s.pool.Query(e.ctx, `SELECT actor, action, target FROM conduit.audit_log ORDER BY id`)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var out []auditRow
	for rows.Next() {
		var a auditRow
		if err := rows.Scan(&a.actor, &a.action, &a.target); err != nil {
			e.t.Fatal(err)
		}
		out = append(out, a)
	}
	return out
}

func (e *opsEnv) wantAudit(want ...auditRow) {
	e.t.Helper()
	if got := e.audit(); !slices.Equal(got, want) {
		e.t.Fatalf("audit log:\n got %v\nwant %v", got, want)
	}
}

func wantIs(t *testing.T, what string, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("%s: err = %v, want %v", what, err, target)
	}
}

func must(t *testing.T, what string, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
}

func TestRequeue(t *testing.T) {
	e := newOpsEnv(t)
	k := rk("crm", "company", "1")
	id := e.entity("t", "p", 1, k)
	e.event("t", id, k, store.EventObserved, `{"name":"a"}`)
	in := &store.Intent{ID: e.s.ids.New(), Tenant: "t", Entity: id, Connection: "books", ObjectType: "Customer",
		Kind: store.IntentCreate, LaneSeq: 1, State: store.IntentFailed, Attempts: 8, LastClass: "rejected",
		NextAttemptAt: time.Now()}
	dIntent := &store.DeadLetter{Tenant: "t", Kind: store.DeadIntent, Ref: in.ID.String(), Entity: &id,
		Connection: "books", Message: "400"}
	dEvent := &store.DeadLetter{Tenant: "t", Kind: store.DeadEvent, Entity: &id, Message: "poison"}
	e.with(id, func(tx store.EntityTx) error {
		if err := tx.InsertIntent(in); err != nil {
			return err
		}
		evs, err := tx.Events(0, 0)
		if err != nil {
			return err
		}
		dEvent.Ref = jsonNum(evs[0].Seq)
		if err := tx.DeadLetter(dIntent); err != nil {
			return err
		}
		return tx.DeadLetter(dEvent)
	})
	fk := rk("books", "Customer", "a/b")
	dFetch := &store.DeadLetter{Tenant: "t", Kind: store.DeadFetch, Ref: fk.String(), Connection: "books", Message: "gone"}
	e.intake(func(tx store.IntakeTx) error { return tx.EnqueueFetch(fk, "t", time.Time{}, "webhook", false) })
	fs, err := e.s.ClaimFetches(e.ctx, "f", 10, time.Minute)
	must(t, "claim fetch", err)
	must(t, "dead fetch", e.s.DeadFetch(e.ctx, fs[0], dFetch))
	ck := store.CursorKey{Connection: "crm", Stream: "companies"}
	cl, err := e.s.ClaimCursor(e.ctx, ck, "t", "p1", time.Minute)
	must(t, "claim cursor", err)
	must(t, "fail cursor", e.s.SetCursorStatus(e.ctx, cl, store.CursorFailed, "400 bad cursor"))
	must(t, "release cursor", e.s.ReleaseCursor(e.ctx, cl))
	dCursor := &store.DeadLetter{Tenant: "t", Kind: store.DeadCursor, Ref: "crm/companies", Connection: "crm", Message: "x"}
	e.with(id, func(tx store.EntityTx) error { return tx.DeadLetter(dCursor) })
	e.drain()

	open, err := e.s.DeadLetters(e.ctx, store.DeadLetterFilter{Tenant: "t"})
	must(t, "dead letters", err)
	if len(open) != 4 {
		t.Fatalf("open dead letters = %d", len(open))
	}
	if only, _ := e.s.DeadLetters(e.ctx, store.DeadLetterFilter{Kind: store.DeadFetch}); len(only) != 1 || only[0].ID != dFetch.ID {
		t.Fatalf("kind filter = %+v", only)
	}
	if only, _ := e.s.DeadLetters(e.ctx, store.DeadLetterFilter{Connection: "books"}); len(only) != 2 {
		t.Fatalf("connection filter = %+v", only)
	}

	wantIs(t, "requeue without actor", e.s.Requeue(e.ctx, dIntent.ID, ""), ErrInvalid)
	wantIs(t, "requeue unknown", e.s.Requeue(e.ctx, uuid.New(), "ops"), store.ErrNotFound)

	// Intent: FAILED -> PLANNED, attempts reset, entity due.
	must(t, "requeue intent", e.s.Requeue(e.ctx, dIntent.ID, "ops"))
	wantIs(t, "requeue twice", e.s.Requeue(e.ctx, dIntent.ID, "ops"), store.ErrStale)
	snap, err := e.s.Entity(e.ctx, id)
	must(t, "entity", err)
	if len(snap.Intents) != 1 || snap.Intents[0].State != store.IntentPlanned || snap.Intents[0].Attempts != 0 ||
		snap.Intents[0].LastClass != "" || !snap.Intents[0].SettledAt.IsZero() {
		t.Fatalf("requeued intent = %+v", snap.Intents)
	}
	if !e.due(id) {
		t.Fatal("entity not due after intent requeue")
	}
	e.drain()

	// Event: a copy is appended (the original was skipped).
	must(t, "requeue event", e.s.Requeue(e.ctx, dEvent.ID, "ops"))
	evs, err := e.s.Events(e.ctx, id, 0, 0)
	must(t, "events", err)
	if len(evs) != 2 || evs[1].Causation != "requeue:"+dEvent.ID.String() || !jsonEqual(evs[1].Payload, evs[0].Payload) ||
		evs[1].Key != k || evs[1].Kind != store.EventObserved {
		t.Fatalf("events after event requeue = %+v", evs)
	}
	if !e.due(id) {
		t.Fatal("entity not due after event requeue")
	}

	// Fetch: re-enqueued with reason requeue (external id containing "/").
	must(t, "requeue fetch", e.s.Requeue(e.ctx, dFetch.ID, "ops"))
	fs, err = e.s.ClaimFetches(e.ctx, "f", 10, time.Minute)
	must(t, "claim requeued fetch", err)
	if len(fs) != 1 || fs[0].Key != fk || fs[0].Reason != "requeue" {
		t.Fatalf("requeued fetch = %+v", fs)
	}

	// Cursor: status back to active.
	must(t, "requeue cursor", e.s.Requeue(e.ctx, dCursor.ID, "ops"))
	cl, err = e.s.ClaimCursor(e.ctx, ck, "t", "p1", time.Minute)
	must(t, "claim cursor", err)
	if cl.Status != store.CursorActive || cl.StatusDetail != "" {
		t.Fatalf("requeued cursor = %+v", cl)
	}

	if open, _ := e.s.DeadLetters(e.ctx, store.DeadLetterFilter{}); len(open) != 0 {
		t.Fatalf("open dead letters after requeue = %+v", open)
	}
	all, _ := e.s.DeadLetters(e.ctx, store.DeadLetterFilter{IncludeRequeued: true})
	if len(all) != 4 || all[0].RequeuedBy != "ops" || all[0].RequeuedAt.IsZero() {
		t.Fatalf("requeued dead letters = %+v", all)
	}
	e.wantAudit(
		auditRow{"ops", "deadletter.requeue", dIntent.ID.String()},
		auditRow{"ops", "deadletter.requeue", dEvent.ID.String()},
		auditRow{"ops", "deadletter.requeue", dFetch.ID.String()},
		auditRow{"ops", "deadletter.requeue", dCursor.ID.String()},
	)
}

func jsonNum(n int64) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func jsonEqual(a, b json.RawMessage) bool {
	var x, y any
	if json.Unmarshal(a, &x) != nil || json.Unmarshal(b, &y) != nil {
		return false
	}
	xa, _ := json.Marshal(x)
	ya, _ := json.Marshal(y)
	return string(xa) == string(ya)
}

func TestResolveConflict(t *testing.T) {
	e := newOpsEnv(t)
	k := rk("crm", "company", "1")
	id := e.entity("t", "p", 1, k)
	e.event("t", id, k, store.EventObserved, `{}`)
	c := &store.Conflict{ID: e.s.ids.New(), Tenant: "t", Entity: id, Field: "name", State: store.ConflictOpen,
		Base: json.RawMessage(`"Acme"`), Candidates: []store.ConflictCandidate{
			{Source: "crm", Value: json.RawMessage(`"Acme Ltd"`), Version: 2},
			{Source: "books", Value: json.RawMessage(`"ACME"`), Version: 5}}}
	e.with(id, func(tx store.EntityTx) error { return tx.SaveConflict(c) })
	e.drain()

	cs, err := e.s.Conflicts(e.ctx, store.ConflictFilter{Tenant: "t", Pipeline: "p", State: store.ConflictOpen})
	must(t, "conflicts", err)
	if len(cs) != 1 || cs[0].ID != c.ID || len(cs[0].Candidates) != 2 {
		t.Fatalf("conflicts = %+v", cs)
	}
	if cs, _ := e.s.Conflicts(e.ctx, store.ConflictFilter{Pipeline: "other"}); len(cs) != 0 {
		t.Fatalf("pipeline filter = %+v", cs)
	}

	for _, bad := range []store.Resolution{
		{ConflictID: c.ID, TakeFrom: "crm"},
		{ConflictID: c.ID, By: "ops"},
		{ConflictID: c.ID, TakeFrom: "crm", Value: json.RawMessage(`"x"`), By: "ops"},
		{ConflictID: c.ID, TakeFrom: "tasks", By: "ops"},
		{ConflictID: c.ID, Field: "domain", TakeFrom: "crm", By: "ops"},
		{ConflictID: c.ID, Value: json.RawMessage(`{bad`), By: "ops"},
	} {
		wantIs(t, "invalid resolution", e.s.ResolveConflict(e.ctx, bad), ErrInvalid)
	}
	wantIs(t, "unknown conflict", e.s.ResolveConflict(e.ctx, store.Resolution{ConflictID: uuid.New(), TakeFrom: "crm",
		By: "ops"}), store.ErrNotFound)

	must(t, "resolve", e.s.ResolveConflict(e.ctx, store.Resolution{ConflictID: c.ID, TakeFrom: "books", By: "ops"}))
	evs, err := e.s.Events(e.ctx, id, 0, 0)
	must(t, "events", err)
	last := evs[len(evs)-1]
	if last.Kind != store.EventResolution || last.Origin != store.OriginOperator || last.Entity != id || last.Tenant != "t" {
		t.Fatalf("resolution event = %+v", last)
	}
	var r store.Resolution
	must(t, "decode resolution", json.Unmarshal(last.Payload, &r))
	if r.ConflictID != c.ID || r.Field != "name" || r.TakeFrom != "books" || r.By != "ops" || len(r.Value) != 0 {
		t.Fatalf("resolution payload = %+v", r)
	}
	if !e.due(id) {
		t.Fatal("entity not due after resolution")
	}
	// The engine closes the conflict when it folds the event; after that a
	// second resolution is stale.
	e.with(id, func(tx store.EntityTx) error {
		res := *c
		res.State, res.ResolvedBy, res.ResolvedAt, res.Resolution = store.ConflictResolved, "ops", time.Now(), last.Payload
		return tx.SaveConflict(&res)
	})
	wantIs(t, "resolve closed conflict", e.s.ResolveConflict(e.ctx, store.Resolution{ConflictID: c.ID,
		Value: json.RawMessage(`"Mine"`), By: "ops"}), store.ErrStale)
	e.wantAudit(auditRow{"ops", "conflict.resolve", c.ID.String()})
}

func TestLinkUnmatched(t *testing.T) {
	e := newOpsEnv(t)
	k0 := rk("crm", "company", "0")
	existing := e.entity("t", "p", 3, k0)
	other := e.entity("t", "q", 1)
	e.drain()
	// k3 is another member: an entity holds one record per member.
	k1, k2, k3 := rk("books", "Customer", "1"), rk("books", "Customer", "2"), rk("tasks", "task", "3")
	e.intake(func(tx store.IntakeTx) error {
		for i, k := range []store.RecordKey{k1, k2, k3} {
			payload := json.RawMessage(`{"DisplayName":"B"}`)
			if i == 2 {
				payload = nil
			}
			if err := tx.RecordUnmatched(&store.Unmatched{Key: k, Tenant: "t", Pipeline: "p",
				Reason: store.UnmatchedAmbiguous, Candidates: []store.EntityID{existing}, Version: 7,
				Payload: payload}); err != nil {
				return err
			}
		}
		return nil
	})
	us, err := e.s.Unmatched(e.ctx, store.UnmatchedFilter{Tenant: "t", Connection: "books"})
	must(t, "unmatched", err)
	if len(us) != 2 || us[0].Key != k1 {
		t.Fatalf("unmatched = %+v", us)
	}

	_, err = e.s.LinkUnmatched(e.ctx, k1, &existing, "")
	wantIs(t, "no actor", err, ErrInvalid)
	_, err = e.s.LinkUnmatched(e.ctx, rk("books", "Customer", "404"), &existing, "ops")
	wantIs(t, "not unmatched", err, store.ErrNotFound)
	_, err = e.s.LinkUnmatched(e.ctx, k1, &other, "ops")
	wantIs(t, "other pipeline", err, ErrInvalid)
	missing := uuid.New()
	_, err = e.s.LinkUnmatched(e.ctx, k1, &missing, "ops")
	wantIs(t, "unknown entity", err, store.ErrNotFound)

	got, err := e.s.LinkUnmatched(e.ctx, k1, &existing, "ops")
	must(t, "link to existing", err)
	if got != existing {
		t.Fatalf("linked to %s", got)
	}
	snap, err := e.s.EntityByRecord(e.ctx, k1)
	must(t, "entity by record", err)
	var link *store.Link
	for _, l := range snap.Links {
		if l.Key == k1 {
			link = l
		}
	}
	if snap.Entity.ID != existing || link == nil || link.Origin != store.LinkOperator {
		t.Fatalf("snapshot after link = %+v", snap)
	}
	evs, _ := e.s.Events(e.ctx, existing, 0, 0)
	if len(evs) != 1 || evs[0].Key != k1 || evs[0].Origin != store.OriginOperator || evs[0].Version != 7 ||
		!jsonEqual(evs[0].Payload, json.RawMessage(`{"DisplayName":"B"}`)) {
		t.Fatalf("link event = %+v", evs)
	}
	if !e.due(existing) {
		t.Fatal("entity not due after link")
	}

	created, err := e.s.LinkUnmatched(e.ctx, k2, nil, "ops")
	must(t, "link to new entity", err)
	snap, err = e.s.Entity(e.ctx, created)
	must(t, "new entity", err)
	if created == existing || snap.Entity.Pipeline != "p" || snap.Entity.Type != "client" ||
		snap.Entity.MappingVersion != 3 || len(snap.Links) != 1 || snap.Links[0].Key != k2 {
		t.Fatalf("new entity = %+v", snap)
	}
	// An unmatched deletion links and appends a deleted event.
	_, err = e.s.LinkUnmatched(e.ctx, k3, &existing, "ops")
	must(t, "link deletion", err)
	evs, _ = e.s.Events(e.ctx, existing, 0, 0)
	if len(evs) != 2 || evs[1].Kind != store.EventDeleted {
		t.Fatalf("deleted link event = %+v", evs)
	}
	if us, _ := e.s.Unmatched(e.ctx, store.UnmatchedFilter{}); len(us) != 0 {
		t.Fatalf("unmatched after linking = %+v", us)
	}
	_, err = e.s.EntityByRecord(e.ctx, rk("books", "Customer", "404"))
	wantIs(t, "entity by unknown record", err, store.ErrNotFound)
	e.wantAudit(auditRow{"ops", "unmatched.link", k1.String()}, auditRow{"ops", "unmatched.link", k2.String()},
		auditRow{"ops", "unmatched.link", k3.String()})
}

func TestReplayLog(t *testing.T) {
	e := newOpsEnv(t)
	ka1, ka2, ka3 := rk("crm", "company", "a"), rk("books", "Customer", "a"), rk("tasks", "task", "a")
	a := e.entity("t", "p", 1, ka1, ka2, ka3)
	kb := rk("crm", "company", "b")
	b := e.entity("t", "p", 2, kb)
	kc := rk("crm", "company", "c")
	c := e.entity("t", "other", 1, kc)
	e.event("t", a, ka1, store.EventObserved, `{"v":1}`)
	latest := e.event("t", a, ka1, store.EventObserved, `{"v":2}`)
	e.event("t", a, ka2, store.EventObserved, `{"v":1}`)
	e.event("t", a, ka2, store.EventDeleted, "") // latest is a deletion: not replayed
	e.event("t", a, ka3, store.EventObserved, `{"v":1}`)
	e.with(a, func(tx store.EntityTx) error { // tombstoned link: not replayed
		l, err := tx.LinkByRecord(ka3)
		if err != nil {
			return err
		}
		l.Deleted = true
		return tx.SaveLink(l)
	})
	e.event("t", b, kb, store.EventObserved, `{"v":1}`)
	e.event("t", c, kc, store.EventObserved, `{"v":1}`)
	e.drain()

	_, err := e.s.ReplayLog(e.ctx, store.ReplayScope{Tenant: "t"}, "ops")
	wantIs(t, "no pipeline", err, ErrInvalid)
	_, err = e.s.ReplayLog(e.ctx, store.ReplayScope{Tenant: "t", Pipeline: "p"}, "")
	wantIs(t, "no actor", err, ErrInvalid)

	n, err := e.s.ReplayLog(e.ctx, store.ReplayScope{Tenant: "t", Pipeline: "p", BelowMappingVersion: 2}, "ops")
	must(t, "replay", err)
	if n != 1 {
		t.Fatalf("replayed %d events, want 1", n)
	}
	all, _ := e.s.Events(e.ctx, a, 0, 0)
	var evs []store.Event
	for _, ev := range all {
		if ev.Origin == store.OriginReplay {
			evs = append(evs, ev)
		}
	}
	if len(evs) != 1 || evs[0].Key != ka1 || evs[0].Origin != store.OriginReplay || evs[0].Kind != store.EventObserved ||
		!jsonEqual(evs[0].Payload, latest.Payload) || evs[0].Causation != "replay:ops" {
		t.Fatalf("replay events = %+v", evs)
	}
	if !e.due(a) || e.due(b) || e.due(c) {
		t.Fatal("replay made the wrong entities due")
	}
	e.drain()
	n, err = e.s.ReplayLog(e.ctx, store.ReplayScope{Tenant: "t", Pipeline: "p", Entity: &b}, "ops")
	must(t, "replay one entity", err)
	if n != 1 || !e.due(b) {
		t.Fatalf("entity replay = %d", n)
	}
	n, err = e.s.ReplayLog(e.ctx, store.ReplayScope{Tenant: "t", Pipeline: "p"}, "ops")
	must(t, "replay pipeline", err)
	if n != 2 {
		t.Fatalf("pipeline replay = %d, want 2", n)
	}
	e.wantAudit(auditRow{"ops", "replay", "t/p"}, auditRow{"ops", "replay", "t/p"}, auditRow{"ops", "replay", "t/p"})
}

func TestRewindCursor(t *testing.T) {
	e := newOpsEnv(t)
	k := store.CursorKey{Connection: "crm", Stream: "companies"}
	wantIs(t, "unknown cursor", e.s.RewindCursor(e.ctx, k, json.RawMessage(`{}`), "ops"), store.ErrNotFound)
	l, err := e.s.ClaimCursor(e.ctx, k, "t", "p1", 300*time.Millisecond)
	must(t, "claim", err)
	must(t, "advance", e.s.WithIntake(e.ctx, func(tx store.IntakeTx) error {
		return tx.AdvanceCursor(l, json.RawMessage(`{"page":9}`))
	}))
	must(t, "status", e.s.SetCursorStatus(e.ctx, l, store.CursorResyncRequired, "gap"))
	wantIs(t, "rewind held cursor", e.s.RewindCursor(e.ctx, k, json.RawMessage(`{"page":1}`), "ops"), store.ErrLeaseHeld)
	wantIs(t, "invalid position", e.s.RewindCursor(e.ctx, k, json.RawMessage(`{`), "ops"), ErrInvalid)
	wantIs(t, "no actor", e.s.RewindCursor(e.ctx, k, json.RawMessage(`{}`), ""), ErrInvalid)
	time.Sleep(400 * time.Millisecond)
	// Expired but not taken over: the rewind fences the old holder out.
	must(t, "rewind", e.s.RewindCursor(e.ctx, k, json.RawMessage(`{"page":1}`), "ops"))
	err = e.s.WithIntake(e.ctx, func(tx store.IntakeTx) error {
		return tx.AdvanceCursor(l, json.RawMessage(`{"page":10}`))
	})
	wantIs(t, "advance by old holder", err, store.ErrFenced)
	_, err = e.s.RenewCursor(e.ctx, l, time.Minute)
	wantIs(t, "renew by old holder", err, store.ErrFenced)
	l2, err := e.s.ClaimCursor(e.ctx, k, "t", "p2", time.Minute)
	must(t, "claim after rewind", err)
	if string(l2.Position) != `{"page":1}` || l2.Status != store.CursorActive || l2.StatusDetail != "" || l2.Fence <= l.Fence {
		t.Fatalf("cursor after rewind = %+v", l2)
	}
	e.wantAudit(auditRow{"ops", "cursor.rewind", "crm/companies"})
}

func TestOperations(t *testing.T) {
	e := newOpsEnv(t)
	if op, err := e.s.ClaimOperation(e.ctx, "n1", time.Minute); err != nil || op != nil {
		t.Fatalf("claim with nothing pending = %+v, %v", op, err)
	}
	wantIs(t, "no actor", e.s.RequestOperation(e.ctx, &store.Operation{Kind: store.OpReplay}), ErrInvalid)
	wantIs(t, "bad kind", e.s.RequestOperation(e.ctx, &store.Operation{Kind: "explode", RequestedBy: "ops"}), ErrInvalid)
	op1 := &store.Operation{Kind: store.OpReplay, Args: json.RawMessage(`{"pipeline":"p","tenant":"t"}`), RequestedBy: "ops"}
	must(t, "request 1", e.s.RequestOperation(e.ctx, op1))
	op2 := &store.Operation{Kind: store.OpReconcile, RequestedBy: "ops"}
	must(t, "request 2", e.s.RequestOperation(e.ctx, op2))
	if op1.ID == uuid.Nil || op1.State != "pending" || op1.RequestedAt.IsZero() || string(op2.Args) != "{}" {
		t.Fatalf("requested = %+v / %+v", op1, op2)
	}
	c1, err := e.s.ClaimOperation(e.ctx, "n1", 300*time.Millisecond)
	must(t, "claim", err)
	if c1 == nil || c1.ID != op1.ID || c1.State != "running" || c1.Owner != "n1" || c1.Fence <= 0 || c1.StartedAt.IsZero() ||
		!jsonEqual(c1.Args, op1.Args) {
		t.Fatalf("claimed = %+v", c1)
	}
	c2, err := e.s.ClaimOperation(e.ctx, "n2", time.Minute)
	must(t, "claim second", err)
	if c2 == nil || c2.ID != op2.ID {
		t.Fatalf("second claim = %+v", c2)
	}
	if op, _ := e.s.ClaimOperation(e.ctx, "n3", time.Minute); op != nil {
		t.Fatalf("running operation claimed again: %+v", op)
	}
	// Renewal keeps the claim past its original expiry.
	time.Sleep(200 * time.Millisecond)
	must(t, "renew", e.s.RenewOperation(e.ctx, c1, 400*time.Millisecond))
	time.Sleep(200 * time.Millisecond)
	if op, _ := e.s.ClaimOperation(e.ctx, "n3", time.Minute); op != nil {
		t.Fatalf("renewed operation claimed: %+v", op)
	}
	time.Sleep(400 * time.Millisecond)
	c3, err := e.s.ClaimOperation(e.ctx, "n3", time.Minute)
	must(t, "reclaim expired", err)
	if c3 == nil || c3.ID != op1.ID || c3.Fence <= c1.Fence || !c3.StartedAt.Equal(c1.StartedAt) {
		t.Fatalf("reclaimed = %+v", c3)
	}
	wantIs(t, "renew by fenced holder", e.s.RenewOperation(e.ctx, c1, time.Minute), store.ErrFenced)
	c1.State, c1.Result = "done", json.RawMessage(`{}`)
	wantIs(t, "complete by fenced holder", e.s.CompleteOperation(e.ctx, c1), store.ErrFenced)
	c3.State = "running"
	wantIs(t, "complete with bad state", e.s.CompleteOperation(e.ctx, c3), ErrInvalid)
	c3.State, c3.Result = "done", json.RawMessage(`{"events":12}`)
	must(t, "complete", e.s.CompleteOperation(e.ctx, c3))
	c2.State, c2.Error = "failed", "list: 503"
	must(t, "fail", e.s.CompleteOperation(e.ctx, c2))
	wantIs(t, "complete twice", e.s.CompleteOperation(e.ctx, c3), store.ErrFenced)
	got, err := e.s.Operation(e.ctx, op1.ID)
	must(t, "operation", err)
	if got.State != "done" || !jsonEqual(got.Result, json.RawMessage(`{"events":12}`)) || got.FinishedAt.IsZero() ||
		got.RequestedBy != "ops" {
		t.Fatalf("operation = %+v", got)
	}
	if got, _ := e.s.Operation(e.ctx, op2.ID); got.State != "failed" || got.Error != "list: 503" {
		t.Fatalf("failed operation = %+v", got)
	}
	_, err = e.s.Operation(e.ctx, uuid.New())
	wantIs(t, "unknown operation", err, store.ErrNotFound)
	e.wantAudit(auditRow{"ops", "operation.request", op1.ID.String()}, auditRow{"ops", "operation.request", op2.ID.String()})
}

// An operation that was not run (its connection requires authorization) is
// completed as skipped with the reason; it is no longer pending or running.
func TestOperationSkipped(t *testing.T) {
	e := newOpsEnv(t)
	op := &store.Operation{Kind: store.OpReconcile, Args: json.RawMessage(`{"tenant":"t","connection":"crm","object_type":"companies"}`), RequestedBy: "scheduler"}
	must(t, "request", e.s.RequestOperation(e.ctx, op))
	c, err := e.s.ClaimOperation(e.ctx, "n1", time.Minute)
	must(t, "claim", err)
	c.State, c.Error = "skipped", "not run: connection crm requires authorization"
	must(t, "complete skipped", e.s.CompleteOperation(e.ctx, c))
	got, err := e.s.Operation(e.ctx, op.ID)
	must(t, "operation", err)
	if got.State != "skipped" || got.Error != c.Error || got.FinishedAt.IsZero() {
		t.Fatalf("skipped operation = %+v", got)
	}
	if again, err := e.s.ClaimOperation(e.ctx, "n2", time.Minute); err != nil || again != nil {
		t.Fatalf("skipped operation claimed again: %+v %v", again, err)
	}
}

func TestMappingsAuditNodesConnections(t *testing.T) {
	e := newOpsEnv(t)
	m1 := store.MappingVersion{Tenant: "t", Pipeline: "p", Version: 1, Digest: "sha256:aa", Document: []byte("version: 1\n")}
	must(t, "record v1", e.s.RecordMapping(e.ctx, m1))
	must(t, "record v1 again", e.s.RecordMapping(e.ctx, m1))
	changed := m1
	changed.Digest, changed.Document = "sha256:bb", []byte("version: 1 # edited\n")
	wantIs(t, "same version, other digest", e.s.RecordMapping(e.ctx, changed), store.ErrDuplicate)
	wantIs(t, "invalid mapping", e.s.RecordMapping(e.ctx, store.MappingVersion{Tenant: "t", Pipeline: "p"}), ErrInvalid)
	m2 := store.MappingVersion{Tenant: "t", Pipeline: "p", Version: 2, Digest: "sha256:cc", Document: []byte("version: 2\n"),
		ActivatedAt: time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)}
	must(t, "record v2", e.s.RecordMapping(e.ctx, m2))
	ms, err := e.s.Mappings(e.ctx, "t", "p")
	must(t, "mappings", err)
	if len(ms) != 2 || ms[0].Digest != "sha256:aa" || string(ms[0].Document) != "version: 1\n" || ms[0].ActivatedAt.IsZero() ||
		ms[1].Version != 2 || !ms[1].ActivatedAt.Equal(m2.ActivatedAt) {
		t.Fatalf("mappings = %+v", ms)
	}

	wantIs(t, "audit without actor", e.s.Audit(e.ctx, store.AuditEntry{Action: "prune"}), ErrInvalid)
	must(t, "audit", e.s.Audit(e.ctx, store.AuditEntry{Actor: "ops", Action: "prune", Target: "events",
		Detail: json.RawMessage(`{"events":3}`)}))
	e.wantAudit(auditRow{"ops", "prune", "events"})

	must(t, "upsert connections", e.s.UpsertConnections(e.ctx, []store.ConnectionInfo{
		{ID: "crm", Tenant: "t", Kind: "hubspot"}, {ID: "books", Tenant: "t", Kind: "quickbooks"}}))
	must(t, "reauth", e.s.SetConnectionState(e.ctx, "books", store.ConnectionReauthRequired, "invalid_grant"))
	must(t, "upsert again", e.s.UpsertConnections(e.ctx, []store.ConnectionInfo{{ID: "books", Tenant: "t", Kind: "quickbooks"}}))
	wantIs(t, "unknown state", e.s.SetConnectionState(e.ctx, "books", "sleeping", ""), ErrInvalid)
	wantIs(t, "unknown connection", e.s.SetConnectionState(e.ctx, "nope", store.ConnectionDisabled, ""), store.ErrNotFound)

	must(t, "heartbeat", e.s.Heartbeat(e.ctx, store.NodeInfo{ID: "n1", Version: "v1", Hostname: "h"}))
	must(t, "heartbeat again", e.s.Heartbeat(e.ctx, store.NodeInfo{ID: "n1", Version: "v2", Hostname: "h"}))
	wantIs(t, "heartbeat without id", e.s.Heartbeat(e.ctx, store.NodeInfo{}), ErrInvalid)

	// Some queue state for the status report.
	k := rk("crm", "company", "1")
	id := e.entity("t", "p", 1, k)
	e.event("t", id, k, store.EventObserved, `{}`)
	e.with(id, func(tx store.EntityTx) error {
		if err := tx.InsertIntent(&store.Intent{ID: e.s.ids.New(), Tenant: "t", Entity: id, Connection: "books",
			ObjectType: "Customer", Kind: store.IntentCreate, LaneSeq: 1, State: store.IntentUnknown,
			NextAttemptAt: time.Now(), SentAt: time.Now()}); err != nil {
			return err
		}
		if err := tx.SaveConflict(&store.Conflict{ID: e.s.ids.New(), Tenant: "t", Entity: id, Field: "name",
			State: store.ConflictOpen, Candidates: []store.ConflictCandidate{}}); err != nil {
			return err
		}
		if err := tx.DeadLetter(&store.DeadLetter{Tenant: "t", Kind: store.DeadIdentity, Ref: k.String(), Entity: &id,
			Connection: "books", Message: "x"}); err != nil {
			return err
		}
		return tx.DeadLetter(&store.DeadLetter{Tenant: "t", Kind: store.DeadEvent, Ref: "1", Entity: &id, Message: "x"})
	})
	e.intake(func(tx store.IntakeTx) error {
		if err := tx.EnqueueEntity(id, "t", time.Time{}); err != nil {
			return err
		}
		if err := tx.EnqueueFetch(rk("crm", "company", "2"), "t", time.Time{}, "", false); err != nil {
			return err
		}
		return tx.RecordUnmatched(&store.Unmatched{Key: rk("books", "Customer", "9"), Tenant: "t", Pipeline: "p",
			Reason: store.UnmatchedNoOrigin, Payload: json.RawMessage(`{}`)})
	})
	must(t, "request op", e.s.RequestOperation(e.ctx, &store.Operation{Kind: store.OpReconcile, RequestedBy: "ops"}))

	rep, err := e.s.Status(e.ctx)
	must(t, "status", err)
	if rep.GeneratedAt.IsZero() || len(rep.Nodes) != 1 || rep.Nodes[0].Version != "v2" || rep.Nodes[0].HeartbeatAt.IsZero() {
		t.Fatalf("status nodes = %+v", rep.Nodes)
	}
	var ids []string
	byID := map[string]store.ConnectionStatus{}
	for _, c := range rep.Connections {
		ids = append(ids, c.ID)
		byID[c.ID] = c
	}
	if strings.Join(ids, ",") != "books,crm" {
		t.Fatalf("status connections = %v", ids)
	}
	books := byID["books"]
	if books.State != store.ConnectionReauthRequired || books.StateDetail != "invalid_grant" || books.Kind != "quickbooks" ||
		books.Intents[store.IntentUnknown] != 1 || books.OldestUnknown.IsZero() || books.DeadLetters != 1 || books.Unmatched != 1 {
		t.Fatalf("books status = %+v", books)
	}
	if crm := byID["crm"]; crm.State != store.ConnectionActive || crm.DeadLetters != 0 {
		t.Fatalf("crm status = %+v", crm)
	}
	q := rep.Queues
	if q.DueEntities != 1 || q.DueFetches != 1 || q.OpenConflicts != 1 || q.PendingOperations != 1 ||
		q.OldestDueEntity.IsZero() || q.OldestUnapplied.IsZero() {
		t.Fatalf("status queues = %+v", q)
	}
}

func TestPrune(t *testing.T) {
	e := newOpsEnv(t)
	k, k2 := rk("crm", "company", "1"), rk("books", "Customer", "2")
	id := e.entity("t", "p", 1, k, k2)
	e1 := e.event("t", id, k, store.EventObserved, `{"v":1}`)
	e2 := e.event("t", id, k, store.EventObserved, `{"v":2}`)
	e3 := e.event("t", id, k, store.EventObserved, `{"v":3}`)
	f1 := e.event("t", id, k2, store.EventObserved, `{"v":1}`)
	f2 := e.event("t", id, k2, store.EventDeleted, "") // latest for k2: kept
	lane := func(seq int64, kind store.IntentKind, st store.IntentState) *store.Intent {
		return &store.Intent{ID: e.s.ids.New(), Tenant: "t", Entity: id, Connection: "books", ObjectType: "Customer",
			Kind: kind, LaneSeq: seq, State: st, NextAttemptAt: time.Now()}
	}
	create := lane(1, store.IntentCreate, store.IntentApplied)
	upd2 := lane(2, store.IntentUpdate, store.IntentApplied)
	sup3 := lane(3, store.IntentUpdate, store.IntentSuperseded)
	supCreate := lane(4, store.IntentCreate, store.IntentSuperseded)
	failed5 := lane(5, store.IntentUpdate, store.IntentFailed)
	last6 := lane(6, store.IntentUpdate, store.IntentApplied)
	e.with(id, func(tx store.EntityTx) error {
		for _, in := range []*store.Intent{create, upd2, sup3, supCreate, failed5, last6} {
			if err := tx.InsertIntent(in); err != nil {
				return err
			}
		}
		// e2 is parked behind an open dead letter: kept.
		if err := tx.DeadLetter(&store.DeadLetter{Tenant: "t", Kind: store.DeadEvent, Ref: jsonNum(e2.Seq), Entity: &id,
			Message: "poison"}); err != nil {
			return err
		}
		snap, err := tx.Snapshot()
		if err != nil {
			return err
		}
		snap.Entity.AppliedSeq = f2.Seq
		return tx.SaveEntity(snap.Entity)
	})
	// Not folded: kept. It is now k's latest event, so the folded e3 goes.
	unapplied := e.event("t", id, k, store.EventObserved, `{"v":4}`)
	e.intake(func(tx store.IntakeTx) error {
		for _, key := range []string{"a", "b", "c"} {
			if _, err := tx.InsertInbox("crm", key); err != nil {
				return err
			}
		}
		return nil
	})
	time.Sleep(20 * time.Millisecond)
	future := time.Now().Add(time.Hour)

	_, err := e.s.Prune(e.ctx, store.PruneSpec{})
	wantIs(t, "prune without actor", err, ErrInvalid)
	res, err := e.s.Prune(e.ctx, store.PruneSpec{By: "ops"})
	must(t, "prune nothing", err)
	if res != (store.PruneResult{}) {
		t.Fatalf("zero bounds pruned %+v", res)
	}
	res, err = e.s.Prune(e.ctx, store.PruneSpec{By: "ops", EventsBefore: future, InboxBefore: future, IntentsBefore: future, BatchSize: 1})
	must(t, "prune", err)
	if res != (store.PruneResult{Events: 3, Inbox: 3, Intents: 3}) {
		t.Fatalf("prune result = %+v", res)
	}
	e.wantAudit(auditRow{"ops", "retention.prune", "retention"}, auditRow{"ops", "retention.prune", "retention"})
	evs, _ := e.s.Events(e.ctx, id, 0, 0)
	var seqs []int64
	for _, ev := range evs {
		seqs = append(seqs, ev.Seq)
	}
	if want := []int64{e2.Seq, f2.Seq, unapplied.Seq}; !slices.Equal(seqs, want) {
		t.Fatalf("events after prune = %v, want %v (pruned %d, %d, %d)", seqs, want, e1.Seq, e3.Seq, f1.Seq)
	}
	var left []uuid.UUID
	rows, err := e.s.pool.Query(e.ctx, `SELECT id FROM conduit.intents ORDER BY lane_seq`)
	must(t, "intents", err)
	for rows.Next() {
		var id uuid.UUID
		must(t, "scan", rows.Scan(&id))
		left = append(left, id)
	}
	rows.Close()
	// Kept: the live create, the FAILED intent, the lane maximum. A
	// superseded create is history like any other settled intent.
	if want := []uuid.UUID{create.ID, failed5.ID, last6.ID}; !slices.Equal(left, want) {
		t.Fatalf("intents after prune = %v, want %v", left, want)
	}
	// MaxLaneSeq did not go backwards and a new create is still rejected.
	snap, err := e.s.Entity(e.ctx, id)
	must(t, "entity", err)
	if snap.MaxLaneSeq[store.LaneKey{Entity: id, Connection: "books", ObjectType: "Customer"}] != 6 {
		t.Fatalf("max lane seq after prune = %v", snap.MaxLaneSeq)
	}
	e.intake(func(tx store.IntakeTx) error {
		if fresh, err := tx.InsertInbox("crm", "a"); err != nil || !fresh {
			t.Errorf("pruned inbox key not fresh: %v %v", fresh, err)
		}
		return nil
	})
}

// ClearReauthRequired moves only reauth_required rows of the listed
// connections to active.
func TestClearReauthRequired(t *testing.T) {
	e := newOpsEnv(t)
	must(t, "upsert", e.s.UpsertConnections(e.ctx, []store.ConnectionInfo{
		{ID: "crm", Tenant: "t", Kind: "hubspot"}, {ID: "books", Tenant: "t", Kind: "qbo"}, {ID: "off", Tenant: "t", Kind: "qbo"}}))
	must(t, "crm", e.s.SetConnectionState(e.ctx, "crm", store.ConnectionReauthRequired, "no credential stored"))
	must(t, "books", e.s.SetConnectionState(e.ctx, "books", store.ConnectionReauthRequired, "no credential stored"))
	must(t, "off", e.s.SetConnectionState(e.ctx, "off", store.ConnectionDisabled, "by operator"))
	got, err := e.s.ClearReauthRequired(e.ctx, []string{"crm", "off", "absent"})
	must(t, "clear", err)
	if !slices.Equal(got, []string{"crm"}) {
		t.Fatalf("cleared %v, want [crm]", got)
	}
	states := map[string]string{}
	rows, err := e.s.pool.Query(e.ctx, `SELECT id, state || ':' || state_detail FROM conduit.connections`)
	must(t, "states", err)
	for rows.Next() {
		var id, st string
		must(t, "scan", rows.Scan(&id, &st))
		states[id] = st
	}
	if states["crm"] != "active:" || states["books"] != "reauth_required:no credential stored" || states["off"] != "disabled:by operator" {
		t.Fatalf("states %v", states)
	}
	if got, err := e.s.ClearReauthRequired(e.ctx, nil); err != nil || got != nil {
		t.Fatalf("empty list: %v %v", got, err)
	}
}

// ResumeDeferred makes exactly the work deferred for authorization due:
// intents (PLANNED and UNKNOWN, state, attempts and class untouched) with
// their entities, and unleased fetch tasks; nothing of other connections
// and no work that waits for another reason.
func TestResumeDeferred(t *testing.T) {
	e := newOpsEnv(t)
	later := time.Now().Add(time.Hour)
	k := rk("crm", "company", "1")
	id := e.entity("t", "p", 1, k)
	other := e.entity("t", "p", 1, rk("crm", "company", "2"))
	parked := &store.Intent{ID: e.s.ids.New(), Tenant: "t", Entity: id, Connection: "books", ObjectType: "Customer",
		Kind: store.IntentCreate, LaneSeq: 1, State: store.IntentPlanned, Attempts: 2, LastClass: "authorization_required",
		LastError: store.DeferredForAuthorization + "no credential stored", NextAttemptAt: later}
	unknown := &store.Intent{ID: e.s.ids.New(), Tenant: "t", Entity: id, Connection: "books", ObjectType: "Invoice",
		Kind: store.IntentCreate, LaneSeq: 1, State: store.IntentUnknown, Attempts: 1, LastClass: "duplicate_miss",
		LastError: store.DeferredForAuthorization + "no credential stored", NextAttemptAt: later, SentAt: time.Now()}
	backoff := &store.Intent{ID: e.s.ids.New(), Tenant: "t", Entity: other, Connection: "books", ObjectType: "Customer",
		Kind: store.IntentCreate, LaneSeq: 1, State: store.IntentPlanned, Attempts: 3, LastClass: "retryable",
		LastError: "503", NextAttemptAt: later}
	elsewhere := &store.Intent{ID: e.s.ids.New(), Tenant: "t", Entity: other, Connection: "tasks", ObjectType: "task",
		Kind: store.IntentCreate, LaneSeq: 1, State: store.IntentPlanned,
		LastError: store.DeferredForAuthorization + "x", NextAttemptAt: later}
	e.with(id, func(tx store.EntityTx) error {
		if err := tx.InsertIntent(parked); err != nil {
			return err
		}
		return tx.InsertIntent(unknown)
	})
	e.with(other, func(tx store.EntityTx) error {
		if err := tx.InsertIntent(backoff); err != nil {
			return err
		}
		return tx.InsertIntent(elsewhere)
	})
	e.intake(func(tx store.IntakeTx) error {
		if err := tx.EnqueueEntity(id, "t", later); err != nil {
			return err
		}
		return tx.EnqueueEntity(other, "t", later)
	})
	// Fetch tasks: one deferred, one deferred but leased, one retrying.
	for _, x := range []string{"a", "b", "c"} {
		e.intake(func(tx store.IntakeTx) error {
			return tx.EnqueueFetch(rk("books", "Customer", x), "t", time.Time{}, "webhook", false)
		})
	}
	fs, err := e.s.ClaimFetches(e.ctx, "f", 10, time.Minute)
	must(t, "claim fetches", err)
	for _, f := range fs {
		switch f.Key.ExternalID {
		case "a":
			must(t, "defer a", e.s.DeferFetch(e.ctx, f, later, store.DeferredForAuthorization+"no credential stored"))
		case "b":
			must(t, "defer b", e.s.DeferFetch(e.ctx, f, later, store.DeferredForAuthorization+"no credential stored"))
		case "c":
			must(t, "retry c", e.s.RetryFetch(e.ctx, f, later, "503"))
		}
	}
	// b is leased again by a fetcher at the moment of the resume.
	if _, err := e.s.pool.Exec(e.ctx, `UPDATE conduit.fetch_tasks SET lease_owner = 'f2', lease_expires_at = now() + interval '1 minute', due_at = $1 WHERE external_id = 'b'`, later); err != nil {
		t.Fatal(err)
	}
	if e.due(id) || e.due(other) {
		t.Fatal("setup: entities due before the resume")
	}

	intents, fetches, err := e.s.ResumeDeferred(e.ctx, "books")
	must(t, "resume", err)
	if intents != 2 || fetches != 1 {
		t.Fatalf("resumed %d intents and %d fetches, want 2 and 1", intents, fetches)
	}
	if !e.due(id) {
		t.Fatal("the entity of the resumed intents is not due")
	}
	if e.due(other) {
		t.Fatal("an entity with only non-deferred or other-connection work became due")
	}
	type row struct {
		state, class string
		attempts     int
		due          bool
	}
	read := func(in *store.Intent) row {
		var r row
		if err := e.s.pool.QueryRow(e.ctx, `SELECT state, last_class, attempts, next_attempt_at <= now() FROM conduit.intents WHERE id = $1`, in.ID).
			Scan(&r.state, &r.class, &r.attempts, &r.due); err != nil {
			t.Fatal(err)
		}
		return r
	}
	if r := read(parked); r != (row{"planned", "authorization_required", 2, true}) {
		t.Fatalf("parked intent %+v", r)
	}
	if r := read(unknown); r != (row{"unknown", "duplicate_miss", 1, true}) {
		t.Fatalf("unknown intent %+v", r)
	}
	if r := read(backoff); r.due {
		t.Fatalf("an intent in backoff was made due: %+v", r)
	}
	if r := read(elsewhere); r.due {
		t.Fatalf("an intent of another connection was made due: %+v", r)
	}
	dueFetch := map[string]bool{}
	rows, err := e.s.pool.Query(e.ctx, `SELECT external_id, due_at <= now() FROM conduit.fetch_tasks WHERE connection_id = 'books'`)
	must(t, "fetches", err)
	for rows.Next() {
		var x string
		var d bool
		must(t, "scan", rows.Scan(&x, &d))
		dueFetch[x] = d
	}
	if !dueFetch["a"] || dueFetch["b"] || dueFetch["c"] {
		t.Fatalf("fetch tasks due %v, want only a", dueFetch)
	}
	if i, f, err := e.s.ResumeDeferred(e.ctx, "books"); err != nil || i != 0 || f != 0 {
		t.Fatalf("second resume: %d %d %v", i, f, err)
	}
}
