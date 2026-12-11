package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/testkit/fakesys"
)

// Tests in this file cover every row of the state machine in ARCHITECTURE
// 11.1 on memstore with the simulated target. Row names are in the test
// names.

// baseline creates the entity's target record and returns the entity and a
// worker; the next source edit plans an update.
func baseline(t *testing.T, o envOpts) (*env, store.EntityID, *Worker) {
	t.Helper()
	e := newEnv(t, o)
	id := e.seed("Acme", "acme.test")
	w := e.worker("w1", nil)
	e.drive(w)
	e.assertConverged(id)
	return e, id, w
}

// planUpdate edits the source name and returns the target record id.
func planUpdate(e *env, id store.EntityID) string {
	e.crmEdit(id, "name", "Acme 2")
	return e.linkOf(id, "tgt", tgtObject).Key.ExternalID
}

func TestPlannedToSending(t *testing.T) {
	e := newEnv(t, envOpts{})
	id := e.seed("Acme", "acme.test")
	var seen *store.Intent
	var stored *store.Intent
	var lease store.Lease
	w := e.worker("w1", func(p HookPoint, l store.Lease, in *store.Intent) error {
		if p == HookAfterMarkSending && seen == nil {
			seen, lease = in, l
			stored = e.intent(in.ID)
		}
		return nil
	})
	now := e.clk.Now()
	e.step(w)
	if seen == nil {
		t.Fatal("no send")
	}
	if stored.State != store.IntentSending || stored.Attempts != 1 || !stored.SentAt.Equal(now) || stored.Fence != lease.Fence {
		t.Fatalf("stored before request: state %s attempts %d sent %v fence %d (lease %d)", stored.State, stored.Attempts, stored.SentAt, stored.Fence, lease.Fence)
	}
	if countCalls(e.tgt, fakesys.OpApply) != 1 {
		t.Fatal("expected exactly one request")
	}
	_ = id
}

func TestSendingToAppliedCreateInsertsLink(t *testing.T) {
	e, id, _ := baseline(t, envOpts{})
	in := e.lastIntent(id)
	l := e.linkOf(id, "tgt", tgtObject)
	if in.Kind != store.IntentCreate || in.State != store.IntentApplied || in.SettledAt.IsZero() {
		t.Fatalf("intent %+v", in)
	}
	if l.Origin != store.LinkCreated || in.ExternalID != l.Key.ExternalID {
		t.Fatalf("link %+v intent ext %q", l, in.ExternalID)
	}
	// The created record's response is folded as a verification observation.
	var verify int
	for _, ev := range e.mem.AllEvents() {
		if ev.Key == l.Key && ev.Origin == store.OriginVerify {
			verify++
		}
	}
	if verify != 1 {
		t.Fatalf("%d verification observations of the created record", verify)
	}
}

func TestSendingToAppliedUpdateSavesLink(t *testing.T) {
	e, id, w := baseline(t, envOpts{})
	ext := planUpdate(e, id)
	e.drive(w)
	in := e.lastIntent(id)
	if in.Kind != store.IntentUpdate || in.State != store.IntentApplied {
		t.Fatalf("update %+v", in)
	}
	rec, _ := e.tgt.Get(tgtObject, ext)
	if rec.Data["name"] != "Acme 2" {
		t.Fatalf("target %v", rec.Data)
	}
	sf := e.linkOf(id, "tgt", tgtObject).Shadow["name"]
	if string(sf.Value) != `"Acme 2"` {
		t.Fatalf("shadow %s", sf.Value)
	}
	if n := countCalls(e.tgt, fakesys.OpApply); n != 2 {
		t.Fatalf("%d writes, want create + update", n)
	}
}

// insertIntent writes an intent under a short setup lease, as a fold would.
func insertIntent(e *env, in *store.Intent) {
	e.t.Helper()
	l := mustEnqueueAndClaim(e, in.Entity)
	in.Fence = l.Fence
	if err := e.mem.WithEntity(e.ctx, l, func(tx store.EntityTx) error {
		snap, err := tx.Snapshot()
		if err != nil {
			return err
		}
		if in.LaneSeq == 0 {
			in.LaneSeq = snap.MaxLaneSeq[in.Lane()] + 1
		}
		return tx.InsertIntent(in)
	}); err != nil {
		e.t.Fatal(err)
	}
	if err := e.mem.ReleaseEntity(e.ctx, l, e.clk.Now()); err != nil {
		e.t.Fatal(err)
	}
}

func deleteIntent(e *env, id store.EntityID, ext string) *store.Intent {
	in := &store.Intent{ID: e.ids.New(), Tenant: "t1", Entity: id, Connection: "tgt", ObjectType: tgtObject, ExternalID: ext,
		Kind: store.IntentDelete, State: store.IntentPlanned, DeleteAction: "archive", NextAttemptAt: e.clk.Now()}
	insertIntent(e, in)
	return in
}

func TestSendingToAppliedDeleteTombstonesLink(t *testing.T) {
	e, id, w := baseline(t, envOpts{})
	ext := e.linkOf(id, "tgt", tgtObject).Key.ExternalID
	in := deleteIntent(e, id, ext)
	e.drive(w)
	if got := e.intent(in.ID); got.State != store.IntentApplied {
		t.Fatalf("delete %s", got.State)
	}
	if l := e.linkOf(id, "tgt", tgtObject); !l.Deleted {
		t.Fatal("link not tombstoned")
	}
	if len(e.tgt.Live(tgtObject)) != 0 {
		t.Fatal("record still live")
	}
}

func TestSendingRetryableToPlannedWithBackoff(t *testing.T) {
	for _, retryAfter := range []time.Duration{0, 7 * time.Second} {
		t.Run(fmt.Sprint(retryAfter), func(t *testing.T) {
			e, id, w := baseline(t, envOpts{})
			planUpdate(e, id)
			err := &connector.Error{Class: connector.ClassRetryable, Connection: "tgt", RetryAfter: retryAfter, Message: "429"}
			e.tgt.SetFault(failApply(connector.WriteUpdate, 1, false, err))
			now := e.clk.Now()
			e.step(w)
			in := e.lastIntent(id)
			if in.State != store.IntentPlanned || in.Attempts != 1 || in.LastClass != "retryable" {
				t.Fatalf("intent %s attempts %d class %s", in.State, in.Attempts, in.LastClass)
			}
			lo, hi := now.Add(800*time.Millisecond), now.Add(1200*time.Millisecond)
			if retryAfter > 0 {
				lo, hi = now.Add(retryAfter), now.Add(retryAfter)
			}
			if in.NextAttemptAt.Before(lo) || in.NextAttemptAt.After(hi) {
				t.Fatalf("next attempt %v not in [%v, %v]", in.NextAttemptAt, lo, hi)
			}
			e.drive(w)
			if got := e.intent(in.ID); got.State != store.IntentApplied || got.Attempts != 2 {
				t.Fatalf("after retry: %s attempts %d", got.State, got.Attempts)
			}
		})
	}
}

func TestSendingRetryableAtMaxAttemptsFails(t *testing.T) {
	e, id, _ := baseline(t, envOpts{})
	w := e.worker("w2", nil, func(o *Options) { o.Intents.MaxAttempts = 2 })
	planUpdate(e, id)
	e.tgt.SetFault(failApply(connector.WriteUpdate, -1, false, classErr(connector.ClassRetryable, "503 before write")))
	e.drive(w)
	in := e.lastIntent(id)
	if in.State != store.IntentFailed || in.Attempts != 2 {
		t.Fatalf("intent %s attempts %d", in.State, in.Attempts)
	}
	dls := e.deadLetters(store.DeadIntent)
	if len(dls) != 1 || dls[0].Ref != in.ID.String() || dls[0].Class != "retryable" {
		t.Fatalf("dead letters %+v", dls)
	}
}

func TestSendingUncertainToUnknown(t *testing.T) {
	cases := map[string]error{
		"classified":   classErr(connector.ClassUncertain, "read timeout after write"),
		"unclassified": errors.New("connection reset by peer"),
		"deadline":     fmt.Errorf("post: %w", context.DeadlineExceeded),
	}
	for name, err := range cases {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, envOpts{})
			id := e.seed("Acme", "acme.test")
			e.tgt.SetFault(failApply(connector.WriteCreate, 1, false, err))
			w := e.worker("w1", nil)
			e.step(w)
			in := e.lastIntent(id)
			if in.State != store.IntentUnknown || !in.NextAttemptAt.Equal(in.SentAt.Add(testSettle)) {
				t.Fatalf("intent %s next %v sent %v", in.State, in.NextAttemptAt, in.SentAt)
			}
			e.drive(w)
			e.assertConverged(id)
		})
	}
}

func TestSendingDuplicateOnCreateToUnknown(t *testing.T) {
	e := newEnv(t, envOpts{mode: connector.CreateRequestID})
	id := e.seed("Acme", "acme.test")
	// The provider applied our create earlier and now reports a duplicate.
	e.tgt.SetFault(failApply(connector.WriteCreate, 1, true, classErr(connector.ClassDuplicate, "name already exists")))
	w := e.worker("w1", nil)
	e.step(w)
	if in := e.lastIntent(id); in.State != store.IntentUnknown || in.LastClass != "duplicate" {
		t.Fatalf("intent %s %s", in.State, in.LastClass)
	}
	e.drive(w)
	e.assertConverged(id)
	if n := countCalls(e.tgt, fakesys.OpApply); n != 1 {
		t.Fatalf("%d creates sent; the duplicate must be resolved by lookup", n)
	}
}

// A duplicate that the identity lookup cannot explain (the conflicting
// record is outside what the lookup searches) is retried once, then failed
// with an identity dead letter rather than resent until MaxAttempts.
func TestRepeatedUnresolvedDuplicateOnCreateFails(t *testing.T) {
	e := newEnv(t, envOpts{mode: connector.CreateRequestID})
	id := e.seed("Acme", "acme.test")
	e.tgt.SetFault(failApply(connector.WriteCreate, -1, false, classErr(connector.ClassDuplicate, "name is used by a vendor")))
	w := e.worker("w1", nil)
	e.drive(w)
	in := e.lastIntent(id)
	if in.State != store.IntentFailed || in.Attempts != 2 {
		t.Fatalf("intent %s after %d attempts (class %s), want failed after 2", in.State, in.Attempts, in.LastClass)
	}
	if n := countCalls(e.tgt, fakesys.OpApply); n != 2 {
		t.Fatalf("%d creates sent, want 2", n)
	}
	dls := e.deadLetters(store.DeadIdentity)
	if len(dls) != 1 || dls[0].Class != "duplicate_unresolved" || dls[0].Ref != in.ID.String() {
		t.Fatalf("identity dead letters = %+v", dls)
	}
	if live := e.tgt.Live(tgtObject); len(live) != 0 {
		t.Fatalf("%d records created", len(live))
	}
}

// A duplicate whose conflicting record goes away before the resend is
// created normally on the second attempt.
func TestUnresolvedDuplicateOnCreateRetriedOnce(t *testing.T) {
	e := newEnv(t, envOpts{mode: connector.CreateRequestID})
	id := e.seed("Acme", "acme.test")
	e.tgt.SetFault(failApply(connector.WriteCreate, 1, false, classErr(connector.ClassDuplicate, "name is used by a vendor")))
	w := e.worker("w1", nil)
	e.drive(w)
	e.assertConverged(id)
	if n := countCalls(e.tgt, fakesys.OpApply); n != 2 {
		t.Fatalf("%d creates sent, want 2", n)
	}
	if dls := e.deadLetters(store.DeadIdentity); len(dls) != 0 {
		t.Fatalf("identity dead letters = %+v", dls)
	}
}

func TestSendingTerminalFailures(t *testing.T) {
	cases := []struct {
		name  string
		class connector.Class
		want  store.IntentState
		dl    bool
		fetch bool
	}{
		{"duplicate_on_update", connector.ClassDuplicate, store.IntentFailed, true, false},
		{"conflict", connector.ClassConflict, store.IntentSuperseded, false, true},
		{"not_found", connector.ClassNotFound, store.IntentSuperseded, false, true},
		{"rejected", connector.ClassRejected, store.IntentFailed, true, false},
		{"unavailable", connector.ClassUnavailable, store.IntentFailed, true, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e, id, w := baseline(t, envOpts{})
			ext := planUpdate(e, id)
			e.tgt.SetFault(failApply(connector.WriteUpdate, 1, false, classErr(c.class, c.name)))
			e.step(w)
			var upd *store.Intent
			for _, in := range e.laneIntents(id) {
				if in.Kind == store.IntentUpdate {
					upd = in
					break
				}
			}
			if upd.State != c.want || upd.LastClass != c.class.String() {
				t.Fatalf("update %s class %s, want %s", upd.State, upd.LastClass, c.want)
			}
			dls := e.deadLetters(store.DeadIntent)
			if c.dl != (len(dls) == 1) || (c.dl && (dls[0].Ref != upd.ID.String() || dls[0].Class != c.class.String())) {
				t.Fatalf("dead letters %+v", dls)
			}
			e.drainFetches()
			wantKey := store.RecordKey{Connection: "tgt", ObjectType: tgtObject, ExternalID: ext}
			got := slices.ContainsFunc(e.fetched, func(ft store.FetchTask) bool { return ft.Key == wantKey && ft.Reason == "conflict" })
			if got != c.fetch {
				t.Fatalf("refetch enqueued %v, want %v (%+v)", got, c.fetch, e.fetched)
			}
		})
	}
}

func TestSendingAuthBackToPlannedUncounted(t *testing.T) {
	e, id, w := baseline(t, envOpts{})
	planUpdate(e, id)
	e.tgt.SetFault(failApply(connector.WriteUpdate, 1, false, classErr(connector.ClassAuth, "invalid_grant")))
	now := e.clk.Now()
	e.step(w)
	in := e.lastIntent(id)
	if in.State != store.IntentPlanned || in.Attempts != 0 || !in.NextAttemptAt.Equal(now.Add(5*time.Minute)) {
		t.Fatalf("intent %s attempts %d next %v", in.State, in.Attempts, in.NextAttemptAt)
	}
	if len(e.mem.DeadLetters()) != 0 {
		t.Fatal("auth failure must not dead-letter")
	}
	e.drive(w)
	if got := e.intent(in.ID); got.State != store.IntentApplied || got.Attempts != 1 {
		t.Fatalf("after re-authorization: %s attempts %d", got.State, got.Attempts)
	}
}

func TestDeadHolderSendingBecomesUnknown(t *testing.T) {
	e := newEnv(t, envOpts{})
	id := e.seed("Acme", "acme.test")
	a := e.worker("A", func(p HookPoint, _ store.Lease, _ *store.Intent) error {
		if p == HookAfterMarkSending {
			return errors.New("crash")
		}
		return nil
	})
	if _, err := a.Step(e.ctx); !errors.Is(err, ErrCrashed) {
		t.Fatalf("step: %v", err)
	}
	sent := e.lastIntent(id)
	e.clk.Advance(testTTL + time.Second)
	var atFold *store.Intent
	var bLease store.Lease
	b := e.worker("B", func(p HookPoint, l store.Lease, _ *store.Intent) error {
		if p == HookAfterFold && atFold == nil {
			atFold, bLease = e.intent(sent.ID), l
		}
		return nil
	})
	e.step(b)
	if atFold.State != store.IntentUnknown || atFold.Fence != bLease.Fence || atFold.LastClass != "abandoned" ||
		!atFold.NextAttemptAt.Equal(sent.SentAt.Add(testSettle)) {
		t.Fatalf("after recovery fold: %+v", atFold)
	}
	e.drive(b)
	e.assertConverged(id)
}

func TestUnknownCreateLookupFindsRecord(t *testing.T) {
	for _, mode := range []connector.CreateIdempotency{connector.CreateUpsert, connector.CreateRequestID, connector.CreateLookup} {
		t.Run(string(mode), func(t *testing.T) {
			e := newEnv(t, envOpts{mode: mode, lookupLag: testSettle / 2})
			id := e.seed("Acme", "acme.test")
			e.tgt.SetFault(failApply(connector.WriteCreate, 1, true, classErr(connector.ClassUncertain, "response lost")))
			w := e.worker("w1", nil)
			e.step(w)
			if in := e.lastIntent(id); in.State != store.IntentUnknown {
				t.Fatalf("after lost response: %s", in.State)
			}
			e.clk.Advance(testSettle)
			e.step(w)
			in := e.lastIntent(id)
			if in.State != store.IntentApplied || in.Attempts != 1 {
				t.Fatalf("after lookup: %s attempts %d", in.State, in.Attempts)
			}
			if n := countCalls(e.tgt, fakesys.OpLookup); n != 1 {
				t.Fatalf("%d lookups", n)
			}
			e.drive(w)
			e.assertConverged(id)
		})
	}
}

func TestUnknownCreateLookupEmptyToPlanned(t *testing.T) {
	for _, mode := range []connector.CreateIdempotency{connector.CreateUpsert, connector.CreateRequestID} {
		t.Run(string(mode), func(t *testing.T) {
			e := newEnv(t, envOpts{mode: mode})
			id := e.seed("Acme", "acme.test")
			e.tgt.SetFault(failApply(connector.WriteCreate, 1, false, classErr(connector.ClassUncertain, "timeout")))
			log := &stateLog{}
			w := e.worker("w1", log.hook)
			e.step(w)
			e.clk.Advance(testSettle)
			e.step(w)
			want := []store.IntentState{store.IntentSending, store.IntentUnknown, store.IntentPlanned, store.IntentSending, store.IntentApplied}
			if got := log.get(); !slices.Equal(got, want) {
				t.Fatalf("states %v, want %v", got, want)
			}
			in := e.lastIntent(id)
			if in.Attempts != 2 || countCalls(e.tgt, fakesys.OpLookup) != 1 {
				t.Fatalf("attempts %d lookups %d", in.Attempts, countCalls(e.tgt, fakesys.OpLookup))
			}
			// The resend reused the intent id: request-id de-duplication
			// and upsert-by-marker see the same identity.
			var ids []string
			for _, c := range e.tgt.Calls() {
				if c.Op == fakesys.OpApply {
					ids = append(ids, c.Req.IntentID)
				}
			}
			if len(ids) != 2 || ids[0] != ids[1] || ids[0] != in.ID.String() {
				t.Fatalf("request ids %v", ids)
			}
			e.drive(w)
			e.assertConverged(id)
		})
	}
}

func TestUnknownCreateLookupOnlyNeedsTwoSpacedMisses(t *testing.T) {
	e := newEnv(t, envOpts{mode: connector.CreateLookup, lookupLag: testSettle / 2})
	id := e.seed("Acme", "acme.test")
	e.tgt.SetFault(failApply(connector.WriteCreate, 1, false, classErr(connector.ClassUncertain, "timeout")))
	w := e.worker("w1", nil)
	e.step(w)
	e.clk.Advance(testSettle)
	e.step(w)
	in := e.lastIntent(id)
	if in.State != store.IntentUnknown || in.LastClass != lastClassVerifyMiss || !in.NextAttemptAt.Equal(e.clk.Now().Add(testSettle)) {
		t.Fatalf("after first miss: %s %s next %v", in.State, in.LastClass, in.NextAttemptAt)
	}
	if countCalls(e.tgt, fakesys.OpApply) != 1 {
		t.Fatal("resent after a single empty lookup")
	}
	e.clk.Advance(testSettle)
	e.step(w)
	in = e.lastIntent(id)
	if in.State != store.IntentApplied || in.Attempts != 2 || countCalls(e.tgt, fakesys.OpLookup) != 2 {
		t.Fatalf("after second miss: %s attempts %d lookups %d", in.State, in.Attempts, countCalls(e.tgt, fakesys.OpLookup))
	}
	e.drive(w)
	e.assertConverged(id)
}

func TestUnknownLookupErrorStaysUnknownNeverFails(t *testing.T) {
	e := newEnv(t, envOpts{mode: connector.CreateRequestID})
	id := e.seed("Acme", "acme.test")
	e.tgt.SetFault(func(op fakesys.Op, _ string, req *connector.WriteRequest) *fakesys.Fault {
		switch {
		case op == fakesys.OpApply:
			return &fakesys.Fault{Applied: true, Err: classErr(connector.ClassUncertain, "response lost")}
		case op == fakesys.OpLookup:
			return &fakesys.Fault{Err: classErr(connector.ClassRetryable, "search unavailable")}
		}
		return nil
	})
	w := e.worker("w1", nil, func(o *Options) { o.Intents.MaxAttempts = 1 })
	e.step(w)
	var prevWait time.Duration
	for i := 0; i < 40; i++ {
		in := e.lastIntent(id)
		if in.State != store.IntentUnknown {
			t.Fatalf("round %d: %s; an unverifiable outcome must stay UNKNOWN", i, in.State)
		}
		wait := in.NextAttemptAt.Sub(e.clk.Now())
		if i > 2 && wait < prevWait/2 {
			t.Fatalf("round %d: backoff shrank from %v to %v", i, prevWait, wait)
		}
		prevWait = wait
		e.clk.Set(in.NextAttemptAt)
		e.step(w)
	}
	if prevWait < 10*time.Minute {
		t.Fatalf("backoff did not grow toward the maximum: %v", prevWait)
	}
	if len(e.mem.DeadLetters()) != 0 || countCalls(e.tgt, fakesys.OpApply) != 1 {
		t.Fatal("unverified intent was failed or resent")
	}
	e.tgt.SetFault(nil)
	e.drive(w)
	e.assertConverged(id)
}

func TestUnknownUpdateFetchMatchesToApplied(t *testing.T) {
	e, id, w := baseline(t, envOpts{})
	planUpdate(e, id)
	e.tgt.SetFault(failApply(connector.WriteUpdate, 1, true, classErr(connector.ClassUncertain, "response lost")))
	e.step(w)
	upd := e.lastIntent(id)
	if upd.State != store.IntentUnknown {
		t.Fatalf("%s", upd.State)
	}
	e.clk.Advance(testSettle)
	e.step(w)
	if got := e.intent(upd.ID); got.State != store.IntentApplied || got.Attempts != 1 {
		t.Fatalf("%s attempts %d", got.State, got.Attempts)
	}
	if countCalls(e.tgt, fakesys.OpFetch) != 1 || countCalls(e.tgt, fakesys.OpApply) != 2 {
		t.Fatal("verification must read once and never resend")
	}
}

func TestUnknownUpdateFetchOtherContentSupersedes(t *testing.T) {
	e, id, w := baseline(t, envOpts{})
	ext := planUpdate(e, id)
	e.tgt.SetFault(failApply(connector.WriteUpdate, 1, false, classErr(connector.ClassUncertain, "timeout")))
	e.step(w)
	upd := e.lastIntent(id)
	e.clk.Advance(testSettle)
	e.step(w)
	if got := e.intent(upd.ID); got.State != store.IntentSuperseded {
		t.Fatalf("%s", got.State)
	}
	var verify *store.Event
	for _, ev := range e.mem.AllEvents() {
		if ev.Key.Connection == "tgt" && ev.Origin == store.OriginVerify && ev.Causation == "intent:"+upd.ID.String() {
			verify = &ev
		}
	}
	if verify == nil || verify.Kind != store.EventObserved {
		t.Fatal("no verification observation appended")
	}
	// The merge re-planned from the observation and a new intent applied it.
	e.drive(w)
	rec, _ := e.tgt.Get(tgtObject, ext)
	if rec.Data["name"] != "Acme 2" {
		t.Fatalf("target %v", rec.Data)
	}
	if last := e.lastIntent(id); last.ID == upd.ID || last.State != store.IntentApplied {
		t.Fatalf("re-plan %+v", last)
	}
}

func TestUnknownUpdateFetchNotFoundSupersedesWithDeletedEvent(t *testing.T) {
	e, id, w := baseline(t, envOpts{})
	ext := planUpdate(e, id)
	e.tgt.SetFault(failApply(connector.WriteUpdate, 1, false, classErr(connector.ClassUncertain, "timeout")))
	e.step(w)
	upd := e.lastIntent(id)
	e.tgt.Delete(tgtObject, ext)
	e.clk.Advance(testSettle)
	e.step(w)
	if got := e.intent(upd.ID); got.State != store.IntentSuperseded {
		t.Fatalf("%s", got.State)
	}
	found := false
	for _, ev := range e.mem.AllEvents() {
		if ev.Origin == store.OriginVerify && ev.Kind == store.EventDeleted && ev.Key.ExternalID == ext {
			found = true
		}
	}
	if !found || !e.linkOf(id, "tgt", tgtObject).Deleted {
		t.Fatal("deleted observation not appended and folded")
	}
}

func TestUnknownDeleteFetchDeletedToApplied(t *testing.T) {
	e, id, w := baseline(t, envOpts{})
	ext := e.linkOf(id, "tgt", tgtObject).Key.ExternalID
	e.tgt.SetFault(failApply(connector.WriteDelete, 1, true, classErr(connector.ClassUncertain, "timeout")))
	in := deleteIntent(e, id, ext)
	e.step(w)
	if got := e.intent(in.ID); got.State != store.IntentUnknown {
		t.Fatalf("%s", got.State)
	}
	e.clk.Advance(testSettle)
	e.step(w)
	if got := e.intent(in.ID); got.State != store.IntentApplied || !e.linkOf(id, "tgt", tgtObject).Deleted {
		t.Fatalf("%s", got.State)
	}
}

func TestUnknownSettledByObservation(t *testing.T) {
	e, id, w := baseline(t, envOpts{})
	ext := planUpdate(e, id)
	e.tgt.SetFault(failApply(connector.WriteUpdate, 1, true, classErr(connector.ClassUncertain, "response lost")))
	e.step(w)
	upd := e.lastIntent(id)
	// Before the settle delay a webhook-triggered fetch shows our write.
	rec, _ := e.tgt.Get(tgtObject, ext)
	e.observe(id, store.RecordKey{Connection: "tgt", ObjectType: tgtObject, ExternalID: ext}, rec)
	fetches := countCalls(e.tgt, fakesys.OpFetch)
	e.step(w)
	if got := e.intent(upd.ID); got.State != store.IntentApplied || got.ResultVersion != rec.Version {
		t.Fatalf("%s version %d", got.State, got.ResultVersion)
	}
	if countCalls(e.tgt, fakesys.OpFetch) != fetches {
		t.Fatal("settled by observation must not need a verification read")
	}
}

func TestUnknownCreateSettledByMarkerLink(t *testing.T) {
	e := newEnv(t, envOpts{mode: connector.CreateLookup, lookupLag: time.Hour})
	id := e.seed("Acme", "acme.test")
	e.tgt.SetFault(failApply(connector.WriteCreate, 1, true, classErr(connector.ClassUncertain, "response lost")))
	w := e.worker("w1", nil)
	e.step(w)
	// The search index lags, but a webhook delivers our record and intake
	// links it by its identity marker.
	e.intakeLinkByMarker(id, e.tgt.Live(tgtObject)[0])
	e.step(w)
	in := e.lastIntent(id)
	if in.State != store.IntentApplied || in.ExternalID != e.tgt.Live(tgtObject)[0].ID {
		t.Fatalf("%+v", in)
	}
	e.drive(w)
	e.assertConverged(id)
}

func TestFailedRequeueIsSentAgain(t *testing.T) {
	e, id, w := baseline(t, envOpts{})
	planUpdate(e, id)
	e.tgt.SetFault(failApply(connector.WriteUpdate, 1, false, classErr(connector.ClassRejected, "validation")))
	e.drive(w)
	failed := e.lastIntent(id)
	if failed.State != store.IntentFailed {
		t.Fatal(failed.State)
	}
	// Operator requeue (store Ops): FAILED -> PLANNED with attempts reset.
	ls := []store.Lease{mustEnqueueAndClaim(e, id)}
	if err := e.mem.WithEntity(e.ctx, ls[0], func(tx store.EntityTx) error {
		re := *failed
		re.State, re.Attempts, re.NextAttemptAt, re.Fence = store.IntentPlanned, 0, e.clk.Now(), ls[0].Fence
		return tx.TransitionIntent(&re, store.IntentFailed)
	}); err != nil {
		t.Fatal(err)
	}
	if err := e.mem.ReleaseEntity(e.ctx, ls[0], e.clk.Now()); err != nil {
		t.Fatal(err)
	}
	e.drive(w)
	if got := e.intent(failed.ID); got.State != store.IntentApplied || got.Attempts != 1 {
		t.Fatalf("%s attempts %d", got.State, got.Attempts)
	}
}

func mustEnqueueAndClaim(e *env, id store.EntityID) store.Lease {
	e.t.Helper()
	// Claim only this entity: a setup lease on anything else would block it.
	if err := e.mem.WithIntake(e.ctx, func(tx store.IntakeTx) error { return tx.EnqueueEntity(id, "t1", e.clk.Now()) }); err != nil {
		e.t.Fatal(err)
	}
	ls, err := e.mem.ClaimEntities(e.ctx, "operator", 1, time.Minute)
	if err != nil || len(ls) != 1 {
		e.t.Fatalf("claim %v %d", err, len(ls))
	}
	return ls[0]
}

func TestPlannedSupersededByNewerPlan(t *testing.T) {
	e, id, w := baseline(t, envOpts{})
	planUpdate(e, id)
	e.tgt.SetFault(failApply(connector.WriteUpdate, 1, false, classErr(connector.ClassRetryable, "429")))
	e.step(w)
	first := e.lastIntent(id)
	if first.State != store.IntentPlanned {
		t.Fatal(first.State)
	}
	e.crmEdit(id, "name", "Acme 3")
	e.drive(w)
	if got := e.intent(first.ID); got.State != store.IntentSuperseded {
		t.Fatalf("old plan %s", got.State)
	}
	last := e.lastIntent(id)
	if last.State != store.IntentApplied || last.LaneSeq <= first.LaneSeq || string(last.Patch[0].Value) != `"Acme 3"` {
		t.Fatalf("new plan %+v", last)
	}
}

func TestPoisonEventDeadLetteredAndSkipped(t *testing.T) {
	e := newEnv(t, envOpts{})
	id := e.seed("Acme", "acme.test")
	key := e.linkOf(id, "crm", crmObject).Key
	if err := e.mem.WithIntake(e.ctx, func(tx store.IntakeTx) error {
		return tx.AppendEvent(&store.Event{Tenant: "t1", Entity: id, Key: key, Kind: store.EventObserved, Origin: store.OriginPoll,
			Version: 99, PayloadSchema: 1, Payload: json.RawMessage(`{"name": "Acme",`)})
	}); err != nil {
		t.Fatal(err)
	}
	w := e.worker("w1", nil)
	e.drive(w)
	e.assertConverged(id)
	dls := e.deadLetters(store.DeadEvent)
	evs := e.mem.AllEvents()
	if len(dls) != 1 || dls[0].Ref != fmt.Sprint(evs[1].Seq) {
		t.Fatalf("dead letters %+v", dls)
	}
	var ent *store.Entity
	for _, x := range e.mem.AllEntities() {
		if x.ID == id {
			ent = x
		}
	}
	if ent.AppliedSeq != evs[len(evs)-1].Seq {
		t.Fatalf("applied seq %d, last event %d", ent.AppliedSeq, evs[len(evs)-1].Seq)
	}
}

func TestMissingConnectorDefersWithoutFailing(t *testing.T) {
	e := newEnv(t, envOpts{})
	id := e.seed("Acme", "acme.test")
	w := e.worker("w1", nil, func(o *Options) { o.Connectors = connector.Set{"crm": e.crm} })
	e.step(w) // folds the source observation; nothing is planned without target capabilities
	create := &store.Intent{ID: e.ids.New(), Tenant: "t1", Entity: id, Connection: "tgt", ObjectType: tgtObject,
		Kind: store.IntentCreate, State: store.IntentPlanned, NextAttemptAt: e.clk.Now(),
		Patch: []store.PatchOp{{Path: "name", Value: json.RawMessage(`"Acme"`)}}}
	insertIntent(e, create)
	now := e.clk.Now()
	e.step(w)
	in := e.lastIntent(id)
	if in.State != store.IntentPlanned || in.LastClass != "unavailable" || !in.NextAttemptAt.Equal(now.Add(5*time.Minute)) {
		t.Fatalf("%+v", in)
	}
}
