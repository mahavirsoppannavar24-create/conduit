package storetest

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/conduitsync/conduit/internal/store"
)

// Claims hand out due, unleased entities oldest-due first, each with a
// fresh fence; future work and leased work are not claimable.
func testClaimOrderAndDue(h *harness) {
	t := h.t
	now := h.now()
	a, b, c := h.newEntity("t1"), h.newEntity("t1"), h.newEntity("t1")
	h.mustIntake(func(tx store.IntakeTx) error {
		if err := tx.EnqueueEntity(a, "t1", now.Add(-1*time.Second)); err != nil {
			return err
		}
		if err := tx.EnqueueEntity(b, "t1", now.Add(-2*time.Second)); err != nil {
			return err
		}
		return tx.EnqueueEntity(c, "t1", now.Add(time.Hour))
	})
	if ls := h.claim("w1", 0, longTTL); len(ls) != 0 {
		t.Fatalf("limit 0 claimed %v", ls)
	}
	first := h.claim("w1", 1, longTTL)
	if len(first) != 1 || first[0].Entity != b {
		t.Fatalf("first claim = %+v, want the oldest due entity %s", first, b)
	}
	l := first[0]
	if l.Owner != "w1" || l.Tenant != "t1" || l.Fence <= 0 || l.Gen <= 0 {
		t.Fatalf("lease fields: %+v", l)
	}
	if l.ExpiresAt.Before(now.Add(longTTL)) {
		t.Fatalf("lease expires %v, want >= %v", l.ExpiresAt, now.Add(longTTL))
	}
	second := h.claim("w2", 10, longTTL)
	if len(second) != 1 || second[0].Entity != a {
		t.Fatalf("second claim = %+v, want only %s (b leased, c not due)", second, a)
	}
	if second[0].Fence <= l.Fence {
		t.Fatalf("fences not increasing: %d then %d", l.Fence, second[0].Fence)
	}
	if bl := h.backlog("t1"); bl.DueEntities != 2 {
		t.Fatalf("backlog = %+v, want 2 due entities (leased work still counts)", bl)
	}
	// Enqueueing earlier pulls the due time forward (earliest wins).
	h.mustIntake(func(tx store.IntakeTx) error { return tx.EnqueueEntity(c, "t1", now.Add(-3*time.Second)) })
	h.claimOne("w3", longTTL, c)
	// Enqueueing later never pushes due work back.
	d := h.newEntity("t1")
	h.mustIntake(func(tx store.IntakeTx) error { return tx.EnqueueEntity(d, "t1", now.Add(-time.Second)) })
	h.mustIntake(func(tx store.IntakeTx) error { return tx.EnqueueEntity(d, "t1", now.Add(time.Hour)) })
	h.claimOne("w4", longTTL, d)
	// Unknown entities cannot be enqueued.
	err := h.intake(func(tx store.IntakeTx) error { return tx.EnqueueEntity(h.ids.New(), "t1", now) })
	wantErr(t, "enqueue unknown entity", err, store.ErrNotFound)
}

// Renewal extends a lease; release honours next and the work generation.
func testRenewAndRelease(h *harness) {
	t := h.t
	k := key("crm", "company", "1")
	id := h.newEntity("t")
	h.observed("t", id, k, 1, `{"n":1}`)
	l := h.claimOne("w", longTTL, id)

	h.advance(50 * time.Millisecond)
	r, err := h.s.RenewEntity(h.ctx, l, 2*longTTL)
	noErr(t, "renew", err)
	if !r.ExpiresAt.After(l.ExpiresAt) || r.Fence != l.Fence || r.Gen != l.Gen {
		t.Fatalf("renewed lease %+v from %+v", r, l)
	}

	// No new work and zero next: the entity leaves the queue.
	noErr(t, "release idle", h.s.ReleaseEntity(h.ctx, r, time.Time{}))
	h.claimNone("w")
	if b := h.backlog("t"); b.DueEntities != 0 {
		t.Fatalf("backlog after idle release = %+v", b)
	}
	h.advance(expireAdv)
	h.claimNone("w")

	// Release with a future next: due at next, not before.
	h.observed("t", id, k, 2, `{"n":2}`)
	l = h.claimOne("w", longTTL, id)
	noErr(t, "release with next", h.s.ReleaseEntity(h.ctx, l, h.now().Add(shortTTL)))
	h.claimNone("w")
	h.advance(expireAdv)
	l = h.claimOne("w", longTTL, id)

	// An event appended during the lease moves the generation: release keeps
	// the entity due now even with zero next.
	h.observed("t", id, k, 3, `{"n":3}`)
	noErr(t, "release after new event", h.s.ReleaseEntity(h.ctx, l, time.Time{}))
	l2 := h.claimOne("w", longTTL, id)
	if l2.Gen == l.Gen {
		t.Fatalf("generation did not move: %d", l2.Gen)
	}

	// EnqueueEntity during the lease moves the generation too, even when the
	// enqueued due time is in the future.
	later := h.now().Add(time.Hour)
	h.mustIntake(func(tx store.IntakeTx) error { return tx.EnqueueEntity(id, "t", later) })
	noErr(t, "release after enqueue", h.s.ReleaseEntity(h.ctx, l2, later))
	l3 := h.claimOne("w", longTTL, id)
	noErr(t, "final release", h.s.ReleaseEntity(h.ctx, l3, time.Time{}))
	h.claimNone("w")
}

// Every fenced method rejects a lease that was taken over or whose owner
// does not match, and changes nothing.
func testFencing(h *harness) {
	t := h.t
	ctx := h.ctx
	id := h.newEntity("t")
	h.observed("t", id, key("crm", "company", "1"), 1, `{}`)
	l1 := h.claimOne("w1", shortTTL, id)
	h.advance(expireAdv)
	l2 := h.claimOne("w2", longTTL, id)
	if l2.Fence <= l1.Fence {
		t.Fatalf("takeover fence %d not above %d", l2.Fence, l1.Fence)
	}

	called := false
	err := h.with(l1, func(store.EntityTx) error { called = true; return nil })
	wantErr(t, "WithEntity stale", err, store.ErrFenced)
	if called {
		t.Fatal("fn ran under a stale lease")
	}
	_, err = h.s.RenewEntity(ctx, l1, longTTL)
	wantErr(t, "RenewEntity stale", err, store.ErrFenced)
	wantErr(t, "ReleaseEntity stale", h.s.ReleaseEntity(ctx, l1, time.Time{}), store.ErrFenced)

	wrongOwner := l2
	wrongOwner.Owner = "intruder"
	wantErr(t, "WithEntity wrong owner", h.with(wrongOwner, func(store.EntityTx) error { return nil }), store.ErrFenced)
	_, err = h.s.RenewEntity(ctx, wrongOwner, longTTL)
	wantErr(t, "RenewEntity wrong owner", err, store.ErrFenced)
	wantErr(t, "ReleaseEntity wrong owner", h.s.ReleaseEntity(ctx, wrongOwner, time.Time{}), store.ErrFenced)
	wrongFence := l2
	wrongFence.Fence += 1000
	wantErr(t, "WithEntity wrong fence", h.with(wrongFence, func(store.EntityTx) error { return nil }), store.ErrFenced)

	// The rejected calls changed nothing: l2 still holds the entity.
	h.mustWith(l2, func(store.EntityTx) error { return nil })
	h.claimNone("w3")
	noErr(t, "release current", h.s.ReleaseEntity(ctx, l2, time.Time{}))

	// Fetch tasks.
	k := key("crm", "company", "9")
	h.mustIntake(func(tx store.IntakeTx) error { return tx.EnqueueFetch(k, "t", time.Time{}, "webhook", false) })
	f1 := h.claimFetches("w1", shortTTL)
	h.advance(expireAdv)
	f2 := h.claimFetches("w2", longTTL)
	if len(f1) != 1 || len(f2) != 1 || f2[0].Fence <= f1[0].Fence {
		t.Fatalf("fetch takeover: %+v then %+v", f1, f2)
	}
	wantErr(t, "RetryFetch stale", h.s.RetryFetch(ctx, f1[0], h.now(), "x"), store.ErrFenced)
	wantErr(t, "DeadFetch stale", h.s.DeadFetch(ctx, f1[0], &store.DeadLetter{Tenant: "t", Kind: store.DeadFetch,
		Ref: k.String(), Message: "x"}), store.ErrFenced)
	wantErr(t, "CompleteFetch stale", h.intake(func(tx store.IntakeTx) error { return tx.CompleteFetch(f1[0]) }),
		store.ErrFenced)
	h.mustIntake(func(tx store.IntakeTx) error { return tx.CompleteFetch(f2[0]) })
	if fs := h.claimFetches("w3", longTTL); len(fs) != 0 {
		t.Fatalf("completed task still claimable: %+v", fs)
	}

	// Cursors.
	ck := store.CursorKey{Connection: "crm", Stream: "companies"}
	c1, err := h.s.ClaimCursor(ctx, ck, "t", "w1", shortTTL)
	noErr(t, "claim cursor", err)
	h.advance(expireAdv)
	c2, err := h.s.ClaimCursor(ctx, ck, "t", "w2", longTTL)
	noErr(t, "take over cursor", err)
	if c2.Fence <= c1.Fence {
		t.Fatalf("cursor takeover fence %d not above %d", c2.Fence, c1.Fence)
	}
	_, err = h.s.RenewCursor(ctx, c1, longTTL)
	wantErr(t, "RenewCursor stale", err, store.ErrFenced)
	wantErr(t, "ReleaseCursor stale", h.s.ReleaseCursor(ctx, c1), store.ErrFenced)
	wantErr(t, "SetCursorStatus stale", h.s.SetCursorStatus(ctx, c1, store.CursorPaused, "x"), store.ErrFenced)
	wantErr(t, "AdvanceCursor stale", h.intake(func(tx store.IntakeTx) error {
		return tx.AdvanceCursor(c1, json.RawMessage(`{"after":1}`))
	}), store.ErrFenced)
	r, err := h.s.RenewCursor(ctx, c2, longTTL)
	noErr(t, "renew current cursor", err)
	if r.Status != store.CursorActive || string(r.Position) != "null" {
		t.Fatalf("rejected cursor writes changed state: %+v", r)
	}
}

// An expired lease that nobody took over is still valid (fencing is about
// takeover, not the clock); once taken over, the new holder has a higher
// fence and exclusive use.
func testExpiredTakeover(h *harness) {
	t := h.t
	id := h.newEntity("t")
	h.observed("t", id, key("crm", "company", "1"), 1, `{}`)
	l1 := h.claimOne("w1", shortTTL, id)
	h.advance(expireAdv)
	h.mustWith(l1, func(tx store.EntityTx) error {
		_, err := tx.Snapshot()
		return err
	})
	r, err := h.s.RenewEntity(h.ctx, l1, shortTTL)
	noErr(t, "renew expired but not taken over", err)
	h.claimNone("w2")
	h.advance(expireAdv)
	l2 := h.claimOne("w2", longTTL, id)
	if l2.Fence <= r.Fence || l2.Owner != "w2" {
		t.Fatalf("takeover lease %+v after %+v", l2, r)
	}
	// Fences are global: an unrelated claim afterwards draws a higher one.
	h.mustIntake(func(tx store.IntakeTx) error {
		return tx.EnqueueFetch(key("crm", "company", "2"), "t", time.Time{}, "", false)
	})
	fs := h.claimFetches("w3", longTTL)
	if len(fs) != 1 || fs[0].Fence <= l2.Fence {
		t.Fatalf("fetch fence %+v not above entity fence %d", fs, l2.Fence)
	}
}

// Fetch tasks coalesce per record key; a re-hint during a lease re-arms
// the task when it completes.
func testFetchCoalescing(h *harness) {
	t := h.t
	ctx := h.ctx
	now := h.now()
	k := key("books", "Customer", "42")
	h.mustIntake(func(tx store.IntakeTx) error {
		if err := tx.EnqueueFetch(k, "t", now.Add(time.Hour), "poll", false); err != nil {
			return err
		}
		if err := tx.EnqueueFetch(k, "t", now.Add(-time.Second), "webhook", true); err != nil {
			return err
		}
		return tx.EnqueueFetch(k, "t", now.Add(time.Hour), "", false)
	})
	if b := h.backlog("t"); b.DueFetches != 1 {
		t.Fatalf("backlog = %+v, want one coalesced due fetch", b)
	}
	fs := h.claimFetches("f1", longTTL)
	if len(fs) != 1 {
		t.Fatalf("claimed %d tasks, want 1 coalesced task", len(fs))
	}
	f := fs[0]
	if f.Key != k || f.Tenant != "t" || f.Owner != "f1" || !f.HintDeleted || f.Reason != "webhook" ||
		f.Attempts != 0 || f.Gen < 3 {
		t.Fatalf("coalesced task = %+v (want earliest due, deleted hint ORed, last non-empty reason, gen >= 3)", f)
	}
	if fs := h.claimFetches("f2", longTTL); len(fs) != 0 {
		t.Fatalf("leased task claimed twice: %+v", fs)
	}

	// Re-hinted while leased: completion re-arms it, due now, attempts reset.
	rehint(h, k)
	h.mustIntake(func(tx store.IntakeTx) error { return tx.CompleteFetch(f) })
	again := h.claimFetches("f2", longTTL)
	if len(again) != 1 || again[0].Key != k || again[0].Gen <= f.Gen || again[0].Fence <= f.Fence {
		t.Fatalf("re-armed task = %+v", again)
	}
	// Completed without a re-hint: gone.
	h.mustIntake(func(tx store.IntakeTx) error { return tx.CompleteFetch(again[0]) })
	if fs := h.claimFetches("f3", longTTL); len(fs) != 0 {
		t.Fatalf("completed task claimable: %+v", fs)
	}
	if b := h.backlog("t"); b.DueFetches != 0 {
		t.Fatalf("backlog after completion = %+v", b)
	}
	// A completion that rolls back leaves the task leased (and claimable
	// after expiry).
	h.mustIntake(func(tx store.IntakeTx) error { return tx.EnqueueFetch(k, "t", time.Time{}, "poll", false) })
	g := h.claimFetches("f4", shortTTL)
	boom := errors.New("boom")
	err := h.intake(func(tx store.IntakeTx) error {
		if err := tx.CompleteFetch(g[0]); err != nil {
			return err
		}
		return boom
	})
	wantErr(t, "rolled back completion", err, boom)
	h.advance(expireAdv)
	if fs := h.claimFetches("f5", longTTL); len(fs) != 1 {
		t.Fatalf("task lost by a rolled-back completion: %+v", fs)
	}
	_ = ctx
}

// RetryFetch backs a task off (attempts+1); DeadFetch removes it unless it
// was re-hinted, in which case it runs again immediately.
func testFetchRetryAndDead(h *harness) {
	t := h.t
	ctx := h.ctx
	k := key("tasks", "task", "abc")
	h.mustIntake(func(tx store.IntakeTx) error { return tx.EnqueueFetch(k, "t", time.Time{}, "webhook", false) })
	f := h.claimFetches("f", longTTL)[0]
	noErr(t, "retry", h.s.RetryFetch(ctx, f, h.now().Add(shortTTL), "timeout"))
	if fs := h.claimFetches("f", longTTL); len(fs) != 0 {
		t.Fatalf("retried task claimable before its time: %+v", fs)
	}
	h.advance(expireAdv)
	fs := h.claimFetches("f", longTTL)
	if len(fs) != 1 || fs[0].Attempts != 1 {
		t.Fatalf("retried task = %+v, want attempts 1", fs)
	}
	// Re-hinted during the attempt: a retry is due now, not at the backoff.
	rehint(h, k)
	noErr(t, "retry after re-hint", h.s.RetryFetch(ctx, fs[0], h.now().Add(time.Hour), "timeout"))
	fs = h.claimFetches("f", longTTL)
	if len(fs) != 1 || fs[0].Attempts != 2 {
		t.Fatalf("re-hinted retry = %+v, want due now with attempts 2", fs)
	}

	// Re-hinted, then dead: retried immediately, attempts reset, no dead letter.
	rehint(h, k)
	noErr(t, "dead after re-hint", h.s.DeadFetch(ctx, fs[0], &store.DeadLetter{Tenant: "t", Kind: store.DeadFetch,
		Ref: k.String(), Connection: k.Connection, Message: "gave up"}))
	fs = h.claimFetches("f", longTTL)
	if len(fs) != 1 || fs[0].Attempts != 0 {
		t.Fatalf("dead fetch with re-hint = %+v, want rearmed with attempts 0", fs)
	}
	if h.ins.deadLetters != nil {
		if ds := h.ins.deadLetters(t); len(ds) != 0 {
			t.Fatalf("dead letter recorded for a re-hinted task: %+v", ds)
		}
	}

	// Dead without re-hint: removed and dead-lettered.
	d := &store.DeadLetter{Tenant: "t", Kind: store.DeadFetch, Ref: k.String(), Connection: k.Connection,
		Class: "auth", Message: "gave up", Detail: canon(t, `{"attempts":8}`)}
	noErr(t, "dead", h.s.DeadFetch(ctx, fs[0], d))
	if fs := h.claimFetches("f", longTTL); len(fs) != 0 {
		t.Fatalf("dead task claimable: %+v", fs)
	}
	if d.ID.String() == "00000000-0000-0000-0000-000000000000" {
		t.Fatal("dead letter id not assigned")
	}
	if h.ins.deadLetters == nil {
		t.Log("subject exposes no dead-letter inspection; contents not checked")
		return
	}
	ds := h.ins.deadLetters(t)
	if len(ds) != 1 || ds[0].ID != d.ID || ds[0].Kind != store.DeadFetch || ds[0].Ref != k.String() ||
		ds[0].Class != "auth" || !jsonEq(ds[0].Detail, d.Detail) || ds[0].CreatedAt.IsZero() {
		t.Fatalf("dead letters = %+v", ds)
	}
}

// Cursor leases: create on first claim, exclusive while held, re-claim by
// the same owner, takeover after expiry, position and status persisted.
func testCursorLeases(h *harness) {
	t := h.t
	ctx := h.ctx
	k := store.CursorKey{Connection: "crm", Stream: "companies"}
	c, err := h.s.ClaimCursor(ctx, k, "t", "p1", longTTL)
	noErr(t, "claim new cursor", err)
	if c.Key != k || c.Tenant != "t" || c.Owner != "p1" || string(c.Position) != "null" || c.Status != store.CursorActive ||
		c.Fence <= 0 || c.ExpiresAt.IsZero() {
		t.Fatalf("new cursor lease = %+v", c)
	}
	_, err = h.s.ClaimCursor(ctx, k, "t", "p2", longTTL)
	wantErr(t, "claim held cursor", err, store.ErrLeaseHeld)
	same, err := h.s.ClaimCursor(ctx, k, "t", "p1", longTTL)
	noErr(t, "re-claim by owner", err)
	if same.Fence <= c.Fence {
		t.Fatalf("re-claim fence %d not above %d", same.Fence, c.Fence)
	}
	_, err = h.s.RenewCursor(ctx, c, longTTL)
	wantErr(t, "renew superseded own lease", err, store.ErrFenced)

	pos := canon(t, `{"after":"2026-01-05T09:00:00.000Z","id":"17"}`)
	h.mustIntake(func(tx store.IntakeTx) error { return tx.AdvanceCursor(same, pos) })
	noErr(t, "set status", h.s.SetCursorStatus(ctx, same, store.CursorResyncRequired, "cdc window exceeded"))
	r, err := h.s.RenewCursor(ctx, same, longTTL)
	noErr(t, "renew", err)
	if !jsonEq(r.Position, pos) || r.Status != store.CursorResyncRequired || r.StatusDetail != "cdc window exceeded" ||
		r.AdvancedAt.IsZero() || r.Fence != same.Fence {
		t.Fatalf("renewed cursor = %+v", r)
	}
	wantErr(t, "unknown status", h.s.SetCursorStatus(ctx, r, store.CursorStatus("bogus"), ""), errAny)

	noErr(t, "release", h.s.ReleaseCursor(ctx, r))
	c2, err := h.s.ClaimCursor(ctx, k, "t", "p2", shortTTL)
	noErr(t, "claim released cursor", err)
	if !jsonEq(c2.Position, pos) || c2.Status != store.CursorResyncRequired || c2.Fence <= r.Fence {
		t.Fatalf("cursor after release = %+v", c2)
	}
	h.advance(expireAdv)
	c3, err := h.s.ClaimCursor(ctx, k, "t", "p3", longTTL)
	noErr(t, "claim expired cursor", err)
	if c3.Fence <= c2.Fence || c3.Owner != "p3" {
		t.Fatalf("expired takeover = %+v", c3)
	}
	// Cursors are independent per stream.
	other, err := h.s.ClaimCursor(ctx, store.CursorKey{Connection: "crm", Stream: "contacts"}, "t", "p1", longTTL)
	noErr(t, "claim other stream", err)
	if string(other.Position) != "null" {
		t.Fatalf("other stream position = %s", other.Position)
	}
}

// AdvanceCursor is fenced, and a fenced advance aborts the capture
// transaction so events and position never diverge.
func testAdvanceCursorFencing(h *harness) {
	t := h.t
	ctx := h.ctx
	id := h.newEntity("t")
	k := store.CursorKey{Connection: "crm", Stream: "companies"}
	c1, err := h.s.ClaimCursor(ctx, k, "t", "p1", shortTTL)
	noErr(t, "claim", err)
	h.mustIntake(func(tx store.IntakeTx) error { return tx.AdvanceCursor(c1, canon(t, `{"page":1}`)) })
	h.advance(expireAdv)
	c2, err := h.s.ClaimCursor(ctx, k, "t", "p2", longTTL)
	noErr(t, "take over", err)
	if !jsonEq(c2.Position, canon(t, `{"page":1}`)) {
		t.Fatalf("position lost on takeover: %s", c2.Position)
	}
	err = h.intake(func(tx store.IntakeTx) error {
		ev := store.Event{Tenant: "t", Entity: id, Key: key("crm", "company", "1"), Kind: store.EventObserved,
			Origin: store.OriginPoll, Version: 1, Payload: canon(t, `{}`)}
		if err := tx.AppendEvent(&ev); err != nil {
			return err
		}
		return tx.AdvanceCursor(c1, canon(t, `{"page":2}`))
	})
	wantErr(t, "advance under stale lease", err, store.ErrFenced)
	if b := h.backlog("t"); b.DueEntities != 0 {
		t.Fatalf("event of the fenced capture committed: backlog %+v", b)
	}
	h.mustIntake(func(tx store.IntakeTx) error { return tx.AdvanceCursor(c2, canon(t, `{"page":2}`)) })
	r, err := h.s.RenewCursor(ctx, c2, longTTL)
	noErr(t, "renew", err)
	if !jsonEq(r.Position, canon(t, `{"page":2}`)) {
		t.Fatalf("position = %s", r.Position)
	}
}

// Backlog counts due entity work and due fetches per tenant.
func testBacklog(h *harness) {
	t := h.t
	now := h.now()
	a, b := h.newEntity("ta"), h.newEntity("tb")
	h.observed("ta", a, key("crm", "company", "a"), 1, `{}`)
	h.mustIntake(func(tx store.IntakeTx) error {
		if err := tx.EnqueueEntity(b, "tb", now.Add(time.Hour)); err != nil {
			return err
		}
		if err := tx.EnqueueFetch(key("crm", "company", "x"), "ta", now.Add(-time.Second), "", false); err != nil {
			return err
		}
		if err := tx.EnqueueFetch(key("crm", "company", "y"), "ta", now.Add(time.Hour), "", false); err != nil {
			return err
		}
		return tx.EnqueueFetch(key("crm", "company", "z"), "tb", now.Add(-time.Second), "", false)
	})
	if got := h.backlog("ta"); got != (store.Backlog{DueEntities: 1, DueFetches: 1}) {
		t.Fatalf("backlog ta = %+v", got)
	}
	if got := h.backlog("tb"); got != (store.Backlog{DueEntities: 0, DueFetches: 1}) {
		t.Fatalf("backlog tb = %+v", got)
	}
	if got := h.backlog("none"); got != (store.Backlog{}) {
		t.Fatalf("backlog of unknown tenant = %+v", got)
	}
}

// WaitForWork is bounded by max and honours cancellation.
func testWaitForWork(h *harness) {
	t := h.t
	start := time.Now()
	noErr(t, "wait", h.s.WaitForWork(h.ctx, 50*time.Millisecond))
	if el := time.Since(start); el > 5*time.Second {
		t.Fatalf("WaitForWork(50ms) took %v", el)
	}
	ctx, cancel := context.WithCancel(h.ctx)
	cancel()
	if err := h.s.WaitForWork(ctx, time.Minute); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled wait: %v", err)
	}
}

// rehint enqueues a due-now fetch hint for k in its own transaction.
func rehint(h *harness, k store.RecordKey) {
	h.t.Helper()
	at := h.now()
	h.mustIntake(func(tx store.IntakeTx) error { return tx.EnqueueFetch(k, "t", at, "webhook", false) })
}

// DeferFetch releases a task until a later time without counting an
// attempt (the task was not tried), keeps the cause, and is fenced like
// RetryFetch; a re-hinted task is due now.
func testFetchDefer(h *harness) {
	t := h.t
	ctx := h.ctx
	k := key("books", "Customer", "42")
	h.mustIntake(func(tx store.IntakeTx) error { return tx.EnqueueFetch(k, "t", time.Time{}, "webhook", false) })
	f := h.claimFetches("f", longTTL)[0]
	noErr(t, "retry", h.s.RetryFetch(ctx, f, h.now(), "timeout"))
	f = h.claimFetches("f", longTTL)[0]
	if f.Attempts != 1 {
		t.Fatalf("setup: attempts %d", f.Attempts)
	}
	noErr(t, "defer", h.s.DeferFetch(ctx, f, h.now().Add(shortTTL), "authorization required"))
	wantErr(t, "DeferFetch stale", h.s.DeferFetch(ctx, f, h.now(), "x"), store.ErrFenced)
	if fs := h.claimFetches("f", longTTL); len(fs) != 0 {
		t.Fatalf("deferred task claimable before its time: %+v", fs)
	}
	if b := h.backlog("t"); b.DueFetches != 0 {
		t.Fatalf("deferred task counted as due: %+v", b)
	}
	h.advance(expireAdv)
	fs := h.claimFetches("f", longTTL)
	if len(fs) != 1 || fs[0].Attempts != 1 {
		t.Fatalf("deferred task = %+v, want attempts still 1", fs)
	}
	rehint(h, k)
	noErr(t, "defer after re-hint", h.s.DeferFetch(ctx, fs[0], h.now().Add(time.Hour), "authorization required"))
	fs = h.claimFetches("f", longTTL)
	if len(fs) != 1 || fs[0].Attempts != 1 {
		t.Fatalf("re-hinted deferral = %+v, want due now with attempts 1", fs)
	}
}
