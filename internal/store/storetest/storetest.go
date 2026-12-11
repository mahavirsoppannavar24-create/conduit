// Package storetest is the executable contract of store.Store. Every
// implementation (the PostgreSQL store and the in-memory reference store)
// runs the same suite, so the engine, intake and simulation can rely on one
// set of semantics.
//
// The suite observes the store only through store.Store, plus read-only
// inspection of dead letters, unmatched records and reconciliation results
// through store.Ops or the in-memory store's inspection helpers when the
// subject provides them.
//
// Time: the suite never reads the wall clock. It learns the store's notion
// of "now" from the store itself (a lease's ExpiresAt minus its TTL), so it
// works with a fake clock (memstore) and with database time (pgstore), and
// it moves time only through Subject.Advance. Lease TTLs are at most 300ms
// so real-time subjects stay fast.
package storetest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/testkit"
)

// Subject is one fresh, empty store under test.
type Subject struct {
	Store store.Store
	// Advance moves the store's clock forward by at least d (a fake clock
	// advance, or a sleep for stores that use real time).
	Advance func(t *testing.T, d time.Duration)
}

// Short lease TTL used where a test lets a lease expire, and the advance
// that is guaranteed to expire it.
const (
	shortTTL  = 200 * time.Millisecond
	expireAdv = 300 * time.Millisecond
	longTTL   = time.Minute
)

type testCase struct {
	name string
	fn   func(h *harness)
}

var cases = []testCase{
	{"ClaimOrderAndDue", testClaimOrderAndDue},
	{"RenewAndReleaseGenerations", testRenewAndRelease},
	{"FencingOnEveryFencedMethod", testFencing},
	{"ExpiredLeaseTakeover", testExpiredTakeover},
	{"RollbackOnError", testRollback},
	{"EventSeqOrder", testEventOrder},
	{"SaveEntityCompareAndSet", testSaveEntityCAS},
	{"IntentCompareAndSet", testIntentCAS},
	{"UniquenessInvariants", testUniqueness},
	{"InsertLinkCollisions", testInsertLink},
	{"SnapshotShape", testSnapshotShape},
	{"FetchCoalescingAndRearm", testFetchCoalescing},
	{"FetchRetryAndDead", testFetchRetryAndDead},
	{"FetchDefer", testFetchDefer},
	{"InboxDeduplication", testInbox},
	{"CursorLeases", testCursorLeases},
	{"AdvanceCursorFencing", testAdvanceCursorFencing},
	{"UnmatchedRecordAndClear", testUnmatched},
	{"MatchKeyLookups", testMatchKeys},
	{"InflightCreates", testInflightCreates},
	{"Backlog", testBacklog},
	{"LatestEvent", testLatestEvent},
	{"ReconcileBookkeeping", testReconcile},
	{"EntityTxHelpers", testEntityTxHelpers},
	{"WaitForWorkBounded", testWaitForWork},
}

// Run executes the contract suite. factory must return a new, empty store
// for every call; each case runs as a subtest on its own store.
func Run(t *testing.T, factory func(t *testing.T) Subject) {
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			sub := factory(t)
			if sub.Store == nil || sub.Advance == nil {
				t.Fatal("storetest: Subject needs Store and Advance")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			h := &harness{t: t, ctx: ctx, s: sub.Store, adv: sub.Advance, ids: testkit.NewSeqIDs(0x5eed)}
			h.ins = newInspector(sub.Store)
			c.fn(h)
		})
	}
}

// ---- harness ----

type harness struct {
	t     *testing.T
	ctx   context.Context
	s     store.Store
	adv   func(t *testing.T, d time.Duration)
	ids   *testkit.SeqIDs
	ins   inspector
	probe int
	// lastNow is the most recent store time returned by now.
	lastNow time.Time
}

func (h *harness) advance(d time.Duration) { h.t.Helper(); h.adv(h.t, d) }

// now returns the store's current time, measured through a throwaway
// cursor lease (ExpiresAt = store now + TTL). It must not be called inside
// a transaction function.
func (h *harness) now() time.Time {
	h.t.Helper()
	h.probe++
	key := store.CursorKey{Connection: "storetest-clock", Stream: fmt.Sprint(h.probe)}
	l, err := h.s.ClaimCursor(h.ctx, key, "storetest", "clock", time.Hour)
	if err != nil {
		h.t.Fatalf("clock probe: %v", err)
	}
	if err := h.s.ReleaseCursor(h.ctx, l); err != nil {
		h.t.Fatalf("clock probe release: %v", err)
	}
	h.lastNow = l.ExpiresAt.Add(-time.Hour)
	return h.lastNow
}

func (h *harness) intake(fn func(tx store.IntakeTx) error) error {
	return h.s.WithIntake(h.ctx, fn)
}

func (h *harness) mustIntake(fn func(tx store.IntakeTx) error) {
	h.t.Helper()
	if err := h.intake(fn); err != nil {
		h.t.Fatalf("intake: %v", err)
	}
}

func (h *harness) with(l store.Lease, fn func(tx store.EntityTx) error) error {
	return h.s.WithEntity(h.ctx, l, fn)
}

func (h *harness) mustWith(l store.Lease, fn func(tx store.EntityTx) error) {
	h.t.Helper()
	if err := h.with(l, fn); err != nil {
		h.t.Fatalf("entity tx: %v", err)
	}
}

func (h *harness) newEntity(tenant string) store.EntityID {
	h.t.Helper()
	id := h.ids.New()
	h.mustIntake(func(tx store.IntakeTx) error {
		return tx.CreateEntity(&store.Entity{ID: id, Tenant: tenant, Type: "client", Pipeline: "p", SchemaVersion: 1,
			MappingVersion: 1})
	})
	return id
}

func key(conn, obj, id string) store.RecordKey {
	return store.RecordKey{Connection: conn, ObjectType: obj, ExternalID: id}
}

// observed appends an observed event for (entity, key) in its own intake
// transaction and returns it with Seq set.
func (h *harness) observed(tenant string, id store.EntityID, k store.RecordKey, version int64, payload string) store.Event {
	h.t.Helper()
	ev := store.Event{Tenant: tenant, Entity: id, Key: k, Kind: store.EventObserved, Origin: store.OriginPoll,
		Version: version, Payload: canon(h.t, payload)}
	h.mustIntake(func(tx store.IntakeTx) error { return tx.AppendEvent(&ev) })
	return ev
}

func (h *harness) claim(owner string, limit int, ttl time.Duration) []store.Lease {
	h.t.Helper()
	ls, err := h.s.ClaimEntities(h.ctx, owner, limit, ttl)
	if err != nil {
		h.t.Fatalf("claim: %v", err)
	}
	return ls
}

func (h *harness) claimOne(owner string, ttl time.Duration, want store.EntityID) store.Lease {
	h.t.Helper()
	ls := h.claim(owner, 10, ttl)
	if len(ls) != 1 || ls[0].Entity != want {
		h.t.Fatalf("claim by %s = %+v, want exactly entity %s", owner, ls, want)
	}
	return ls[0]
}

// claimFor claims every due entity and returns the lease of want; the
// other claimed entities stay leased.
func (h *harness) claimFor(owner string, ttl time.Duration, want store.EntityID) store.Lease {
	h.t.Helper()
	for _, l := range h.claim(owner, 100, ttl) {
		if l.Entity == want {
			return l
		}
	}
	h.t.Fatalf("entity %s not claimable by %s", want, owner)
	return store.Lease{}
}

func (h *harness) claimNone(owner string) {
	h.t.Helper()
	if ls := h.claim(owner, 10, longTTL); len(ls) != 0 {
		h.t.Fatalf("claim by %s = %+v, want nothing claimable", owner, ls)
	}
}

func (h *harness) snapshot(l store.Lease) *store.EntitySnapshot {
	h.t.Helper()
	var snap *store.EntitySnapshot
	h.mustWith(l, func(tx store.EntityTx) error {
		var err error
		snap, err = tx.Snapshot()
		return err
	})
	return snap
}

func (h *harness) eventsOf(l store.Lease, after int64, limit int) []store.Event {
	h.t.Helper()
	var evs []store.Event
	h.mustWith(l, func(tx store.EntityTx) error {
		var err error
		evs, err = tx.Events(after, limit)
		return err
	})
	return evs
}

func (h *harness) backlog(tenant string) store.Backlog {
	h.t.Helper()
	b, err := h.s.Backlog(h.ctx, tenant)
	if err != nil {
		h.t.Fatalf("backlog: %v", err)
	}
	return b
}

func (h *harness) claimFetches(owner string, ttl time.Duration) []store.FetchTask {
	h.t.Helper()
	fs, err := h.s.ClaimFetches(h.ctx, owner, 10, ttl)
	if err != nil {
		h.t.Fatalf("claim fetches: %v", err)
	}
	return fs
}

func canon(t testing.TB, s string) json.RawMessage {
	t.Helper()
	if s == "" {
		return nil
	}
	c, err := mapping.CanonicalizeRaw(json.RawMessage(s))
	if err != nil {
		t.Fatalf("canonical %q: %v", s, err)
	}
	return c
}

// errAny makes wantErr accept any non-nil error.
var errAny = errors.New("any error")

func wantErr(t testing.TB, what string, err, target error) {
	t.Helper()
	if target == errAny {
		if err == nil {
			t.Fatalf("%s: succeeded, want an error", what)
		}
		return
	}
	if !errors.Is(err, target) {
		t.Fatalf("%s: err = %v, want %v", what, err, target)
	}
}

func noErr(t testing.TB, what string, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
}

func jsonEq(a, b json.RawMessage) bool { return string(a) == string(b) }

func ptr[T any](v T) *T { return &v }

// ---- inspection ----

// inspector reads state that store.Store does not expose. Each function is
// nil when the subject offers no way to read it; assertions on that state
// are then skipped (and logged).
type inspector struct {
	deadLetters func(t *testing.T) []*store.DeadLetter
	unmatched   func(t *testing.T) []*store.Unmatched
	drift       func(t *testing.T, run uuid.UUID) []store.DriftItem
	runs        func(t *testing.T) []*store.ReconcileRun
}

func newInspector(s store.Store) inspector {
	var in inspector
	if ops, ok := s.(store.Ops); ok {
		ctx := context.Background()
		in.deadLetters = func(t *testing.T) []*store.DeadLetter {
			ds, err := ops.DeadLetters(ctx, store.DeadLetterFilter{IncludeRequeued: true})
			noErr(t, "ops dead letters", err)
			return ds
		}
		in.unmatched = func(t *testing.T) []*store.Unmatched {
			us, err := ops.Unmatched(ctx, store.UnmatchedFilter{})
			noErr(t, "ops unmatched", err)
			return us
		}
		in.drift = func(t *testing.T, run uuid.UUID) []store.DriftItem {
			ds, err := ops.DriftItems(ctx, run, 0)
			noErr(t, "ops drift items", err)
			return ds
		}
		in.runs = func(t *testing.T) []*store.ReconcileRun {
			rs, err := ops.ReconcileRuns(ctx, store.ReconcileFilter{})
			noErr(t, "ops reconcile runs", err)
			return rs
		}
		return in
	}
	if x, ok := s.(interface{ DeadLetters() []*store.DeadLetter }); ok {
		in.deadLetters = func(*testing.T) []*store.DeadLetter { return x.DeadLetters() }
	}
	if x, ok := s.(interface{ Unmatched() []*store.Unmatched }); ok {
		in.unmatched = func(*testing.T) []*store.Unmatched { return x.Unmatched() }
	}
	if x, ok := s.(interface{ Drift() []store.DriftItem }); ok {
		in.drift = func(_ *testing.T, run uuid.UUID) []store.DriftItem {
			var out []store.DriftItem
			for _, d := range x.Drift() {
				if d.RunID == run {
					out = append(out, d)
				}
			}
			return out
		}
	}
	if x, ok := s.(interface{ ReconcileRuns() []*store.ReconcileRun }); ok {
		in.runs = func(*testing.T) []*store.ReconcileRun { return x.ReconcileRuns() }
	}
	return in
}
