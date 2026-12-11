// Package memstore is an in-memory implementation of store.Store for tests
// and deterministic simulation. It is not used in production.
//
// It is the executable reference for the Store contract: a single mutex
// serializes every transaction (so the ordering rules hold trivially), and an
// undo log rolls back a transaction whose function returns an error. Objects
// are cloned on the way in and out so callers cannot alias stored state.
// Time comes from the injected clock, which lets simulations expire leases
// deterministically. The same contract suite (internal/store/storetest) runs
// against this package and against pgstore.
package memstore

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/ids"
	"github.com/conduitsync/conduit/internal/store"
)

type workRow struct {
	tenant  string
	due     time.Time
	gen     int64
	fence   int64
	owner   string
	expires time.Time
}

type fetchRow struct {
	task    store.FetchTask
	expires time.Time
	lastErr string
}

type cursorRow struct {
	lease   store.CursorLease
	expires time.Time
}

type memberKey struct {
	entity     store.EntityID
	connection string
	objectType string
}

type mkIndex struct {
	tenant, entityType, key, value string
}

type mkEntry struct {
	tenant, entityType string
	keys               []store.MatchKeyValue
}

// Store is the in-memory store.
type Store struct {
	mu    sync.Mutex
	clock clock.Clock
	ids   ids.Source

	fence int64
	seq   int64

	entities  map[store.EntityID]*store.Entity
	work      map[store.EntityID]*workRow
	links     map[store.RecordKey]*store.Link
	byMember  map[memberKey]store.RecordKey
	byEntity  map[store.EntityID]map[store.RecordKey]bool
	matchKeys map[store.EntityID]mkEntry
	mkIdx     map[mkIndex]map[store.EntityID]bool
	events    []store.Event
	evEntity  map[store.EntityID][]int
	evRecord  map[store.RecordKey][]int
	intents   map[uuid.UUID]*store.Intent
	inEntity  map[store.EntityID][]uuid.UUID
	conflicts map[uuid.UUID]*store.Conflict
	fetches   map[store.RecordKey]*fetchRow
	inbox     map[string]bool
	cursors   map[store.CursorKey]*cursorRow
	unmatched map[store.RecordKey]*store.Unmatched
	dead      []*store.DeadLetter
	runs      map[uuid.UUID]*store.ReconcileRun
	drift     []store.DriftItem

	notify chan struct{}
}

// New returns an empty store using clk for all time decisions and src for
// generated ids (dead letters without an id).
func New(clk clock.Clock, src ids.Source) *Store {
	return &Store{
		clock: clk, ids: src,
		entities: map[store.EntityID]*store.Entity{}, work: map[store.EntityID]*workRow{},
		links: map[store.RecordKey]*store.Link{}, byMember: map[memberKey]store.RecordKey{},
		byEntity: map[store.EntityID]map[store.RecordKey]bool{}, matchKeys: map[store.EntityID]mkEntry{},
		mkIdx: map[mkIndex]map[store.EntityID]bool{}, evEntity: map[store.EntityID][]int{},
		evRecord: map[store.RecordKey][]int{}, intents: map[uuid.UUID]*store.Intent{},
		inEntity: map[store.EntityID][]uuid.UUID{}, conflicts: map[uuid.UUID]*store.Conflict{},
		fetches: map[store.RecordKey]*fetchRow{}, inbox: map[string]bool{},
		cursors: map[store.CursorKey]*cursorRow{}, unmatched: map[store.RecordKey]*store.Unmatched{},
		runs: map[uuid.UUID]*store.ReconcileRun{}, notify: make(chan struct{}, 1),
	}
}

var _ store.Store = (*Store)(nil)

// tx is one serialized transaction with an undo log.
type tx struct {
	s     *Store
	undo  []func()
	lease store.Lease
}

func (s *Store) run(fn func(t *tx) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := &tx{s: s}
	if err := fn(t); err != nil {
		for i := len(t.undo) - 1; i >= 0; i-- {
			t.undo[i]()
		}
		return err
	}
	return nil
}

func (t *tx) onUndo(f func()) { t.undo = append(t.undo, f) }

func (s *Store) now() time.Time { return s.clock.Now() }

func (s *Store) signal() {
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

// ---- entity work queue ----

// ClaimEntities implements store.Store.
func (s *Store) ClaimEntities(_ context.Context, owner string, limit int, ttl time.Duration) ([]store.Lease, error) {
	var out []store.Lease
	err := s.run(func(t *tx) error {
		now := s.now()
		type cand struct {
			id  store.EntityID
			due time.Time
		}
		var cs []cand
		for id, w := range s.work {
			if !w.due.After(now) && (w.owner == "" || !w.expires.After(now)) {
				cs = append(cs, cand{id, w.due})
			}
		}
		sort.Slice(cs, func(i, j int) bool {
			if !cs[i].due.Equal(cs[j].due) {
				return cs[i].due.Before(cs[j].due)
			}
			return cs[i].id.String() < cs[j].id.String()
		})
		for i := 0; i < len(cs) && i < limit; i++ {
			w := s.work[cs[i].id]
			s.fence++
			w.owner, w.expires, w.fence = owner, now.Add(ttl), s.fence
			out = append(out, store.Lease{Entity: cs[i].id, Tenant: w.tenant, Owner: owner, Fence: w.fence, ExpiresAt: w.expires, Gen: w.gen})
		}
		return nil
	})
	return out, err
}

func (s *Store) checkEntityFence(l store.Lease) (*workRow, error) {
	w, ok := s.work[l.Entity]
	if !ok || w.fence != l.Fence || w.owner != l.Owner {
		return nil, store.ErrFenced
	}
	return w, nil
}

// RenewEntity implements store.Store.
func (s *Store) RenewEntity(_ context.Context, l store.Lease, ttl time.Duration) (store.Lease, error) {
	err := s.run(func(t *tx) error {
		w, err := s.checkEntityFence(l)
		if err != nil {
			return err
		}
		w.expires = s.now().Add(ttl)
		l.ExpiresAt = w.expires
		return nil
	})
	return l, err
}

// ReleaseEntity implements store.Store.
func (s *Store) ReleaseEntity(_ context.Context, l store.Lease, next time.Time) error {
	return s.run(func(t *tx) error {
		w, err := s.checkEntityFence(l)
		if err != nil {
			return err
		}
		w.owner, w.expires = "", time.Time{}
		switch {
		case w.gen != l.Gen:
			w.due = s.now()
			s.signal()
		case next.IsZero():
			delete(s.work, l.Entity)
		default:
			w.due = next
		}
		return nil
	})
}

// WithEntity implements store.Store.
func (s *Store) WithEntity(_ context.Context, l store.Lease, fn func(store.EntityTx) error) error {
	return s.run(func(t *tx) error {
		if _, err := s.checkEntityFence(l); err != nil {
			return err
		}
		t.lease = l
		return fn(&entityTx{t})
	})
}

func (t *tx) enqueueEntity(id store.EntityID, tenant string, due time.Time) {
	s := t.s
	if w, ok := s.work[id]; ok {
		prev := *w
		t.onUndo(func() { *s.work[id] = prev })
		if due.Before(w.due) {
			w.due = due
		}
		w.gen++
	} else {
		s.work[id] = &workRow{tenant: tenant, due: due, gen: 1}
		t.onUndo(func() { delete(s.work, id) })
	}
	s.signal()
}

// ---- intake ----

// WithIntake implements store.Store.
func (s *Store) WithIntake(_ context.Context, fn func(store.IntakeTx) error) error {
	return s.run(func(t *tx) error { return fn(&intakeTx{t}) })
}

type intakeTx struct{ *tx }

// DeadLetter implements store.IntakeTx.
func (t *intakeTx) DeadLetter(d *store.DeadLetter) error {
	t.deadLetter(d)
	return nil
}

func (t *intakeTx) InsertInbox(connection, dedupeKey string) (bool, error) {
	k := connection + "\x00" + dedupeKey
	if t.s.inbox[k] {
		return false, nil
	}
	t.s.inbox[k] = true
	t.onUndo(func() { delete(t.s.inbox, k) })
	return true, nil
}

func (t *tx) enqueueFetch(key store.RecordKey, tenant string, due time.Time, reason string, hintDeleted bool) {
	s := t.s
	if r, ok := s.fetches[key]; ok {
		prev := *r
		t.onUndo(func() { *s.fetches[key] = prev })
		r.task.Gen++
		if due.Before(r.task.DueAt) {
			r.task.DueAt = due
		}
		r.task.HintDeleted = r.task.HintDeleted || hintDeleted
		if reason != "" {
			r.task.Reason = reason
		}
	} else {
		s.fetches[key] = &fetchRow{task: store.FetchTask{Key: key, Tenant: tenant, Gen: 1, DueAt: due, Reason: reason, HintDeleted: hintDeleted}}
		t.onUndo(func() { delete(s.fetches, key) })
	}
	s.signal()
}

func (t *intakeTx) EnqueueFetch(key store.RecordKey, tenant string, due time.Time, reason string, hintDeleted bool) error {
	t.enqueueFetch(key, tenant, due, reason, hintDeleted)
	return nil
}

func (t *intakeTx) CompleteFetch(ft store.FetchTask) error {
	s := t.s
	r, ok := s.fetches[ft.Key]
	if !ok || r.task.Fence != ft.Fence || r.task.Owner != ft.Owner {
		return store.ErrFenced
	}
	prev := *r
	if r.task.Gen != ft.Gen {
		t.onUndo(func() { *s.fetches[ft.Key] = prev })
		r.task.Owner, r.expires, r.task.DueAt, r.task.Attempts = "", time.Time{}, s.now(), 0
		return nil
	}
	delete(s.fetches, ft.Key)
	t.onUndo(func() { p := prev; s.fetches[ft.Key] = &p })
	return nil
}

func (t *tx) linkByRecord(key store.RecordKey) *store.Link {
	l, ok := t.s.links[key]
	if !ok {
		return nil
	}
	return cloneLink(l)
}

func (t *intakeTx) LinkByRecord(key store.RecordKey) (*store.Link, error) {
	return t.linkByRecord(key), nil
}

func (t *intakeTx) EntityHeader(id store.EntityID) (*store.EntityHeader, error) {
	e, ok := t.s.entities[id]
	if !ok {
		return nil, nil
	}
	return &store.EntityHeader{ID: e.ID, Tenant: e.Tenant, Type: e.Type, Pipeline: e.Pipeline, State: e.State}, nil
}

func (t *intakeTx) LockMatchKeys(string, string, []store.MatchKeyValue) error {
	return nil // the global mutex already serializes resolution
}

func (t *intakeTx) FindByMatchKey(tenant, entityType string, k store.MatchKeyValue) ([]store.EntityID, error) {
	set := t.s.mkIdx[mkIndex{tenant, entityType, k.Key, k.Value}]
	out := make([]store.EntityID, 0, len(set))
	for id := range set {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].String() < out[j].String() })
	return out, nil
}

func (t *intakeTx) HasLink(entity store.EntityID, connection, objectType string) (bool, error) {
	_, ok := t.s.byMember[memberKey{entity, connection, objectType}]
	return ok, nil
}

func (t *intakeTx) InflightCreates(connection, objectType string) (int, error) {
	n := 0
	for _, i := range t.s.intents {
		if i.Kind == store.IntentCreate && i.Connection == connection && i.ObjectType == objectType &&
			(i.State == store.IntentSending || i.State == store.IntentUnknown) {
			n++
		}
	}
	return n, nil
}

func (t *intakeTx) CreateEntity(e *store.Entity) error {
	if _, ok := t.s.entities[e.ID]; ok {
		return fmt.Errorf("%w: entity %s exists", store.ErrDuplicate, e.ID)
	}
	c := cloneEntity(e)
	now := t.s.now()
	c.CreatedAt, c.UpdatedAt = now, now
	if c.State == "" {
		c.State = store.EntityActive
	}
	t.s.entities[e.ID] = c
	t.onUndo(func() { delete(t.s.entities, e.ID) })
	return nil
}

func (t *tx) insertLink(l *store.Link) (*store.Link, error) {
	s := t.s
	if ex, ok := s.links[l.Key]; ok {
		if ex.Entity == l.Entity {
			return cloneLink(ex), nil
		}
		return cloneLink(ex), store.ErrIdentityConflict
	}
	mk := memberKey{l.Entity, l.Key.Connection, l.Key.ObjectType}
	if other, ok := s.byMember[mk]; ok {
		return cloneLink(s.links[other]), store.ErrIdentityConflict
	}
	c := cloneLink(l)
	now := s.now()
	c.CreatedAt, c.UpdatedAt = now, now
	if c.Origin == "" {
		c.Origin = store.LinkObserved
	}
	s.links[l.Key] = c
	s.byMember[mk] = l.Key
	if s.byEntity[l.Entity] == nil {
		s.byEntity[l.Entity] = map[store.RecordKey]bool{}
	}
	s.byEntity[l.Entity][l.Key] = true
	t.onUndo(func() {
		delete(s.links, l.Key)
		delete(s.byMember, mk)
		delete(s.byEntity[l.Entity], l.Key)
	})
	return nil, nil
}

func (t *intakeTx) InsertLink(l *store.Link) (*store.Link, error) { return t.insertLink(l) }

func (t *tx) putMatchKeys(entity store.EntityID, tenant, entityType string, keys []store.MatchKeyValue) {
	s := t.s
	prev, had := s.matchKeys[entity]
	apply := func(e mkEntry, add bool) {
		for _, k := range e.keys {
			ix := mkIndex{e.tenant, e.entityType, k.Key, k.Value}
			if add {
				if s.mkIdx[ix] == nil {
					s.mkIdx[ix] = map[store.EntityID]bool{}
				}
				s.mkIdx[ix][entity] = true
			} else {
				delete(s.mkIdx[ix], entity)
			}
		}
	}
	if had {
		apply(prev, false)
	}
	next := mkEntry{tenant: tenant, entityType: entityType, keys: slices.Clone(keys)}
	s.matchKeys[entity] = next
	apply(next, true)
	t.onUndo(func() {
		apply(next, false)
		if had {
			s.matchKeys[entity] = prev
			apply(prev, true)
		} else {
			delete(s.matchKeys, entity)
		}
	})
}

func (t *intakeTx) PutMatchKeys(entity store.EntityID, tenant, entityType string, keys []store.MatchKeyValue) error {
	t.putMatchKeys(entity, tenant, entityType, keys)
	return nil
}

func (t *tx) appendEvent(ev *store.Event) error {
	s := t.s
	e, ok := s.entities[ev.Entity]
	if !ok {
		return fmt.Errorf("%w: event for unknown entity %s", store.ErrNotFound, ev.Entity)
	}
	t.enqueueEntity(ev.Entity, e.Tenant, s.now())
	s.seq++
	ev.Seq = s.seq
	ev.CapturedAt = s.now()
	c := *ev
	c.Payload = slices.Clone(ev.Payload)
	idx := len(s.events)
	s.events = append(s.events, c)
	s.evEntity[ev.Entity] = append(s.evEntity[ev.Entity], idx)
	s.evRecord[ev.Key] = append(s.evRecord[ev.Key], idx)
	t.onUndo(func() {
		s.events = s.events[:idx]
		s.evEntity[ev.Entity] = s.evEntity[ev.Entity][:len(s.evEntity[ev.Entity])-1]
		s.evRecord[ev.Key] = s.evRecord[ev.Key][:len(s.evRecord[ev.Key])-1]
		s.seq--
	})
	return nil
}

func (t *intakeTx) AppendEvent(ev *store.Event) error { return t.appendEvent(ev) }

func (t *intakeTx) EnqueueEntity(id store.EntityID, tenant string, due time.Time) error {
	if _, ok := t.s.entities[id]; !ok {
		return fmt.Errorf("%w: enqueue unknown entity %s", store.ErrNotFound, id)
	}
	t.enqueueEntity(id, tenant, due)
	return nil
}

func (t *intakeTx) AdvanceCursor(l store.CursorLease, position json.RawMessage) error {
	s := t.s
	r, ok := s.cursors[l.Key]
	if !ok || r.lease.Fence != l.Fence || r.lease.Owner != l.Owner {
		return store.ErrFenced
	}
	prev := *r
	r.lease.Position = slices.Clone(position)
	r.lease.AdvancedAt = s.now()
	t.onUndo(func() { *s.cursors[l.Key] = prev })
	return nil
}

func (t *intakeTx) LatestEvent(key store.RecordKey) (*store.Event, error) {
	idx := t.s.evRecord[key]
	for i := len(idx) - 1; i >= 0; i-- {
		ev := t.s.events[idx[i]]
		if ev.Kind == store.EventObserved || ev.Kind == store.EventDeleted {
			ev.Payload = slices.Clone(ev.Payload)
			return &ev, nil
		}
	}
	return nil, nil
}

func (t *intakeTx) RecordUnmatched(u *store.Unmatched) error {
	s := t.s
	prev, had := s.unmatched[u.Key]
	c := *u
	c.Payload = slices.Clone(u.Payload)
	c.Candidates = slices.Clone(u.Candidates)
	c.ObservedAt = s.now()
	s.unmatched[u.Key] = &c
	t.onUndo(func() {
		if had {
			s.unmatched[u.Key] = prev
		} else {
			delete(s.unmatched, u.Key)
		}
	})
	return nil
}

func (t *intakeTx) ClearUnmatched(key store.RecordKey) error {
	s := t.s
	if prev, ok := s.unmatched[key]; ok {
		delete(s.unmatched, key)
		t.onUndo(func() { s.unmatched[key] = prev })
	}
	return nil
}

// ---- entity transaction ----

type entityTx struct{ *tx }

func (t *entityTx) Lease() store.Lease { return t.lease }

func (t *entityTx) Snapshot() (*store.EntitySnapshot, error) {
	s := t.s
	e, ok := s.entities[t.lease.Entity]
	if !ok {
		return nil, fmt.Errorf("%w: entity %s", store.ErrNotFound, t.lease.Entity)
	}
	snap := &store.EntitySnapshot{Entity: cloneEntity(e)}
	keys := make([]store.RecordKey, 0, len(s.byEntity[e.ID]))
	for k := range s.byEntity[e.ID] {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keyLess(keys[i], keys[j]) })
	for _, k := range keys {
		snap.Links = append(snap.Links, cloneLink(s.links[k]))
	}
	latestCreate := map[store.LaneKey]*store.Intent{}
	latestFailed := map[store.LaneKey]*store.Intent{}
	snap.MaxLaneSeq = map[store.LaneKey]int64{}
	for _, id := range s.inEntity[e.ID] {
		in := s.intents[id]
		lane := in.Lane()
		if in.LaneSeq > snap.MaxLaneSeq[lane] {
			snap.MaxLaneSeq[lane] = in.LaneSeq
		}
		if in.Kind == store.IntentCreate {
			if cur, ok := latestCreate[lane]; !ok || in.LaneSeq > cur.LaneSeq {
				latestCreate[lane] = in
			}
		}
		if in.State == store.IntentFailed {
			if cur, ok := latestFailed[lane]; !ok || in.LaneSeq > cur.LaneSeq {
				latestFailed[lane] = in
			}
		}
	}
	for _, id := range s.inEntity[e.ID] {
		in := s.intents[id]
		if !in.State.Terminal() || latestCreate[in.Lane()] == in || latestFailed[in.Lane()] == in {
			snap.Intents = append(snap.Intents, cloneIntent(in))
		}
	}
	sort.Slice(snap.Intents, func(i, j int) bool {
		a, b := snap.Intents[i], snap.Intents[j]
		if a.Connection != b.Connection {
			return a.Connection < b.Connection
		}
		if a.ObjectType != b.ObjectType {
			return a.ObjectType < b.ObjectType
		}
		return a.LaneSeq < b.LaneSeq
	})
	for _, c := range s.conflicts {
		if c.Entity == e.ID && c.State == store.ConflictOpen {
			snap.Conflicts = append(snap.Conflicts, cloneConflict(c))
		}
	}
	sort.Slice(snap.Conflicts, func(i, j int) bool { return snap.Conflicts[i].Field < snap.Conflicts[j].Field })
	return snap, nil
}

func (t *entityTx) Events(afterSeq int64, limit int) ([]store.Event, error) {
	var out []store.Event
	for _, i := range t.s.evEntity[t.lease.Entity] {
		ev := t.s.events[i]
		if ev.Seq > afterSeq {
			ev.Payload = slices.Clone(ev.Payload)
			out = append(out, ev)
			if limit > 0 && len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (t *entityTx) SaveEntity(e *store.Entity) error {
	s := t.s
	cur, ok := s.entities[e.ID]
	if !ok {
		return store.ErrNotFound
	}
	if cur.Version != e.Version {
		return store.ErrStale
	}
	prev := cur
	c := cloneEntity(e)
	c.Version = e.Version + 1
	c.CreatedAt = prev.CreatedAt
	c.UpdatedAt = s.now()
	s.entities[e.ID] = c
	e.Version = c.Version
	t.onUndo(func() { s.entities[e.ID] = prev; e.Version = prev.Version })
	return nil
}

func (t *entityTx) SaveLink(l *store.Link) error {
	s := t.s
	cur, ok := s.links[l.Key]
	if !ok || cur.Entity != l.Entity {
		return store.ErrNotFound
	}
	prev := cur
	c := cloneLink(l)
	c.CreatedAt, c.Origin = prev.CreatedAt, prev.Origin
	c.UpdatedAt = s.now()
	s.links[l.Key] = c
	t.onUndo(func() { s.links[l.Key] = prev })
	return nil
}

func (t *entityTx) InsertLink(l *store.Link) (*store.Link, error) { return t.insertLink(l) }

func (t *entityTx) PutMatchKeys(entity store.EntityID, tenant, entityType string, keys []store.MatchKeyValue) error {
	t.putMatchKeys(entity, tenant, entityType, keys)
	return nil
}

func (t *tx) checkIntentUnique(in *store.Intent) error {
	for _, id := range t.s.inEntity[in.Entity] {
		o := t.s.intents[id]
		if o.ID == in.ID || o.Connection != in.Connection || o.ObjectType != in.ObjectType {
			continue
		}
		if o.LaneSeq == in.LaneSeq {
			return fmt.Errorf("%w: lane %s/%s seq %d", store.ErrDuplicate, in.Connection, in.ObjectType, in.LaneSeq)
		}
		if in.Kind == store.IntentCreate && in.State != store.IntentSuperseded &&
			o.Kind == store.IntentCreate && o.State != store.IntentSuperseded {
			return fmt.Errorf("%w: second create in lane %s/%s", store.ErrDuplicate, in.Connection, in.ObjectType)
		}
	}
	return nil
}

func (t *entityTx) InsertIntent(in *store.Intent) error {
	s := t.s
	if _, ok := s.intents[in.ID]; ok {
		return fmt.Errorf("%w: intent %s", store.ErrDuplicate, in.ID)
	}
	if err := t.checkIntentUnique(in); err != nil {
		return err
	}
	c := cloneIntent(in)
	now := s.now()
	c.CreatedAt, c.UpdatedAt = now, now
	stampSettled(c, now)
	s.intents[in.ID] = c
	s.inEntity[in.Entity] = append(s.inEntity[in.Entity], in.ID)
	t.onUndo(func() {
		delete(s.intents, in.ID)
		s.inEntity[in.Entity] = s.inEntity[in.Entity][:len(s.inEntity[in.Entity])-1]
	})
	return nil
}

// stampSettled sets the settlement time of a terminal intent whose caller
// left it zero, as the PostgreSQL store does (retention keys on it).
func stampSettled(in *store.Intent, now time.Time) {
	if in.SettledAt.IsZero() && in.State.Terminal() {
		in.SettledAt = now
	}
}

func (t *entityTx) TransitionIntent(in *store.Intent, from store.IntentState) error {
	s := t.s
	cur, ok := s.intents[in.ID]
	if !ok {
		return store.ErrNotFound
	}
	if cur.State != from {
		return fmt.Errorf("%w: intent %s is %s, not %s", store.ErrStale, in.ID, cur.State, from)
	}
	if err := t.checkIntentUnique(in); err != nil {
		return err
	}
	prev := cur
	c := cloneIntent(in)
	c.CreatedAt = prev.CreatedAt
	c.UpdatedAt = s.now()
	stampSettled(c, c.UpdatedAt)
	s.intents[in.ID] = c
	t.onUndo(func() { s.intents[in.ID] = prev })
	return nil
}

func (t *entityTx) SaveConflict(c *store.Conflict) error {
	s := t.s
	if c.State == store.ConflictOpen {
		for _, o := range s.conflicts {
			if o.ID != c.ID && o.Entity == c.Entity && o.Field == c.Field && o.State == store.ConflictOpen {
				return fmt.Errorf("%w: open conflict on %s", store.ErrDuplicate, c.Field)
			}
		}
	}
	prev, had := s.conflicts[c.ID]
	nc := cloneConflict(c)
	if nc.State == "" {
		nc.State = store.ConflictOpen
	}
	switch {
	case had:
		// An update never moves identity or opening time.
		nc.Tenant, nc.Entity, nc.Field, nc.OpenedAt = prev.Tenant, prev.Entity, prev.Field, prev.OpenedAt
	case nc.OpenedAt.IsZero():
		nc.OpenedAt = s.now()
	}
	s.conflicts[c.ID] = nc
	t.onUndo(func() {
		if had {
			s.conflicts[c.ID] = prev
		} else {
			delete(s.conflicts, c.ID)
		}
	})
	return nil
}

func (t *entityTx) AppendEvent(ev *store.Event) error {
	if ev.Entity != t.lease.Entity {
		return fmt.Errorf("memstore: event for %s appended under lease of %s", ev.Entity, t.lease.Entity)
	}
	return t.appendEvent(ev)
}

func (t *entityTx) EnqueueFetch(key store.RecordKey, tenant string, due time.Time, reason string) error {
	t.enqueueFetch(key, tenant, due, reason, false)
	return nil
}

func (t *tx) deadLetter(d *store.DeadLetter) {
	s := t.s
	c := *d
	if c.ID == uuid.Nil {
		c.ID = s.ids.New()
		d.ID = c.ID
	}
	c.CreatedAt = s.now()
	s.dead = append(s.dead, &c)
	t.onUndo(func() { s.dead = s.dead[:len(s.dead)-1] })
}

func (t *entityTx) DeadLetter(d *store.DeadLetter) error {
	t.deadLetter(d)
	return nil
}

func (t *entityTx) LinkByRecord(key store.RecordKey) (*store.Link, error) {
	return t.linkByRecord(key), nil
}

// ---- fetch queue ----

// ClaimFetches implements store.Store.
func (s *Store) ClaimFetches(_ context.Context, owner string, limit int, ttl time.Duration) ([]store.FetchTask, error) {
	var out []store.FetchTask
	err := s.run(func(t *tx) error {
		now := s.now()
		var keys []store.RecordKey
		for k, r := range s.fetches {
			if !r.task.DueAt.After(now) && (r.task.Owner == "" || !r.expires.After(now)) {
				keys = append(keys, k)
			}
		}
		sort.Slice(keys, func(i, j int) bool {
			a, b := s.fetches[keys[i]].task.DueAt, s.fetches[keys[j]].task.DueAt
			if !a.Equal(b) {
				return a.Before(b)
			}
			return keys[i].String() < keys[j].String()
		})
		for i := 0; i < len(keys) && i < limit; i++ {
			r := s.fetches[keys[i]]
			s.fence++
			r.task.Owner, r.task.Fence, r.expires = owner, s.fence, now.Add(ttl)
			out = append(out, r.task)
		}
		return nil
	})
	return out, err
}

func (s *Store) checkFetchFence(ft store.FetchTask) (*fetchRow, error) {
	r, ok := s.fetches[ft.Key]
	if !ok || r.task.Fence != ft.Fence || r.task.Owner != ft.Owner {
		return nil, store.ErrFenced
	}
	return r, nil
}

// RetryFetch implements store.Store.
func (s *Store) RetryFetch(_ context.Context, ft store.FetchTask, at time.Time, cause string) error {
	return s.releaseFetch(ft, at, cause, 1)
}

// DeferFetch implements store.Store.
func (s *Store) DeferFetch(_ context.Context, ft store.FetchTask, at time.Time, cause string) error {
	return s.releaseFetch(ft, at, cause, 0)
}

func (s *Store) releaseFetch(ft store.FetchTask, at time.Time, cause string, inc int) error {
	return s.run(func(t *tx) error {
		r, err := s.checkFetchFence(ft)
		if err != nil {
			return err
		}
		r.task.Owner, r.expires = "", time.Time{}
		r.task.Attempts += inc
		r.lastErr = cause
		r.task.DueAt = at
		if r.task.Gen != ft.Gen && s.now().Before(at) {
			r.task.DueAt = s.now()
		}
		return nil
	})
}

// DeadFetch implements store.Store.
func (s *Store) DeadFetch(_ context.Context, ft store.FetchTask, d *store.DeadLetter) error {
	return s.run(func(t *tx) error {
		r, err := s.checkFetchFence(ft)
		if err != nil {
			return err
		}
		if r.task.Gen != ft.Gen {
			r.task.Owner, r.expires, r.task.DueAt, r.task.Attempts = "", time.Time{}, s.now(), 0
			return nil
		}
		delete(s.fetches, ft.Key)
		t.deadLetter(d)
		return nil
	})
}

// ---- cursors ----

// ClaimCursor implements store.Store.
func (s *Store) ClaimCursor(_ context.Context, key store.CursorKey, tenant, owner string, ttl time.Duration) (store.CursorLease, error) {
	var out store.CursorLease
	err := s.run(func(t *tx) error {
		now := s.now()
		r, ok := s.cursors[key]
		if !ok {
			r = &cursorRow{lease: store.CursorLease{Key: key, Tenant: tenant, Position: json.RawMessage("null"), Status: store.CursorActive}}
			s.cursors[key] = r
		}
		if r.lease.Owner != "" && r.lease.Owner != owner && r.expires.After(now) {
			return store.ErrLeaseHeld
		}
		s.fence++
		r.lease.Owner, r.lease.Fence, r.expires = owner, s.fence, now.Add(ttl)
		r.lease.ExpiresAt = r.expires
		out = r.lease
		out.Position = slices.Clone(r.lease.Position)
		return nil
	})
	return out, err
}

func (s *Store) checkCursorFence(l store.CursorLease) (*cursorRow, error) {
	r, ok := s.cursors[l.Key]
	if !ok || r.lease.Fence != l.Fence || r.lease.Owner != l.Owner {
		return nil, store.ErrFenced
	}
	return r, nil
}

// RenewCursor implements store.Store.
func (s *Store) RenewCursor(_ context.Context, l store.CursorLease, ttl time.Duration) (store.CursorLease, error) {
	err := s.run(func(t *tx) error {
		r, err := s.checkCursorFence(l)
		if err != nil {
			return err
		}
		r.expires = s.now().Add(ttl)
		r.lease.ExpiresAt = r.expires
		l = r.lease
		l.Position = slices.Clone(r.lease.Position)
		return nil
	})
	return l, err
}

// ReleaseCursor implements store.Store.
func (s *Store) ReleaseCursor(_ context.Context, l store.CursorLease) error {
	return s.run(func(t *tx) error {
		r, err := s.checkCursorFence(l)
		if err != nil {
			return err
		}
		r.lease.Owner, r.expires = "", time.Time{}
		return nil
	})
}

// SetCursorStatus implements store.Store.
func (s *Store) SetCursorStatus(_ context.Context, l store.CursorLease, status store.CursorStatus, detail string) error {
	switch status {
	case store.CursorActive, store.CursorPaused, store.CursorResyncRequired, store.CursorFailed:
	default:
		return fmt.Errorf("memstore: set cursor status: unknown status %q", status)
	}
	return s.run(func(t *tx) error {
		r, err := s.checkCursorFence(l)
		if err != nil {
			return err
		}
		r.lease.Status, r.lease.StatusDetail = status, detail
		return nil
	})
}

// ---- misc ----

// Backlog implements store.Store.
func (s *Store) Backlog(_ context.Context, tenant string) (store.Backlog, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	var b store.Backlog
	for _, w := range s.work {
		if w.tenant == tenant && !w.due.After(now) {
			b.DueEntities++
		}
	}
	for _, r := range s.fetches {
		if r.task.Tenant == tenant && !r.task.DueAt.After(now) {
			b.DueFetches++
		}
	}
	return b, nil
}

// WaitForWork implements store.Store. It waits on real time: simulations
// drive workers step by step and do not call it.
func (s *Store) WaitForWork(ctx context.Context, max time.Duration) error {
	t := time.NewTimer(max)
	defer t.Stop()
	select {
	case <-s.notify:
	case <-t.C:
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

// ScanLinks implements store.Store.
func (s *Store) ScanLinks(_ context.Context, connection, objectType, afterID string, limit int) ([]*store.Link, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*store.Link
	for k, l := range s.links {
		if k.Connection == connection && k.ObjectType == objectType && k.ExternalID > afterID {
			out = append(out, cloneLink(l))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key.ExternalID < out[j].Key.ExternalID })
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// StartReconcileRun implements store.Store.
func (s *Store) StartReconcileRun(_ context.Context, run *store.ReconcileRun) error {
	return s.run(func(t *tx) error {
		if run.ID == uuid.Nil {
			run.ID = s.ids.New()
		}
		run.State, run.StartedAt = "running", s.now()
		c := *run
		s.runs[run.ID] = &c
		return nil
	})
}

// RecordDrift implements store.Store.
func (s *Store) RecordDrift(_ context.Context, items []store.DriftItem) error {
	return s.run(func(t *tx) error {
		for _, it := range items {
			if _, ok := s.runs[it.RunID]; !ok {
				return fmt.Errorf("%w: reconcile run %s", store.ErrNotFound, it.RunID)
			}
			it.Paths = slices.Clone(it.Paths)
			// A repeated finding for a record in one run replaces the earlier one.
			replaced := false
			for i := range s.drift {
				if s.drift[i].RunID == it.RunID && s.drift[i].Key == it.Key {
					prev, i := s.drift[i], i
					s.drift[i] = it
					t.onUndo(func() { s.drift[i] = prev })
					replaced = true
					break
				}
			}
			if !replaced {
				n := len(s.drift)
				s.drift = append(s.drift, it)
				t.onUndo(func() { s.drift = s.drift[:n] })
			}
		}
		return nil
	})
}

// FinishReconcileRun implements store.Store.
func (s *Store) FinishReconcileRun(_ context.Context, run *store.ReconcileRun) error {
	return s.run(func(t *tx) error {
		if _, ok := s.runs[run.ID]; !ok {
			return fmt.Errorf("%w: reconcile run %s", store.ErrNotFound, run.ID)
		}
		switch run.State {
		case "done", "failed":
		default:
			if run.Error != "" {
				run.State = "failed"
			} else {
				run.State = "done"
			}
		}
		run.FinishedAt = s.now()
		c := *run
		s.runs[run.ID] = &c
		return nil
	})
}

// ---- inspection helpers for tests ----

// AllEvents returns every event in Seq order.
func (s *Store) AllEvents() []store.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := slices.Clone(s.events)
	return out
}

// AllEntities returns every entity, ordered by id.
func (s *Store) AllEntities() []*store.Entity {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*store.Entity, 0, len(s.entities))
	for _, e := range s.entities {
		out = append(out, cloneEntity(e))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID.String() < out[j].ID.String() })
	return out
}

// AllLinks returns every link, ordered by record key.
func (s *Store) AllLinks() []*store.Link {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*store.Link, 0, len(s.links))
	for _, l := range s.links {
		out = append(out, cloneLink(l))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key.String() < out[j].Key.String() })
	return out
}

// AllIntents returns every intent ordered by entity, lane and sequence.
func (s *Store) AllIntents() []*store.Intent {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*store.Intent, 0, len(s.intents))
	for _, i := range s.intents {
		out = append(out, cloneIntent(i))
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		ka := a.Entity.String() + "/" + a.Connection + "/" + a.ObjectType
		kb := b.Entity.String() + "/" + b.Connection + "/" + b.ObjectType
		if ka != kb {
			return ka < kb
		}
		return a.LaneSeq < b.LaneSeq
	})
	return out
}

// AllConflicts returns every conflict.
func (s *Store) AllConflicts() []*store.Conflict {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*store.Conflict, 0, len(s.conflicts))
	for _, c := range s.conflicts {
		out = append(out, cloneConflict(c))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID.String() < out[j].ID.String() })
	return out
}

// DeadLetters returns every dead letter in creation order.
func (s *Store) DeadLetters() []*store.DeadLetter {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*store.DeadLetter, len(s.dead))
	for i, d := range s.dead {
		c := *d
		out[i] = &c
	}
	return out
}

// Unmatched returns every unmatched record.
func (s *Store) Unmatched() []*store.Unmatched {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*store.Unmatched, 0, len(s.unmatched))
	for _, u := range s.unmatched {
		c := *u
		out = append(out, &c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key.String() < out[j].Key.String() })
	return out
}

// Cursor returns a cursor's current state.
func (s *Store) Cursor(key store.CursorKey) (store.CursorLease, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.cursors[key]
	if !ok {
		return store.CursorLease{}, false
	}
	return r.lease, true
}

// PendingWork reports the number of entity work rows and fetch tasks.
func (s *Store) PendingWork() (entities, fetches int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.work), len(s.fetches)
}

// NextDue returns the earliest due time over entity work and fetch tasks,
// and false when there is none. Simulations use it to advance the clock.
func (s *Store) NextDue() (time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var best time.Time
	found := false
	consider := func(t time.Time) {
		if !found || t.Before(best) {
			best, found = t, true
		}
	}
	for _, w := range s.work {
		if w.owner != "" {
			consider(w.expires)
		} else {
			consider(w.due)
		}
	}
	for _, r := range s.fetches {
		if r.task.Owner != "" {
			consider(r.expires)
		} else {
			consider(r.task.DueAt)
		}
	}
	return best, found
}

// Drift returns every recorded drift item in recording order.
func (s *Store) Drift() []store.DriftItem {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]store.DriftItem, len(s.drift))
	for i, d := range s.drift {
		d.Paths = slices.Clone(d.Paths)
		out[i] = d
	}
	return out
}

// ReconcileRuns returns every reconciliation run, newest first.
func (s *Store) ReconcileRuns() []*store.ReconcileRun {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*store.ReconcileRun, 0, len(s.runs))
	for _, r := range s.runs {
		c := *r
		out = append(out, &c)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].StartedAt.Equal(out[j].StartedAt) {
			return out[i].StartedAt.After(out[j].StartedAt)
		}
		return out[i].ID.String() < out[j].ID.String()
	})
	return out
}

// keyLess orders record keys by (connection, object type, external id),
// byte-wise, matching the PostgreSQL store's COLLATE "C" ordering.
func keyLess(a, b store.RecordKey) bool {
	if a.Connection != b.Connection {
		return a.Connection < b.Connection
	}
	if a.ObjectType != b.ObjectType {
		return a.ObjectType < b.ObjectType
	}
	return a.ExternalID < b.ExternalID
}

// ---- cloning ----

func cloneRawMap(m map[string]json.RawMessage) map[string]json.RawMessage {
	if m == nil {
		return nil
	}
	out := make(map[string]json.RawMessage, len(m))
	for k, v := range m {
		out[k] = slices.Clone(v)
	}
	return out
}

func cloneEntity(e *store.Entity) *store.Entity {
	c := *e
	c.Fields = cloneRawMap(e.Fields)
	if e.Meta != nil {
		c.Meta = make(map[string]store.FieldMeta, len(e.Meta))
		for k, v := range e.Meta {
			c.Meta[k] = v
		}
	}
	return &c
}

func cloneLink(l *store.Link) *store.Link {
	c := *l
	if l.Shadow != nil {
		c.Shadow = make(store.Shadow, len(l.Shadow))
		for k, v := range l.Shadow {
			c.Shadow[k] = store.ShadowField{Value: slices.Clone(v.Value), Written: slices.Clone(v.Written)}
		}
	}
	return &c
}

func cloneIntent(i *store.Intent) *store.Intent {
	c := *i
	c.Patch = clonePatch(i.Patch)
	c.Base = clonePatch(i.Base)
	c.Fields = slices.Clone(i.Fields)
	c.Identity.Keys = slices.Clone(i.Identity.Keys)
	if i.Scope != nil {
		c.Scope = make(map[string]string, len(i.Scope))
		for k, v := range i.Scope {
			c.Scope[k] = v
		}
	}
	return &c
}

func clonePatch(ops []store.PatchOp) []store.PatchOp {
	if ops == nil {
		return nil
	}
	out := make([]store.PatchOp, len(ops))
	for k, p := range ops {
		out[k] = store.PatchOp{Path: p.Path, Value: slices.Clone(p.Value)}
	}
	return out
}

func cloneConflict(c *store.Conflict) *store.Conflict {
	o := *c
	o.Base = slices.Clone(c.Base)
	o.Resolution = slices.Clone(c.Resolution)
	o.Candidates = slices.Clone(c.Candidates)
	return &o
}

// String renders the store's queue state for test failure messages.
func (s *Store) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var b strings.Builder
	fmt.Fprintf(&b, "memstore: %d entities, %d links, %d events, %d intents, %d work, %d fetches",
		len(s.entities), len(s.links), len(s.events), len(s.intents), len(s.work), len(s.fetches))
	return b.String()
}
