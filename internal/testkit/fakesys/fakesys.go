// Package fakesys is an in-memory simulated external system for tests and
// deterministic simulation. It is labelled as a simulation everywhere it is
// used and is never linked into the binaries.
//
// A System behaves like a SaaS API as far as the engine can observe:
// records with per-record versions, an ordered change feed for polling,
// listing, fetch with tombstones for absent records, writes whose create
// idempotency follows the configured mechanism (upsert by identity marker,
// request-id de-duplication, or none), optional conditional updates, a
// unique natural key that rejects duplicates, and lookup that can lag
// behind writes. Faults are injected per call, including "applied but the
// response was lost", which is the case the intent protocol exists for.
package fakesys

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/mapping"
)

// Op names a system call for fault injection and the call log.
type Op string

// Operations.
const (
	OpApply  Op = "apply"
	OpLookup Op = "lookup"
	OpFetch  Op = "fetch"
	OpPoll   Op = "poll"
	OpList   Op = "list"
)

// Fault is an injected failure.
type Fault struct {
	// Err is returned to the caller (use connector.Error to set a class).
	Err error
	// Applied performs the write before returning Err: the provider applied
	// the request but the response never reached the caller.
	Applied bool
}

// FaultFunc decides whether a call fails. req is nil for non-write calls.
type FaultFunc func(op Op, objectType string, req *connector.WriteRequest) *Fault

// Call is one logged call.
type Call struct {
	Op         Op
	ObjectType string
	Req        *connector.WriteRequest
	Err        error
	At         time.Time
}

// Options configures a System.
type Options struct {
	ID          string
	Kind        string
	ObjectTypes []string
	// Create selects the create idempotency mechanism.
	Create connector.CreateIdempotency
	// ConditionalUpdate rejects updates whose BaseVersion is stale.
	ConditionalUpdate bool
	// UniqueKey, per object type, is a native path whose value must be
	// unique among live records; violations return ClassDuplicate.
	UniqueKey map[string]string
	// LookupLag hides records from LookupByIdentity until they are this old
	// (search index lag).
	LookupLag time.Duration
	// SettleDelay is reported in Capabilities.
	SettleDelay time.Duration
	// PageSize bounds poll and list pages (default 50).
	PageSize int
	// HardDelete removes records on delete instead of archiving them.
	HardDelete bool
	Clock      clock.Clock
}

type rec struct {
	id        string
	data      map[string]any
	version   int64
	modified  time.Time
	created   time.Time
	deleted   bool
	changeSeq int64
}

// System is a simulated external system.
type System struct {
	mu        sync.Mutex
	o         Options
	records   map[string]map[string]*rec
	nextID    int64
	changeSeq int64
	requests  map[string]connector.WriteResult
	fault     FaultFunc
	calls     []Call
}

var (
	_ connector.Connector = (*System)(nil)
	_ connector.Fetcher   = (*System)(nil)
	_ connector.Poller    = (*System)(nil)
	_ connector.Lister    = (*System)(nil)
	_ connector.Writer    = (*System)(nil)
)

// New returns an empty simulated system.
func New(o Options) *System {
	if o.Kind == "" {
		o.Kind = "simulated"
	}
	if o.PageSize <= 0 {
		o.PageSize = 50
	}
	if o.Create == "" {
		o.Create = connector.CreateLookup
	}
	if o.Clock == nil {
		o.Clock = clock.Real{}
	}
	s := &System{o: o, records: map[string]map[string]*rec{}, requests: map[string]connector.WriteResult{}}
	for _, t := range o.ObjectTypes {
		s.records[t] = map[string]*rec{}
	}
	return s
}

// ID implements connector.Connector.
func (s *System) ID() string { return s.o.ID }

// Kind implements connector.Connector.
func (s *System) Kind() string { return s.o.Kind }

// Capabilities implements connector.Connector.
func (s *System) Capabilities() connector.Capabilities {
	return connector.Capabilities{
		Fetch: true, Poll: true, List: true, Write: true, Lookup: true,
		Create: s.o.Create, ConditionalUpdate: s.o.ConditionalUpdate, IdentityMarker: true,
		DeleteActions: []string{"archive", "delete"}, SettleDelay: s.o.SettleDelay,
	}
}

// SetFault installs a fault function (nil clears it).
func (s *System) SetFault(f FaultFunc) {
	s.mu.Lock()
	s.fault = f
	s.mu.Unlock()
}

// Calls returns the call log.
func (s *System) Calls() []Call {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Call(nil), s.calls...)
}

func (s *System) table(objectType string) (map[string]*rec, error) {
	t, ok := s.records[objectType]
	if !ok {
		return nil, &connector.Error{Class: connector.ClassRejected, Connection: s.o.ID, Op: "object", Message: "unknown object type " + objectType}
	}
	return t, nil
}

func (s *System) checkFault(op Op, objectType string, req *connector.WriteRequest) *Fault {
	if s.fault == nil {
		return nil
	}
	return s.fault(op, objectType, req)
}

func (s *System) log(op Op, objectType string, req *connector.WriteRequest, err error) {
	var cp *connector.WriteRequest
	if req != nil {
		c := *req
		cp = &c
	}
	s.calls = append(s.calls, Call{Op: op, ObjectType: objectType, Req: cp, Err: err, At: s.o.Clock.Now()})
}

func (s *System) record(objectType string, r *rec) connector.Record {
	out := connector.Record{ObjectType: objectType, ID: r.id, Version: r.version, ModifiedAt: r.modified, Deleted: r.deleted, PayloadSchema: 1}
	if !r.deleted {
		out.Data = deepCopy(r.data).(map[string]any)
	}
	return out
}

func (s *System) touch(r *rec) {
	s.changeSeq++
	r.version++
	r.changeSeq = s.changeSeq
	r.modified = s.o.Clock.Now()
}

// ---- direct manipulation (users editing the system) ----

// Put creates or replaces a record's data as an external user would.
func (s *System) Put(objectType, id string, data map[string]any) connector.Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.records[objectType]
	if t == nil {
		t = map[string]*rec{}
		s.records[objectType] = t
	}
	r, ok := t[id]
	if !ok {
		r = &rec{id: id, created: s.o.Clock.Now()}
		t[id] = r
	}
	r.data = normalize(data)
	r.deleted = false
	s.touch(r)
	return s.record(objectType, r)
}

// Set changes one path of a record as an external user would.
func (s *System) Set(objectType, id, path string, v any) (connector.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[objectType][id]
	if !ok || r.deleted {
		return connector.Record{}, fmt.Errorf("fakesys: %s/%s not found", objectType, id)
	}
	p, err := mapping.ParsePath(path)
	if err != nil {
		return connector.Record{}, err
	}
	if err := p.Set(r.data, normalizeValue(v)); err != nil {
		return connector.Record{}, err
	}
	s.touch(r)
	return s.record(objectType, r), nil
}

// Delete deletes a record as an external user would.
func (s *System) Delete(objectType, id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.records[objectType][id]; ok && !r.deleted {
		r.deleted = true
		s.touch(r)
	}
}

// Get returns a record.
func (s *System) Get(objectType, id string) (connector.Record, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[objectType][id]
	if !ok {
		return connector.Record{}, false
	}
	return s.record(objectType, r), true
}

// Live returns live (not deleted) records of a type ordered by id.
func (s *System) Live(objectType string) []connector.Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []connector.Record
	for _, id := range sortedIDs(s.records[objectType]) {
		r := s.records[objectType][id]
		if !r.deleted {
			out = append(out, s.record(objectType, r))
		}
	}
	return out
}

// ---- connector interfaces ----

// MaxFetchBatch implements connector.Fetcher.
func (s *System) MaxFetchBatch() int { return 100 }

// Fetch implements connector.Fetcher.
func (s *System) Fetch(ctx context.Context, objectType string, ids []string) ([]connector.Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if f := s.checkFault(OpFetch, objectType, nil); f != nil {
		s.log(OpFetch, objectType, nil, f.Err)
		return nil, f.Err
	}
	t, err := s.table(objectType)
	if err != nil {
		return nil, err
	}
	out := make([]connector.Record, 0, len(ids))
	for _, id := range ids {
		if r, ok := t[id]; ok {
			out = append(out, s.record(objectType, r))
		} else {
			out = append(out, connector.Record{ObjectType: objectType, ID: id, Deleted: true, PayloadSchema: 1})
		}
	}
	s.log(OpFetch, objectType, nil, nil)
	return out, nil
}

// Streams implements connector.Poller.
func (s *System) Streams() []string { return append([]string(nil), s.o.ObjectTypes...) }

// Poll implements connector.Poller. The cursor is the change sequence.
func (s *System) Poll(ctx context.Context, stream string, cursor json.RawMessage) (connector.PollPage, error) {
	if err := ctx.Err(); err != nil {
		return connector.PollPage{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if f := s.checkFault(OpPoll, stream, nil); f != nil {
		s.log(OpPoll, stream, nil, f.Err)
		return connector.PollPage{}, f.Err
	}
	t, err := s.table(stream)
	if err != nil {
		return connector.PollPage{}, err
	}
	var after int64
	if len(cursor) > 0 && string(cursor) != "null" {
		if err := json.Unmarshal(cursor, &after); err != nil {
			return connector.PollPage{}, &connector.Error{Class: connector.ClassRejected, Connection: s.o.ID, Op: "poll", Message: "bad cursor"}
		}
	}
	var changed []*rec
	for _, r := range t {
		if r.changeSeq > after {
			changed = append(changed, r)
		}
	}
	sort.Slice(changed, func(i, j int) bool { return changed[i].changeSeq < changed[j].changeSeq })
	page := connector.PollPage{}
	pos := after
	for i, r := range changed {
		if i == s.o.PageSize {
			page.More = true
			break
		}
		page.Records = append(page.Records, s.record(stream, r))
		pos = r.changeSeq
	}
	page.Cursor = json.RawMessage(strconv.FormatInt(pos, 10))
	s.log(OpPoll, stream, nil, nil)
	return page, nil
}

// List implements connector.Lister. Only live records are listed.
func (s *System) List(ctx context.Context, objectType, pageToken string) ([]connector.Record, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if f := s.checkFault(OpList, objectType, nil); f != nil {
		s.log(OpList, objectType, nil, f.Err)
		return nil, "", f.Err
	}
	t, err := s.table(objectType)
	if err != nil {
		return nil, "", err
	}
	var live []string
	for _, id := range sortedIDs(t) {
		if !t[id].deleted && id > pageToken {
			live = append(live, id)
		}
	}
	var out []connector.Record
	next := ""
	for i, id := range live {
		if i == s.o.PageSize {
			next = live[i-1]
			break
		}
		out = append(out, s.record(objectType, t[id]))
	}
	s.log(OpList, objectType, nil, nil)
	return out, next, nil
}

// Apply implements connector.Writer.
func (s *System) Apply(ctx context.Context, req connector.WriteRequest) (connector.WriteResult, error) {
	if err := ctx.Err(); err != nil {
		return connector.WriteResult{}, &connector.Error{Class: connector.ClassRetryable, Connection: s.o.ID, Op: "apply", Err: err}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	f := s.checkFault(OpApply, req.ObjectType, &req)
	if f != nil && !f.Applied {
		s.log(OpApply, req.ObjectType, &req, f.Err)
		return connector.WriteResult{}, f.Err
	}
	res, err := s.apply(req)
	if f != nil {
		s.log(OpApply, req.ObjectType, &req, f.Err)
		return connector.WriteResult{}, f.Err
	}
	s.log(OpApply, req.ObjectType, &req, err)
	return res, err
}

func (s *System) apply(req connector.WriteRequest) (connector.WriteResult, error) {
	t, err := s.table(req.ObjectType)
	if err != nil {
		return connector.WriteResult{}, err
	}
	fail := func(c connector.Class, msg string) (connector.WriteResult, error) {
		return connector.WriteResult{}, &connector.Error{Class: c, Connection: s.o.ID, Op: string(req.Kind), Sent: true, Message: msg}
	}
	switch req.Kind {
	case connector.WriteCreate:
		if s.o.Create == connector.CreateRequestID {
			if prev, ok := s.requests[req.IntentID]; ok {
				return prev, nil
			}
		}
		if s.o.Create == connector.CreateUpsert && req.Identity.MarkerPath != "" {
			if r := s.findByMarker(t, req.Identity); r != nil {
				if err := s.patch(r, req.Patch); err != nil {
					return fail(connector.ClassRejected, err.Error())
				}
				r.deleted = false
				s.touch(r)
				rec := s.record(req.ObjectType, r)
				return connector.WriteResult{ExternalID: r.id, Record: &rec}, nil
			}
		}
		r := &rec{data: map[string]any{}, created: s.o.Clock.Now()}
		if err := s.patch(r, req.Patch); err != nil {
			return fail(connector.ClassRejected, err.Error())
		}
		if req.Identity.MarkerPath != "" {
			p, err := mapping.ParsePath(req.Identity.MarkerPath)
			if err != nil {
				return fail(connector.ClassRejected, err.Error())
			}
			if err := p.Set(r.data, req.Identity.EntityID); err != nil {
				return fail(connector.ClassRejected, err.Error())
			}
		}
		if dup := s.uniqueViolation(req.ObjectType, t, r, ""); dup != "" {
			return fail(connector.ClassDuplicate, "duplicate unique key, existing record "+dup)
		}
		s.nextID++
		r.id = strconv.FormatInt(1000+s.nextID, 10)
		t[r.id] = r
		s.touch(r)
		rec := s.record(req.ObjectType, r)
		res := connector.WriteResult{ExternalID: r.id, Record: &rec}
		if s.o.Create == connector.CreateRequestID {
			s.requests[req.IntentID] = res
		}
		return res, nil
	case connector.WriteUpdate:
		r, ok := t[req.ExternalID]
		if !ok || r.deleted {
			return fail(connector.ClassNotFound, "record "+req.ExternalID+" not found")
		}
		if s.o.ConditionalUpdate && req.BaseVersion != 0 && req.BaseVersion != r.version {
			return fail(connector.ClassConflict, fmt.Sprintf("stale version %d, current %d", req.BaseVersion, r.version))
		}
		next := &rec{data: deepCopy(r.data).(map[string]any)}
		if err := s.patch(next, req.Patch); err != nil {
			return fail(connector.ClassRejected, err.Error())
		}
		if dup := s.uniqueViolation(req.ObjectType, t, next, r.id); dup != "" {
			return fail(connector.ClassDuplicate, "duplicate unique key, existing record "+dup)
		}
		r.data = next.data
		s.touch(r)
		rec := s.record(req.ObjectType, r)
		return connector.WriteResult{ExternalID: r.id, Record: &rec}, nil
	case connector.WriteDelete:
		r, ok := t[req.ExternalID]
		if !ok || r.deleted {
			return connector.WriteResult{ExternalID: req.ExternalID}, nil // deleting an absent record is a no-op
		}
		if s.o.HardDelete || req.DeleteAction == "delete" {
			delete(t, req.ExternalID)
			s.changeSeq++
		} else {
			r.deleted = true
			s.touch(r)
		}
		return connector.WriteResult{ExternalID: req.ExternalID}, nil
	}
	return fail(connector.ClassRejected, "unknown write kind "+string(req.Kind))
}

func (s *System) patch(r *rec, ops []connector.PatchOp) error {
	for _, op := range ops {
		p, err := mapping.ParsePath(op.Path)
		if err != nil {
			return err
		}
		if err := p.Set(r.data, normalizeValue(op.Value)); err != nil {
			return err
		}
	}
	return nil
}

func (s *System) uniqueViolation(objectType string, t map[string]*rec, r *rec, self string) string {
	path, ok := s.o.UniqueKey[objectType]
	if !ok {
		return ""
	}
	p := mapping.MustParsePath(path)
	v, ok := p.Get(r.data)
	if !ok || v == nil {
		return ""
	}
	for _, id := range sortedIDs(t) {
		o := t[id]
		if id == self || o.deleted {
			continue
		}
		if ov, ok := p.Get(o.data); ok && mapping.NativeEqual(ov, v) {
			return id
		}
	}
	return ""
}

func (s *System) findByMarker(t map[string]*rec, id connector.Identity) *rec {
	p, err := mapping.ParsePath(id.MarkerPath)
	if err != nil {
		return nil
	}
	for _, rid := range sortedIDs(t) {
		r := t[rid]
		if v, ok := p.Get(r.data); ok && mapping.NativeEqual(v, id.EntityID) {
			return r
		}
	}
	return nil
}

// LookupByIdentity implements connector.Writer: by identity marker first,
// then by all natural keys, among live records older than LookupLag.
func (s *System) LookupByIdentity(ctx context.Context, objectType string, id connector.Identity) (*connector.Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if f := s.checkFault(OpLookup, objectType, nil); f != nil {
		s.log(OpLookup, objectType, nil, f.Err)
		return nil, f.Err
	}
	t, err := s.table(objectType)
	if err != nil {
		return nil, err
	}
	now := s.o.Clock.Now()
	visible := map[string]*rec{}
	for rid, r := range t {
		if !r.deleted && !r.created.Add(s.o.LookupLag).After(now) {
			visible[rid] = r
		}
	}
	s.log(OpLookup, objectType, nil, nil)
	if id.MarkerPath != "" {
		if r := s.findByMarker(visible, id); r != nil {
			rec := s.record(objectType, r)
			return &rec, nil
		}
	}
	if len(id.Keys) == 0 {
		return nil, nil
	}
	for _, rid := range sortedIDs(visible) {
		r := visible[rid]
		all := true
		for _, k := range id.Keys {
			p, err := mapping.ParsePath(k.Path)
			if err != nil {
				return nil, err
			}
			v, ok := p.Get(r.data)
			if !ok || !mapping.NativeEqual(v, normalizeValue(k.Value)) {
				all = false
				break
			}
		}
		if all {
			rec := s.record(objectType, r)
			return &rec, nil
		}
	}
	return nil, nil
}

// ---- helpers ----

func sortedIDs(t map[string]*rec) []string {
	ids := make([]string, 0, len(t))
	for id := range t {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// normalize converts arbitrary Go values to the native representation by a
// JSON round trip, so stored data looks exactly like decoded provider JSON.
func normalize(m map[string]any) map[string]any {
	v := normalizeValue(m)
	if v == nil {
		return map[string]any{}
	}
	return v.(map[string]any)
}

func normalizeValue(v any) any {
	b, err := json.Marshal(v)
	if err != nil {
		panic(fmt.Sprintf("fakesys: value not JSON-encodable: %v", err))
	}
	out, err := mapping.DecodeNative(b)
	if err != nil {
		panic(err)
	}
	return out
}

func deepCopy(v any) any {
	switch x := v.(type) {
	case map[string]any:
		m := make(map[string]any, len(x))
		for k, e := range x {
			m[k] = deepCopy(e)
		}
		return m
	case []any:
		s := make([]any, len(x))
		for i, e := range x {
			s[i] = deepCopy(e)
		}
		return s
	default:
		return x
	}
}
