package sim

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/engine"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
)

// action is one kind of scheduled event with its relative weight.
type action struct {
	name   string
	weight int
	run    func()
}

func (w *world) actions() []action {
	return []action{
		{"user_create", 4, w.userCreate},
		{"user_edit", 12, w.userEdit},
		{"concurrent_edit", 3, w.concurrentEdit},
		{"user_stage", 2, w.userStage},
		{"user_delete", 1, w.userDelete},
		{"stray_create", 1, w.strayCreate},
		{"deliver", 12, func() { w.ingress.deliverRandom() }},
		{"poll", 5, w.pollRandom},
		{"fetch", 8, w.fetchStep},
		{"engine", 14, w.engineStep},
		{"fetch_crash", 1, w.fetchCrash},
		{"poll_crash", 1, w.pollCrash},
		{"tick", 8, w.tick},
		{"lease_expiry", 1, w.leaseExpiry},
		{"resolve_conflict", 1, w.resolveRandomConflict},
		{"credential", 1, w.toggleCredential},
	}
}

// run executes the chaos phase, quiesces, checks, resolves every open
// conflict as an operator would, quiesces again and checks again.
func (w *world) run() (v []violation) {
	defer func() {
		w.collectStats()
		v = dedupe(v)
	}()
	w.chaos = true
	acts := w.actions()
	total := 0
	for _, a := range acts {
		total += a.weight
	}
	for w.step = 1; w.step <= w.o.steps; w.step++ {
		r := w.rng.IntN(total)
		for _, a := range acts {
			if r < a.weight {
				w.stats.actions[a.name]++
				a.run()
				break
			}
			r -= a.weight
		}
	}
	w.chaos = false
	w.tracef("QUIESCE (faults, crashes and edits stop)")
	w.restoreCredentials()
	if v := w.quiesce(); len(v) > 0 {
		return v
	}
	if v = w.check(false); len(v) > 0 {
		return v
	}
	open := w.openConflicts()
	if len(open) > 0 {
		w.tracef("OPERATOR resolves %d open conflicts", len(open))
		for _, c := range open {
			w.resolveConflict(c)
		}
		if q := w.quiesce(); len(q) > 0 {
			return append(v, q...)
		}
		v = append(v, w.check(true)...)
	}
	return v
}

func dedupe(v []violation) []violation {
	seen := map[string]bool{}
	out := v[:0]
	for _, x := range v {
		if !seen[x.msg] {
			seen[x.msg] = true
			out = append(out, x)
		}
	}
	return out
}

// violation is a failed invariant.
type violation struct {
	msg string
}

// ---- simulated users ----

func (w *world) freshName(prefix string) string {
	w.nameSeq++
	return fmt.Sprintf("%s-%d", prefix, w.nameSeq)
}

var (
	phonePool  = []string{"+1-555-0100", "+1-555-0101", "+1-555-0102", "+1-555-0103", "+1-555-0104"}
	notesPool  = []string{"renewal in Q3", "prefers email", "net 30", "key account", "onboarding call booked"}
	domainPool = []string{"acme.example", "globex.example", "initech.example", "umbrella.example", "hooli.example"}
)

func (w *world) pick(pool []string) string { return pool[w.rng.IntN(len(pool))] }

// userCreate creates a company in the CRM, the origin system.
func (w *world) userCreate() {
	crm := w.byID["crm"]
	w.recordSeq++
	id := fmt.Sprintf("crm-%d", w.recordSeq)
	stage := "customer"
	if w.rng.Float64() < 0.25 {
		stage = "lead"
	}
	data := map[string]any{"name": w.freshName("Co"), "domain": w.pick(domainPool), "stage": stage,
		"phone": w.pick(phonePool), "notes": w.pick(notesPool)}
	crm.Put(crm.object, id, data)
	for _, f := range []string{"name", "domain", "stage", "phone", "notes"} {
		w.edits = append(w.edits, edit{connection: "crm", objectType: crm.object, externalID: id, field: f})
	}
	w.tracef("USER create crm/%s %v", id, data)
	w.ingress.emit(crm, id, false)
}

// strayCreate creates a record no pipeline entity owns in a target system
// (it carries no identity marker and matches no natural key).
func (w *world) strayCreate() {
	targets := []string{"books", "tasks", "ops"}
	s := w.byID[targets[w.rng.IntN(len(targets))]]
	w.recordSeq++
	id := fmt.Sprintf("stray-%d", w.recordSeq)
	data := map[string]any{}
	for _, b := range s.member.Bindings {
		v := w.valueFor(b.Field)
		if err := b.Path.Set(data, v); err != nil {
			panic(err)
		}
	}
	s.Put(s.object, id, data)
	w.tracef("USER stray create %s/%s %v", s.ID(), id, data)
	w.ingress.emit(s, id, false)
}

// valueFor draws a new value for a field. Names are always fresh: the
// accounting system enforces unique display names and the simulation keeps
// users from colliding with each other (a collision would be a legitimate
// rejection, not a protocol property).
func (w *world) valueFor(field string) string {
	switch field {
	case "name":
		return w.freshName("Ren")
	case "domain":
		return w.pick(domainPool)
	case "phone":
		return w.pick(phonePool)
	case "notes":
		return w.pick(notesPool)
	case "stage":
		if w.rng.IntN(2) == 0 {
			return "lead"
		}
		return "customer"
	}
	panic("sim: no generator for field " + field)
}

// editable returns the bindings a user of s edits (stage is edited only by
// userStage, in the CRM).
func editable(s *simSystem) []mapping.Binding {
	var out []mapping.Binding
	for _, b := range s.member.Bindings {
		if b.Field != "stage" {
			out = append(out, b)
		}
	}
	return out
}

// randomRecord picks a live record of s, or false.
func (w *world) randomRecord(s *simSystem) (connector.Record, bool) {
	live := s.Live(s.object)
	if len(live) == 0 {
		return connector.Record{}, false
	}
	return live[w.rng.IntN(len(live))], true
}

func (w *world) setField(s *simSystem, id string, b mapping.Binding, v string) {
	if _, err := s.Set(s.object, id, b.Path.String(), v); err != nil {
		w.tracef("USER edit %s/%s failed: %v", s.ID(), id, err)
		return
	}
	w.edits = append(w.edits, edit{connection: s.ID(), objectType: s.object, externalID: id, field: b.Field})
	w.tracef("USER edit %s/%s %s=%q", s.ID(), id, b.Path.String(), v)
	w.ingress.emit(s, id, false)
}

// userEdit changes one field of a random record in a random system.
func (w *world) userEdit() {
	s := w.systems[w.rng.IntN(len(w.systems))]
	rec, ok := w.randomRecord(s)
	if !ok {
		return
	}
	bs := editable(s)
	b := bs[w.rng.IntN(len(bs))]
	w.setField(s, rec.ID, b, w.valueFor(b.Field))
}

// concurrentEdit changes the same canonical field of one entity in two
// systems before Conduit can observe either change. Half of the time both
// users write the same value (which converges without a conflict).
func (w *world) concurrentEdit() {
	links := w.st.AllLinks()
	if len(links) == 0 {
		return
	}
	l := links[w.rng.IntN(len(links))]
	var others []*store.Link
	for _, o := range links {
		if o.Entity == l.Entity && o.Key.Connection != l.Key.Connection && !o.Deleted && !l.Deleted {
			others = append(others, o)
		}
	}
	if len(others) == 0 {
		return
	}
	o := others[w.rng.IntN(len(others))]
	a, b := w.byID[l.Key.Connection], w.byID[o.Key.Connection]
	var shared []string
	for _, ba := range editable(a) {
		if !ba.Direction.Inbound() {
			continue
		}
		if bb, ok := b.member.Binding(ba.Field); ok && bb.Direction.Inbound() {
			shared = append(shared, ba.Field)
		}
	}
	if len(shared) == 0 {
		return
	}
	f := shared[w.rng.IntN(len(shared))]
	va, vb := w.valueFor(f), w.valueFor(f)
	if f != "name" && w.rng.IntN(2) == 0 {
		vb = va
	}
	ba, _ := a.member.Binding(f)
	bb, _ := b.member.Binding(f)
	w.tracef("USER concurrent edit of %s on entity %s in %s and %s", f, short(l.Entity.String()), a.ID(), b.ID())
	w.setField(a, l.Key.ExternalID, *ba, va)
	w.setField(b, o.Key.ExternalID, *bb, vb)
}

// userStage flips the stage of a CRM company (lead <-> customer); a lead
// becoming a customer enters the pipeline through the member filter.
func (w *world) userStage() {
	crm := w.byID["crm"]
	rec, ok := w.randomRecord(crm)
	if !ok {
		return
	}
	next := "customer"
	if rec.Data["stage"] == "customer" && w.rng.Float64() < 0.3 {
		next = "lead"
	}
	b, _ := crm.member.Binding("stage")
	w.setField(crm, rec.ID, *b, next)
}

// userDelete deletes a random record in a random system.
func (w *world) userDelete() {
	s := w.systems[w.rng.IntN(len(w.systems))]
	rec, ok := w.randomRecord(s)
	if !ok {
		return
	}
	s.Delete(s.object, rec.ID)
	w.tracef("USER delete %s/%s", s.ID(), rec.ID)
	w.ingress.emit(s, rec.ID, true)
}

// ---- operator ----

func (w *world) openConflicts() []*store.Conflict {
	var out []*store.Conflict
	for _, c := range w.st.AllConflicts() {
		if c.State == store.ConflictOpen {
			out = append(out, c)
		}
	}
	return out
}

func (w *world) resolveRandomConflict() {
	open := w.openConflicts()
	if len(open) == 0 {
		return
	}
	w.resolveConflict(open[w.rng.IntN(len(open))])
}

// resolveConflict appends a resolution event the way Ops.ResolveConflict
// does (conduitctl conflicts resolve --take <candidate>).
func (w *world) resolveConflict(c *store.Conflict) {
	if len(c.Candidates) == 0 {
		return
	}
	cand := c.Candidates[w.rng.IntN(len(c.Candidates))]
	payload, err := json.Marshal(store.Resolution{ConflictID: c.ID, Field: c.Field, TakeFrom: cand.Source, By: "sim-operator"})
	if err != nil {
		panic(err)
	}
	err = w.st.WithIntake(w.ctx, func(tx store.IntakeTx) error {
		return tx.AppendEvent(&store.Event{Tenant: c.Tenant, Entity: c.Entity, Kind: store.EventResolution,
			Origin: store.OriginOperator, Payload: payload, Causation: "conflict:" + c.ID.String()})
	})
	if err != nil {
		w.tracef("OPERATOR resolve %s failed: %v", short(c.ID.String()), err)
		return
	}
	w.edits = append(w.edits, edit{connection: "operator", field: c.Field, entity: c.Entity.String()})
	w.tracef("OPERATOR resolve conflict %s entity=%s field=%s take=%s", short(c.ID.String()), short(c.Entity.String()), c.Field, cand.Source)
}

// ---- Conduit processes ----

func (w *world) engineStep() {
	n, err := w.worker.Step(w.ctx)
	switch {
	case errors.Is(err, engine.ErrCrashed):
		w.tracef("ENGINE %s crashed after %d turns; starting a new process", fmt.Sprintf("worker-%d", w.workerGen), n)
		if err := w.newWorker(); err != nil {
			panic(err)
		}
	case err != nil:
		w.tracef("ENGINE step error: %v", err)
	case n > 0:
		w.tracef("ENGINE %d turns", n)
	}
}

func (w *world) fetchStep() {
	n, err := w.fetcher.Step(w.ctx)
	if err != nil {
		w.tracef("FETCH step error: %v", err)
	} else if n > 0 {
		w.tracef("FETCH %d tasks", n)
	}
}

// fetchCrash claims fetch tasks as a fetch worker that dies before it
// commits: the tasks stay leased until their lease expires.
func (w *world) fetchCrash() {
	tasks, err := w.st.ClaimFetches(w.ctx, fmt.Sprintf("fetcher-dead-%d", w.step), 1+w.rng.IntN(4), simLeaseTTL)
	if err != nil {
		w.tracef("FETCH crash claim failed: %v", err)
		return
	}
	if len(tasks) > 0 {
		w.tracef("CRASH fetch worker holding %d tasks", len(tasks))
	}
}

func (w *world) pollRandom() {
	ps := w.pollers[w.rng.IntN(len(w.pollers))]
	res, err := ps.p.Step(w.ctx)
	w.tracef("POLL %s state=%s records=%d more=%v err=%v", ps.sys.ID(), res.State, res.Records, res.More, err)
}

// pollCrash replaces a poller process; the dead one's cursor lease is held
// until it expires.
func (w *world) pollCrash() {
	ps := w.pollers[w.rng.IntN(len(w.pollers))]
	w.newPoller(ps)
	w.tracef("CRASH poller %s; new process gen %d", ps.sys.ID(), ps.gen)
}

func (w *world) tick() {
	d := time.Duration(w.rng.Int64N(int64(8 * time.Second)))
	w.clk.Advance(d)
	// The connection state refresh runs on its own timer in conduitd.
	_ = w.auth.Refresh(w.ctx)
}

// leaseExpiry moves the clock past every lease TTL.
func (w *world) leaseExpiry() {
	w.clk.Advance(simLeaseTTL + time.Second)
	w.tracef("CLOCK +%s (leases expire)", simLeaseTTL+time.Second)
}

// ---- quiescence ----

// quiesceTick is the simulated processing time of one quiescence round.
const quiesceTick = 250 * time.Millisecond

// quiesce runs Conduit without faults, crashes or edits until nothing is
// due: every notification delivered, every stream polled to its end, no
// fetch task and no entity work left. The clock jumps to the next due time
// (memstore.NextDue) whenever nothing is runnable.
func (w *world) quiesce() []violation {
	if n := w.ingress.drain(); n > 0 {
		w.tracef("QUIESCE delivered %d queued notifications", n)
	}
	for round := 1; round <= 20000; round++ {
		w.step++
		w.stats.quiesceRounds = round
		progressed := w.ingress.drain() > 0
		if n, err := w.fetcher.Step(w.ctx); err != nil {
			return []violation{{msg: fmt.Sprintf("fetch step failed during quiescence: %v", err)}}
		} else if n > 0 {
			w.tracef("QUIESCE fetch %d tasks", n)
			progressed = true
		}
		n, err := w.worker.Step(w.ctx)
		if err != nil {
			return []violation{{msg: fmt.Sprintf("engine step failed during quiescence: %v", err)}}
		}
		if n > 0 {
			w.tracef("QUIESCE engine %d turns", n)
			progressed = true
		}
		if progressed {
			// Processing takes time. Without it, work that waits for the
			// clock (a settle delay) while other work spins would never
			// become due.
			w.clk.Advance(quiesceTick)
			continue
		}
		records, blocked, err := w.pollAll()
		if err != nil {
			return []violation{{msg: fmt.Sprintf("poll failed during quiescence: %v", err)}}
		}
		if records > 0 {
			continue
		}
		ents, fetches := w.st.PendingWork()
		if ents == 0 && fetches == 0 && !blocked {
			w.tracef("QUIESCENT after %d rounds", round)
			return nil
		}
		next, ok := w.st.NextDue()
		switch {
		case ok && next.After(w.clk.Now()):
			w.clk.Set(next)
		case blocked && !ok:
			w.clk.Advance(simLeaseTTL / 3)
		default:
			w.clk.Advance(time.Second)
		}
	}
	ents, fetches := w.st.PendingWork()
	return []violation{{msg: fmt.Sprintf("no quiescence after 20000 rounds: %d entities and %d fetch tasks pending\n%s", ents, fetches, w.st)}}
}

// pollAll polls every stream to its end. blocked reports a cursor whose
// lease is still held by a crashed poller.
func (w *world) pollAll() (records int, blocked bool, err error) {
	for _, ps := range w.pollers {
		for i := 0; i < 1000; i++ {
			res, perr := ps.p.Step(w.ctx)
			if perr != nil {
				return records, blocked, fmt.Errorf("%s: %w", ps.sys.ID(), perr)
			}
			records += res.Records
			if res.State == "lease_held" || res.State == "fenced" {
				blocked = true
				break
			}
			if res.State != "polled" || !res.More {
				break
			}
		}
	}
	if records > 0 {
		w.tracef("QUIESCE poll read %d records", records)
	}
	return records, blocked, nil
}

func (w *world) collectStats() {
	w.stats.entities = len(w.st.AllEntities())
	w.stats.intents = len(w.st.AllIntents())
	w.stats.conflicts = len(w.st.AllConflicts())
}
