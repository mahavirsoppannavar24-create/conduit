package sim

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/conduitsync/conduit/internal/canon"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
)

// check evaluates the quiescence invariants. noConflicts additionally
// requires that no conflict is open (after the operator resolved them all).
func (w *world) check(noConflicts bool) []violation {
	var v []violation
	fail := func(format string, args ...any) { v = append(v, violation{msg: fmt.Sprintf(format, args...)}) }
	w.stats.duplicates, w.stats.detectedDups = 0, 0

	entities := map[store.EntityID]*store.Entity{}
	for _, e := range w.st.AllEntities() {
		entities[e.ID] = e
	}
	links := w.st.AllLinks()
	linkOf := map[store.RecordKey]*store.Link{}
	for _, l := range links {
		linkOf[l.Key] = l
	}
	open := map[store.EntityID]map[string]*store.Conflict{}
	for _, c := range w.st.AllConflicts() {
		if c.State != store.ConflictOpen {
			continue
		}
		if open[c.Entity] == nil {
			open[c.Entity] = map[string]*store.Conflict{}
		}
		open[c.Entity][c.Field] = c
	}

	// 1. Every intent is terminal.
	for _, in := range w.st.AllIntents() {
		if !in.State.Terminal() {
			fail("intent %s (%s %s/%s entity %s) is %s after quiescence: last %s %s",
				in.ID, in.Kind, in.Connection, in.ObjectType, in.Entity, in.State, in.LastClass, in.LastError)
		}
	}

	// 2. No lost event: AppliedSeq equals the entity's last event seq.
	last := map[store.EntityID]int64{}
	for _, ev := range w.st.AllEvents() {
		if ev.Seq > last[ev.Entity] {
			last[ev.Entity] = ev.Seq
		}
	}
	for id, seq := range last {
		e, ok := entities[id]
		if !ok {
			fail("events of unknown entity %s", id)
			continue
		}
		if e.AppliedSeq != seq {
			fail("entity %s applied seq %d, last event seq %d", id, e.AppliedSeq, seq)
		}
	}

	// 3. Convergence: every live link's record equals the outbound
	// projection of the canonical fields, except fields held by an open
	// conflict; the shadow is never ahead of the record.
	for _, l := range links {
		e := entities[l.Entity]
		if e == nil {
			fail("link %s names unknown entity %s", l.Key, l.Entity)
			continue
		}
		if l.Deleted || e.State != store.EntityActive {
			continue
		}
		s, ok := w.byID[l.Key.Connection]
		if !ok {
			fail("link %s to an unknown system", l.Key)
			continue
		}
		replayed := w.replayedCreate(l)
		rec, ok := s.Get(l.Key.ObjectType, l.Key.ExternalID)
		if !ok || rec.Deleted {
			fail("live link %s (entity %s) points at a record that is gone%s", l.Key, l.Entity, hint(replayed, replayHint))
			continue
		}
		if l.ShadowVersion > rec.Version {
			fail("link %s shadow version %d ahead of record version %d", l.Key, l.ShadowVersion, rec.Version)
		}
		fields, err := w.decodeFields(e)
		if err != nil {
			fail("entity %s: %v", e.ID, err)
			continue
		}
		for i := range s.member.Bindings {
			b := &s.member.Bindings[i]
			if !b.Direction.Outbound() || open[e.ID][b.Field] != nil {
				continue
			}
			val := fields.Get(b.Field)
			if _, set := e.Meta[b.Field]; val.IsNull() && !set {
				continue
			}
			nat, err := b.Codec.Outbound(val)
			if err != nil {
				fail("entity %s field %s: outbound: %v", e.ID, b.Field, err)
				continue
			}
			want := mapping.MustCanonicalJSON(nat)
			got, _ := b.Path.Get(rec.Data)
			if have := mapping.MustCanonicalJSON(got); !bytes.Equal(want, have) {
				// The simulated systems store values exactly as sent, so a
				// shadow whose Written differs from its Value can only come
				// from a foreign value absorbed as provider normalisation.
				fail("not converged: %s %s = %s, canonical %s = %s (entity %s); shadow %s version %d, record version %d; meta %+v; lane %s%s%s",
					l.Key, b.Path, have, b.Field, want, e.ID, shadowString(l.Shadow[b.Path.String()]), l.ShadowVersion, rec.Version,
					e.Meta[b.Field], w.laneString(e.ID, l.Key.Connection),
					hint(absorbed(l.Shadow[b.Path.String()]), absorbedHint),
					hint(replayed && l.ShadowVersion < rec.Version, replayHint))
			}
		}
		if owner, ok := s.createdFor[rec.ID]; ok && owner != l.Entity.String() {
			fail("record %s was created for entity %s but is linked to %s", l.Key, owner, l.Entity)
		}
	}
	if noConflicts {
		for id, fs := range open {
			for f := range fs {
				fail("conflict on entity %s field %s still open after resolution", id, f)
			}
		}
	}

	// A missing credential parks work; it never fails or dead-letters it.
	for _, d := range w.st.DeadLetters() {
		if strings.Contains(d.Message, simNoCredential) {
			fail("dead letter %s (%s) caused by a missing credential: %s", d.Ref, d.Kind, d.Message)
		}
	}
	for _, in := range w.st.AllIntents() {
		if in.State == store.IntentFailed && strings.Contains(in.LastError, simNoCredential) {
			fail("intent %s failed because of a missing credential", in.ID)
		}
	}

	// 4. At most one record per entity per member, by identity marker and by
	// the create ground truth. In the lag profile a duplicate is allowed only
	// when it was detected.
	unmatched := w.st.Unmatched()
	dead := w.st.DeadLetters()
	for _, s := range w.systems {
		owned := map[string][]string{}
		add := func(ent, id string) {
			for _, x := range owned[ent] {
				if x == id {
					return
				}
			}
			owned[ent] = append(owned[ent], id)
		}
		for _, r := range s.Live(s.object) {
			if ent, ok := s.createdFor[r.ID]; ok {
				add(ent, r.ID)
			}
			if s.member.Identity != nil {
				if m, ok := s.member.Identity.Get(r.Data); ok {
					if str, ok := m.(string); ok && str != "" {
						add(str, r.ID)
					}
				}
			}
		}
		ents := make([]string, 0, len(owned))
		for ent := range owned {
			ents = append(ents, ent)
		}
		sort.Strings(ents)
		for _, ent := range ents {
			recs := owned[ent]
			if len(recs) <= 1 {
				continue
			}
			w.stats.duplicates++
			if !w.o.profile.duplicatesExpected {
				fail("duplicate records in %s for entity %s: %v", s.ID(), ent, recs)
				continue
			}
			if detected(ent, s.ID(), recs, dead, unmatched) {
				w.stats.detectedDups++
			} else {
				fail("SILENT duplicate records in %s for entity %s: %v (no identity dead letter, no ambiguous unmatched record)", s.ID(), ent, recs)
			}
		}
	}
	if !w.o.profile.duplicatesExpected {
		for _, u := range unmatched {
			if u.Reason == store.UnmatchedAmbiguous {
				fail("ambiguous unmatched record %s: %s", u.Key, u.Detail)
			}
		}
	}

	// 5. Dead letters: none, except detected identity duplicates in the lag
	// profile.
	for _, d := range dead {
		if w.o.profile.duplicatesExpected && d.Kind == store.DeadIdentity && d.Connection == "tasks" {
			continue
		}
		fail("dead letter %s %s (%s): %s", d.Kind, d.Ref, d.Class, d.Message)
	}

	// 6. Conflicts only on manual-policy fields that were edited in two
	// places (two systems, or a system and the operator).
	sources := w.editSources(linkOf)
	for _, c := range w.st.AllConflicts() {
		if pol := w.pipeline.PolicyFor(c.Field); pol.Kind != mapping.PolicyManual {
			fail("conflict %s on field %s whose policy is %s", c.ID, c.Field, pol.Kind)
		}
		src := sources[c.Entity.String()+"/"+c.Field]
		if len(src) < 2 {
			fail("conflict %s on entity %s field %s without concurrent edits (edited in %v); candidates %s",
				c.ID, c.Entity, c.Field, keys(src), candidates(c))
		}
	}
	return v
}

// editSources maps "entity/field" to the set of places it was edited.
func (w *world) editSources(linkOf map[store.RecordKey]*store.Link) map[string]map[string]bool {
	out := map[string]map[string]bool{}
	for _, e := range w.edits {
		ent := e.entity
		if ent == "" {
			l := linkOf[store.RecordKey{Connection: e.connection, ObjectType: e.objectType, ExternalID: e.externalID}]
			if l == nil {
				continue
			}
			ent = l.Entity.String()
		}
		k := ent + "/" + e.field
		if out[k] == nil {
			out[k] = map[string]bool{}
		}
		out[k][e.connection] = true
	}
	return out
}

// detected reports whether a duplicate is visible to an operator: an
// identity dead letter for the entity in that member, or an unmatched record
// of the duplicate set recorded as ambiguous with the entity as candidate.
func detected(ent, conn string, recs []string, dead []*store.DeadLetter, unmatched []*store.Unmatched) bool {
	for _, d := range dead {
		if d.Kind == store.DeadIdentity && d.Connection == conn && d.Entity != nil && d.Entity.String() == ent {
			return true
		}
	}
	in := map[string]bool{}
	for _, r := range recs {
		in[r] = true
	}
	for _, u := range unmatched {
		if u.Key.Connection != conn || u.Reason != store.UnmatchedAmbiguous || !in[u.Key.ExternalID] {
			continue
		}
		for _, c := range u.Candidates {
			if c.String() == ent {
				return true
			}
		}
	}
	return false
}

func (w *world) decodeFields(e *store.Entity) (canon.Fields, error) {
	et, ok := w.schema.Type(e.Type)
	if !ok {
		return nil, fmt.Errorf("unknown entity type %s", e.Type)
	}
	out := canon.Fields{}
	for name, raw := range e.Fields {
		fd, ok := et.Field(name)
		if !ok {
			return nil, fmt.Errorf("unknown field %s", name)
		}
		v, err := canon.DecodeJSON(fd.Kind, raw)
		if err != nil {
			return nil, fmt.Errorf("field %s: %w", name, err)
		}
		out[name] = v
	}
	return out, nil
}

func keys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func candidates(c *store.Conflict) string {
	parts := make([]string, 0, len(c.Candidates))
	for _, cd := range c.Candidates {
		b, _ := json.Marshal(cd.Value)
		parts = append(parts, cd.Source+"="+string(b))
	}
	return strings.Join(parts, ", ")
}

func shadowString(sf store.ShadowField) string {
	if sf.Written == nil {
		return "{v:" + string(sf.Value) + "}"
	}
	return "{v:" + string(sf.Value) + " w:" + string(sf.Written) + "}"
}

// laneString summarizes the intents of one lane for diagnostics.
func (w *world) laneString(entity store.EntityID, conn string) string {
	var parts []string
	for _, in := range w.st.AllIntents() {
		if in.Entity != entity || in.Connection != conn {
			continue
		}
		parts = append(parts, fmt.Sprintf("#%d %s %s attempts=%d class=%s", in.LaneSeq, in.Kind, in.State, in.Attempts, in.LastClass))
	}
	return "[" + strings.Join(parts, "; ") + "]"
}

// Diagnostic hints appended to convergence failures.
const (
	absorbedHint = "; the shadow pairs a foreign value with our written value (read-back absorbed as normalisation)"
	replayHint   = "; the link came from a request_id create sent more than once (the provider may have replayed an older response)"
)

func hint(cond bool, h string) string {
	if cond {
		return h
	}
	return ""
}

// absorbed reports a shadow that pairs a value with a different written
// value.
func absorbed(sf store.ShadowField) bool {
	if sf.Written == nil {
		return false
	}
	a, err1 := mapping.CanonicalizeRaw(sf.Value)
	b, err2 := mapping.CanonicalizeRaw(sf.Written)
	return err1 == nil && err2 == nil && !bytes.Equal(a, b)
}

// replayedCreate reports whether the link came from a request_id create that
// was sent more than once: the provider may have answered the resend with
// the stored result of the first send.
func (w *world) replayedCreate(l *store.Link) bool {
	s := w.byID[l.Key.Connection]
	if s == nil || s.create != connector.CreateRequestID {
		return false
	}
	for _, in := range w.st.AllIntents() {
		if in.Kind == store.IntentCreate && in.Entity == l.Entity && in.Connection == l.Key.Connection &&
			in.State == store.IntentApplied && in.Attempts > 1 {
			return true
		}
	}
	return false
}
