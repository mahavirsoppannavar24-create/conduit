package core

import (
	"bytes"
	"encoding/json"
	"maps"
	"slices"

	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
)

// Reduce never mutates its input: the engine may retry a fold after a failed
// commit with the same snapshot, and DryRun must leave operator-visible state
// untouched. Every object the reducer changes is a deep copy made here.

var nullJSON = json.RawMessage("null")

func cloneRaw(b json.RawMessage) json.RawMessage {
	if b == nil {
		return nil
	}
	return slices.Clone(b)
}

func cloneEntity(e *store.Entity) *store.Entity {
	c := *e
	c.Fields = make(map[string]json.RawMessage, len(e.Fields))
	for k, v := range e.Fields {
		c.Fields[k] = cloneRaw(v)
	}
	c.Meta = maps.Clone(e.Meta)
	if c.Meta == nil {
		c.Meta = map[string]store.FieldMeta{}
	}
	return &c
}

func cloneShadow(s store.Shadow) store.Shadow {
	out := make(store.Shadow, len(s))
	for k, v := range s {
		out[k] = store.ShadowField{Value: cloneRaw(v.Value), Written: cloneRaw(v.Written)}
	}
	return out
}

func cloneLink(l *store.Link) *store.Link {
	c := *l
	c.Shadow = cloneShadow(l.Shadow)
	return &c
}

func clonePatch(ops []store.PatchOp) []store.PatchOp {
	if ops == nil {
		return nil
	}
	out := make([]store.PatchOp, len(ops))
	for i, op := range ops {
		out[i] = store.PatchOp{Path: op.Path, Value: cloneRaw(op.Value)}
	}
	return out
}

func cloneIntent(in *store.Intent) *store.Intent {
	c := *in
	c.Patch = clonePatch(in.Patch)
	c.Base = clonePatch(in.Base)
	c.Fields = slices.Clone(in.Fields)
	c.Scope = maps.Clone(in.Scope)
	if in.Identity.Keys != nil {
		c.Identity.Keys = make([]store.KeyValue, len(in.Identity.Keys))
		for i, k := range in.Identity.Keys {
			c.Identity.Keys[i] = store.KeyValue{Path: k.Path, Value: cloneRaw(k.Value)}
		}
	}
	return &c
}

func cloneConflict(c *store.Conflict) *store.Conflict {
	o := *c
	o.Base = cloneRaw(c.Base)
	o.Resolution = cloneRaw(c.Resolution)
	if c.Candidates == nil {
		return &o
	}
	o.Candidates = make([]store.ConflictCandidate, len(c.Candidates))
	for i, cd := range c.Candidates {
		cd.Value = cloneRaw(cd.Value)
		o.Candidates[i] = cd
	}
	return &o
}

// cloneSnapshot deep-copies a snapshot.
func cloneSnapshot(s *store.EntitySnapshot) *store.EntitySnapshot {
	out := &store.EntitySnapshot{MaxLaneSeq: maps.Clone(s.MaxLaneSeq)}
	if s.Entity != nil {
		out.Entity = cloneEntity(s.Entity)
	}
	for _, l := range s.Links {
		out.Links = append(out.Links, cloneLink(l))
	}
	for _, in := range s.Intents {
		out.Intents = append(out.Intents, cloneIntent(in))
	}
	for _, c := range s.Conflicts {
		out.Conflicts = append(out.Conflicts, cloneConflict(c))
	}
	return out
}

// canonRaw returns the canonical form of stored JSON. Values written by this
// package are already canonical, but values that went through a jsonb column
// come back with re-ordered keys and added whitespace, so every comparison
// goes through this normalisation. Undecodable input is returned unchanged
// and therefore only equals itself byte for byte.
func canonRaw(b json.RawMessage) json.RawMessage {
	if len(bytes.TrimSpace(b)) == 0 {
		return nullJSON
	}
	c, err := mapping.CanonicalizeRaw(b)
	if err != nil {
		return b
	}
	return c
}

// jeq reports canonical JSON equality. Absent (nil) means JSON null.
func jeq(a, b json.RawMessage) bool {
	if bytes.Equal(a, b) && len(a) > 0 {
		return true
	}
	return bytes.Equal(canonRaw(a), canonRaw(b))
}

// shadowFieldEqual compares two shadow entries including Written.
func shadowFieldEqual(a, b store.ShadowField) bool {
	if !jeq(a.Value, b.Value) {
		return false
	}
	if (a.Written == nil) != (b.Written == nil) {
		return false
	}
	return a.Written == nil || jeq(a.Written, b.Written)
}

func linkEqual(a, b *store.Link) bool {
	if a.Deleted != b.Deleted || a.ShadowVersion != b.ShadowVersion ||
		!a.ShadowModifiedAt.Equal(b.ShadowModifiedAt) || len(a.Shadow) != len(b.Shadow) {
		return false
	}
	for k, v := range a.Shadow {
		w, ok := b.Shadow[k]
		if !ok || !shadowFieldEqual(v, w) {
			return false
		}
	}
	return true
}
