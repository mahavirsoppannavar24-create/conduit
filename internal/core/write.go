package core

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
)

// AfterWrite implements Reducer. The shadow changes only here (for
// confirmed effects) and in Reduce (for observations): section 19 property 9.
func (r *reducer) AfterWrite(o WriteOutcome) (*store.Link, error) {
	if o.Pipeline == nil || o.Intent == nil {
		return nil, errors.New("core: AfterWrite needs a pipeline and an intent")
	}
	in := o.Intent
	m, ok := o.Pipeline.Member(in.Connection, in.ObjectType)
	if !ok {
		return nil, fmt.Errorf("core: intent %s targets %s/%s, which is not a member of pipeline %s",
			in.ID, in.Connection, in.ObjectType, o.Pipeline.Name)
	}
	rec := o.Result.Record

	var l *store.Link
	switch in.Kind {
	case store.IntentCreate:
		ext := o.Result.ExternalID
		if ext == "" && rec != nil {
			ext = rec.ID
		}
		if ext == "" {
			return nil, fmt.Errorf("core: create intent %s confirmed without an external id", in.ID)
		}
		tenant := in.Tenant
		if tenant == "" && o.Entity != nil {
			tenant = o.Entity.Tenant
		}
		l = &store.Link{
			Key:       store.RecordKey{Connection: in.Connection, ObjectType: in.ObjectType, ExternalID: ext},
			Entity:    in.Entity,
			Tenant:    tenant,
			Shadow:    store.Shadow{},
			Origin:    store.LinkCreated,
			CreatedAt: o.Now,
		}
	case store.IntentUpdate, store.IntentDelete:
		if o.Link == nil {
			return nil, fmt.Errorf("core: %s intent %s confirmed without its link", in.Kind, in.ID)
		}
		if o.Link.Key.Connection != in.Connection || o.Link.Key.ObjectType != in.ObjectType {
			return nil, fmt.Errorf("core: intent %s targets %s/%s but the link is %s",
				in.ID, in.Connection, in.ObjectType, o.Link.Key)
		}
		l = cloneLink(o.Link)
		if l.Shadow == nil {
			l.Shadow = store.Shadow{}
		}
	default:
		return nil, fmt.Errorf("core: intent %s has unknown kind %q", in.ID, in.Kind)
	}
	l.UpdatedAt = o.Now

	if in.Kind == store.IntentDelete {
		l.Deleted = true
		if rec != nil && rec.Version > l.ShadowVersion {
			l.ShadowVersion = rec.Version
		}
		return l, nil
	}

	live := rec != nil && !rec.Deleted
	patched := map[string]bool{}
	for _, op := range in.Patch {
		pv := canonRaw(op.Value)
		val := pv
		// A read-back record may show a later change by another actor on a
		// path we wrote; pairing it with our patch as {Value, Written}
		// would treat that change as provider normalisation and hide it
		// from the merge forever. Only the write's own response may pair a
		// different Value with Written.
		if live && !o.ReadBack {
			path, err := mapping.ParsePath(op.Path)
			if err != nil {
				return nil, fmt.Errorf("core: intent %s: %w", in.ID, err)
			}
			raw, found := path.Get(rec.Data)
			switch {
			case found:
				if val, err = mapping.CanonicalJSON(raw); err != nil {
					return nil, fmt.Errorf("core: intent %s path %s: %w", in.ID, op.Path, err)
				}
			case !rec.Partial:
				// The provider returned the record without the path we
				// wrote: that absence is what the record holds.
				val = nullJSON
			}
		}
		l.Shadow[op.Path] = store.ShadowField{Value: val, Written: pv}
		patched[op.Path] = true
	}

	if in.Kind == store.IntentCreate && m.Identity != nil && !patched[m.Identity.String()] && !live {
		// The connector writes the entity id at the marker path; without a
		// returned record that is the value we know the record holds.
		id := mapping.MustCanonicalJSON(in.Entity.String())
		l.Shadow[m.Identity.String()] = store.ShadowField{Value: id, Written: id}
	}

	if live {
		next := store.Shadow{}
		for _, p := range m.Paths() {
			old, has := l.Shadow[p]
			if patched[p] {
				next[p] = old
				continue
			}
			path, _ := mapping.ParsePath(p)
			raw, found := path.Get(rec.Data)
			if !found && rec.Partial {
				if has {
					next[p] = old
				}
				continue
			}
			n, err := mapping.CanonicalJSON(raw)
			if err != nil {
				if has {
					next[p] = old
				}
				continue
			}
			switch {
			case has && jeq(n, old.Value):
				next[p] = old
			case has && old.Written != nil && jeq(n, old.Written):
				next[p] = store.ShadowField{Value: n, Written: old.Written}
			default:
				next[p] = store.ShadowField{Value: n}
			}
		}
		l.Shadow = next
		if rec.Version > l.ShadowVersion {
			l.ShadowVersion = rec.Version
			if !rec.ModifiedAt.IsZero() {
				l.ShadowModifiedAt = rec.ModifiedAt
			}
		}
	}
	return l, nil
}

// Matches implements Reducer.
func (r *reducer) Matches(p *mapping.Pipeline, in *store.Intent, rec connector.Record) (bool, error) {
	if in == nil {
		return false, errors.New("core: Matches needs an intent")
	}
	if in.Kind == store.IntentDelete {
		return rec.Deleted, nil
	}
	if rec.Deleted {
		return false, nil
	}
	if len(in.Patch) == 0 {
		return false, fmt.Errorf("core: intent %s has an empty patch", in.ID)
	}
	for _, op := range in.Patch {
		path, err := mapping.ParsePath(op.Path)
		if err != nil {
			return false, fmt.Errorf("core: intent %s: %w", in.ID, err)
		}
		raw, found := path.Get(rec.Data)
		if !found && rec.Partial {
			// The record does not show the path; it neither confirms nor
			// refutes the write.
			return false, nil
		}
		got, err := mapping.CanonicalJSON(raw)
		if err != nil {
			return false, fmt.Errorf("core: intent %s path %s: %w", in.ID, op.Path, err)
		}
		if !jeq(got, json.RawMessage(op.Value)) {
			return false, nil
		}
	}
	return true, nil
}
