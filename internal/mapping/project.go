package mapping

import (
	"encoding/json"
	"fmt"
	"sort"

	"github.com/conduitsync/conduit/internal/canon"
)

// FieldError reports a binding that could not be converted.
type FieldError struct {
	Member string
	Field  string
	Path   string
	Err    error
}

func (e *FieldError) Error() string {
	return fmt.Sprintf("mapping: %s field %s (path %s): %v", e.Member, e.Field, e.Path, e.Err)
}

func (e *FieldError) Unwrap() error { return e.Err }

// Inbound projects a native document through the member's inbound
// bindings. Absent paths project to null. Conversion failures are returned
// per field; successfully converted fields are still returned so callers can
// decide whether a partial projection is usable.
func (m *Member) Inbound(doc map[string]any) (canon.Fields, []*FieldError) {
	out := canon.Fields{}
	var errs []*FieldError
	for i := range m.Bindings {
		b := &m.Bindings[i]
		if !b.Direction.Inbound() {
			continue
		}
		raw, _ := b.Path.Get(doc)
		v, err := b.Codec.Inbound(raw)
		if err != nil {
			errs = append(errs, &FieldError{Member: m.Key(), Field: b.Field, Path: b.Path.String(), Err: err})
			continue
		}
		out[b.Field] = v
	}
	return out, errs
}

// NativeValues extracts the canonical JSON of every tracked path (bindings
// of any direction plus the identity path). Absent paths yield JSON null.
// This is the content a shadow records and reconciliation hashes.
func (m *Member) NativeValues(doc map[string]any) (map[string]json.RawMessage, error) {
	out := map[string]json.RawMessage{}
	add := func(p Path) error {
		v, _ := p.Get(doc)
		b, err := CanonicalJSON(v)
		if err != nil {
			return fmt.Errorf("mapping: %s path %s: %w", m.Key(), p, err)
		}
		out[p.String()] = b
		return nil
	}
	for i := range m.Bindings {
		if err := add(m.Bindings[i].Path); err != nil {
			return nil, err
		}
	}
	if m.Identity != nil {
		if err := add(*m.Identity); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// MatchKeyValue is one natural-key value of an entity: the match key name
// and the storage form (canonical JSON) of the canonical value.
type MatchKeyValue struct {
	Key   string
	Value string
}

// MatchKeys computes the natural-key values of canonical fields under the
// member's match rules. Null values produce no key.
func (m *Member) MatchKeys(f canon.Fields) []MatchKeyValue {
	var out []MatchKeyValue
	for _, r := range m.Match {
		v := f.Get(r.Field)
		if v.IsNull() {
			continue
		}
		b, err := v.MarshalJSON()
		if err != nil {
			continue
		}
		out = append(out, MatchKeyValue{Key: r.Key, Value: string(b)})
	}
	return out
}

// PipelineMatchKeys computes the union of natural-key values over every
// member's match rules, sorted and de-duplicated. Entities store this set so
// that records from any member can be resolved against them.
func (p *Pipeline) PipelineMatchKeys(f canon.Fields) []MatchKeyValue {
	seen := map[MatchKeyValue]bool{}
	for _, m := range p.Members {
		for _, k := range m.MatchKeys(f) {
			seen[k] = true
		}
	}
	out := make([]MatchKeyValue, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Key != out[j].Key {
			return out[i].Key < out[j].Key
		}
		return out[i].Value < out[j].Value
	})
	return out
}
