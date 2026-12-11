// Package mapping turns declarative pipeline configuration into the compiled
// model the engine executes: which systems hold which canonical entity type,
// how each field maps between native and canonical form, how records are
// identified, when records are created, and how conflicts are resolved.
//
// A pipeline binds one canonical entity type to several members. A member is
// one (connection, object type) pair: "companies in the CRM", "Customer in
// the accounting system", "tasks in the onboarding list", "rows of
// public.clients in the operations database". A (connection, object type)
// pair belongs to at most one pipeline.
package mapping

import (
	"fmt"
	"sort"

	"github.com/conduitsync/conduit/internal/canon"
)

// Direction says which way a field binding propagates.
type Direction uint8

const (
	// DirIn: changes in the member update the canonical field; Conduit never writes it.
	DirIn Direction = 1 << iota
	// DirOut: Conduit writes the canonical value to the member; member-side
	// edits are treated as drift and overwritten.
	DirOut
	// DirBoth: changes flow both ways and are subject to conflict policy.
	DirBoth = DirIn | DirOut
)

// Inbound reports whether the binding carries member changes into canonical state.
func (d Direction) Inbound() bool { return d&DirIn != 0 }

// Outbound reports whether the binding writes canonical values to the member.
func (d Direction) Outbound() bool { return d&DirOut != 0 }

func (d Direction) String() string {
	switch d {
	case DirIn:
		return "in"
	case DirOut:
		return "out"
	case DirBoth:
		return "both"
	}
	return fmt.Sprintf("direction(%d)", uint8(d))
}

// Binding maps one canonical field to one native path of a member.
type Binding struct {
	Field     string
	Kind      canon.Kind
	Path      Path
	Direction Direction
	Codec     Codec
}

// MatchRule declares a natural key used to resolve the identity of records
// that carry no Conduit identity marker. Key names the match key (stable
// across schema renames); Field is the canonical field whose value is the key.
type MatchRule struct {
	Key   string
	Field string
}

// CreatePolicy says when Conduit creates a record in a member for an
// entity that has no record there yet.
type CreatePolicy struct {
	// When must hold on the entity's canonical fields. Nil means always.
	When *Predicate
}

// DeleteAction is what an outbound delete does in a member.
type DeleteAction string

// Delete actions. Connectors define which they support; validation rejects
// unsupported combinations.
const (
	DeleteNone       DeleteAction = "none"
	DeleteArchive    DeleteAction = "archive"    // HubSpot archive, ClickUp archive
	DeleteDeactivate DeleteAction = "deactivate" // QuickBooks Active=false
	DeleteHard       DeleteAction = "delete"     // ClickUp delete, SQL DELETE
)

// Member is one (connection, object type) participating in a pipeline.
type Member struct {
	Connection string
	ObjectType string
	// Origin members may introduce new canonical entities: an observed record
	// that resolves to no existing entity creates one. Records of non-origin
	// members that resolve to nothing are recorded as unmatched.
	Origin bool
	// Filter limits which unlinked records of this member enter the pipeline.
	// It is evaluated on the inbound projection. Linked records stay linked
	// even if they later stop matching. Nil admits every record.
	Filter *Predicate
	// Identity is the native path where this member stores the Conduit
	// entity id (a HubSpot unique property, a ClickUp custom field, a SQL
	// column). Nil when the member cannot store one.
	Identity *Path
	// Match lists natural keys, in priority order.
	Match []MatchRule
	// Create is nil when Conduit never creates records in this member.
	Create *CreatePolicy
	// OnDelete is the action used when a delete is propagated to this member.
	OnDelete DeleteAction
	// Scope carries connector-specific placement for created records (for
	// example the ClickUp list id). Passed through to write requests.
	Scope map[string]string
	// Bindings in declaration order.
	Bindings []Binding
}

// Key returns the member key "connection/objectType".
func (m *Member) Key() string { return m.Connection + "/" + m.ObjectType }

// Binding returns the binding for a canonical field, if any.
func (m *Member) Binding(field string) (*Binding, bool) {
	for i := range m.Bindings {
		if m.Bindings[i].Field == field {
			return &m.Bindings[i], true
		}
	}
	return nil, false
}

// Paths returns the native paths of all bindings, plus the identity path, in
// sorted order. These are the paths a shadow tracks.
func (m *Member) Paths() []string {
	seen := map[string]bool{}
	for _, b := range m.Bindings {
		seen[b.Path.String()] = true
	}
	if m.Identity != nil {
		seen[m.Identity.String()] = true
	}
	out := make([]string, 0, len(seen))
	for p := range seen {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

// PolicyKind selects how a field conflict is resolved.
type PolicyKind string

const (
	// PolicyAuthoritative: the named system's value wins every conflict.
	PolicyAuthoritative PolicyKind = "authoritative"
	// PolicyLastWriter: the change with the later source modification time
	// wins; ties are broken by connection id order. Relies on source clocks.
	PolicyLastWriter PolicyKind = "last_writer"
	// PolicyManual: the field is held and a conflict is opened for an operator.
	PolicyManual PolicyKind = "manual"
)

// Policy is the conflict policy of one canonical field.
type Policy struct {
	Kind PolicyKind
	// System is the connection id for PolicyAuthoritative.
	System string
}

// DeletePolicy says what a delete observed in one member does to the others.
type DeletePolicy string

const (
	// DeleteTombstone marks the member's link deleted and propagates nothing.
	// Conduit never recreates a record in a member whose link is tombstoned.
	DeleteTombstone DeletePolicy = "tombstone"
	// DeletePropagate additionally plans deletes in the other members using
	// each member's OnDelete action.
	DeletePropagate DeletePolicy = "propagate"
)

// Pipeline is a compiled pipeline.
type Pipeline struct {
	Name       string
	Tenant     string
	EntityType string
	// Version is the operator-declared mapping version. Entities record the
	// version they were last derived with; replay re-derives older ones.
	Version int
	// Digest is the SHA-256 of the canonicalized source document. Two
	// deployments with the same Version must have the same Digest.
	Digest        string
	Type          *canon.EntityType
	SchemaVersion int
	DeletePolicy  DeletePolicy
	// DefaultPolicy applies to fields without an explicit policy.
	DefaultPolicy Policy
	Policies      map[string]Policy
	Members       []*Member
}

// Member returns the member for a connection and object type.
func (p *Pipeline) Member(connection, objectType string) (*Member, bool) {
	for _, m := range p.Members {
		if m.Connection == connection && m.ObjectType == objectType {
			return m, true
		}
	}
	return nil, false
}

// PolicyFor returns the effective conflict policy of a field.
func (p *Pipeline) PolicyFor(field string) Policy {
	if pol, ok := p.Policies[field]; ok {
		return pol
	}
	return p.DefaultPolicy
}

// Set is the compiled configuration: all pipelines, indexed by member.
type Set struct {
	Schema    *canon.Schema
	Pipelines []*Pipeline
	byMember  map[string]*Pipeline
	byName    map[string]*Pipeline
}

// NewSet indexes pipelines and enforces that each (connection, object type)
// belongs to at most one pipeline and pipeline names are unique per tenant.
func NewSet(schema *canon.Schema, pipelines []*Pipeline) (*Set, error) {
	s := &Set{Schema: schema, Pipelines: pipelines, byMember: map[string]*Pipeline{}, byName: map[string]*Pipeline{}}
	for _, p := range pipelines {
		nk := p.Tenant + "/" + p.Name
		if _, dup := s.byName[nk]; dup {
			return nil, fmt.Errorf("mapping: duplicate pipeline %q for tenant %q", p.Name, p.Tenant)
		}
		s.byName[nk] = p
		for _, m := range p.Members {
			if prev, dup := s.byMember[m.Key()]; dup {
				return nil, fmt.Errorf("mapping: member %s is in pipelines %q and %q", m.Key(), prev.Name, p.Name)
			}
			s.byMember[m.Key()] = p
		}
	}
	return s, nil
}

// ForMember returns the pipeline and member that own a connection's object type.
func (s *Set) ForMember(connection, objectType string) (*Pipeline, *Member, bool) {
	p, ok := s.byMember[connection+"/"+objectType]
	if !ok {
		return nil, nil, false
	}
	m, _ := p.Member(connection, objectType)
	return p, m, true
}

// Pipeline returns a pipeline by tenant and name.
func (s *Set) Pipeline(tenant, name string) (*Pipeline, bool) {
	p, ok := s.byName[tenant+"/"+name]
	return p, ok
}

// Predicate is a boolean condition over canonical fields.
// Exactly one of All, Any, Not or Field is set.
type Predicate struct {
	All   []*Predicate
	Any   []*Predicate
	Not   *Predicate
	Field string
	Op    PredicateOp
	// Values holds one value for eq/ne and one or more for in/not_in.
	Values []canon.Value
}

// PredicateOp is a comparison operator.
type PredicateOp string

// Predicate operators.
const (
	OpEq      PredicateOp = "eq"
	OpNe      PredicateOp = "ne"
	OpIn      PredicateOp = "in"
	OpNotIn   PredicateOp = "not_in"
	OpExists  PredicateOp = "exists"
	OpMissing PredicateOp = "missing"
)

// Eval evaluates the predicate. A nil predicate is true.
func (p *Predicate) Eval(f canon.Fields) bool {
	if p == nil {
		return true
	}
	switch {
	case len(p.All) > 0:
		for _, q := range p.All {
			if !q.Eval(f) {
				return false
			}
		}
		return true
	case len(p.Any) > 0:
		for _, q := range p.Any {
			if q.Eval(f) {
				return true
			}
		}
		return false
	case p.Not != nil:
		return !p.Not.Eval(f)
	}
	v := f.Get(p.Field)
	switch p.Op {
	case OpExists:
		return !v.IsNull()
	case OpMissing:
		return v.IsNull()
	case OpEq:
		return len(p.Values) == 1 && v.Equal(p.Values[0])
	case OpNe:
		return len(p.Values) == 1 && !v.Equal(p.Values[0])
	case OpIn, OpNotIn:
		in := false
		for _, x := range p.Values {
			if v.Equal(x) {
				in = true
				break
			}
		}
		return in == (p.Op == OpIn)
	}
	return false
}

// Fields returns the canonical fields the predicate reads.
func (p *Predicate) Fields() []string {
	if p == nil {
		return nil
	}
	seen := map[string]bool{}
	var walk func(*Predicate)
	walk = func(q *Predicate) {
		for _, c := range q.All {
			walk(c)
		}
		for _, c := range q.Any {
			walk(c)
		}
		if q.Not != nil {
			walk(q.Not)
		}
		if q.Field != "" {
			seen[q.Field] = true
		}
	}
	walk(p)
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
