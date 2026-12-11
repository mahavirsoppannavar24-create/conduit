package mapping

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/conduitsync/conduit/internal/canon"
)

// pipelineDoc is the YAML form of a pipeline (apiVersion conduit/v1, kind
// Pipeline).
type pipelineDoc struct {
	APIVersion    string               `yaml:"apiVersion"`
	Kind          string               `yaml:"kind"`
	Name          string               `yaml:"name"`
	Tenant        string               `yaml:"tenant"`
	Version       int                  `yaml:"version"`
	Entity        string               `yaml:"entity"`
	DeletePolicy  string               `yaml:"delete_policy"`
	DefaultPolicy *policyDoc           `yaml:"default_policy"`
	Policies      map[string]policyDoc `yaml:"policies"`
	Members       []memberDoc          `yaml:"members"`
}

type policyDoc struct {
	Conflict string `yaml:"conflict"`
	System   string `yaml:"system"`
}

type memberDoc struct {
	Connection   string            `yaml:"connection"`
	Object       string            `yaml:"object"`
	Origin       bool              `yaml:"origin"`
	Filter       *predicateDoc     `yaml:"filter"`
	Identity     *identityDoc      `yaml:"identity"`
	Match        []matchDoc        `yaml:"match"`
	Create       *createDoc        `yaml:"create"`
	DeleteAction string            `yaml:"delete_action"`
	Scope        map[string]string `yaml:"scope"`
	Fields       []bindingDoc      `yaml:"fields"`
}

type identityDoc struct {
	Path string `yaml:"path"`
}

type matchDoc struct {
	Key   string `yaml:"key"`
	Field string `yaml:"field"`
}

type createDoc struct {
	When *predicateDoc `yaml:"when"`
}

type bindingDoc struct {
	Field     string    `yaml:"field"`
	Path      string    `yaml:"path"`
	Direction string    `yaml:"direction"`
	Native    string    `yaml:"native"`
	Transform yaml.Node `yaml:"transform"`
}

type predicateDoc struct {
	All    []*predicateDoc `yaml:"all"`
	Any    []*predicateDoc `yaml:"any"`
	Not    *predicateDoc   `yaml:"not"`
	Field  string          `yaml:"field"`
	Op     string          `yaml:"op"`
	Value  yaml.Node       `yaml:"value"`
	Values []yaml.Node     `yaml:"values"`
}

// LoadPipelines reads every pipeline file matched by the glob patterns,
// compiles them against schema and returns the indexed set. Errors name the
// file and the offending element.
func LoadPipelines(schema *canon.Schema, patterns []string) (*Set, error) {
	var files []string
	for _, pat := range patterns {
		m, err := filepath.Glob(pat)
		if err != nil {
			return nil, fmt.Errorf("mapping: pattern %q: %w", pat, err)
		}
		files = append(files, m...)
	}
	sort.Strings(files)
	if len(files) == 0 {
		return nil, fmt.Errorf("mapping: no pipeline files match %v", patterns)
	}
	var ps []*Pipeline
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			return nil, fmt.Errorf("mapping: %w", err)
		}
		p, err := CompilePipeline(schema, b)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", f, err)
		}
		ps = append(ps, p)
	}
	return NewSet(schema, ps)
}

// CompilePipeline parses and compiles one pipeline document. It performs
// structural validation only: references resolve, paths and transforms
// parse, values have the right kinds. Semantic safety rules that depend on
// connector capabilities are checked separately by ValidateCapabilities.
func CompilePipeline(schema *canon.Schema, data []byte) (*Pipeline, error) {
	var doc pipelineDoc
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("mapping: parse: %w", err)
	}
	if doc.APIVersion != "conduit/v1" || doc.Kind != "Pipeline" {
		return nil, fmt.Errorf("mapping: expected apiVersion conduit/v1 and kind Pipeline, got %q/%q", doc.APIVersion, doc.Kind)
	}
	if !identRE(doc.Name) {
		return nil, fmt.Errorf("mapping: invalid pipeline name %q", doc.Name)
	}
	if doc.Tenant == "" {
		return nil, fmt.Errorf("mapping: pipeline %s: tenant is required", doc.Name)
	}
	if doc.Version < 1 {
		return nil, fmt.Errorf("mapping: pipeline %s: version must be >= 1", doc.Name)
	}
	et, ok := schema.Type(doc.Entity)
	if !ok {
		return nil, fmt.Errorf("mapping: pipeline %s: unknown entity type %q", doc.Name, doc.Entity)
	}
	digest, err := documentDigest(data)
	if err != nil {
		return nil, err
	}
	p := &Pipeline{
		Name: doc.Name, Tenant: doc.Tenant, EntityType: doc.Entity, Version: doc.Version,
		Digest: digest, Type: et, SchemaVersion: schema.Version,
		DeletePolicy:  DeleteTombstone,
		DefaultPolicy: Policy{Kind: PolicyManual},
		Policies:      map[string]Policy{},
	}
	switch doc.DeletePolicy {
	case "", string(DeleteTombstone):
	case string(DeletePropagate):
		p.DeletePolicy = DeletePropagate
	default:
		return nil, fmt.Errorf("mapping: pipeline %s: unknown delete_policy %q", doc.Name, doc.DeletePolicy)
	}
	if len(doc.Members) == 0 {
		return nil, fmt.Errorf("mapping: pipeline %s: no members", doc.Name)
	}
	connections := map[string]bool{}
	for i := range doc.Members {
		m, err := compileMember(et, &doc.Members[i])
		if err != nil {
			return nil, fmt.Errorf("mapping: pipeline %s member %d: %w", doc.Name, i, err)
		}
		if _, dup := p.Member(m.Connection, m.ObjectType); dup {
			return nil, fmt.Errorf("mapping: pipeline %s: member %s declared twice", doc.Name, m.Key())
		}
		connections[m.Connection] = true
		p.Members = append(p.Members, m)
	}
	compilePolicy := func(field string, pd policyDoc) (Policy, error) {
		pol := Policy{Kind: PolicyKind(pd.Conflict), System: pd.System}
		switch pol.Kind {
		case PolicyAuthoritative:
			if !connections[pol.System] {
				return Policy{}, fmt.Errorf("policy for %s: system %q is not a member connection", field, pol.System)
			}
		case PolicyLastWriter, PolicyManual:
			if pol.System != "" {
				return Policy{}, fmt.Errorf("policy for %s: system applies only to authoritative", field)
			}
		default:
			return Policy{}, fmt.Errorf("policy for %s: unknown conflict policy %q", field, pd.Conflict)
		}
		return pol, nil
	}
	if doc.DefaultPolicy != nil {
		if p.DefaultPolicy, err = compilePolicy("default", *doc.DefaultPolicy); err != nil {
			return nil, fmt.Errorf("mapping: pipeline %s: %w", doc.Name, err)
		}
	}
	for field, pd := range doc.Policies {
		if _, ok := et.Field(field); !ok {
			return nil, fmt.Errorf("mapping: pipeline %s: policy for unknown field %q", doc.Name, field)
		}
		pol, err := compilePolicy(field, pd)
		if err != nil {
			return nil, fmt.Errorf("mapping: pipeline %s: %w", doc.Name, err)
		}
		p.Policies[field] = pol
	}
	return p, nil
}

func compileMember(et *canon.EntityType, md *memberDoc) (*Member, error) {
	if md.Connection == "" || md.Object == "" {
		return nil, fmt.Errorf("connection and object are required")
	}
	m := &Member{Connection: md.Connection, ObjectType: md.Object, Origin: md.Origin, Scope: md.Scope}
	var err error
	if m.Filter, err = compilePredicate(et, md.Filter); err != nil {
		return nil, fmt.Errorf("%s filter: %w", m.Key(), err)
	}
	if md.Identity != nil {
		ip, err := ParsePath(md.Identity.Path)
		if err != nil {
			return nil, fmt.Errorf("%s identity: %w", m.Key(), err)
		}
		m.Identity = &ip
	}
	seenKey := map[string]bool{}
	for _, mr := range md.Match {
		if !identRE(mr.Key) {
			return nil, fmt.Errorf("%s: invalid match key name %q", m.Key(), mr.Key)
		}
		if seenKey[mr.Key] {
			return nil, fmt.Errorf("%s: duplicate match key %q", m.Key(), mr.Key)
		}
		seenKey[mr.Key] = true
		if _, ok := et.Field(mr.Field); !ok {
			return nil, fmt.Errorf("%s: match key %s uses unknown field %q", m.Key(), mr.Key, mr.Field)
		}
		m.Match = append(m.Match, MatchRule(mr))
	}
	if md.Create != nil {
		when, err := compilePredicate(et, md.Create.When)
		if err != nil {
			return nil, fmt.Errorf("%s create.when: %w", m.Key(), err)
		}
		m.Create = &CreatePolicy{When: when}
	}
	switch DeleteAction(md.DeleteAction) {
	case "":
		m.OnDelete = DeleteNone
	case DeleteNone, DeleteArchive, DeleteDeactivate, DeleteHard:
		m.OnDelete = DeleteAction(md.DeleteAction)
	default:
		return nil, fmt.Errorf("%s: unknown delete_action %q", m.Key(), md.DeleteAction)
	}
	seenField, seenPath := map[string]bool{}, map[string]bool{}
	for _, bd := range md.Fields {
		fd, ok := et.Field(bd.Field)
		if !ok {
			return nil, fmt.Errorf("%s: unknown canonical field %q", m.Key(), bd.Field)
		}
		if seenField[bd.Field] {
			return nil, fmt.Errorf("%s: field %q bound twice", m.Key(), bd.Field)
		}
		seenField[bd.Field] = true
		path, err := ParsePath(bd.Path)
		if err != nil {
			return nil, fmt.Errorf("%s field %s: %w", m.Key(), bd.Field, err)
		}
		if seenPath[path.String()] {
			return nil, fmt.Errorf("%s: path %q bound twice", m.Key(), path)
		}
		if m.Identity != nil && m.Identity.String() == path.String() {
			return nil, fmt.Errorf("%s: path %q is the identity path", m.Key(), path)
		}
		seenPath[path.String()] = true
		var dir Direction
		switch bd.Direction {
		case "", "both":
			dir = DirBoth
		case "in":
			dir = DirIn
		case "out":
			dir = DirOut
		default:
			return nil, fmt.Errorf("%s field %s: unknown direction %q", m.Key(), bd.Field, bd.Direction)
		}
		nt, err := ParseNativeType(bd.Native)
		if err != nil {
			return nil, fmt.Errorf("%s field %s: %w", m.Key(), bd.Field, err)
		}
		steps, err := ParseSteps(&bd.Transform)
		if err != nil {
			return nil, fmt.Errorf("%s field %s: %w", m.Key(), bd.Field, err)
		}
		m.Bindings = append(m.Bindings, Binding{
			Field: bd.Field, Kind: fd.Kind, Path: path, Direction: dir,
			Codec: NewCodec(fd.Kind, steps, nt),
		})
	}
	if len(m.Bindings) == 0 {
		return nil, fmt.Errorf("%s: no field bindings", m.Key())
	}
	for _, mr := range m.Match {
		b, ok := m.Binding(mr.Field)
		if !ok || !b.Direction.Inbound() {
			return nil, fmt.Errorf("%s: match key %s requires an inbound binding of field %s", m.Key(), mr.Key, mr.Field)
		}
	}
	return m, nil
}

func compilePredicate(et *canon.EntityType, pd *predicateDoc) (*Predicate, error) {
	if pd == nil {
		return nil, nil
	}
	set := 0
	p := &Predicate{}
	if len(pd.All) > 0 {
		set++
		for _, c := range pd.All {
			q, err := compilePredicate(et, c)
			if err != nil {
				return nil, err
			}
			p.All = append(p.All, q)
		}
	}
	if len(pd.Any) > 0 {
		set++
		for _, c := range pd.Any {
			q, err := compilePredicate(et, c)
			if err != nil {
				return nil, err
			}
			p.Any = append(p.Any, q)
		}
	}
	if pd.Not != nil {
		set++
		q, err := compilePredicate(et, pd.Not)
		if err != nil {
			return nil, err
		}
		p.Not = q
	}
	if pd.Field != "" {
		set++
		fd, ok := et.Field(pd.Field)
		if !ok {
			return nil, fmt.Errorf("predicate on unknown field %q", pd.Field)
		}
		p.Field, p.Op = pd.Field, PredicateOp(pd.Op)
		nodes := pd.Values
		if pd.Value.Kind != 0 {
			nodes = append([]yaml.Node{pd.Value}, nodes...)
		}
		for i := range nodes {
			raw, err := yamlScalarToJSON(&nodes[i])
			if err != nil {
				return nil, fmt.Errorf("predicate on %s: %w", pd.Field, err)
			}
			v, err := canon.DecodeJSON(fd.Kind, raw)
			if err != nil {
				return nil, fmt.Errorf("predicate on %s: %w", pd.Field, err)
			}
			p.Values = append(p.Values, v)
		}
		switch p.Op {
		case OpEq, OpNe:
			if len(p.Values) != 1 {
				return nil, fmt.Errorf("predicate %s on %s needs exactly one value", p.Op, pd.Field)
			}
		case OpIn, OpNotIn:
			if len(p.Values) == 0 {
				return nil, fmt.Errorf("predicate %s on %s needs values", p.Op, pd.Field)
			}
		case OpExists, OpMissing:
			if len(p.Values) != 0 {
				return nil, fmt.Errorf("predicate %s on %s takes no value", p.Op, pd.Field)
			}
		default:
			return nil, fmt.Errorf("unknown predicate op %q", pd.Op)
		}
	}
	if set != 1 {
		return nil, fmt.Errorf("predicate must set exactly one of all, any, not, field")
	}
	return p, nil
}

func yamlScalarToJSON(n *yaml.Node) ([]byte, error) {
	if n.Kind != yaml.ScalarNode {
		return nil, fmt.Errorf("value must be a scalar")
	}
	switch n.Tag {
	case "!!null":
		return []byte("null"), nil
	case "!!bool", "!!int", "!!float":
		return []byte(n.Value), nil
	}
	return CanonicalJSON(n.Value)
}

func identRE(s string) bool {
	if s == "" || len(s) > 63 {
		return false
	}
	for i, c := range s {
		switch {
		case c >= 'a' && c <= 'z':
		case i > 0 && (c >= '0' && c <= '9' || c == '_' || c == '-'):
		default:
			return false
		}
	}
	return true
}

// documentDigest hashes the YAML document after re-encoding it through the
// YAML node tree, so comments and formatting do not change the digest.
func documentDigest(data []byte) (string, error) {
	var n yaml.Node
	if err := yaml.Unmarshal(data, &n); err != nil {
		return "", fmt.Errorf("mapping: digest: %w", err)
	}
	stripComments(&n)
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(&n); err != nil {
		return "", fmt.Errorf("mapping: digest: %w", err)
	}
	sum := sha256.Sum256([]byte(strings.TrimSpace(buf.String())))
	return hex.EncodeToString(sum[:]), nil
}

func stripComments(n *yaml.Node) {
	n.HeadComment, n.LineComment, n.FootComment = "", "", ""
	n.Style = 0
	for _, c := range n.Content {
		stripComments(c)
	}
}
