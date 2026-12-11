package canon

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"sort"

	"go.yaml.in/yaml/v3"
)

// FieldDef declares one field of a canonical entity type.
type FieldDef struct {
	Name string
	Kind Kind
	// Enum, when non-empty, restricts a KindString field to these values.
	Enum []string
	// Required fields must be non-null before an entity may be created in a
	// target system. Inbound records may still lack them.
	Required bool
	// RenamedFrom lists earlier names of this field, oldest first. Stored
	// values under an earlier name are upcast to this name on read.
	RenamedFrom []string
	// Default is assumed for entities stored before the field existed.
	// Null when no default is declared.
	Default Value
	Doc     string
}

// EntityType is a canonical entity type.
type EntityType struct {
	Name   string
	Fields []FieldDef // declaration order
	index  map[string]int
}

// Field returns the definition of a field.
func (t *EntityType) Field(name string) (*FieldDef, bool) {
	i, ok := t.index[name]
	if !ok {
		return nil, false
	}
	return &t.Fields[i], true
}

// Schema is a versioned set of canonical entity types. The version
// increases monotonically with every change; entities record the version
// their stored values conform to.
type Schema struct {
	Version int
	Types   map[string]*EntityType
}

// Type returns an entity type by name.
func (s *Schema) Type(name string) (*EntityType, bool) {
	t, ok := s.Types[name]
	return t, ok
}

// TypeNames returns the entity type names in sorted order.
func (s *Schema) TypeNames() []string {
	out := make([]string, 0, len(s.Types))
	for k := range s.Types {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// CheckValue reports whether v is acceptable for the field (kind and enum).
func (f *FieldDef) CheckValue(v Value) error {
	if v.IsNull() {
		return nil
	}
	if v.Kind() != f.Kind {
		return fmt.Errorf("field %s: value of kind %v, want %v", f.Name, v.Kind(), f.Kind)
	}
	if len(f.Enum) > 0 {
		for _, e := range f.Enum {
			if v.Str() == e {
				return nil
			}
		}
		return fmt.Errorf("field %s: %q is not one of %v", f.Name, v.Str(), f.Enum)
	}
	return nil
}

// schemaDoc is the YAML document form of a schema.
//
//	apiVersion: conduit/v1
//	kind: CanonicalSchema
//	version: 3
//	entities:
//	  client:
//	    fields:
//	      name:   {type: string, required: true}
//	      tier:   {type: string, enum: [standard, premium], default: standard}
//	      email:  {type: string, renamed_from: [contact_email]}
type schemaDoc struct {
	APIVersion string                   `yaml:"apiVersion"`
	Kind       string                   `yaml:"kind"`
	Version    int                      `yaml:"version"`
	Entities   map[string]entityTypeDoc `yaml:"entities"`
}

type entityTypeDoc struct {
	Fields yaml.Node `yaml:"fields"` // mapping node; decoded in order
}

type fieldDoc struct {
	Type        string    `yaml:"type"`
	Enum        []string  `yaml:"enum"`
	Required    bool      `yaml:"required"`
	RenamedFrom []string  `yaml:"renamed_from"`
	Default     yaml.Node `yaml:"default"`
	Doc         string    `yaml:"doc"`
}

var identRE = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)

// LoadSchema reads and parses a schema file.
func LoadSchema(path string) (*Schema, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("canon: read schema: %w", err)
	}
	s, err := ParseSchema(b)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return s, nil
}

// ParseSchema parses a schema document. Unknown keys are rejected.
func ParseSchema(data []byte) (*Schema, error) {
	var doc schemaDoc
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("canon: parse schema: %w", err)
	}
	if doc.APIVersion != "conduit/v1" || doc.Kind != "CanonicalSchema" {
		return nil, fmt.Errorf("canon: expected apiVersion conduit/v1 and kind CanonicalSchema, got %q/%q", doc.APIVersion, doc.Kind)
	}
	if doc.Version < 1 {
		return nil, fmt.Errorf("canon: schema version must be >= 1")
	}
	s := &Schema{Version: doc.Version, Types: map[string]*EntityType{}}
	for name, td := range doc.Entities {
		if !identRE.MatchString(name) {
			return nil, fmt.Errorf("canon: invalid entity type name %q", name)
		}
		t, err := parseEntityType(name, &td.Fields)
		if err != nil {
			return nil, err
		}
		s.Types[name] = t
	}
	if len(s.Types) == 0 {
		return nil, fmt.Errorf("canon: schema declares no entity types")
	}
	return s, nil
}

func parseEntityType(name string, node *yaml.Node) (*EntityType, error) {
	if node.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("canon: entity %s: fields must be a mapping", name)
	}
	t := &EntityType{Name: name, index: map[string]int{}}
	seenOld := map[string]string{}
	for i := 0; i+1 < len(node.Content); i += 2 {
		fname := node.Content[i].Value
		if !identRE.MatchString(fname) {
			return nil, fmt.Errorf("canon: entity %s: invalid field name %q", name, fname)
		}
		if _, dup := t.index[fname]; dup {
			return nil, fmt.Errorf("canon: entity %s: duplicate field %q", name, fname)
		}
		var fd fieldDoc
		if err := node.Content[i+1].Decode(&fd); err != nil {
			return nil, fmt.Errorf("canon: entity %s field %s: %w", name, fname, err)
		}
		kind, err := ParseKind(fd.Type)
		if err != nil {
			return nil, fmt.Errorf("canon: entity %s field %s: %w", name, fname, err)
		}
		if len(fd.Enum) > 0 && kind != KindString {
			return nil, fmt.Errorf("canon: entity %s field %s: enum requires type string", name, fname)
		}
		def := FieldDef{Name: fname, Kind: kind, Enum: fd.Enum, Required: fd.Required, RenamedFrom: fd.RenamedFrom, Doc: fd.Doc}
		if fd.Default.Kind != 0 {
			raw, err := yamlScalarJSON(&fd.Default)
			if err != nil {
				return nil, fmt.Errorf("canon: entity %s field %s default: %w", name, fname, err)
			}
			if def.Default, err = DecodeJSON(kind, raw); err != nil {
				return nil, fmt.Errorf("canon: entity %s field %s default: %w", name, fname, err)
			}
			if err := def.CheckValue(def.Default); err != nil {
				return nil, fmt.Errorf("canon: entity %s default: %w", name, err)
			}
		}
		for _, old := range fd.RenamedFrom {
			if prev, ok := seenOld[old]; ok {
				return nil, fmt.Errorf("canon: entity %s: %q listed in renamed_from of both %s and %s", name, old, prev, fname)
			}
			seenOld[old] = fname
		}
		t.index[fname] = len(t.Fields)
		t.Fields = append(t.Fields, def)
	}
	for old, cur := range seenOld {
		if _, clash := t.index[old]; clash {
			return nil, fmt.Errorf("canon: entity %s: %s.renamed_from names live field %q", name, cur, old)
		}
	}
	return t, nil
}

// yamlScalarJSON converts a YAML scalar into JSON storage form so that
// defaults go through the same decoder as stored values.
func yamlScalarJSON(n *yaml.Node) (json.RawMessage, error) {
	if n.Kind != yaml.ScalarNode {
		return nil, fmt.Errorf("default must be a scalar")
	}
	switch n.Tag {
	case "!!null":
		return json.RawMessage("null"), nil
	case "!!bool", "!!int", "!!float":
		return json.RawMessage(n.Value), nil
	default:
		return json.Marshal(n.Value)
	}
}
