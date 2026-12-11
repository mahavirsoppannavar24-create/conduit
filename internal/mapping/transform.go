package mapping

import (
	"encoding/json"
	"fmt"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/conduitsync/conduit/internal/canon"
)

// Codec converts one field between its native and canonical forms.
//
// Inbound must be a function: equal native inputs yield equal canonical
// outputs. Outbound need not be the exact inverse of Inbound (lower-casing
// is lossy); the engine tolerates this through the shadow's Written record
// rather than by requiring round-trip identity.
type Codec interface {
	Inbound(native any) (canon.Value, error)
	Outbound(v canon.Value) (any, error)
}

// Step is one declarative transform. In runs on inbound values in
// declaration order; Out runs on outbound values in reverse order. Both
// operate on native values (nil, bool, string, json.Number).
type Step interface {
	Name() string
	In(v any) (any, error)
	Out(v any) (any, error)
}

// NativeType selects the JSON type a binding writes to the target.
type NativeType uint8

const (
	// NativeAuto writes strings, dates and timestamps as JSON strings,
	// numbers as JSON numbers and booleans as JSON booleans.
	NativeAuto NativeType = iota
	// NativeString writes every scalar as a JSON string (HubSpot properties).
	NativeString
)

// ParseNativeType parses the binding "native" option.
func ParseNativeType(s string) (NativeType, error) {
	switch s {
	case "", "auto":
		return NativeAuto, nil
	case "string":
		return NativeString, nil
	}
	return 0, fmt.Errorf("mapping: unknown native type %q (want auto or string)", s)
}

// NewCodec builds the codec for a canonical kind, transform steps and
// native output type.
func NewCodec(kind canon.Kind, steps []Step, native NativeType) Codec {
	return &stepCodec{kind: kind, steps: steps, native: native}
}

type stepCodec struct {
	kind   canon.Kind
	steps  []Step
	native NativeType
}

func (c *stepCodec) Inbound(native any) (canon.Value, error) {
	v := native
	for _, s := range c.steps {
		var err error
		if v, err = s.In(v); err != nil {
			return canon.Value{}, fmt.Errorf("transform %s: %w", s.Name(), err)
		}
	}
	return ToValue(c.kind, v)
}

func (c *stepCodec) Outbound(val canon.Value) (any, error) {
	v, err := FromValue(val, c.native)
	if err != nil {
		return nil, err
	}
	for i := len(c.steps) - 1; i >= 0; i-- {
		if v, err = c.steps[i].Out(v); err != nil {
			return nil, fmt.Errorf("transform %s: %w", c.steps[i].Name(), err)
		}
	}
	return v, nil
}

// ToValue converts a native value to a canonical value of the given kind.
// Conversions are strict: no implicit string-to-bool or number-to-date.
func ToValue(kind canon.Kind, v any) (canon.Value, error) {
	if v == nil {
		return canon.Null(), nil
	}
	switch kind {
	case canon.KindString:
		switch x := v.(type) {
		case string:
			return canon.String(x), nil
		case json.Number:
			return canon.String(x.String()), nil
		}
	case canon.KindInt:
		s, ok := numericText(v)
		if ok {
			r, ok := new(big.Rat).SetString(s)
			if ok && r.IsInt() && r.Num().IsInt64() {
				return canon.Int(r.Num().Int64()), nil
			}
			return canon.Value{}, fmt.Errorf("value %q is not a 64-bit integer", s)
		}
	case canon.KindDecimal:
		if s, ok := numericText(v); ok {
			return canon.Decimal(s)
		}
	case canon.KindBool:
		if b, ok := v.(bool); ok {
			return canon.Bool(b), nil
		}
	case canon.KindDate:
		if s, ok := v.(string); ok {
			return canon.ParseDate(s)
		}
	case canon.KindTimestamp:
		if s, ok := v.(string); ok {
			return canon.ParseTimestamp(s)
		}
	}
	return canon.Value{}, fmt.Errorf("cannot convert %T to %v", v, kind)
}

func numericText(v any) (string, bool) {
	switch x := v.(type) {
	case json.Number:
		return x.String(), true
	case string:
		t := strings.TrimSpace(x)
		if t == "" {
			return "", false
		}
		return t, true
	case int64:
		return strconv.FormatInt(x, 10), true
	case int:
		return strconv.Itoa(x), true
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64), true
	}
	return "", false
}

// FromValue converts a canonical value to its native form.
func FromValue(v canon.Value, native NativeType) (any, error) {
	switch v.Kind() {
	case canon.KindNull:
		return nil, nil
	case canon.KindString, canon.KindDate:
		return v.Str(), nil
	case canon.KindDecimal:
		if native == NativeString {
			return v.Str(), nil
		}
		return json.Number(v.Str()), nil
	case canon.KindInt:
		s := strconv.FormatInt(v.Int64(), 10)
		if native == NativeString {
			return s, nil
		}
		return json.Number(s), nil
	case canon.KindBool:
		if native == NativeString {
			return strconv.FormatBool(v.BoolValue()), nil
		}
		return v.BoolValue(), nil
	case canon.KindTimestamp:
		return v.Time().Format(canon.TimestampLayout), nil
	}
	return nil, fmt.Errorf("cannot convert kind %v", v.Kind())
}

// ParseSteps parses a YAML transform list. Each element is either a bare
// name ("trim") or a single-key mapping ({map: {...}}, {date_layout: "..."}).
func ParseSteps(node *yaml.Node) ([]Step, error) {
	if node == nil || node.Kind == 0 {
		return nil, nil
	}
	if node.Kind != yaml.SequenceNode {
		return nil, fmt.Errorf("transform must be a list")
	}
	var out []Step
	for _, n := range node.Content {
		s, err := parseStep(n)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, nil
}

// StepNames lists the available transforms.
func StepNames() []string {
	names := []string{"trim", "lower", "upper", "empty_null", "bool_string", "epoch_ms", "epoch_s",
		"map", "default", "date_layout", "timestamp_layout", "scale"}
	sort.Strings(names)
	return names
}

func parseStep(n *yaml.Node) (Step, error) {
	if n.Kind == yaml.ScalarNode {
		switch n.Value {
		case "trim":
			return simpleStep{"trim", strFn(strings.TrimSpace)}, nil
		case "lower":
			return simpleStep{"lower", strFn(strings.ToLower)}, nil
		case "upper":
			return simpleStep{"upper", strFn(strings.ToUpper)}, nil
		case "empty_null":
			return simpleStep{"empty_null", func(v any) (any, error) {
				if s, ok := v.(string); ok && s == "" {
					return nil, nil
				}
				return v, nil
			}}, nil
		case "bool_string":
			return boolString{}, nil
		case "epoch_ms":
			return epoch{name: "epoch_ms", unit: time.Millisecond}, nil
		case "epoch_s":
			return epoch{name: "epoch_s", unit: time.Second}, nil
		}
		return nil, fmt.Errorf("unknown transform %q", n.Value)
	}
	if n.Kind != yaml.MappingNode || len(n.Content) == 0 {
		return nil, fmt.Errorf("transform must be a name or a single-key mapping")
	}
	key := n.Content[0].Value
	arg := n.Content[1]
	switch key {
	case "map":
		var in map[string]string
		if err := arg.Decode(&in); err != nil {
			return nil, fmt.Errorf("map: %w", err)
		}
		var rev map[string]string
		if len(n.Content) == 4 && n.Content[2].Value == "reverse" {
			if err := n.Content[3].Decode(&rev); err != nil {
				return nil, fmt.Errorf("map reverse: %w", err)
			}
		} else if len(n.Content) != 2 {
			return nil, fmt.Errorf("map accepts only an optional reverse key")
		}
		return newMapStep(in, rev)
	case "default":
		if len(n.Content) != 2 || arg.Kind != yaml.ScalarNode {
			return nil, fmt.Errorf("default takes one scalar")
		}
		var dv any = arg.Value
		switch arg.Tag {
		case "!!int", "!!float":
			dv = json.Number(arg.Value)
		case "!!bool":
			dv = arg.Value == "true"
		case "!!null":
			return nil, fmt.Errorf("default of null has no effect")
		}
		return simpleStep{"default", func(v any) (any, error) {
			if v == nil {
				return dv, nil
			}
			return v, nil
		}}, nil
	case "date_layout", "timestamp_layout":
		if len(n.Content) != 2 || arg.Kind != yaml.ScalarNode || arg.Value == "" {
			return nil, fmt.Errorf("%s takes a Go time layout", key)
		}
		return layoutStep{name: key, layout: arg.Value, date: key == "date_layout"}, nil
	case "scale":
		var exp int
		if err := arg.Decode(&exp); err != nil || exp == 0 || exp < -18 || exp > 18 {
			return nil, fmt.Errorf("scale takes a non-zero power of ten between -18 and 18")
		}
		return scaleStep{exp: exp}, nil
	}
	return nil, fmt.Errorf("unknown transform %q", key)
}

// simpleStep applies fn inbound and is the identity outbound.
type simpleStep struct {
	name string
	fn   func(any) (any, error)
}

func (s simpleStep) Name() string           { return s.name }
func (s simpleStep) In(v any) (any, error)  { return s.fn(v) }
func (s simpleStep) Out(v any) (any, error) { return v, nil }
func strFn(f func(string) string) func(any) (any, error) {
	return func(v any) (any, error) {
		if s, ok := v.(string); ok {
			return f(s), nil
		}
		return v, nil
	}
}

type boolString struct{}

func (boolString) Name() string { return "bool_string" }
func (boolString) In(v any) (any, error) {
	s, ok := v.(string)
	if !ok {
		return v, nil
	}
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "true":
		return true, nil
	case "false":
		return false, nil
	case "":
		return nil, nil
	}
	return nil, fmt.Errorf("%q is not a boolean string", s)
}
func (boolString) Out(v any) (any, error) {
	if b, ok := v.(bool); ok {
		return strconv.FormatBool(b), nil
	}
	return v, nil
}

// epoch converts between Unix time numbers (or numeric strings) and RFC 3339 text.
type epoch struct {
	name string
	unit time.Duration
}

func (e epoch) Name() string { return e.name }
func (e epoch) In(v any) (any, error) {
	s, ok := numericText(v)
	if !ok {
		return v, nil
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("%q is not an integer epoch", s)
	}
	var t time.Time
	if e.unit == time.Millisecond {
		t = time.UnixMilli(n)
	} else {
		t = time.Unix(n, 0)
	}
	return t.UTC().Format(canon.TimestampLayout), nil
}
func (e epoch) Out(v any) (any, error) {
	s, ok := v.(string)
	if !ok {
		return v, nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return nil, err
	}
	if e.unit == time.Millisecond {
		return json.Number(strconv.FormatInt(t.UnixMilli(), 10)), nil
	}
	return json.Number(strconv.FormatInt(t.Unix(), 10)), nil
}

// layoutStep converts between a custom text layout and the canonical
// date (YYYY-MM-DD) or timestamp (RFC 3339) text.
type layoutStep struct {
	name   string
	layout string
	date   bool
}

func (l layoutStep) Name() string { return l.name }
func (l layoutStep) In(v any) (any, error) {
	s, ok := v.(string)
	if !ok || s == "" {
		return v, nil
	}
	t, err := time.Parse(l.layout, s)
	if err != nil {
		return nil, err
	}
	if l.date {
		return t.Format(canon.DateLayout), nil
	}
	return t.UTC().Format(canon.TimestampLayout), nil
}
func (l layoutStep) Out(v any) (any, error) {
	s, ok := v.(string)
	if !ok || s == "" {
		return v, nil
	}
	layout := time.RFC3339Nano
	if l.date {
		layout = canon.DateLayout
	}
	t, err := time.Parse(layout, s)
	if err != nil {
		return nil, err
	}
	return t.Format(l.layout), nil
}

// mapStep maps enumerations. Inbound values absent from the map are errors:
// an unmapped provider value is a configuration gap that must surface rather
// than silently propagate.
type mapStep struct {
	in  map[string]string
	out map[string]string
}

func newMapStep(in, rev map[string]string) (Step, error) {
	if len(in) == 0 {
		return nil, fmt.Errorf("map must not be empty")
	}
	out := map[string]string{}
	if rev != nil {
		out = rev
	} else {
		for k, v := range in {
			if prev, dup := out[v]; dup {
				return nil, fmt.Errorf("map is not injective (%q and %q both map to %q); declare reverse", prev, k, v)
			}
			out[v] = k
		}
	}
	return mapStep{in: in, out: out}, nil
}

func (m mapStep) Name() string { return "map" }
func (m mapStep) In(v any) (any, error) {
	if v == nil {
		return nil, nil
	}
	k := scalarString(v)
	r, ok := m.in[k]
	if !ok {
		return nil, fmt.Errorf("value %q has no mapping", k)
	}
	return r, nil
}
func (m mapStep) Out(v any) (any, error) {
	if v == nil {
		return nil, nil
	}
	k := scalarString(v)
	r, ok := m.out[k]
	if !ok {
		return nil, fmt.Errorf("canonical value %q has no reverse mapping", k)
	}
	return r, nil
}

// scaleStep multiplies inbound numbers by 10^exp and divides outbound ones,
// exactly (for example scale: -2 converts integer cents to a decimal amount).
type scaleStep struct{ exp int }

func (s scaleStep) Name() string { return "scale" }
func (s scaleStep) apply(v any, exp int) (any, error) {
	t, ok := numericText(v)
	if !ok {
		return v, nil
	}
	r, ok := new(big.Rat).SetString(t)
	if !ok {
		return nil, fmt.Errorf("%q is not a number", t)
	}
	f := new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(abs(exp))), nil))
	if exp > 0 {
		r.Mul(r, f)
	} else {
		r.Quo(r, f)
	}
	n, err := canon.NormalizeDecimal(r.FloatString(40))
	if err != nil {
		return nil, err
	}
	return json.Number(n), nil
}
func (s scaleStep) In(v any) (any, error)  { return s.apply(v, s.exp) }
func (s scaleStep) Out(v any) (any, error) { return s.apply(v, -s.exp) }

func abs(i int) int {
	if i < 0 {
		return -i
	}
	return i
}
