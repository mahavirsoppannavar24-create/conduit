// Package canon defines the canonical data model: typed field values and the
// versioned schema of canonical entity types.
//
// Canonical values are immutable and have exact equality. Equality is the
// basis of echo suppression and three-way merge, so every kind has a single
// normalized representation: decimals carry no insignificant zeros,
// timestamps are UTC with millisecond precision, dates carry no time.
package canon

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Kind is the type of a canonical value.
type Kind uint8

// Canonical kinds. Enumerations are KindString fields constrained by the
// schema; e-mail addresses and similar are KindString normalized by mapping
// transforms.
const (
	KindNull Kind = iota
	KindString
	KindInt
	KindDecimal
	KindBool
	KindDate
	KindTimestamp
)

var kindNames = [...]string{"null", "string", "int", "decimal", "bool", "date", "timestamp"}

// String returns the schema name of the kind.
func (k Kind) String() string {
	if int(k) < len(kindNames) {
		return kindNames[k]
	}
	return fmt.Sprintf("kind(%d)", uint8(k))
}

// ParseKind parses a schema type name.
func ParseKind(s string) (Kind, error) {
	for i, n := range kindNames {
		if n == s && i != int(KindNull) {
			return Kind(i), nil
		}
	}
	return KindNull, fmt.Errorf("canon: unknown type %q", s)
}

// TimestampLayout is the storage and display layout of timestamps.
const TimestampLayout = "2006-01-02T15:04:05.000Z"

// DateLayout is the storage and display layout of dates.
const DateLayout = "2006-01-02"

// Value is an immutable canonical value. The zero Value is null.
type Value struct {
	kind Kind
	s    string // KindString, KindDecimal (normalized), KindDate (YYYY-MM-DD)
	i    int64  // KindInt; KindTimestamp as Unix milliseconds UTC
	b    bool   // KindBool
}

// Null returns the null value.
func Null() Value { return Value{} }

// String returns a string value.
func String(s string) Value { return Value{kind: KindString, s: s} }

// Int returns an integer value.
func Int(i int64) Value { return Value{kind: KindInt, i: i} }

// Bool returns a boolean value.
func Bool(b bool) Value { return Value{kind: KindBool, b: b} }

// Timestamp returns a timestamp value truncated to millisecond precision in UTC.
func Timestamp(t time.Time) Value { return Value{kind: KindTimestamp, i: t.UTC().UnixMilli()} }

// Date returns a date value for the calendar date of t in t's location.
func Date(t time.Time) Value {
	return Value{kind: KindDate, s: t.Format(DateLayout)}
}

// ParseDate parses a YYYY-MM-DD date.
func ParseDate(s string) (Value, error) {
	t, err := time.Parse(DateLayout, s)
	if err != nil {
		return Value{}, fmt.Errorf("canon: invalid date %q: %w", s, err)
	}
	return Date(t), nil
}

// ParseTimestamp parses an RFC 3339 timestamp (any offset, any fractional precision).
func ParseTimestamp(s string) (Value, error) {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return Value{}, fmt.Errorf("canon: invalid timestamp %q: %w", s, err)
	}
	return Timestamp(t), nil
}

// Decimal parses an exact decimal. Accepted forms: optional sign, digits,
// optional fraction, optional exponent ("12", "-0.50", "1.5e3"). The value is
// normalized: no leading zeros, no trailing fractional zeros, no negative zero.
// Values that are not finite decimals are rejected.
func Decimal(s string) (Value, error) {
	n, err := NormalizeDecimal(s)
	if err != nil {
		return Value{}, err
	}
	return Value{kind: KindDecimal, s: n}, nil
}

// MustDecimal is Decimal for constants known to be valid.
func MustDecimal(s string) Value {
	v, err := Decimal(s)
	if err != nil {
		panic(err)
	}
	return v
}

// maxDecimalScale bounds the fractional digits accepted for a decimal.
const maxDecimalScale = 38

// NormalizeDecimal returns the normalized textual form of a decimal number.
func NormalizeDecimal(s string) (string, error) {
	t := strings.TrimSpace(s)
	if t == "" {
		return "", fmt.Errorf("canon: empty decimal")
	}
	for _, c := range t {
		if !(c >= '0' && c <= '9' || c == '.' || c == '-' || c == '+' || c == 'e' || c == 'E') {
			return "", fmt.Errorf("canon: invalid decimal %q", s)
		}
	}
	r, ok := new(big.Rat).SetString(t)
	if !ok {
		return "", fmt.Errorf("canon: invalid decimal %q", s)
	}
	return formatRat(r, s)
}

func formatRat(r *big.Rat, orig string) (string, error) {
	if r.IsInt() {
		return r.Num().String(), nil
	}
	for scale := 1; scale <= maxDecimalScale; scale++ {
		f := r.FloatString(scale)
		back, _ := new(big.Rat).SetString(f)
		if back.Cmp(r) == 0 {
			f = strings.TrimRight(f, "0")
			f = strings.TrimSuffix(f, ".")
			if f == "-0" {
				f = "0"
			}
			return f, nil
		}
	}
	return "", fmt.Errorf("canon: decimal %q exceeds %d fractional digits", orig, maxDecimalScale)
}

// Kind returns the kind of v.
func (v Value) Kind() Kind { return v.kind }

// IsNull reports whether v is null.
func (v Value) IsNull() bool { return v.kind == KindNull }

// Str returns the string payload of a string, decimal or date value.
func (v Value) Str() string { return v.s }

// Int64 returns the payload of an int value, or Unix milliseconds of a timestamp.
func (v Value) Int64() int64 { return v.i }

// BoolValue returns the payload of a bool value.
func (v Value) BoolValue() bool { return v.b }

// Time returns the time of a timestamp value (UTC) or the midnight UTC of a date value.
func (v Value) Time() time.Time {
	switch v.kind {
	case KindTimestamp:
		return time.UnixMilli(v.i).UTC()
	case KindDate:
		t, _ := time.Parse(DateLayout, v.s)
		return t
	}
	return time.Time{}
}

// Rat returns the exact rational value of an int or decimal value.
func (v Value) Rat() (*big.Rat, bool) {
	switch v.kind {
	case KindInt:
		return new(big.Rat).SetInt64(v.i), true
	case KindDecimal:
		r, ok := new(big.Rat).SetString(v.s)
		return r, ok
	}
	return nil, false
}

// Equal reports exact equality, including kind.
func (v Value) Equal(o Value) bool { return v == o }

// String renders v for diagnostics and operator output.
func (v Value) String() string {
	b, _ := v.MarshalJSON()
	return string(b)
}

// MarshalJSON encodes v in its storage form: null, JSON string (string,
// decimal, date, timestamp), JSON number (int) or JSON boolean. The kind is
// not encoded; decoding requires the schema kind (see DecodeJSON).
func (v Value) MarshalJSON() ([]byte, error) {
	switch v.kind {
	case KindNull:
		return []byte("null"), nil
	case KindString, KindDecimal, KindDate:
		return json.Marshal(v.s)
	case KindInt:
		return []byte(strconv.FormatInt(v.i, 10)), nil
	case KindBool:
		if v.b {
			return []byte("true"), nil
		}
		return []byte("false"), nil
	case KindTimestamp:
		return json.Marshal(time.UnixMilli(v.i).UTC().Format(TimestampLayout))
	}
	return nil, fmt.Errorf("canon: cannot encode kind %v", v.kind)
}

// DecodeJSON decodes a storage-form value of the given kind. JSON null always
// decodes to Null regardless of kind.
func DecodeJSON(kind Kind, raw json.RawMessage) (Value, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return Null(), nil
	}
	switch kind {
	case KindString:
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return Value{}, fmt.Errorf("canon: decode string: %w", err)
		}
		return String(s), nil
	case KindDecimal:
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			// Accept a bare JSON number for robustness against hand-written fixtures.
			var n json.Number
			if err2 := json.Unmarshal(raw, &n); err2 != nil {
				return Value{}, fmt.Errorf("canon: decode decimal: %w", err)
			}
			s = n.String()
		}
		return Decimal(s)
	case KindDate:
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return Value{}, fmt.Errorf("canon: decode date: %w", err)
		}
		return ParseDate(s)
	case KindTimestamp:
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return Value{}, fmt.Errorf("canon: decode timestamp: %w", err)
		}
		return ParseTimestamp(s)
	case KindInt:
		var n json.Number
		if err := json.Unmarshal(raw, &n); err != nil {
			return Value{}, fmt.Errorf("canon: decode int: %w", err)
		}
		i, err := n.Int64()
		if err != nil {
			return Value{}, fmt.Errorf("canon: decode int: %w", err)
		}
		return Int(i), nil
	case KindBool:
		var b bool
		if err := json.Unmarshal(raw, &b); err != nil {
			return Value{}, fmt.Errorf("canon: decode bool: %w", err)
		}
		return Bool(b), nil
	}
	return Value{}, fmt.Errorf("canon: cannot decode kind %v", kind)
}

// Fields is a set of canonical field values keyed by field name.
type Fields map[string]Value

// Clone returns a shallow copy (values are immutable).
func (f Fields) Clone() Fields {
	out := make(Fields, len(f))
	for k, v := range f {
		out[k] = v
	}
	return out
}

// Get returns the value of name, or Null when absent.
func (f Fields) Get(name string) Value { return f[name] }

// Equal reports whether both sets hold equal values for the same names.
// An absent name and an explicit null are equal.
func (f Fields) Equal(o Fields) bool {
	for k, v := range f {
		if !v.Equal(o[k]) {
			return false
		}
	}
	for k, v := range o {
		if !v.Equal(f[k]) {
			return false
		}
	}
	return true
}

// Names returns the field names in sorted order.
func (f Fields) Names() []string {
	out := make([]string, 0, len(f))
	for k := range f {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Encode returns the storage form of the field set: a JSON object of field
// name to storage-form value. Null values are omitted.
func (f Fields) Encode() map[string]json.RawMessage {
	out := make(map[string]json.RawMessage, len(f))
	for k, v := range f {
		if v.IsNull() {
			continue
		}
		b, err := v.MarshalJSON()
		if err != nil {
			continue
		}
		out[k] = b
	}
	return out
}
