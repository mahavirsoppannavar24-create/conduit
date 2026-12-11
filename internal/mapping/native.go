package mapping

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"

	"github.com/conduitsync/conduit/internal/canon"
)

// Native values are the system-side representation of field values: the
// result of decoding provider JSON with json.Decoder.UseNumber, i.e. nil,
// bool, string, json.Number, []any and map[string]any. Connectors that read
// non-JSON sources (PostgreSQL) convert to this representation.
//
// Native values are compared through their canonical JSON encoding, which
// sorts object keys and normalizes numbers, so that 1, 1.0 and 1e0 compare
// equal. This equality is what echo suppression and shadow comparison use.

// DecodeNative decodes JSON into the native representation.
func DecodeNative(raw []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, fmt.Errorf("mapping: decode native: %w", err)
	}
	return v, nil
}

// DecodeDocument decodes a JSON object into a native document.
func DecodeDocument(raw []byte) (map[string]any, error) {
	v, err := DecodeNative(raw)
	if err != nil {
		return nil, err
	}
	if v == nil {
		return nil, nil
	}
	m, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("mapping: document is %T, want object", v)
	}
	return m, nil
}

// CanonicalJSON encodes a native value deterministically: object keys
// sorted, numbers in normalized decimal form, no insignificant whitespace.
func CanonicalJSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeCanonical(&buf, v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// MustCanonicalJSON is CanonicalJSON for values known to be native.
func MustCanonicalJSON(v any) json.RawMessage {
	b, err := CanonicalJSON(v)
	if err != nil {
		panic(err)
	}
	return b
}

// NativeEqual reports whether two native values are equal under canonical
// encoding. Values that cannot be encoded are never equal.
func NativeEqual(a, b any) bool {
	x, err := CanonicalJSON(a)
	if err != nil {
		return false
	}
	y, err := CanonicalJSON(b)
	if err != nil {
		return false
	}
	return bytes.Equal(x, y)
}

// CanonicalizeRaw re-encodes raw JSON in canonical form.
func CanonicalizeRaw(raw json.RawMessage) (json.RawMessage, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return json.RawMessage("null"), nil
	}
	v, err := DecodeNative(raw)
	if err != nil {
		return nil, err
	}
	return CanonicalJSON(v)
}

func writeCanonical(buf *bytes.Buffer, v any) error {
	switch x := v.(type) {
	case nil:
		buf.WriteString("null")
	case bool:
		if x {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
	case string:
		b, _ := json.Marshal(x)
		buf.Write(b)
	case json.Number:
		n, err := canon.NormalizeDecimal(x.String())
		if err != nil {
			return fmt.Errorf("mapping: number %q: %w", x, err)
		}
		buf.WriteString(n)
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return fmt.Errorf("mapping: non-finite number")
		}
		n, err := canon.NormalizeDecimal(strconv.FormatFloat(x, 'g', -1, 64))
		if err != nil {
			return err
		}
		buf.WriteString(n)
	case int:
		buf.WriteString(strconv.FormatInt(int64(x), 10))
	case int64:
		buf.WriteString(strconv.FormatInt(x, 10))
	case int32:
		buf.WriteString(strconv.FormatInt(int64(x), 10))
	case []any:
		buf.WriteByte('[')
		for i, e := range x {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := writeCanonical(buf, e); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		buf.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				buf.WriteByte(',')
			}
			kb, _ := json.Marshal(k)
			buf.Write(kb)
			buf.WriteByte(':')
			if err := writeCanonical(buf, x[k]); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
	default:
		return fmt.Errorf("mapping: %T is not a native value", v)
	}
	return nil
}
