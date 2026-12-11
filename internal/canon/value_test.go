package canon

import (
	"encoding/json"
	"testing"
	"time"
)

func TestDecimalNormalization(t *testing.T) {
	cases := map[string]string{
		"1":        "1",
		"1.0":      "1",
		"001.500":  "1.5",
		"-0.00":    "0",
		"1.5e3":    "1500",
		"-12.340":  "-12.34",
		"0.000001": "0.000001",
		"+7":       "7",
	}
	for in, want := range cases {
		v, err := Decimal(in)
		if err != nil {
			t.Fatalf("Decimal(%q): %v", in, err)
		}
		if v.Str() != want {
			t.Errorf("Decimal(%q) = %q, want %q", in, v.Str(), want)
		}
	}
	for _, bad := range []string{"", "abc", "1/3", "NaN", "0x10"} {
		if _, err := Decimal(bad); err == nil {
			t.Errorf("Decimal(%q) accepted", bad)
		}
	}
}

func TestEqualityIsKindSensitive(t *testing.T) {
	if String("1").Equal(MustDecimal("1")) {
		t.Fatal("string and decimal compared equal")
	}
	if !MustDecimal("1.50").Equal(MustDecimal("1.5")) {
		t.Fatal("normalized decimals differ")
	}
	a := Timestamp(time.Date(2026, 1, 2, 3, 4, 5, 999_999_999, time.FixedZone("x", 3600)))
	b := Timestamp(time.Date(2026, 1, 2, 2, 4, 5, 999_000_000, time.UTC))
	if !a.Equal(b) {
		t.Fatalf("timestamps in different zones differ: %v %v", a, b)
	}
}

func TestJSONRoundTrip(t *testing.T) {
	vals := []struct {
		k Kind
		v Value
	}{
		{KindString, String("héllo \"x\"")},
		{KindInt, Int(-42)},
		{KindDecimal, MustDecimal("123.45")},
		{KindBool, Bool(true)},
		{KindTimestamp, Timestamp(time.UnixMilli(1767225600123))},
		{KindNull, Null()},
	}
	d, _ := ParseDate("2026-02-28")
	vals = append(vals, struct {
		k Kind
		v Value
	}{KindDate, d})
	for _, c := range vals {
		b, err := json.Marshal(c.v)
		if err != nil {
			t.Fatal(err)
		}
		got, err := DecodeJSON(c.k, b)
		if err != nil {
			t.Fatalf("decode %s as %v: %v", b, c.k, err)
		}
		if !got.Equal(c.v) {
			t.Errorf("round trip %v: got %v", c.v, got)
		}
	}
}

func TestFieldsEqualTreatsAbsentAsNull(t *testing.T) {
	a := Fields{"x": String("1"), "y": Null()}
	b := Fields{"x": String("1")}
	if !a.Equal(b) || !b.Equal(a) {
		t.Fatal("absent and null should compare equal")
	}
}

func TestParseSchema(t *testing.T) {
	doc := `
apiVersion: conduit/v1
kind: CanonicalSchema
version: 2
entities:
  client:
    fields:
      name: {type: string, required: true}
      tier: {type: string, enum: [standard, premium], default: standard}
      balance: {type: decimal, default: 0}
      email: {type: string, renamed_from: [contact_email]}
`
	s, err := ParseSchema([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	ct, ok := s.Type("client")
	if !ok || len(ct.Fields) != 4 || ct.Fields[0].Name != "name" {
		t.Fatalf("unexpected type: %+v", ct)
	}
	tier, _ := ct.Field("tier")
	if !tier.Default.Equal(String("standard")) {
		t.Fatalf("tier default = %v", tier.Default)
	}
	bal, _ := ct.Field("balance")
	if !bal.Default.Equal(MustDecimal("0")) {
		t.Fatalf("balance default = %v", bal.Default)
	}
	bad := `
apiVersion: conduit/v1
kind: CanonicalSchema
version: 1
entities:
  client:
    fields:
      tier: {type: string, enum: [a], default: b}
`
	if _, err := ParseSchema([]byte(bad)); err == nil {
		t.Fatal("default outside enum accepted")
	}
}
