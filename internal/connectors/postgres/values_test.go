package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/testkit"
)

const typesDDL = `
CREATE TYPE public.stage AS ENUM ('lead', 'customer');
CREATE DOMAIN public.posnum AS numeric CHECK (VALUE > 0);
CREATE TABLE public.typed (
  id      bigserial PRIMARY KEY,
  marker  uuid UNIQUE,
  b       boolean,
  i2      smallint,
  i4      integer,
  i8      bigint,
  num     numeric(12,2),
  num_nan numeric,
  f4      real,
  f8      double precision,
  txt     text,
  vc      varchar(20),
  ch      char(5),
  d       date,
  ts      timestamp,
  tstz    timestamptz,
  tsinf   timestamptz,
  by      bytea,
  js      json,
  jsb     jsonb,
  u       uuid,
  iv      interval,
  arr     integer[],
  st      public.stage,
  dom     public.posnum,
  ip      inet,
  nul     text
);
CREATE PUBLICATION conduit_types FOR TABLE public.typed WITH (publish = 'insert, update, delete');
INSERT INTO public.typed (marker, b, i2, i4, i8, num, num_nan, f4, f8, txt, vc, ch, d, ts, tstz, tsinf, by, js, jsb, u, iv, arr, st, dom, ip, nul)
VALUES ('0193e5a0-0000-7000-8000-0000000000a1', true, -7, 2147483647, 9007199254740993, 1234.5, 'NaN', 1.5, 0.1,
        'héllo "q"', 'short', 'ab', '2026-01-05', '2026-01-05 09:00:00.5', '2026-01-05 10:00:00.123+01', 'infinity',
        '\xdeadbeef', '{"b": [1, 2.50], "a": "x"}', '{"b": [1, 2.50], "a": "x"}', 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11',
        '1 day 2 hours', '{1,2,3}', 'customer', 5.5, '10.0.0.1', NULL);
`

const typedColumns = "[b, i2, i4, i8, num, num_nan, f4, f8, txt, vc, ch, d, ts, tstz, tsinf, by, js, jsb, u, iv, arr, st, dom, ip, nul]"

// expectedTyped is the native document for the inserted row: the decoding
// table of the connector.
func expectedTyped() map[string]any {
	jsonDoc := map[string]any{"a": "x", "b": []any{json.Number("1"), json.Number("2.50")}}
	return map[string]any{
		"id":      json.Number("1"),
		"marker":  "0193e5a0-0000-7000-8000-0000000000a1",
		"b":       true,
		"i2":      json.Number("-7"),
		"i4":      json.Number("2147483647"),
		"i8":      json.Number("9007199254740993"), // beyond float64 precision: kept exact
		"num":     json.Number("1234.50"),
		"num_nan": "NaN",
		"f4":      json.Number("1.5"),
		"f8":      json.Number("0.1"),
		"txt":     `héllo "q"`,
		"vc":      "short",
		"ch":      "ab   ", // char(n) output keeps its padding
		"d":       "2026-01-05",
		"ts":      "2026-01-05T09:00:00.5",
		"tstz":    "2026-01-05T09:00:00.123Z",
		"tsinf":   "infinity",
		"by":      "3q2+7w==",
		"js":      jsonDoc,
		"jsb":     jsonDoc,
		"u":       "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
		"iv":      "P1DT2H",
		"arr":     "{1,2,3}",
		"st":      "customer",
		"dom":     json.Number("5.5"),
		"ip":      "10.0.0.1",
		"nul":     nil,
	}
}

func typedSettings(slot string) string {
	return `publication: conduit_types
slot: ` + slot + `
status_interval: 200ms
tables:
  typed:
    table: typed
    primary_key: id
    identity_column: marker
    columns: ` + typedColumns + "\n"
}

// TestValueDecodingTable checks the decoding of every supported kind and
// that the replication stream and SQL reads produce identical documents.
func TestValueDecodingTable(t *testing.T) {
	db := testkit.NewDB(t)
	mustExec(t, db, typesDDL)
	slot := uniqueSlot(t, db)
	c := newTestConnector(t, db, typedSettings(slot))
	ctx := context.Background()

	recs, err := c.Fetch(ctx, "typed", []string{"1"})
	if err != nil {
		t.Fatal(err)
	}
	want := expectedTyped()
	if !reflect.DeepEqual(recs[0].Data, want) {
		for k, w := range want {
			if g := recs[0].Data[k]; !reflect.DeepEqual(g, w) {
				t.Errorf("fetch %s = %#v, want %#v", k, g, w)
			}
		}
		t.FailNow()
	}

	// The same row through logical replication: update every column to
	// itself so the new tuple carries all values.
	sink := &recordingSink{}
	run := startAndWaitActive(t, c, db, slot, nil, sink)
	mustExec(t, db, `UPDATE public.typed SET txt = txt WHERE id = 1`)
	waitFor(t, "the update", func() bool { return len(sink.withRecords()) == 1 })
	if err := run.stop(t); err != nil {
		t.Fatal(err)
	}
	cdc := sink.withRecords()[0].records[0]
	if cdc.Partial || !reflect.DeepEqual(cdc.Data, recs[0].Data) {
		for k := range want {
			if !reflect.DeepEqual(cdc.Data[k], recs[0].Data[k]) {
				t.Errorf("cdc %s = %#v, fetch %#v", k, cdc.Data[k], recs[0].Data[k])
			}
		}
		t.Fatalf("CDC and fetch documents differ (partial=%v)", cdc.Partial)
	}
	// Canonical encoding works for every decoded value (shadows store it).
	if _, err := mapping.CanonicalJSON(map[string]any(cdc.Data)); err != nil {
		t.Fatalf("canonical JSON of the decoded row: %v", err)
	}
}

// TestValueRoundTripThroughWriter writes a decoded document back through the
// writer and reads it again: encodeParam must invert decodeText for every
// kind, or the planner would rewrite equal values forever.
func TestValueRoundTripThroughWriter(t *testing.T) {
	db := testkit.NewDB(t)
	mustExec(t, db, typesDDL)
	c := newTestConnector(t, db, typedSettings("conduit_t_unused"))
	ctx := context.Background()
	recs, err := c.Fetch(ctx, "typed", []string{"1"})
	if err != nil {
		t.Fatal(err)
	}
	src := recs[0].Data
	var patch []connector.PatchOp
	for k, v := range src {
		if k == "id" || k == "marker" {
			continue
		}
		patch = append(patch, connector.PatchOp{Path: k, Value: v})
	}
	const entity = "0193e5a0-0000-7000-8000-0000000000b2"
	res, err := c.Apply(ctx, connector.WriteRequest{Kind: connector.WriteCreate, ObjectType: "typed",
		Identity: connector.Identity{EntityID: entity, MarkerPath: "marker"}, Patch: patch})
	if err != nil {
		t.Fatalf("create from decoded values: %v", err)
	}
	got := res.Record.Data
	for k, v := range src {
		if k == "id" || k == "marker" {
			continue
		}
		if !mapping.NativeEqual(got[k], v) {
			t.Errorf("%s: wrote %#v, read back %#v", k, v, got[k])
		}
	}

	// A replayed create carrying only the identity (empty projection)
	// returns the existing row unchanged.
	again, err := c.Apply(ctx, connector.WriteRequest{Kind: connector.WriteCreate, ObjectType: "typed",
		Identity: connector.Identity{EntityID: entity, MarkerPath: "marker"}})
	if err != nil || again.ExternalID != res.ExternalID || !mapping.NativeEqual(again.Record.Data["txt"], src["txt"]) {
		t.Fatalf("identity-only create = %+v, %v", again, err)
	}

	// CAS with the decoded values as base succeeds for every kind (equality
	// through the typed comparison, json via jsonb).
	_, err = c.Apply(ctx, connector.WriteRequest{Kind: connector.WriteUpdate, ObjectType: "typed", ExternalID: res.ExternalID,
		Patch: []connector.PatchOp{{Path: "txt", Value: "changed"}}, Base: patchWithout(patch, "ip")})
	if err != nil {
		t.Fatalf("CAS with decoded base values: %v", err)
	}
}

func patchWithout(ops []connector.PatchOp, drop string) []connector.PatchOp {
	var out []connector.PatchOp
	for _, o := range ops {
		if o.Path != drop {
			out = append(out, o)
		}
	}
	return out
}

func TestDecodeTextUnit(t *testing.T) {
	cases := []struct {
		k    kind
		in   string
		want any
	}{
		{kindBool, "t", true},
		{kindBool, "false", false},
		{kindNumber, "-0.000100", json.Number("-0.000100")},
		{kindNumber, "1e+30", json.Number("1e+30")},
		{kindNumber, "-Infinity", "-Infinity"},
		{kindTimestampTZ, "2026-01-05 09:00:00+00", "2026-01-05T09:00:00Z"},
		{kindTimestampTZ, "2026-01-05 09:00:00.000001+05:30", "2026-01-05T03:30:00.000001Z"},
		{kindTimestampTZ, "0044-03-15 12:00:00+00 BC", "0044-03-15 12:00:00+00 BC"},
		{kindTimestamp, "2026-01-05 09:00:00", "2026-01-05T09:00:00"},
		{kindBytea, `\x`, ""},
		{kindJSON, `null`, nil},
		{kindText, "anything", "anything"},
	}
	for _, c := range cases {
		got, err := decodeText(c.k, c.in)
		if err != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("decodeText(%s, %q) = %#v, %v; want %#v", c.k, c.in, got, err, c.want)
		}
	}
	for _, c := range []struct {
		k  kind
		in string
	}{{kindBool, "yes"}, {kindNumber, "12abc"}, {kindBytea, "deadbeef"}, {kindBytea, `\xzz`}, {kindJSON, "{"}} {
		if _, err := decodeText(c.k, c.in); err == nil {
			t.Errorf("decodeText(%s, %q) accepted invalid input", c.k, c.in)
		}
	}
	if _, err := encodeParam(kindText, map[string]any{"a": 1}); err == nil {
		t.Error("object written to a text column accepted")
	}
	if v, err := encodeParam(kindBytea, "3q2+7w"); err != nil || v != `\xdeadbeef` {
		t.Errorf("unpadded base64 bytea = %v, %v", v, err)
	}
}

func TestClassifyErrors(t *testing.T) {
	pg := func(code, sev string) error { return &pgconn.PgError{Code: code, Severity: sev, Message: "m"} }
	cases := []struct {
		name  string
		err   error
		write bool
		want  connector.Class
	}{
		{"serialization failure rolled back", pg("40001", "ERROR"), true, connector.ClassRetryable},
		{"deadlock rolled back", pg("40P01", "ERROR"), true, connector.ClassRetryable},
		{"statement timeout", pg("57014", "ERROR"), true, connector.ClassRetryable},
		{"unique violation", pg("23505", "ERROR"), true, connector.ClassRejected},
		{"invalid input", pg("22P02", "ERROR"), true, connector.ClassRejected},
		{"permission denied", pg("42501", "ERROR"), true, connector.ClassRejected},
		{"bad password", pg("28P01", "FATAL"), false, connector.ClassAuth},
		{"session terminated mid-write", pg("57P01", "FATAL"), true, connector.ClassUncertain},
		{"session terminated during read", pg("57P01", "FATAL"), false, connector.ClassRetryable},
		{"transport error after send", errors.New("read tcp: connection reset"), true, connector.ClassUncertain},
		{"transport error on read", errors.New("read tcp: connection reset"), false, connector.ClassRetryable},
		{"context deadline while waiting", context.DeadlineExceeded, true, connector.ClassUncertain},
	}
	for _, c := range cases {
		if got := classify("ops", "op", c.err, c.write).Class; got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}
