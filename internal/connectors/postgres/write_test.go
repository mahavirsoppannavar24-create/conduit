package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/testkit"
)

const writerSettings = `tables:
  client:
    table: clients
    primary_key: id
    identity_column: conduit_id
    columns: [name, domain, amount, notes, updated_at]
`

func writerFixture(t *testing.T) (*testkit.TestDB, *Connector) {
	t.Helper()
	db := testkit.NewDB(t)
	mustExec(t, db, clientsDDL)
	return db, newTestConnector(t, db, writerSettings)
}

const entityA = "0193e5a0-0000-7000-8000-00000000000a"

func create(entity string, patch ...connector.PatchOp) connector.WriteRequest {
	return connector.WriteRequest{Kind: connector.WriteCreate, ObjectType: "client", IntentID: "intent-" + entity,
		Identity: connector.Identity{EntityID: entity, MarkerPath: "conduit_id"}, Patch: patch}
}

func set(path string, v any) connector.PatchOp { return connector.PatchOp{Path: path, Value: v} }

func countRows(t *testing.T, db *testkit.TestDB) int {
	t.Helper()
	var n int
	if err := db.Pool.QueryRow(context.Background(), `SELECT count(*) FROM clients`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestWriterUpsertByIdentityIsIdempotent(t *testing.T) {
	db, c := writerFixture(t)
	ctx := context.Background()

	req := create(entityA, set("name", "Acme"), set("amount", json.Number("12.5")), set("conduit_id", entityA))
	r1, err := c.Apply(ctx, req)
	if err != nil {
		t.Fatalf("first create: %v", err)
	}
	// A resend of the same intent (the response was lost) converges on the
	// same row.
	r2, err := c.Apply(ctx, req)
	if err != nil {
		t.Fatalf("repeated create: %v", err)
	}
	if r1.ExternalID != r2.ExternalID || countRows(t, db) != 1 {
		t.Fatalf("ids %s / %s, rows %d: want one row", r1.ExternalID, r2.ExternalID, countRows(t, db))
	}
	if r1.Record == nil || r1.Record.Data["amount"] != json.Number("12.50") || r1.Record.Data["conduit_id"] != entityA || r1.Record.Version != 0 {
		t.Fatalf("result record = %+v", r1.Record)
	}
	// A later create for the same identity with other values updates in place.
	r3, err := c.Apply(ctx, create(entityA, set("name", "Acme Corp")))
	if err != nil {
		t.Fatal(err)
	}
	if r3.ExternalID != r1.ExternalID || r3.Record.Data["name"] != "Acme Corp" || r3.Record.Data["amount"] != json.Number("12.50") {
		t.Fatalf("upsert of existing identity = %+v", r3.Record)
	}
	if countRows(t, db) != 1 {
		t.Fatalf("rows = %d", countRows(t, db))
	}

	// The marker in the patch must agree with the identity.
	_, err = c.Apply(ctx, create(entityA, set("conduit_id", "0193e5a0-0000-7000-8000-0000000000ff")))
	if connector.ClassOf(err) != connector.ClassRejected {
		t.Fatalf("conflicting marker: %v", err)
	}
	// A member whose identity path is not the identity column cannot create.
	bad := create(entityA, set("name", "x"))
	bad.Identity.MarkerPath = "name"
	if _, err := c.Apply(ctx, bad); connector.ClassOf(err) != connector.ClassUnavailable {
		t.Fatalf("wrong marker path: %v", err)
	}
}

func TestWriterCompareAndSetDetectsConcurrentChange(t *testing.T) {
	db, c := writerFixture(t)
	ctx := context.Background()
	res, err := c.Apply(ctx, create(entityA, set("name", "Acme"), set("domain", "acme.example")))
	if err != nil {
		t.Fatal(err)
	}
	id := res.ExternalID
	update := func(patch, base []connector.PatchOp) (connector.WriteResult, error) {
		return c.Apply(ctx, connector.WriteRequest{Kind: connector.WriteUpdate, ObjectType: "client", ExternalID: id, Patch: patch, Base: base})
	}

	// Someone else changes the name after Conduit read it.
	mustExec(t, db, `UPDATE clients SET name = 'Acme (edited)' WHERE id = $1`, id)
	_, err = update([]connector.PatchOp{set("name", "Acme Corp")}, []connector.PatchOp{set("name", "Acme")})
	if connector.ClassOf(err) != connector.ClassConflict {
		t.Fatalf("stale base: %v, want conflict", err)
	}
	var name string
	if err := db.Pool.QueryRow(ctx, `SELECT name FROM clients WHERE id = $1`, id).Scan(&name); err != nil || name != "Acme (edited)" {
		t.Fatalf("name after a failed CAS = %q (%v)", name, err)
	}

	// With the current base the update applies; NULL bases compare with IS
	// NOT DISTINCT FROM.
	out, err := update([]connector.PatchOp{set("name", "Acme Corp"), set("amount", json.Number("3"))},
		[]connector.PatchOp{set("name", "Acme (edited)"), set("amount", nil)})
	if err != nil {
		t.Fatalf("current base: %v", err)
	}
	if out.Record.Data["name"] != "Acme Corp" || out.Record.Data["amount"] != json.Number("3.00") || out.ExternalID != id {
		t.Fatalf("update result = %+v", out.Record)
	}
	// A null base that no longer holds is a conflict too.
	if _, err := update([]connector.PatchOp{set("amount", json.Number("4"))}, []connector.PatchOp{set("amount", nil)}); connector.ClassOf(err) != connector.ClassConflict {
		t.Fatalf("stale null base: %v", err)
	}
	// Without a base the update is unconditional on values.
	if _, err := update([]connector.PatchOp{set("notes", "n")}, nil); err != nil {
		t.Fatal(err)
	}
	// A base for a column outside the patch is still a precondition.
	if _, err := update([]connector.PatchOp{set("notes", "m")}, []connector.PatchOp{set("domain", "other.example")}); connector.ClassOf(err) != connector.ClassConflict {
		t.Fatalf("stale base on an unpatched column: %v", err)
	}
}

func TestWriterNotFoundAndDelete(t *testing.T) {
	_, c := writerFixture(t)
	ctx := context.Background()
	_, err := c.Apply(ctx, connector.WriteRequest{Kind: connector.WriteUpdate, ObjectType: "client", ExternalID: "999",
		Patch: []connector.PatchOp{set("name", "x")}, Base: []connector.PatchOp{set("name", "y")}})
	if connector.ClassOf(err) != connector.ClassNotFound {
		t.Fatalf("update of a missing row: %v", err)
	}
	if _, err := c.Apply(ctx, connector.WriteRequest{Kind: connector.WriteDelete, ObjectType: "client", ExternalID: "999", DeleteAction: "delete"}); connector.ClassOf(err) != connector.ClassNotFound {
		t.Fatalf("delete of a missing row: %v", err)
	}

	res, err := c.Apply(ctx, create(entityA, set("name", "Acme")))
	if err != nil {
		t.Fatal(err)
	}
	del, err := c.Apply(ctx, connector.WriteRequest{Kind: connector.WriteDelete, ObjectType: "client", ExternalID: res.ExternalID, DeleteAction: "delete"})
	if err != nil || del.ExternalID != res.ExternalID {
		t.Fatalf("delete = %+v, %v", del, err)
	}
	recs, err := c.Fetch(ctx, "client", []string{res.ExternalID})
	if err != nil || len(recs) != 1 || !recs[0].Deleted || recs[0].ID != res.ExternalID {
		t.Fatalf("fetch after delete = %+v, %v", recs, err)
	}
	if _, err := c.Apply(ctx, connector.WriteRequest{Kind: connector.WriteDelete, ObjectType: "client", ExternalID: "1", DeleteAction: "archive"}); connector.ClassOf(err) != connector.ClassRejected {
		t.Fatalf("unsupported delete action: %v", err)
	}
}

func TestWriterLookupByIdentity(t *testing.T) {
	_, c := writerFixture(t)
	ctx := context.Background()
	id := connector.Identity{EntityID: entityA, MarkerPath: "conduit_id"}
	rec, err := c.LookupByIdentity(ctx, "client", id)
	if err != nil || rec != nil {
		t.Fatalf("lookup before create = %+v, %v; want nil, nil", rec, err)
	}
	res, err := c.Apply(ctx, create(entityA, set("name", "Acme")))
	if err != nil {
		t.Fatal(err)
	}
	// Upper-case spelling of the uuid finds the same row (typed comparison).
	id.EntityID = strings.ToUpper(entityA)
	rec, err = c.LookupByIdentity(ctx, "client", id)
	if err != nil || rec == nil || rec.ID != res.ExternalID || rec.Data["name"] != "Acme" || rec.Version != 0 {
		t.Fatalf("lookup = %+v, %v", rec, err)
	}
	id.MarkerPath = "domain"
	if _, err := c.LookupByIdentity(ctx, "client", id); connector.ClassOf(err) != connector.ClassUnavailable {
		t.Fatalf("lookup with a foreign marker path: %v", err)
	}
}

func TestWriterClassifiesConstraintViolations(t *testing.T) {
	_, c := writerFixture(t)
	ctx := context.Background()
	if _, err := c.Apply(ctx, create(entityA, set("name", "Acme"), set("domain", "acme.example"))); err != nil {
		t.Fatal(err)
	}
	// Unique violation on a column other than the identity: Rejected, with
	// the constraint named.
	_, err := c.Apply(ctx, create("0193e5a0-0000-7000-8000-00000000000b", set("name", "Other"), set("domain", "acme.example")))
	if connector.ClassOf(err) != connector.ClassRejected || !strings.Contains(err.Error(), "clients_domain_key") {
		t.Fatalf("unique violation: %v", err)
	}
	// NOT NULL and invalid input are Rejected; nothing was applied.
	if _, err := c.Apply(ctx, create("0193e5a0-0000-7000-8000-00000000000c", set("name", nil))); connector.ClassOf(err) != connector.ClassRejected {
		t.Fatalf("not null: %v", err)
	}
	if _, err := c.Apply(ctx, create("0193e5a0-0000-7000-8000-00000000000d", set("name", "x"), set("amount", "lots"))); connector.ClassOf(err) != connector.ClassRejected {
		t.Fatalf("invalid numeric: %v", err)
	}
	// numeric(12,2) overflow fails loudly rather than truncating.
	if _, err := c.Apply(ctx, create("0193e5a0-0000-7000-8000-00000000000e", set("name", "x"), set("amount", json.Number("1e20")))); connector.ClassOf(err) != connector.ClassRejected {
		t.Fatalf("numeric overflow: %v", err)
	}
	// Paths outside the configured columns never reach SQL.
	if _, err := c.Apply(ctx, create("0193e5a0-0000-7000-8000-00000000000f", set("secret_column", "x"))); connector.ClassOf(err) != connector.ClassRejected {
		t.Fatalf("unknown column: %v", err)
	}
}

func TestFetchAndListKeyset(t *testing.T) {
	db, c := writerFixture(t)
	ctx := context.Background()
	mustExec(t, db, `INSERT INTO clients (name) SELECT 'c' || i FROM generate_series(1, 1203) i`)

	var all []connector.Record
	token, pages := "", 0
	for {
		recs, next, err := c.List(ctx, "client", token)
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, recs...)
		pages++
		if next == "" {
			break
		}
		token = next
	}
	if len(all) != 1203 || pages != 3 {
		t.Fatalf("listed %d records in %d pages", len(all), pages)
	}
	for i, r := range all {
		if r.ID != fmt.Sprint(i+1) || r.Deleted || r.Version != 0 {
			t.Fatalf("record %d = %+v", i, r)
		}
	}

	recs, err := c.Fetch(ctx, "client", []string{"7", "0007", "100000", "3"})
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 4 || recs[0].ID != "7" || recs[0].Data["name"] != "c7" || recs[1].Deleted || recs[1].ID != "7" ||
		!recs[2].Deleted || recs[2].ID != "100000" || recs[3].Data["name"] != "c3" {
		t.Fatalf("fetch = %+v", recs)
	}
	if _, err := c.Fetch(ctx, "nope", []string{"1"}); connector.ClassOf(err) != connector.ClassUnavailable {
		t.Fatalf("unknown object type: %v", err)
	}
}

func TestValidateReportsSchemaMismatches(t *testing.T) {
	db := testkit.NewDB(t)
	mustExec(t, db, `
CREATE TABLE public.no_unique (id bigint PRIMARY KEY, conduit_id uuid, name text);
CREATE TABLE public.partial_unique (id bigint PRIMARY KEY, conduit_id uuid, name text);
CREATE UNIQUE INDEX ON public.partial_unique (conduit_id) WHERE name IS NOT NULL;
CREATE TABLE public.deferrable_unique (id bigint PRIMARY KEY, conduit_id uuid UNIQUE DEFERRABLE, name text);
CREATE TABLE public.composite (a bigint, b bigint, conduit_id uuid UNIQUE, PRIMARY KEY (a, b));
CREATE TABLE public.no_pk (id bigint, conduit_id uuid UNIQUE);
CREATE VIEW public.a_view AS SELECT 1 AS id;`)
	c := newTestConnector(t, db, `tables:
  t1: {table: no_unique, primary_key: id, identity_column: conduit_id, columns: [name]}
  t2: {table: partial_unique, primary_key: id, identity_column: conduit_id, columns: [name, missing_col]}
  t3: {table: deferrable_unique, primary_key: id, identity_column: conduit_id}
  t4: {table: composite, primary_key: a, identity_column: conduit_id}
  t5: {table: no_pk, primary_key: id, identity_column: conduit_id}
  t6: {table: absent, primary_key: id}
  t7: {table: a_view, primary_key: id}
`)
	err := c.Validate(context.Background())
	if connector.ClassOf(err) != connector.ClassUnavailable {
		t.Fatalf("class = %v (%v)", connector.ClassOf(err), err)
	}
	for _, want := range []string{
		`public.no_unique: identity_column "conduit_id" has no unique index`,
		`public.partial_unique: column "missing_col" does not exist`,
		`public.partial_unique: identity_column "conduit_id" has no unique index`,
		`public.deferrable_unique: identity_column "conduit_id" has no unique index`,
		`public.composite: primary key is (a, b)`,
		`public.no_pk: has no primary key`,
		`public.absent: table does not exist`,
		`public.a_view: is a view`,
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("validation error does not contain %q:\n%v", want, err)
		}
	}
	// Writes refuse to run against a mismatched schema.
	req := create(entityA)
	req.ObjectType = "t1"
	if _, err := c.Apply(context.Background(), req); connector.ClassOf(err) != connector.ClassUnavailable || !strings.Contains(err.Error(), "schema does not match") {
		t.Fatalf("write against invalid schema: %v", err)
	}
}
