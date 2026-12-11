// Package e2e runs the complete conduitd composition (internal/app) against
// a real PostgreSQL server: signed webhook ingress, identity resolution, the
// entity engine, two PostgreSQL members written with ON CONFLICT and
// compare-and-set statements and read back through logical replication
// (pgoutput), a process restart in the middle of the stream, and concurrent
// edits. Nothing is simulated: every component is the production code, and
// every external system is a PostgreSQL table.
//
// The SaaS connectors (HubSpot, QuickBooks Online, ClickUp) are not part of
// this test; they need provider accounts and are covered by their contract
// tests against documented request and response shapes.
package e2e

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/conduitsync/conduit/internal/app"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/store/pgstore"
	"github.com/conduitsync/conduit/internal/testkit"
)

const formsSecret = "e2e-forms-secret"

// The deployment: sign-up forms announce clients (origin); the operations
// table and the billing table each receive a row once the client is a
// customer, and edits made directly in either table flow to the other.
// The two tables use different column names, so the mapping is exercised in
// both directions.
const configTemplate = `
database:
  url: ${env:CONDUIT_DATABASE_URL}
  max_conns: 24
http:
  listen: "127.0.0.1:0"
  public_base_url: http://127.0.0.1
admin:
  listen: "127.0.0.1:0"
workers:
  entity: 4
  fetch: 2
  lease_ttl: 60s
  renew_margin: 10s
  idle_poll: 100ms
intents:
  backoff_base: 200ms
  backoff_max: 5s
reconcile:
  interval: 1h
  page_delay: 10ms
schema: schema.yaml
pipelines: [pipelines/*.yaml]
tenants:
  - id: t1
    connections:
      - id: forms
        kind: webhook
        settings:
          scheme: hmac_sha256_hex
          signature_header: X-Form-Signature
          objects:
            client:
              match_type: [client.submitted]
              record_pointer: /data
              id_pointer: /data/id
              version_pointer: /data/updated_at
              modified_pointer: /data/updated_at
        auth: {type: none}
        webhook:
          secret: ${env:E2E_FORMS_SECRET}
      - id: ops
        kind: postgres
        settings:
          dsn: ${env:E2E_OPS_DATABASE_URL}
          publication: e2e_ops
          slot: %[1]s_ops
          status_interval: 1s
          tables:
            clients:
              schema: public
              table: clients
              primary_key: id
              identity_column: conduit_id
              columns: [name, domain, stage]
        auth: {type: none}
        request_timeout: 10s
      - id: billing
        kind: postgres
        settings:
          dsn: ${env:E2E_BILLING_DATABASE_URL}
          publication: e2e_billing
          slot: %[1]s_billing
          status_interval: 1s
          tables:
            accounts:
              schema: public
              table: accounts
              primary_key: account_no
              identity_column: conduit_ref
              columns: [company_name, website, status]
        auth: {type: none}
        request_timeout: 10s
`

const pipeline = `
apiVersion: conduit/v1
kind: Pipeline
name: clients
tenant: t1
version: 1
entity: client
delete_policy: tombstone
default_policy: {conflict: manual}
policies:
  domain: {conflict: last_writer}
members:
  - connection: forms
    object: client
    origin: true
    match: [{key: domain, field: domain}]
    fields:
      - {field: name, path: name, direction: in}
      - {field: domain, path: domain, direction: in, transform: [trim, lower]}
      - {field: stage, path: stage, direction: in}
  - connection: ops
    object: clients
    create: {when: {field: stage, op: eq, value: customer}}
    identity: {path: conduit_id}
    match: [{key: domain, field: domain}]
    fields:
      - {field: name, path: name}
      - {field: domain, path: domain}
      - {field: stage, path: stage}
  - connection: billing
    object: accounts
    create: {when: {field: stage, op: eq, value: customer}}
    identity: {path: conduit_ref}
    match: [{key: domain, field: domain}]
    fields:
      - {field: name, path: company_name}
      - {field: domain, path: website}
      - {field: stage, path: status}
`

const tablesSQL = `
CREATE TABLE public.clients (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    conduit_id uuid UNIQUE,
    name       text NOT NULL,
    domain     text,
    stage      text
);
CREATE TABLE public.accounts (
    account_no  bigint GENERATED ALWAYS AS IDENTITY (START WITH 7000) PRIMARY KEY,
    conduit_ref uuid UNIQUE,
    company_name text NOT NULL,
    website     text,
    status      text
);
CREATE PUBLICATION e2e_ops FOR TABLE public.clients WITH (publish = 'insert, update, delete');
CREATE PUBLICATION e2e_billing FOR TABLE public.accounts WITH (publish = 'insert, update, delete');
`

type deployment struct {
	t   *testing.T
	db  *testkit.TestDB
	cfg *config.Config
	st  *pgstore.Store
}

func newDeployment(t *testing.T) *deployment {
	t.Helper()
	db := testkit.NewDB(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, tablesSQL); err != nil {
		t.Fatalf("create tables: %v", err)
	}
	schema, err := os.ReadFile(filepath.Join("..", "..", "examples", "agency-onboarding", "schema.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	// Replication slots are cluster-wide: the name carries a random suffix.
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	slot := "conduit_e2e_" + hex.EncodeToString(b[:])
	dir := t.TempDir()
	for name, content := range map[string]string{
		"conduit.yaml":           fmt.Sprintf(configTemplate, slot),
		"schema.yaml":            string(schema),
		"pipelines/clients.yaml": pipeline,
	} {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("CONDUIT_DATABASE_URL", db.URL)
	t.Setenv("E2E_OPS_DATABASE_URL", db.URL)
	t.Setenv("E2E_BILLING_DATABASE_URL", db.URL)
	t.Setenv("E2E_FORMS_SECRET", formsSecret)
	cfg, err := config.Load(filepath.Join(dir, "conduit.yaml"), config.LoadOptions{RequireSecrets: true})
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	st, err := pgstore.Open(ctx, db.Pool, pgstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	return &deployment{t: t, db: db, cfg: cfg, st: st}
}

// process is one running conduitd.
type process struct {
	app    *app.App
	cancel context.CancelFunc
	done   chan error
}

func (d *deployment) start(node string) *process {
	d.t.Helper()
	var logw io.Writer = io.Discard
	if os.Getenv("CONDUIT_TEST_LOG") != "" {
		logw = os.Stderr
	}
	a, err := app.New(context.Background(), d.cfg, app.Options{
		Logger:  slog.New(slog.NewTextHandler(logw, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Version: "e2e", NodeID: node, ShutdownGrace: 10 * time.Second, SchedulerTick: 500 * time.Millisecond,
	})
	if err != nil {
		d.t.Fatalf("app.New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &process{app: a, cancel: cancel, done: make(chan error, 1)}
	go func() { p.done <- a.Run(ctx) }()
	d.t.Cleanup(func() { p.stop(d.t) })
	d.eventually(15*time.Second, "readiness of "+node, func() (bool, string) {
		resp, err := http.Get("http://" + a.AdminAddr().String() + "/readyz")
		if err != nil {
			return false, err.Error()
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return resp.StatusCode == http.StatusOK, string(body)
	})
	return p
}

func (p *process) stop(t *testing.T) {
	t.Helper()
	if p.cancel == nil {
		return
	}
	p.cancel()
	p.cancel = nil
	select {
	case err := <-p.done:
		if err != nil {
			t.Errorf("conduitd run: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Error("conduitd did not stop")
	}
}

func (d *deployment) postForm(p *process, body string) int {
	d.t.Helper()
	mac := hmac.New(sha256.New, []byte(formsSecret))
	mac.Write([]byte(body))
	req, err := http.NewRequest(http.MethodPost, "http://"+p.app.HTTPAddr().String()+"/webhooks/forms", strings.NewReader(body))
	if err != nil {
		d.t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Form-Signature", hex.EncodeToString(mac.Sum(nil)))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		d.t.Fatal(err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

func (d *deployment) eventually(timeout time.Duration, what string, cond func() (bool, string)) {
	d.t.Helper()
	deadline := time.Now().Add(timeout)
	var last string
	for time.Now().Before(deadline) {
		ok, s := cond()
		if ok {
			return
		}
		last = s
		time.Sleep(100 * time.Millisecond)
	}
	d.t.Fatalf("timed out after %s waiting for %s; last: %s\n%s", timeout, what, last, d.dump())
}

type row struct {
	Ref                  string
	Name, Domain, Status string
}

func (d *deployment) rows(q string) []row {
	d.t.Helper()
	rows, err := d.db.Pool.Query(context.Background(), q)
	if err != nil {
		d.t.Fatal(err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (row, error) {
		var x row
		var ref, name, domain, status *string
		err := r.Scan(&ref, &name, &domain, &status)
		x.Ref, x.Name, x.Domain, x.Status = str(ref), str(name), str(domain), str(status)
		return x, err
	})
	if err != nil {
		d.t.Fatal(err)
	}
	return out
}

func (d *deployment) ops() []row {
	return d.rows(`SELECT conduit_id::text, name, domain, stage FROM public.clients ORDER BY id`)
}

func (d *deployment) billing() []row {
	return d.rows(`SELECT conduit_ref::text, company_name, website, status FROM public.accounts ORDER BY account_no`)
}

func str(s *string) string {
	if s == nil {
		return "<null>"
	}
	return *s
}

func (d *deployment) count(q string, args ...any) int {
	d.t.Helper()
	var n int
	if err := d.db.Pool.QueryRow(context.Background(), q, args...).Scan(&n); err != nil {
		d.t.Fatal(err)
	}
	return n
}

func (d *deployment) exec(q string, args ...any) {
	d.t.Helper()
	if _, err := d.db.Pool.Exec(context.Background(), q, args...); err != nil {
		d.t.Fatalf("%s: %v", q, err)
	}
}

// quiescent reports that nothing is left to do: no due or leased entity, no
// fetch task, no non-terminal intent, and every event applied.
func (d *deployment) quiescent() (bool, string) {
	work := d.count(`SELECT count(*) FROM conduit.entity_work`)
	fetch := d.count(`SELECT count(*) FROM conduit.fetch_tasks`)
	open := d.count(`SELECT count(*) FROM conduit.intents WHERE state IN ('planned', 'sending', 'unknown')`)
	unapplied := d.count(`SELECT count(*) FROM conduit.events e JOIN conduit.entities en ON en.id = e.entity_id WHERE e.seq > en.applied_seq`)
	return work+fetch+open+unapplied == 0, fmt.Sprintf("entity_work=%d fetch_tasks=%d open_intents=%d unapplied_events=%d", work, fetch, open, unapplied)
}

func (d *deployment) dump() string {
	var b bytes.Buffer
	fmt.Fprintf(&b, "ops rows: %+v\nbilling rows: %+v\n", d.ops(), d.billing())
	rows, err := d.db.Pool.Query(context.Background(), `
SELECT connection_id, kind, state, attempts, coalesce(last_class, ''), coalesce(last_error, '') FROM conduit.intents ORDER BY created_at`)
	if err == nil {
		for rows.Next() {
			var conn, kind, state, class, msg string
			var attempts int
			if rows.Scan(&conn, &kind, &state, &attempts, &class, &msg) == nil {
				fmt.Fprintf(&b, "intent %s %s %s attempts=%d %s %s\n", conn, kind, state, attempts, class, msg)
			}
		}
		rows.Close()
	}
	dls, _ := d.st.DeadLetters(context.Background(), store.DeadLetterFilter{})
	for _, dl := range dls {
		fmt.Fprintf(&b, "dead letter %s %s %s %s: %s\n", dl.Kind, dl.Ref, dl.Connection, dl.Class, dl.Message)
	}
	return b.String()
}

func TestAgencyClientFlowThroughConduitd(t *testing.T) {
	d := newDeployment(t)
	ctx := context.Background()
	p1 := d.start("e2e-node-1")

	// 1. A sign-up form for a customer arrives twice (providers redeliver).
	//    The second delivery is deduplicated; one entity, one row per table.
	form := `{"type":"client.submitted","data":{"id":"form-1","name":"Acme Ltd","domain":" Acme.Example ","stage":"customer","updated_at":"2026-12-10T10:00:00Z"}}`
	for i := 0; i < 2; i++ {
		if code := d.postForm(p1, form); code != http.StatusOK {
			t.Fatalf("form delivery %d answered %d", i+1, code)
		}
	}
	var entity string
	d.eventually(30*time.Second, "rows in both tables", func() (bool, string) {
		o, b := d.ops(), d.billing()
		if len(o) != 1 || len(b) != 1 {
			return false, fmt.Sprintf("ops=%+v billing=%+v", o, b)
		}
		entity = o[0].Ref
		ok := o[0] == row{entity, "Acme Ltd", "acme.example", "customer"} && b[0] == row{entity, "Acme Ltd", "acme.example", "customer"}
		return ok, fmt.Sprintf("ops=%+v billing=%+v", o, b)
	})
	if n := d.count(`SELECT count(*) FROM conduit.entities`); n != 1 {
		t.Fatalf("%d entities, want 1", n)
	}
	if n := d.count(`SELECT count(*) FROM conduit.entities WHERE id::text = $1`, entity); n != 1 {
		t.Fatalf("the identity column %s does not name the entity", entity)
	}

	// 2. Echo suppression end to end: our own inserts come back through
	//    logical replication and must not produce writes. Once quiescent,
	//    the system stays quiescent across several status intervals.
	d.eventually(30*time.Second, "quiescence after the create", d.quiescent)
	intents := d.count(`SELECT count(*) FROM conduit.intents`)
	time.Sleep(3 * time.Second)
	if ok, s := d.quiescent(); !ok {
		t.Fatalf("not quiescent after the echoes: %s\n%s", s, d.dump())
	}
	if n := d.count(`SELECT count(*) FROM conduit.intents`); n != intents {
		t.Fatalf("echoes of our own writes planned %d new intents\n%s", n-intents, d.dump())
	}
	// Both change streams are running and have durably passed our inserts
	// (an identical echo adds no event, so the cursor is the evidence).
	d.eventually(15*time.Second, "both CDC cursors to store a position", func() (bool, string) {
		n := d.count(`SELECT count(*) FROM conduit.cursors WHERE stream = 'cdc' AND status = 'active' AND position IS NOT NULL AND position <> 'null'::jsonb`)
		return n == 2, fmt.Sprint(n, " cursors")
	})

	// 3. An edit made directly in the operations table reaches billing.
	d.exec(`UPDATE public.clients SET name = 'Acme Holdings' WHERE conduit_id = $1`, entity)
	d.eventually(30*time.Second, "the renamed client in billing", func() (bool, string) {
		b := d.billing()
		return len(b) == 1 && b[0].Name == "Acme Holdings", fmt.Sprintf("%+v", b)
	})

	// 4. The process stops; edits made while it is down are retained by the
	//    replication slot and applied by the next process (a new node).
	d.eventually(30*time.Second, "quiescence before the restart", d.quiescent)
	p1.stop(t)
	d.exec(`UPDATE public.accounts SET website = 'acme-holdings.example' WHERE conduit_ref = $1`, entity)
	p2 := d.start("e2e-node-2")
	d.eventually(45*time.Second, "the website change made while down reaching ops", func() (bool, string) {
		o := d.ops()
		return len(o) == 1 && o[0].Domain == "acme-holdings.example", fmt.Sprintf("%+v", o)
	})
	if n := d.count(`SELECT count(*) FROM conduit.events WHERE origin = 'cdc'`); n < 2 {
		t.Fatalf("%d change-stream events; the direct edits were not captured\n%s", n, d.dump())
	}

	// 5. The same field edited differently in both tables in one
	//    transaction (name has the manual policy). Depending on the order in
	//    which the two streams are folded, the engine either sees the second
	//    edit as concurrent and parks the field in a conflict, or applies
	//    them in sequence and converges. Either way it must not lose an edit
	//    silently: both tables end equal, or a conflict holds the field.
	tx, err := d.db.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `UPDATE public.clients SET name = 'Acme East' WHERE conduit_id = $1`, entity); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `UPDATE public.accounts SET company_name = 'Acme West' WHERE conduit_ref = $1`, entity); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	// Quiescence alone is not enough: right after the commit nothing has
	// been captured yet. Wait until both edits were folded (a conflict is
	// open, or the tables agree again) and nothing is pending.
	var open []*store.Conflict
	d.eventually(30*time.Second, "the concurrent edits to be settled", func() (bool, string) {
		var err error
		if open, err = d.st.Conflicts(ctx, store.ConflictFilter{State: store.ConflictOpen}); err != nil {
			t.Fatal(err)
		}
		o, b := d.ops(), d.billing()
		settled := len(open) > 0 || (len(o) == 1 && len(b) == 1 && o[0].Name == b[0].Name)
		q, qs := d.quiescent()
		return settled && q, fmt.Sprintf("conflicts=%d ops=%+v billing=%+v %s", len(open), o, b, qs)
	})
	switch {
	case len(open) == 1 && open[0].Field == "name":
		t.Logf("concurrent edit parked as conflict %s with candidates %+v", open[0].ID, open[0].Candidates)
		if err := d.st.ResolveConflict(ctx, store.Resolution{ConflictID: open[0].ID, Field: "name", TakeFrom: "ops", By: "e2e-operator"}); err != nil {
			t.Fatal(err)
		}
		d.eventually(30*time.Second, "the resolution reaching billing", func() (bool, string) {
			b := d.billing()
			return len(b) == 1 && b[0].Name == "Acme East", fmt.Sprintf("%+v", b)
		})
	case len(open) == 0:
		o, b := d.ops(), d.billing()
		if len(o) != 1 || len(b) != 1 || o[0].Name != b[0].Name {
			t.Fatalf("no conflict, but the tables disagree: ops=%+v billing=%+v\n%s", o, b, d.dump())
		}
		t.Logf("concurrent edits applied in sequence; both tables hold %q", o[0].Name)
	default:
		t.Fatalf("open conflicts = %+v\n%s", open, d.dump())
	}

	// 6. Final state: one entity, one row per table with equal mapped values,
	//    nothing pending, no dead letters, no unmatched records.
	d.eventually(30*time.Second, "final quiescence", d.quiescent)
	o, b := d.ops(), d.billing()
	if len(o) != 1 || len(b) != 1 || o[0].Name != b[0].Name || o[0].Domain != b[0].Domain || o[0].Status != b[0].Status ||
		o[0].Ref != entity || b[0].Ref != entity {
		t.Fatalf("final rows ops=%+v billing=%+v (entity %s)", o, b, entity)
	}
	if n := d.count(`SELECT count(*) FROM conduit.entities`); n != 1 {
		t.Fatalf("%d entities at the end", n)
	}
	if dls, err := d.st.DeadLetters(ctx, store.DeadLetterFilter{}); err != nil || len(dls) != 0 {
		t.Fatalf("dead letters: %v\n%s", err, d.dump())
	}
	if um, err := d.st.Unmatched(ctx, store.UnmatchedFilter{}); err != nil || len(um) != 0 {
		t.Fatalf("unmatched records: %+v %v", um, err)
	}
	if n := d.count(`SELECT count(*) FROM conduit.intents WHERE kind = 'create' AND state = 'applied'`); n != 2 {
		t.Fatalf("%d applied creates, want one per table\n%s", n, d.dump())
	}
	p2.stop(t)
}
