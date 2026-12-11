package main

import (
	"encoding/base64"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/conduitsync/conduit/internal/store"
)

const tokenDoc = `{"access_token":"at-confidential-value","refresh_token":"rt-confidential-value","expiry":"2099-01-01T00:00:00Z"}`

func (h *harness) auditDetails(action string) string {
	h.t.Helper()
	rows, err := h.db.Pool.Query(h.ctx, `SELECT coalesce(detail::text, '') FROM conduit.audit_log WHERE action = $1`, action)
	if err != nil {
		h.t.Fatal(err)
	}
	defer rows.Close()
	var all []string
	for rows.Next() {
		var d string
		if err := rows.Scan(&d); err != nil {
			h.t.Fatal(err)
		}
		all = append(all, d)
	}
	return strings.Join(all, "\n")
}

func TestAuthImportStatusAndURL(t *testing.T) {
	h := newHarness(t)

	var before []authStatusView
	h.jsonOf(&before, "auth", "status")
	if len(before) != 2 || before[0].HasCredential || before[1].HasCredential {
		t.Fatalf("status before any import = %+v (crm and books use OAuth)", before)
	}

	h.ok("auth", "import-token", "--connection", "crm", "--file", writeTemp(t, tokenDoc))
	h.wantAudit("auth.import_token", "crm")
	if d := h.auditDetails("auth.import_token"); strings.Contains(d, "confidential") || strings.Contains(d, "at-") {
		t.Fatalf("the audit entry contains token material: %s", d)
	}
	var after []authStatusView
	h.jsonOf(&after, "auth", "status", "--connection", "crm")
	if len(after) != 1 || !after[0].HasCredential || after[0].KeyID != "k1" || after[0].State != "active" || after[0].AccessExpiresAt.UTC().Year() != 2099 {
		t.Fatalf("status after import = %+v", after)
	}

	// Standard input works, and secrets never appear in output.
	code, out, errs := h.ctlIn(tokenDoc, "auth", "import-token", "--connection", "crm", "--file", "-")
	if code != 0 || strings.Contains(out+errs, "confidential") {
		t.Fatalf("import from stdin: exit %d, %q %q", code, out, errs)
	}
	if code, out, errs := h.ctlIn(`{"access_token":"x","accesstoken":"at-confidential-value"}`, "auth", "import-token", "--connection", "crm", "--file", "-"); code != 1 ||
		strings.Contains(out+errs, "confidential") {
		t.Fatalf("a malformed document: exit %d, output %q %q (must fail without echoing values)", code, out, errs)
	}
	if code, _, errs := h.ctl("auth", "import-token", "--connection", "tasks", "--file", writeTemp(t, tokenDoc)); code != 1 || !strings.Contains(errs, "does not use OAuth") {
		t.Fatalf("token-auth connection: exit %d, %q", code, errs)
	}
	if code, _, _ := h.ctl("auth", "import-token", "--connection", "crm"); code != 2 {
		t.Fatalf("missing --file exit = %d, want 2", code)
	}

	var u map[string]string
	h.jsonOf(&u, "auth", "url", "--connection", "crm")
	parsed, err := url.Parse(u["url"])
	if err != nil {
		t.Fatal(err)
	}
	q := parsed.Query()
	if q.Get("client_id") != "dummy-hubspot-client-id" || q.Get("redirect_uri") != "https://sync.example.com/oauth/callback" || q.Get("state") == "" {
		t.Fatalf("authorization URL = %s", u["url"])
	}
	if !strings.Contains(q.Get("scope"), "crm.objects.companies.read") {
		t.Errorf("scopes = %q", q.Get("scope"))
	}
}

func writeTemp(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "token.json")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestSecretsRewrapMovesCredentialsToTheCurrentKey(t *testing.T) {
	h := newHarness(t)
	h.ok("auth", "import-token", "--connection", "crm", "--file", writeTemp(t, tokenDoc))

	// Add a second key and make it current, as a rotation does.
	t.Setenv("CONDUIT_KEK_K2", base64.StdEncoding.EncodeToString([]byte("fedcba9876543210fedcba9876543210")))
	b, _ := os.ReadFile(h.config)
	rotated := strings.Replace(string(b), "current: k1\n    keys:\n      k1: ${env:CONDUIT_KEK_K1}", "current: k2\n    keys:\n      k1: ${env:CONDUIT_KEK_K1}\n      k2: ${env:CONDUIT_KEK_K2}", 1)
	if rotated == string(b) {
		t.Fatal("the example's secrets block changed shape")
	}
	if err := os.WriteFile(h.config, []byte(rotated), 0o600); err != nil {
		t.Fatal(err)
	}

	var res map[string]any
	h.jsonOf(&res, "secrets", "rewrap")
	if res["rewrapped"] != float64(1) || res["key"] != "k2" {
		t.Fatalf("rewrap = %v", res)
	}
	h.wantAudit("secrets.rewrap", "credentials")
	var st []authStatusView
	h.jsonOf(&st, "auth", "status", "--connection", "crm")
	if st[0].KeyID != "k2" {
		t.Fatalf("credential key after rewrap = %q", st[0].KeyID)
	}
}

// ageData seeds history that retention removes and history it keeps.
func (h *harness) ageData() {
	h.t.Helper()
	k := rk("crm", "companies", "c1")
	id := h.entity(crmPayload, k)
	for range 2 {
		ev := store.Event{Tenant: tenant, Entity: id, Key: k, Kind: store.EventObserved, Origin: store.OriginPoll, Version: 2, Payload: json.RawMessage(`{"properties":{"name":"x"}}`)}
		if err := h.st.WithIntake(h.ctx, func(tx store.IntakeTx) error { return tx.AppendEvent(&ev) }); err != nil {
			h.t.Fatal(err)
		}
	}
	for i := range 2 {
		in := &store.Intent{ID: uuid.New(), Tenant: tenant, Entity: id, Connection: "books", ObjectType: "Customer",
			Kind: store.IntentUpdate, LaneSeq: int64(i + 1), State: store.IntentApplied, NextAttemptAt: time.Now(), Fields: []string{"name"}}
		h.with(id, func(tx store.EntityTx) error { return tx.InsertIntent(in) })
	}
	exec := func(q string, args ...any) {
		h.t.Helper()
		if _, err := h.db.Pool.Exec(h.ctx, q, args...); err != nil {
			h.t.Fatalf("%s: %v", q, err)
		}
	}
	exec(`UPDATE conduit.entities SET applied_seq = (SELECT max(seq) FROM conduit.events WHERE entity_id = $1) WHERE id = $1`, id)
	exec(`UPDATE conduit.events SET captured_at = now() - interval '40 days'`)
	exec(`UPDATE conduit.intents SET settled_at = now() - interval '20 days' WHERE lane_seq = 1`)
	exec(`UPDATE conduit.intents SET settled_at = now() - interval '1 day' WHERE lane_seq = 2`)
	exec(`INSERT INTO conduit.inbox (connection_id, dedupe_key, received_at)
	      SELECT 'crm', 'old-' || g, now() - interval '10 days' FROM generate_series(1, 3) g`)
	exec(`INSERT INTO conduit.inbox (connection_id, dedupe_key) VALUES ('crm', 'fresh')`)
}

func TestPruneDryRunMatchesRealPrune(t *testing.T) {
	h := newHarness(t)
	h.ageData()

	var dry pruneView
	h.jsonOf(&dry, "prune", "--dry-run")
	if !dry.DryRun || dry.Events != 2 || dry.Inbox != 3 || dry.Intents != 1 {
		t.Fatalf("dry run = %+v, want 2 events (all but the latest of the record), 3 inbox entries and 1 settled intent", dry)
	}
	if got := h.audit("retention.prune"); len(got) != 0 {
		t.Fatalf("a dry run wrote an audit entry: %v", got)
	}
	var count int
	if err := h.db.Pool.QueryRow(h.ctx, `SELECT count(*) FROM conduit.events`).Scan(&count); err != nil || count != 3 {
		t.Fatalf("a dry run deleted events: %d, %v", count, err)
	}

	var real pruneView
	h.jsonOf(&real, "prune")
	if real.DryRun || real.Events != dry.Events || real.Inbox != dry.Inbox || real.Intents != dry.Intents {
		t.Fatalf("real prune = %+v, dry run said %+v", real, dry)
	}
	h.wantAudit("retention.prune", "retention")
	if err := h.db.Pool.QueryRow(h.ctx, `SELECT count(*) FROM conduit.events`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("events left = %d, %v; the latest observation of the record must stay", count, err)
	}
	var again pruneView
	h.jsonOf(&again, "prune", "--dry-run")
	if again.Events+again.Inbox+again.Intents != 0 {
		t.Fatalf("a second dry run still finds work: %+v", again)
	}
}

func TestMigrateAppliesAndAudits(t *testing.T) {
	h := newHarness(t)
	if _, err := h.db.Pool.Exec(h.ctx, `DROP SCHEMA conduit CASCADE`); err != nil {
		t.Fatal(err)
	}
	var res struct {
		Applied []string `json:"applied"`
	}
	h.jsonOf(&res, "migrate")
	if len(res.Applied) == 0 {
		t.Fatal("migrate applied nothing on an empty database")
	}
	h.wantAudit("schema.migrate", "database")
	n := len(h.audit("schema.migrate"))
	if out := h.ok("migrate"); !strings.Contains(out, "up to date") {
		t.Fatalf("second migrate:\n%s", out)
	}
	if got := len(h.audit("schema.migrate")); got != n {
		t.Fatalf("a no-op migrate wrote an audit entry (%d -> %d)", n, got)
	}
}

func TestCommandsReportAnUnmigratedDatabase(t *testing.T) {
	h := newHarness(t)
	if _, err := h.db.Pool.Exec(h.ctx, `DROP SCHEMA conduit CASCADE`); err != nil {
		t.Fatal(err)
	}
	code, _, errs := h.ctl("status")
	if code != 1 || !strings.Contains(errs, "migrate") {
		t.Fatalf("status on an empty database: exit %d, %q; it must point to migrate", code, errs)
	}
}
