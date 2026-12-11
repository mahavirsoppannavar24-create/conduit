package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/store/pgstore"
	"github.com/conduitsync/conduit/internal/testkit"
)

const exampleDir = "../../examples/agency-onboarding"

const (
	tenant   = "example-agency"
	pipeline = "client-onboarding"
)

// harness is a test database with the example configuration pointed at it.
type harness struct {
	t      *testing.T
	db     *testkit.TestDB
	st     *pgstore.Store
	config string // path of the configuration file
	ctx    context.Context
}

// setEnv sets every variable the example configuration references.
func setEnv(t *testing.T, databaseURL string) {
	t.Helper()
	kek := base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))
	whsec := "whsec_" + base64.StdEncoding.EncodeToString([]byte("example-signing-secret-0123456789"))
	for k, v := range map[string]string{
		"CONDUIT_DATABASE_URL":       databaseURL,
		"CONDUIT_KEK_K1":             kek,
		"HUBSPOT_CLIENT_ID":          "dummy-hubspot-client-id",
		"HUBSPOT_CLIENT_SECRET":      "dummy-hubspot-client-secret",
		"QBO_CLIENT_ID":              "dummy-qbo-client-id",
		"QBO_CLIENT_SECRET":          "dummy-qbo-client-secret",
		"QBO_WEBHOOK_VERIFIER_TOKEN": "dummy-verifier-token",
		"CLICKUP_API_TOKEN":          "pk_dummy",
		"CLICKUP_WEBHOOK_SECRET":     "dummy-clickup-webhook-secret",
		"OPS_DATABASE_URL":           "postgres://conduit_ops@127.0.0.1:1/ops?sslmode=disable",
		"FORMS_WEBHOOK_SECRET":       whsec,
		"CONDUIT_ACTOR":              "tester",
		"CONDUIT_CONFIG":             "",
	} {
		t.Setenv(k, v)
	}
}

// newHarness copies the example into a temp directory (so tests can alter
// it) and points it at a fresh test database.
func newHarness(t *testing.T) *harness {
	t.Helper()
	db := testkit.NewDB(t)
	setEnv(t, db.URL)
	dir := t.TempDir()
	copyTree(t, exampleDir, dir)
	st, err := pgstore.Open(context.Background(), db.Pool, pgstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	h := &harness{t: t, db: db, st: st, config: filepath.Join(dir, "conduit.yaml"), ctx: ctx}
	// Connections exist in the database as they do once conduitd has started.
	if err := st.UpsertConnections(ctx, []store.ConnectionInfo{
		{ID: "crm", Tenant: tenant, Kind: "hubspot"}, {ID: "books", Tenant: tenant, Kind: "qbo"},
		{ID: "tasks", Tenant: tenant, Kind: "clickup"}, {ID: "ops", Tenant: tenant, Kind: "postgres"},
		{ID: "forms", Tenant: tenant, Kind: "webhook"}}); err != nil {
		t.Fatal(err)
	}
	return h
}

func copyTree(t *testing.T, from, to string) {
	t.Helper()
	err := filepath.Walk(from, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(from, p)
		dst := filepath.Join(to, rel)
		if info.IsDir() {
			return os.MkdirAll(dst, 0o755)
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(dst, b, 0o600)
	})
	if err != nil {
		t.Fatal(err)
	}
}

// ctl runs conduitctl against the harness and returns exit code and output.
func (h *harness) ctl(args ...string) (int, string, string) {
	return h.ctlIn("", args...)
}

func (h *harness) ctlIn(stdin string, args ...string) (int, string, string) {
	h.t.Helper()
	var out, errb bytes.Buffer
	code := run(h.ctx, append([]string{"--config", h.config}, args...), strings.NewReader(stdin), &out, &errb, os.Getenv)
	return code, out.String(), errb.String()
}

// ok runs a command that must succeed.
func (h *harness) ok(args ...string) string {
	h.t.Helper()
	code, out, errs := h.ctl(args...)
	if code != 0 {
		h.t.Fatalf("conduitctl %v exited %d\nstdout: %s\nstderr: %s", args, code, out, errs)
	}
	return out
}

// jsonOf runs a command with --output json and decodes the result.
func (h *harness) jsonOf(v any, args ...string) {
	h.t.Helper()
	out := h.ok(append(args, "--output", "json")...)
	if err := json.Unmarshal([]byte(out), v); err != nil {
		h.t.Fatalf("conduitctl %v printed invalid JSON: %v\n%s", args, err, out)
	}
}

// audit returns (actor, action, target) of every audit entry in order.
func (h *harness) audit(action string) [][3]string {
	h.t.Helper()
	q := `SELECT actor, action, target FROM conduit.audit_log ORDER BY id`
	args := []any{}
	if action != "" {
		q = `SELECT actor, action, target FROM conduit.audit_log WHERE action = $1 ORDER BY id`
		args = append(args, action)
	}
	rows, err := h.db.Pool.Query(h.ctx, q, args...)
	if err != nil {
		h.t.Fatal(err)
	}
	defer rows.Close()
	var out [][3]string
	for rows.Next() {
		var r [3]string
		if err := rows.Scan(&r[0], &r[1], &r[2]); err != nil {
			h.t.Fatal(err)
		}
		out = append(out, r)
	}
	return out
}

func (h *harness) wantAudit(action, target string) {
	h.t.Helper()
	for _, r := range h.audit(action) {
		if r[0] == "tester" && r[2] == target {
			return
		}
	}
	h.t.Fatalf("no audit entry %s for %s by tester; have %v", action, target, h.audit(""))
}

func rk(conn, obj, id string) store.RecordKey {
	return store.RecordKey{Connection: conn, ObjectType: obj, ExternalID: id}
}

// entity creates an entity of the example pipeline with the given records
// and an observed event for the first of them.
func (h *harness) entity(payload string, keys ...store.RecordKey) store.EntityID {
	h.t.Helper()
	var id store.EntityID
	err := h.st.WithIntake(h.ctx, func(tx store.IntakeTx) error {
		id = newID()
		if err := tx.CreateEntity(&store.Entity{ID: id, Tenant: tenant, Type: "client", Pipeline: pipeline,
			SchemaVersion: 1, MappingVersion: 1}); err != nil {
			return err
		}
		for _, k := range keys {
			if _, err := tx.InsertLink(&store.Link{Key: k, Entity: id, Tenant: tenant, Shadow: store.Shadow{}}); err != nil {
				return err
			}
		}
		if payload != "" && len(keys) > 0 {
			ev := store.Event{Tenant: tenant, Entity: id, Key: keys[0], Kind: store.EventObserved, Origin: store.OriginPoll,
				Version: 1, Payload: json.RawMessage(payload)}
			return tx.AppendEvent(&ev)
		}
		return nil
	})
	if err != nil {
		h.t.Fatal(err)
	}
	return id
}

func newID() store.EntityID { return store.EntityID(uuid.Must(uuid.NewV7())) }

// with claims the entity (it is due after an event was appended), runs fn
// under its lease and releases it.
func (h *harness) with(id store.EntityID, fn func(tx store.EntityTx) error) {
	h.t.Helper()
	var lease *store.Lease
	ls, err := h.st.ClaimEntities(h.ctx, "ctl-test", 100, time.Minute)
	if err != nil {
		h.t.Fatal(err)
	}
	for _, l := range ls {
		if l.Entity == id {
			l := l
			lease = &l
			continue
		}
		if err := h.st.ReleaseEntity(h.ctx, l, time.Now().Add(-time.Second)); err != nil {
			h.t.Fatal(err)
		}
	}
	if lease == nil {
		h.t.Fatalf("entity %s is not claimable", id)
	}
	if err := h.st.WithEntity(h.ctx, *lease, fn); err != nil {
		h.t.Fatalf("with entity: %v", err)
	}
	// Released as still due: the seeded events have not been folded, which is
	// the state the commands under test inspect.
	if err := h.st.ReleaseEntity(h.ctx, *lease, time.Now().Add(-time.Second)); err != nil {
		h.t.Fatal(err)
	}
}
