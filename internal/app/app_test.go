package app

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/store/pgstore"
	"github.com/conduitsync/conduit/internal/testkit"
)

// miniConfig is a deployment small enough to run entirely against one test
// database: a signed webhook source ("forms") feeds a PostgreSQL target
// ("ops", the example's table, without change capture) so that no provider
// is contacted. It exercises the same composition code as the example.
const miniConfig = `
database:
  url: ${env:CONDUIT_DATABASE_URL}
  max_conns: 16
  statement_timeout: 30s
http:
  listen: "127.0.0.1:0"
  public_base_url: http://127.0.0.1
admin:
  listen: "127.0.0.1:0"
workers:
  idle_poll: 100ms
reconcile:
  interval: 1h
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
          secret: ${env:FORMS_WEBHOOK_SECRET}
      - id: ops
        kind: postgres
        settings:
          dsn: ${env:OPS_DATABASE_URL}
          tables:
            clients:
              schema: public
              table: clients
              primary_key: id
              identity_column: conduit_id
              columns: [name, domain, stage, balance, onboarded_at]
        auth: {type: none}
`

const miniPipeline = `
apiVersion: conduit/v1
kind: Pipeline
name: clients
tenant: t1
version: 1
entity: client
delete_policy: tombstone
default_policy: {conflict: manual}
members:
  - connection: forms
    object: client
    origin: true
    match: [{key: domain, field: domain}]
    fields:
      - {field: name, path: name, direction: in}
      - {field: domain, path: domain, direction: in}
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
`

const formsSecret = "forms-test-secret"

// writeMini writes the mini deployment into a new directory and loads it.
func writeMini(t *testing.T, pipeline string) *config.Config {
	t.Helper()
	return writeDeployment(t, miniConfig, pipeline)
}

// writeDeployment writes conf with the example schema and one pipeline into
// a new directory and loads it.
func writeDeployment(t *testing.T, conf, pipeline string) *config.Config {
	t.Helper()
	exampleSchema, err := os.ReadFile(filepath.Join(exampleDir, "schema.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for name, content := range map[string]string{
		"conduit.yaml":           conf,
		"schema.yaml":            string(exampleSchema),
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
	cfg, err := config.Load(filepath.Join(dir, "conduit.yaml"), config.LoadOptions{RequireSecrets: true})
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	return cfg
}

// miniApp starts nothing; it returns a constructed App over a fresh test
// database that already holds the example's operations table.
func miniApp(t *testing.T, mutate func(*Options)) (*App, *testkit.TestDB) {
	t.Helper()
	db := testkit.NewDB(t)
	ctx := context.Background()
	schemaSQL, err := os.ReadFile(filepath.Join(exampleDir, "ops-db", "schema.sql"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, string(schemaSQL)); err != nil {
		t.Fatalf("create example table: %v", err)
	}
	t.Setenv("CONDUIT_DATABASE_URL", db.URL)
	t.Setenv("OPS_DATABASE_URL", db.URL)
	t.Setenv("FORMS_WEBHOOK_SECRET", formsSecret)
	cfg := writeMini(t, miniPipeline)
	var logw io.Writer = io.Discard
	if os.Getenv("CONDUIT_TEST_LOG") != "" {
		logw = os.Stderr
	}
	o := Options{Logger: slog.New(slog.NewTextHandler(logw, &slog.HandlerOptions{Level: slog.LevelDebug})), Version: "test", ShutdownGrace: 10 * time.Second,
		SchedulerTick: 200 * time.Millisecond}
	if mutate != nil {
		mutate(&o)
	}
	a, err := New(ctx, cfg, o)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(a.Close)
	return a, db
}

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func eventually(t *testing.T, d time.Duration, what string, cond func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(d)
	var last string
	for time.Now().Before(deadline) {
		ok, s := cond()
		if ok {
			return
		}
		last = s
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s: %s", what, last)
}

func TestAppStartsServesAndShutsDownCleanly(t *testing.T) {
	a, db := miniApp(t, nil)
	if a.pollerCount() != 0 || a.cdcCount() != 0 {
		t.Fatalf("pollers=%d cdc=%d, want none for webhook and plain postgres connections", a.pollerCount(), a.cdcCount())
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()

	admin := "http://" + a.AdminAddr().String()
	pub := "http://" + a.HTTPAddr().String()

	eventually(t, 10*time.Second, "readiness", func() (bool, string) {
		code, body := get(t, admin+"/readyz")
		return code == 200, fmt.Sprintf("%d %s", code, body)
	})
	if code, body := get(t, admin+"/healthz"); code != 200 || strings.TrimSpace(body) != "ok" {
		t.Fatalf("/healthz = %d %q", code, body)
	}
	code, body := get(t, admin+"/readyz")
	var rep Readiness
	if err := json.Unmarshal([]byte(body), &rep); err != nil || code != 200 || !rep.Ready {
		t.Fatalf("/readyz = %d %s (%v)", code, body, err)
	}
	for _, check := range []string{"config", "database", "migrations", "serving"} {
		if !rep.Checks[check] {
			t.Errorf("readiness check %q is not true: %s", check, body)
		}
	}
	code, body = get(t, admin+"/metrics")
	if code != 200 || !strings.Contains(body, "go_goroutines") || !strings.Contains(body, "conduit_") {
		t.Fatalf("/metrics = %d, missing go or conduit series", code)
	}
	if code, _ := get(t, pub+"/healthz"); code == 200 {
		t.Error("the public listener must not serve the admin endpoints")
	}

	// The heartbeat registers the node; deployed mappings are recorded.
	eventually(t, 5*time.Second, "node heartbeat", func() (bool, string) {
		var n int
		err := db.Pool.QueryRow(ctx, `SELECT count(*) FROM conduit.nodes WHERE id = $1`, a.NodeID()).Scan(&n)
		return err == nil && n == 1, fmt.Sprint(n, err)
	})
	st, err := pgstore.Open(ctx, db.Pool, pgstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	mv, err := st.Mappings(ctx, "t1", "clients")
	if err != nil || len(mv) != 1 || mv[0].Version != 1 || !bytes.Contains(mv[0].Document, []byte("name: clients")) {
		t.Fatalf("recorded mappings = %+v, %v", mv, err)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned %v after a clean shutdown", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("Run did not return after cancellation")
	}
	if err := a.Pool().Ping(context.Background()); err == nil {
		t.Error("the pool is still open after Run returned")
	}
	if _, err := http.Get(admin + "/healthz"); err == nil {
		t.Error("the admin listener is still open after Run returned")
	}
}

func TestWebhookReachesTargetDatabase(t *testing.T) {
	a, db := miniApp(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
	}()

	body := []byte(`{"type":"client.submitted","data":{"id":"form-1","name":"Acme Ltd","domain":"acme.example","stage":"customer","updated_at":"2026-12-10T10:00:00Z"}}`)
	post := func(sig string) int {
		req, _ := http.NewRequest(http.MethodPost, "http://"+a.HTTPAddr().String()+"/webhooks/forms", bytes.NewReader(body))
		req.Header.Set("X-Form-Signature", sig)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode
	}
	if code := post("00"); code < 400 || code >= 500 {
		t.Fatalf("a wrong signature was answered with %d", code)
	}
	mac := hmac.New(sha256.New, []byte(formsSecret))
	mac.Write(body)
	if code := post(hex.EncodeToString(mac.Sum(nil))); code/100 != 2 {
		t.Fatalf("a correctly signed webhook was answered with %d", code)
	}

	eventually(t, 20*time.Second, "the row in the target table", func() (bool, string) {
		var id, name, domain, stage *string
		err := db.Pool.QueryRow(ctx, `SELECT conduit_id::text, name, domain, stage FROM public.clients`).Scan(&id, &name, &domain, &stage)
		if err != nil {
			return false, err.Error()
		}
		ok := id != nil && name != nil && *name == "Acme Ltd" && domain != nil && *domain == "acme.example" && stage != nil && *stage == "customer"
		return ok, fmt.Sprintf("%v %v %v %v", deref(id), deref(name), deref(domain), deref(stage))
	})
}

func deref(s *string) string {
	if s == nil {
		return "<null>"
	}
	return *s
}

func TestNewRefusesUnmigratedDatabaseWithoutMigrate(t *testing.T) {
	_, db := miniApp(t, nil) // constructs successfully on a migrated database
	if _, err := db.Pool.Exec(context.Background(), `DROP SCHEMA conduit CASCADE`); err != nil {
		t.Fatal(err)
	}
	cfg := writeMini(t, miniPipeline)
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	_, err := New(context.Background(), cfg, Options{Logger: quiet})
	if !errors.Is(err, pgstore.ErrSchema) || !strings.Contains(err.Error(), "--migrate") {
		t.Fatalf("New without Migrate on an empty database = %v, want ErrSchema mentioning --migrate", err)
	}
	a, err := New(context.Background(), cfg, Options{Logger: quiet, Migrate: true})
	if err != nil {
		t.Fatalf("New with Migrate: %v", err)
	}
	a.Close()
	a.Close() // idempotent
}

// A connector with rate-limit buckets must not turn an unmigrated database
// into a raw "relation does not exist" error: the schema is checked first.
func TestUnmigratedDatabaseIsReportedBeforeRateLimitSetup(t *testing.T) {
	_, db := miniApp(t, nil)
	if _, err := db.Pool.Exec(context.Background(), `DROP SCHEMA conduit CASCADE`); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CONDUIT_TEST_CLICKUP_TOKEN", "pk_0_TESTONLY")
	conf := miniConfig + `      - id: tasks
        kind: clickup
        settings:
          team_id: "9000000"
          list_ids: ["901"]
          identity_field_id: 0a52c486-5f05-403b-b4fd-c512ff05131c
          api_base: http://127.0.0.1:1/api
        auth:
          type: token
          token: ${env:CONDUIT_TEST_CLICKUP_TOKEN}
`
	cfg := writeDeployment(t, conf, miniPipeline)
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	_, err := New(context.Background(), cfg, Options{Logger: quiet})
	if !errors.Is(err, pgstore.ErrSchema) || !strings.Contains(err.Error(), "--migrate") {
		t.Fatalf("New without Migrate on an empty database = %v, want ErrSchema mentioning --migrate", err)
	}
}

func TestRedeployingChangedPipelineWithoutVersionBumpIsRefused(t *testing.T) {
	a, _ := miniApp(t, nil)
	a.Close()
	// Same version, different content.
	changed := strings.Replace(miniPipeline, "{field: domain, path: domain, direction: in}", "{field: domain, path: domain, direction: in, transform: [lower]}", 1)
	if changed == miniPipeline {
		t.Fatal("test pipeline was not changed")
	}
	cfg := writeMini(t, changed)
	_, err := New(context.Background(), cfg, Options{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err == nil || !strings.Contains(err.Error(), "raise `version`") {
		t.Fatalf("New with changed content at the same version = %v", err)
	}
}

var _ store.Store = (*pgstore.Store)(nil)
