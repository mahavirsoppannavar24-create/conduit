package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/conduitsync/conduit/internal/testkit"
)

const testConfig = `
database:
  url: ${env:CONDUIT_DATABASE_URL}
http:
  listen: "127.0.0.1:0"
  public_base_url: http://127.0.0.1
admin:
  listen: "127.0.0.1:0"
workers:
  idle_poll: 100ms
schema: schema.yaml
pipelines: [pipelines/*.yaml]
tenants:
  - id: t1
    connections:
      - id: forms
        kind: webhook
        settings:
          scheme: hmac_sha256_hex
          signature_header: X-Signature
          objects:
            client:
              match_type: [client.submitted]
              record_pointer: /data
              id_pointer: /data/id
              version_pointer: /data/updated_at
        auth: {type: none}
        webhook:
          secret: ${env:FORMS_WEBHOOK_SECRET}
`

const testSchema = `
apiVersion: conduit/v1
kind: CanonicalSchema
version: 1
entities:
  client:
    fields:
      name: {type: string, required: true}
`

const testPipeline = `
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
    fields:
      - {field: name, path: name, direction: in}
`

func writeConfig(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for name, content := range map[string]string{"conduit.yaml": testConfig, "schema.yaml": testSchema, "pipelines/clients.yaml": testPipeline} {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return filepath.Join(dir, "conduit.yaml")
}

func exec(t *testing.T, ctx context.Context, args ...string) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(ctx, args, &out, &errb, os.Getenv)
	return code, out.String(), errb.String()
}

func TestUsage(t *testing.T) {
	ctx := context.Background()
	if code, _, errs := exec(t, ctx); code != 2 || !strings.Contains(errs, "usage: conduitd") {
		t.Errorf("no arguments: exit %d, %q", code, errs)
	}
	if code, _, errs := exec(t, ctx, "frobnicate"); code != 2 || !strings.Contains(errs, "unknown command") {
		t.Errorf("unknown command: exit %d, %q", code, errs)
	}
	if code, _, _ := exec(t, ctx, "run", "--bogus"); code != 2 {
		t.Errorf("unknown flag: exit %d", code)
	}
	if code, _, _ := exec(t, ctx, "run", "extra"); code != 2 {
		t.Errorf("extra argument: exit %d", code)
	}
	if code, out, _ := exec(t, ctx, "version"); code != 0 || !strings.HasPrefix(out, "conduitd ") {
		t.Errorf("version: exit %d, %q", code, out)
	}
}

func TestRunRefusesAMissingSecret(t *testing.T) {
	path := writeConfig(t)
	t.Setenv("CONDUIT_DATABASE_URL", "postgres://x@127.0.0.1:1/x")
	t.Setenv("FORMS_WEBHOOK_SECRET", "")
	code, _, errs := exec(t, context.Background(), "run", "--config", path)
	if code != 1 || !strings.Contains(errs, "FORMS_WEBHOOK_SECRET") {
		t.Fatalf("exit %d, %q; the message must name the missing variable", code, errs)
	}
}

func TestConfigPathDefaults(t *testing.T) {
	get := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }
	if got := configPath("flag.yaml", get(map[string]string{"CONDUIT_CONFIG": "env.yaml"})); got != "flag.yaml" {
		t.Errorf("flag = %q", got)
	}
	if got := configPath("", get(map[string]string{"CONDUIT_CONFIG": "env.yaml"})); got != "env.yaml" {
		t.Errorf("env = %q", got)
	}
	if got := configPath("", get(nil)); got != "conduit.yaml" {
		t.Errorf("default = %q", got)
	}
}

func TestMigrateAndRun(t *testing.T) {
	db := testkit.NewDB(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, `DROP SCHEMA conduit CASCADE`); err != nil {
		t.Fatal(err)
	}
	path := writeConfig(t)
	t.Setenv("CONDUIT_DATABASE_URL", db.URL)
	t.Setenv("CONDUIT_ACTOR", "tester")
	// migrate does not need provider secrets.
	t.Setenv("FORMS_WEBHOOK_SECRET", "")
	code, out, errs := exec(t, ctx, "migrate", "--config", path)
	if code != 0 || !strings.Contains(out, "applied ") {
		t.Fatalf("migrate: exit %d, %q %q", code, out, errs)
	}
	var actor string
	if err := db.Pool.QueryRow(ctx, `SELECT actor FROM conduit.audit_log WHERE action = 'schema.migrate'`).Scan(&actor); err != nil || actor != "tester" {
		t.Fatalf("migrate audit actor = %q, %v", actor, err)
	}
	if code, out, _ := exec(t, ctx, "migrate", "--config", path); code != 0 || !strings.Contains(out, "up to date") {
		t.Fatalf("second migrate: exit %d, %q", code, out)
	}

	// run: the process starts, registers itself, and stops cleanly on cancel.
	t.Setenv("FORMS_WEBHOOK_SECRET", "forms-secret")
	rctx, cancel := context.WithCancel(ctx)
	done := make(chan int, 1)
	var errb bytes.Buffer
	go func() { done <- run(rctx, []string{"run", "--config", path}, &bytes.Buffer{}, &errb, os.Getenv) }()
	deadline := time.Now().Add(20 * time.Second)
	for {
		var n int
		if err := db.Pool.QueryRow(ctx, `SELECT count(*) FROM conduit.nodes`).Scan(&n); err == nil && n == 1 {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("conduitd did not register as a node; stderr: %s", errb.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("run exited %d after cancellation: %s", code, errb.String())
		}
	case <-time.After(30 * time.Second):
		t.Fatal("run did not stop after cancellation")
	}
}
