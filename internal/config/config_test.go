package config

import (
	"strings"
	"testing"
	"time"
)

const sample = `
database:
  url: ${env:CONDUIT_DATABASE_URL}
http:
  public_base_url: https://sync.example.test
secrets:
  local:
    current: k1
    keys:
      k1: ${env:CONDUIT_KEK_K1}
schema: schema.yaml
pipelines: [pipelines/*.yaml]
tenants:
  - id: example-tenant
    connections:
      - id: crm
        kind: hubspot
        settings: {api_version: "2026-09", portal_id: "123"}
        auth:
          type: oauth2
          client_id: ${env:HUBSPOT_CLIENT_ID}
          client_secret: ${env:HUBSPOT_CLIENT_SECRET}
        webhook:
          secret: ${env:HUBSPOT_CLIENT_SECRET}
        poll: {interval: 1m}
      - id: ops
        kind: postgres
        settings: {dsn: "${env:OPS_DATABASE_URL}", tables: {clients: {table: public.clients}}}
`

func TestParseDefaultsAndSettings(t *testing.T) {
	cfg, err := Parse([]byte(sample))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Workers.LeaseTTL.D != 90*time.Second || cfg.HTTP.Listen != ":18300" {
		t.Fatalf("defaults not applied: %+v", cfg.Workers)
	}
	conn, ok := cfg.Connection("crm")
	if !ok || conn.Tenant != "example-tenant" || conn.Poll.Overlap.D != 2*time.Minute {
		t.Fatalf("connection: %+v", conn)
	}
	var s struct {
		APIVersion string `yaml:"api_version"`
		PortalID   string `yaml:"portal_id"`
	}
	if err := conn.DecodeSettings(&s); err != nil || s.PortalID != "123" {
		t.Fatalf("settings: %+v %v", s, err)
	}
	var strict struct {
		APIVersion string `yaml:"api_version"`
	}
	if err := conn.DecodeSettings(&strict); err == nil {
		t.Fatal("unknown settings key accepted")
	}
	t.Setenv("CONDUIT_DATABASE_URL", "postgres://x")
	missing := cfg.MissingSecrets()
	if strings.Join(missing, ",") != "CONDUIT_KEK_K1,HUBSPOT_CLIENT_ID,HUBSPOT_CLIENT_SECRET,OPS_DATABASE_URL" {
		t.Fatalf("missing = %v", missing)
	}
}

func TestLiteralSecretRejected(t *testing.T) {
	doc := strings.Replace(sample, "${env:CONDUIT_DATABASE_URL}", "postgres://user:pw@host/db", 1)
	if _, err := Parse([]byte(doc)); err == nil || !strings.Contains(err.Error(), "environment references") {
		t.Fatalf("literal secret accepted: %v", err)
	}
}

func TestLeaseMustCoverRequestTimeout(t *testing.T) {
	doc := sample + "        request_timeout: 80s\n"
	if _, err := Parse([]byte(doc)); err == nil || !strings.Contains(err.Error(), "request_timeout") {
		t.Fatalf("expected lease/timeout validation error, got %v", err)
	}
}

func TestIntentRetryBoundsValidated(t *testing.T) {
	for name, block := range map[string]string{
		"base above max": "intents: {backoff_base: 20m, backoff_max: 15m}\n",
		"no attempts":    "intents: {max_attempts: -1}\n",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Parse([]byte(block + sample)); err == nil || !strings.Contains(err.Error(), "intents.") {
				t.Fatalf("expected intents validation error, got %v", err)
			}
		})
	}
}
