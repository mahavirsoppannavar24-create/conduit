package app

import (
	"encoding/base64"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
)

const exampleDir = "../../examples/agency-onboarding"

// exampleEnv sets every variable the example configuration references to
// a dummy value shaped like the real one.
func exampleEnv(t *testing.T) {
	t.Helper()
	kek := base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))
	whsec := "whsec_" + base64.StdEncoding.EncodeToString([]byte("example-signing-secret-0123456789"))
	for k, v := range map[string]string{
		"CONDUIT_DATABASE_URL":       "postgres://conduit@127.0.0.1:1/conduit?sslmode=disable",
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
	} {
		t.Setenv(k, v)
	}
}

func TestRegistryCoversKnownKinds(t *testing.T) {
	reg := Registry()
	for k := range config.KnownKinds {
		if reg[k] == nil {
			t.Errorf("kind %q is accepted by configuration but has no factory", k)
		}
	}
	if len(reg) != len(config.KnownKinds) {
		t.Errorf("registry has %d factories, configuration knows %d kinds", len(reg), len(config.KnownKinds))
	}
}

func TestExampleLoads(t *testing.T) {
	exampleEnv(t)
	cfg, err := config.Load(filepath.Join(exampleDir, "conduit.yaml"), config.LoadOptions{RequireSecrets: true})
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if missing := cfg.MissingSecrets(); len(missing) > 0 {
		t.Fatalf("example references variables the test does not set: %v", missing)
	}
	defs, err := LoadDefinitions(cfg)
	if err != nil {
		t.Fatalf("load definitions: %v", err)
	}
	if got := len(defs.Pipelines.Pipelines); got != 1 {
		t.Fatalf("pipelines = %d, want 1", got)
	}
	p := defs.Pipelines.Pipelines[0]
	if p.Name != "client-onboarding" || p.Tenant != "example-agency" || len(p.Members) != 5 {
		t.Fatalf("unexpected pipeline %s/%s with %d members", p.Tenant, p.Name, len(p.Members))
	}
	if _, ok := defs.Document(p.Tenant, p.Name); !ok {
		t.Fatal("pipeline source document is not kept")
	}

	// Every connection constructs through the registry without any network
	// access: the database and provider addresses above are unreachable.
	set, err := buildConnectors(cfg, Registry(), offlineDeps)
	if err != nil {
		t.Fatalf("construct connectors: %v", err)
	}
	defer closeConnectors(set)
	var ids []string
	for id, c := range set {
		ids = append(ids, id+"="+c.Kind())
	}
	sort.Strings(ids)
	want := "books=qbo,crm=hubspot,forms=webhook,ops=postgres,tasks=clickup"
	if got := strings.Join(ids, ","); got != want {
		t.Fatalf("connectors = %s, want %s", got, want)
	}
	if errs := checkCapabilities(defs, set); len(errs) > 0 {
		for _, e := range errs {
			t.Error(e)
		}
	}
	if !set["ops"].Capabilities().CDC {
		t.Error("ops has a publication and must declare CDC")
	}
	if _, err := bucketSpecs(set); err != nil {
		t.Errorf("rate-limit buckets: %v", err)
	}
	var _ connector.Set = set
}

func TestValidateOfflineWithoutSecrets(t *testing.T) {
	// No variable is set: validation must still work, with placeholders
	// that leave the environment as it was.
	for _, k := range []string{"CONDUIT_DATABASE_URL", "CONDUIT_KEK_K1", "HUBSPOT_CLIENT_ID", "HUBSPOT_CLIENT_SECRET",
		"QBO_CLIENT_ID", "QBO_CLIENT_SECRET", "QBO_WEBHOOK_VERIFIER_TOKEN", "CLICKUP_API_TOKEN", "CLICKUP_WEBHOOK_SECRET",
		"OPS_DATABASE_URL", "FORMS_WEBHOOK_SECRET"} {
		t.Setenv(k, "")
	}
	cfg, err := config.Load(filepath.Join(exampleDir, "conduit.yaml"), config.LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	rep, err := Validate(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range rep.Problems {
		t.Errorf("problem: %v", p)
	}
	if len(rep.Connections) != 5 || len(rep.Pipelines) != 1 {
		t.Fatalf("report: %d connections, %d pipelines", len(rep.Connections), len(rep.Pipelines))
	}
}

func TestCheckSecretsNamesEveryMissingVariable(t *testing.T) {
	exampleEnv(t)
	cfg, err := config.Load(filepath.Join(exampleDir, "conduit.yaml"), config.LoadOptions{RequireSecrets: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckSecrets(cfg); err != nil {
		t.Fatalf("with everything set: %v", err)
	}
	t.Setenv("HUBSPOT_CLIENT_SECRET", "") // set but empty counts as missing
	t.Setenv("CLICKUP_API_TOKEN", "")
	err = CheckSecrets(cfg)
	if err == nil {
		t.Fatal("empty variables were accepted")
	}
	for _, name := range []string{"HUBSPOT_CLIENT_SECRET", "CLICKUP_API_TOKEN"} {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("error %q does not name %s", err, name)
		}
	}
	if strings.Contains(err.Error(), "QBO_CLIENT_ID") {
		t.Errorf("error %q names a variable that is set", err)
	}
}
