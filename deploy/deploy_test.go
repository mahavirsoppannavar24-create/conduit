// Package deploy tests the deployment definitions in this directory. The
// container, Compose, Kubernetes and CI definitions are not executed by the
// test suite (no container runtime or cluster is assumed); these tests check
// that they parse and that they stay consistent with each other and with the
// example configuration they deploy.
package deploy

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

const exampleDir = "../examples/agency-onboarding"

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// docs parses every YAML document of a file.
func docs(t *testing.T, path string) []map[string]any {
	t.Helper()
	dec := yaml.NewDecoder(bytes.NewReader(readFile(t, path)))
	var out []map[string]any
	for {
		var d map[string]any
		err := dec.Decode(&d)
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		if d != nil {
			out = append(out, d)
		}
	}
}

func doc(t *testing.T, path string) map[string]any {
	t.Helper()
	ds := docs(t, path)
	if len(ds) != 1 {
		t.Fatalf("%s holds %d documents, want 1", path, len(ds))
	}
	return ds[0]
}

// at walks nested maps and lists: keys are map keys or list indexes.
func at(t *testing.T, v any, path ...any) any {
	t.Helper()
	for _, p := range path {
		switch k := p.(type) {
		case string:
			m, ok := v.(map[string]any)
			if !ok {
				t.Fatalf("at %v: %T is not a map", p, v)
			}
			v, ok = m[k]
			if !ok {
				t.Fatalf("missing key %q (path %v)", k, path)
			}
		case int:
			l, ok := v.([]any)
			if !ok || k >= len(l) {
				t.Fatalf("at %v: not a list with that index (path %v)", p, path)
			}
			v = l[k]
		}
	}
	return v
}

func TestAllYAMLParses(t *testing.T) {
	var files []string
	for _, pat := range []string{"k8s/*.yaml", "k8s/config/*.yaml", "k8s/config/pipelines/*.yaml", "docker-compose.yml", "../.github/workflows/*.yml"} {
		m, err := filepath.Glob(pat)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, m...)
	}
	if len(files) < 12 {
		t.Fatalf("found only %d YAML files: %v", len(files), files)
	}
	for _, f := range files {
		if len(docs(t, f)) == 0 {
			t.Errorf("%s has no document", f)
		}
	}
}

// The Kubernetes ConfigMap is generated from copies of the example, because
// kustomize cannot read outside its directory. They must not drift.
func TestKubernetesConfigEqualsExample(t *testing.T) {
	for copyPath, original := range map[string]string{
		"k8s/config/conduit.yaml":          exampleDir + "/conduit.yaml",
		"k8s/config/schema.yaml":           exampleDir + "/schema.yaml",
		"k8s/config/pipelines/client.yaml": exampleDir + "/pipelines/client.yaml",
	} {
		if !bytes.Equal(readFile(t, copyPath), readFile(t, original)) {
			t.Errorf("%s differs from %s; copy the example over it", copyPath, original)
		}
	}
}

func TestKustomization(t *testing.T) {
	k := doc(t, "k8s/kustomization.yaml")
	if at(t, k, "namespace") != "conduit" {
		t.Errorf("namespace = %v", at(t, k, "namespace"))
	}
	for _, r := range at(t, k, "resources").([]any) {
		if _, err := os.Stat(filepath.Join("k8s", r.(string))); err != nil {
			t.Errorf("resource %v: %v", r, err)
		}
	}
	for _, f := range at(t, k, "configMapGenerator", 0, "files").([]any) {
		_, src, ok := strings.Cut(f.(string), "=")
		if !ok {
			t.Errorf("config file entry %q is not key=path", f)
			continue
		}
		if _, err := os.Stat(filepath.Join("k8s", src)); err != nil {
			t.Errorf("config file %v: %v", f, err)
		}
	}
	// The secret template is a template: it must not be applied by default.
	if slices.Contains(toStrings(at(t, k, "resources").([]any)), "secret.template.yaml") {
		t.Error("secret.template.yaml is listed in resources; applying it would create an empty Secret")
	}
	// Every file in k8s/ that defines an object is in the kustomization, except the template.
	listed := toStrings(at(t, k, "resources").([]any))
	entries, _ := filepath.Glob("k8s/*.yaml")
	for _, e := range entries {
		base := filepath.Base(e)
		if base == "kustomization.yaml" || base == "secret.template.yaml" {
			continue
		}
		if !slices.Contains(listed, base) {
			t.Errorf("%s is not in the kustomization", base)
		}
	}
}

func toStrings(l []any) []string {
	out := make([]string, len(l))
	for i, v := range l {
		out[i] = v.(string)
	}
	return out
}

func TestDeployment(t *testing.T) {
	d := doc(t, "k8s/deployment.yaml")
	spec := at(t, d, "spec")
	if at(t, spec, "replicas") != 2 {
		t.Errorf("replicas = %v, want 2", at(t, spec, "replicas"))
	}
	pod := at(t, spec, "template", "spec")
	if at(t, pod, "terminationGracePeriodSeconds") != 30 {
		t.Errorf("terminationGracePeriodSeconds = %v", at(t, pod, "terminationGracePeriodSeconds"))
	}
	if at(t, pod, "securityContext", "runAsNonRoot") != true {
		t.Error("the pod does not run as non-root")
	}
	c := at(t, pod, "containers", 0)
	sc := at(t, c, "securityContext")
	if at(t, sc, "readOnlyRootFilesystem") != true || at(t, sc, "allowPrivilegeEscalation") != false {
		t.Errorf("container security context = %v", sc)
	}
	if got := toStrings(at(t, sc, "capabilities", "drop").([]any)); !slices.Equal(got, []string{"ALL"}) {
		t.Errorf("dropped capabilities = %v", got)
	}
	for probe, path := range map[string]string{"startupProbe": "/healthz", "livenessProbe": "/healthz", "readinessProbe": "/readyz"} {
		if at(t, c, probe, "httpGet", "path") != path || at(t, c, probe, "httpGet", "port") != "admin" {
			t.Errorf("%s = %v, want %s on the admin port", probe, at(t, c, probe), path)
		}
	}
	if _, ok := at(t, c, "resources", "requests").(map[string]any)["cpu"]; !ok {
		t.Error("no cpu request")
	}
	if _, ok := at(t, c, "resources", "requests").(map[string]any)["memory"]; !ok {
		t.Error("no memory request")
	}
	// The ports match what the example configuration listens on.
	cfg := string(readFile(t, exampleDir+"/conduit.yaml"))
	for _, p := range at(t, c, "ports").([]any) {
		port := at(t, p, "containerPort")
		if !strings.Contains(cfg, `":`+strconv.Itoa(port.(int))+`"`) {
			t.Errorf("container port %v is not a listen address of the example configuration", port)
		}
	}
	// The mounted files and the arguments agree with the Job and the Docker image.
	if got := toStrings(at(t, c, "args").([]any)); !slices.Equal(got, []string{"run", "--config", "/etc/conduit/conduit.yaml"}) {
		t.Errorf("args = %v", got)
	}
	job := doc(t, "k8s/migrate-job.yaml")
	jc := at(t, job, "spec", "template", "spec", "containers", 0)
	if got := toStrings(at(t, jc, "args").([]any)); got[0] != "migrate" {
		t.Errorf("the migration job runs %v", got)
	}
	if at(t, jc, "securityContext", "readOnlyRootFilesystem") != true {
		t.Error("the migration job has a writable root filesystem")
	}
}

func TestServicesBudgetAndPolicy(t *testing.T) {
	svcs := docs(t, "k8s/service.yaml")
	ports := map[string]int{}
	for _, s := range svcs {
		ports[at(t, s, "metadata", "name").(string)] = at(t, s, "spec", "ports", 0, "port").(int)
	}
	if ports["conduit-public"] != 18300 || ports["conduit-admin"] != 18301 {
		t.Errorf("service ports = %v", ports)
	}
	if at(t, doc(t, "k8s/poddisruptionbudget.yaml"), "spec", "minAvailable") != 1 {
		t.Error("pod disruption budget does not keep a pod available")
	}
	np := doc(t, "k8s/networkpolicy.yaml")
	if got := at(t, np, "spec", "policyTypes").([]any); len(got) != 2 {
		t.Errorf("policy types = %v; both directions must be restricted", got)
	}
}

var envRef = regexp.MustCompile(`\$\{env:([A-Z][A-Z0-9_]*)\}`)

func referencedVariables(t *testing.T) []string {
	t.Helper()
	set := map[string]bool{}
	for _, line := range strings.Split(string(readFile(t, exampleDir+"/conduit.yaml")), "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		for _, m := range envRef.FindAllStringSubmatch(line, -1) {
			set[m[1]] = true
		}
	}
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Every variable the example configuration needs is documented in
// .env.example and has a key in the Secret template.
func TestEnvironmentIsDocumented(t *testing.T) {
	vars := referencedVariables(t)
	if len(vars) < 10 {
		t.Fatalf("found only %d variables in the example configuration: %v", len(vars), vars)
	}
	envFile := string(readFile(t, "../.env.example"))
	secret := doc(t, "k8s/secret.template.yaml")
	keys := at(t, secret, "stringData").(map[string]any)
	for _, v := range vars {
		if !regexp.MustCompile(`(?m)^` + v + `=`).MatchString(envFile) {
			t.Errorf(".env.example does not set %s", v)
		}
		val, ok := keys[v]
		if !ok {
			t.Errorf("secret.template.yaml has no key %s", v)
		} else if val != "" {
			t.Errorf("secret.template.yaml carries a value for %s", v)
		}
	}
	for k := range keys {
		if !slices.Contains(vars, k) {
			t.Errorf("secret.template.yaml has the key %s that the configuration does not reference", k)
		}
	}
	// Compose variables.
	compose := string(readFile(t, "docker-compose.yml"))
	for _, m := range regexp.MustCompile(`\$\{([A-Z][A-Z0-9_]*)[:}?-]`).FindAllStringSubmatch(compose, -1) {
		if !regexp.MustCompile(`(?m)^#?\s*` + m[1] + `=`).MatchString(envFile) {
			t.Errorf(".env.example does not document the Compose variable %s", m[1])
		}
	}
}

// .env.example holds placeholders only.
func TestEnvExampleHoldsNoSecrets(t *testing.T) {
	for i, line := range strings.Split(string(readFile(t, "../.env.example")), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, value, ok := strings.Cut(line, "=")
		if !ok {
			t.Errorf("line %d is not NAME=value: %q", i+1, line)
			continue
		}
		if !strings.Contains(value, "CHANGE_ME") {
			t.Errorf("%s has the value %q, which is not a CHANGE_ME placeholder", name, value)
		}
	}
}

func TestCompose(t *testing.T) {
	c := doc(t, "docker-compose.yml")
	svcs := at(t, c, "services").(map[string]any)
	for _, name := range []string{"postgres", "ops-postgres", "conduitd"} {
		if _, ok := svcs[name]; !ok {
			t.Fatalf("service %s is missing", name)
		}
	}
	cmd := strings.Join(toStrings(at(t, svcs, "ops-postgres", "command").([]any)), " ")
	if !strings.Contains(cmd, "wal_level=logical") {
		t.Errorf("ops-postgres command %q does not enable logical decoding", cmd)
	}
	for _, name := range []string{"postgres", "ops-postgres"} {
		at(t, svcs, name, "healthcheck", "test")
		at(t, svcs, name, "volumes")
	}
	conduitd := svcs["conduitd"]
	if got := toStrings(at(t, conduitd, "command").([]any)); !slices.Contains(got, "--migrate") || got[0] != "run" {
		t.Errorf("conduitd command = %v", got)
	}
	vols := toStrings(at(t, conduitd, "volumes").([]any))
	if len(vols) != 1 || !strings.HasSuffix(vols[0], ":/etc/conduit:ro") || !strings.HasPrefix(vols[0], "../examples/agency-onboarding") {
		t.Errorf("conduitd volumes = %v; the example must be mounted read-only", vols)
	}
	if _, err := os.Stat(filepath.Join(".", strings.SplitN(vols[0], ":", 2)[0])); err != nil {
		t.Errorf("mounted directory: %v", err)
	}
	if at(t, conduitd, "read_only") != true {
		t.Error("conduitd root filesystem is writable")
	}
	if at(t, conduitd, "env_file", 0) != "../.env" {
		t.Errorf("env_file = %v", at(t, conduitd, "env_file"))
	}
	// Published ports stay on the loopback interface and inside the project's range.
	for name, s := range svcs {
		ps, ok := s.(map[string]any)["ports"]
		if !ok {
			continue
		}
		for _, p := range ps.([]any) {
			if !strings.HasPrefix(p.(string), "127.0.0.1:183") {
				t.Errorf("%s publishes %v; ports are loopback-only in 18300-18399", name, p)
			}
		}
	}
	// The ops schema mounted into initdb is the example's.
	ops := toStrings(at(t, svcs, "ops-postgres", "volumes").([]any))
	found := false
	for _, v := range ops {
		found = found || strings.HasPrefix(v, "../examples/agency-onboarding/ops-db/schema.sql:/docker-entrypoint-initdb.d/")
	}
	if !found {
		t.Errorf("ops-postgres volumes = %v", ops)
	}
}

func TestDockerfile(t *testing.T) {
	df := string(readFile(t, "Dockerfile"))
	for _, want := range []string{
		"FROM golang:1.27 AS build",
		"CGO_ENABLED=0",
		"-trimpath",
		"FROM gcr.io/distroless/static-debian12:nonroot",
		"EXPOSE 18300 18301",
		`ENTRYPOINT ["/usr/local/bin/conduitd"]`,
		`CMD ["run", "--config", "/etc/conduit/conduit.yaml"]`,
		"conduitctl",
		"internal/version.Version=",
	} {
		if !strings.Contains(df, want) {
			t.Errorf("Dockerfile lacks %q", want)
		}
	}
	if !strings.Contains(string(readFile(t, "Dockerfile.dockerignore")), ".env") {
		t.Error("the build context may contain .env")
	}
}

func TestWorkflow(t *testing.T) {
	w := doc(t, "../.github/workflows/ci.yml")
	jobs := at(t, w, "jobs").(map[string]any)
	if len(jobs) < 2 {
		t.Fatalf("jobs = %v", jobs)
	}
	text := string(readFile(t, "../.github/workflows/ci.yml"))
	for _, want := range []string{
		"make fmt-check vet lint test build",
		"wal_level=logical",
		"go-version-file: go.mod",
		"CONDUIT_TEST_DATABASE_URL",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("ci.yml lacks %q", want)
		}
	}
}

// Files written for this repository must not carry machine-specific paths.
func TestNoLocalPaths(t *testing.T) {
	for _, root := range []string{".", "../examples", "../.github", "../.env.example", "../cmd", "../internal/app"} {
		err := filepath.Walk(root, func(p string, info os.FileInfo, err error) error {
			if err != nil || info.IsDir() {
				return err
			}
			if strings.HasSuffix(p, "_test.go") {
				return nil
			}
			b, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			if bytes.Contains(b, []byte("/Users/")) || bytes.Contains(b, []byte("/home/")) {
				t.Errorf("%s contains a local filesystem path", p)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}
