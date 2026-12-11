package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/conduitsync/conduit/internal/store"
)

// deploy records the pipeline files as they are now, as conduitd does at start.
func (h *harness) deploy() {
	h.t.Helper()
	b, err := os.ReadFile(filepath.Join(filepath.Dir(h.config), "pipelines", "client.yaml"))
	if err != nil {
		h.t.Fatal(err)
	}
	// The digest is what the compiler computes; reading it back through
	// validate keeps the test independent of how it is derived.
	var v validateView
	h.jsonOf(&v, "mapping", "validate")
	if len(v.Pipelines) != 1 {
		h.t.Fatalf("validate = %+v", v)
	}
	if err := h.st.RecordMapping(h.ctx, store.MappingVersion{Tenant: tenant, Pipeline: pipeline, Version: v.Pipelines[0].Version,
		Digest: v.Pipelines[0].Digest, Document: b}); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) editPipeline(from, to string) {
	h.t.Helper()
	path := filepath.Join(filepath.Dir(h.config), "pipelines", "client.yaml")
	b, _ := os.ReadFile(path)
	if !strings.Contains(string(b), from) {
		h.t.Fatalf("the example pipeline lacks %q", from)
	}
	if err := os.WriteFile(path, []byte(strings.Replace(string(b), from, to, 1)), 0o600); err != nil {
		h.t.Fatal(err)
	}
}

func TestMappingDiffPreviewsTheChange(t *testing.T) {
	h := newHarness(t)
	id := h.entity(crmPayload, rk("crm", "companies", "c1"))
	h.deploy()

	// Nothing changed since the deployment.
	var d diffView
	h.jsonOf(&d, "mapping", "diff", "--pipeline", pipeline)
	if d.Changed || d.Deployed == nil || d.Deployed.Version != 1 || d.Preview != nil {
		t.Fatalf("unchanged diff = %+v", d)
	}
	if out := h.ok("mapping", "diff", "--pipeline", pipeline); !strings.Contains(out, "no changes") {
		t.Fatalf("text:\n%s", out)
	}

	// Same version, different content: refused with an instruction.
	h.editPipeline("transform: [trim, lower]}\n      - field: stage", "transform: [trim]}\n      - field: stage")
	d = diffView{}
	h.jsonOf2(t, &d, 1, "mapping", "diff", "--pipeline", pipeline)
	if !d.Changed || !strings.Contains(d.VersionProblem, "raise `version`") {
		t.Fatalf("diff without version bump = %+v", d)
	}

	// With the version raised, the findings and the preview are reported.
	h.editPipeline("version: 1\n", "version: 2\n")
	d = diffView{}
	h.jsonOf(&d, "mapping", "diff", "--pipeline", pipeline, "--sample", "5")
	if !d.Changed || d.VersionProblem != "" || d.Files.Version != 2 || d.Deployed.Version != 1 {
		t.Fatalf("diff = %+v", d)
	}
	if len(d.Findings) == 0 || d.MostSevere == "" {
		t.Fatalf("findings = %+v, want the transform change classified", d.Findings)
	}
	if d.Preview == nil || d.Preview.Sampled != 1 || len(d.Preview.Errors) != 0 {
		t.Fatalf("preview = %+v", d.Preview)
	}
	if d.Preview.FieldChanges["domain"] != 1 {
		t.Errorf("preview field changes = %v; dropping `lower` changes the derived domain of the sampled entity", d.Preview.FieldChanges)
	}
	// The preview writes nothing.
	snap, err := h.st.Entity(h.ctx, id)
	if err != nil || snap.Entity.AppliedSeq != 0 || len(snap.Entity.Fields) != 0 {
		t.Fatalf("the entity changed during the preview: %+v, %v", snap, err)
	}
	if evs, _ := h.st.Events(h.ctx, id, 0, 10); len(evs) != 1 {
		t.Fatalf("the preview appended events: %d", len(evs))
	}
	out := h.ok("mapping", "diff", "--pipeline", pipeline)
	for _, want := range []string{"deployed: version 1", "CHANGES", "PREVIEW", "nothing written"} {
		if !strings.Contains(out, want) {
			t.Errorf("text lacks %q:\n%s", want, out)
		}
	}
}

func TestMappingDiffBeforeFirstDeployment(t *testing.T) {
	h := newHarness(t)
	var d diffView
	h.jsonOf(&d, "mapping", "diff", "--pipeline", pipeline)
	if d.Deployed != nil || d.Files.Version != 1 {
		t.Fatalf("diff = %+v", d)
	}
	if out := h.ok("mapping", "diff", "--pipeline", pipeline); !strings.Contains(out, "deployed: none") {
		t.Fatalf("text:\n%s", out)
	}
	if code, _, _ := h.ctl("mapping", "diff"); code != 2 {
		t.Fatalf("missing --pipeline exit = %d, want 2", code)
	}
}
