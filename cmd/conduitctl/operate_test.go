package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/conduitsync/conduit/internal/app"
	"github.com/conduitsync/conduit/internal/capture"
	"github.com/conduitsync/conduit/internal/store"
)

func TestReplayRequestInfersTenantAndAudits(t *testing.T) {
	h := newHarness(t)
	id := h.entity(crmPayload, rk("crm", "companies", "c1"))

	var op operationView
	h.jsonOf(&op, "replay", "--pipeline", pipeline, "--entity", id.String(), "--below-version", "2")
	if op.Kind != "replay" || op.State != "pending" || op.RequestedBy != "tester" {
		t.Fatalf("operation = %+v", op)
	}
	var args app.ReplayArgs
	if err := json.Unmarshal(op.Args, &args); err != nil {
		t.Fatal(err)
	}
	if args.Tenant != tenant || args.Pipeline != pipeline || args.Entity == nil || *args.Entity != id || args.BelowMappingVersion != 2 {
		t.Fatalf("args = %+v", args)
	}
	h.wantAudit("operation.request", op.ID.String())

	if code, _, errs := h.ctl("replay", "--pipeline", "no-such-pipeline"); code != 1 || !strings.Contains(errs, "not defined") {
		t.Fatalf("unknown pipeline: exit %d, %q", code, errs)
	}
	if code, _, _ := h.ctl("replay"); code != 2 {
		t.Fatalf("missing --pipeline exit = %d, want 2", code)
	}
	if code, _, _ := h.ctl("replay", "--pipeline", pipeline, "--tenant", "other"); code != 1 {
		t.Fatalf("unknown tenant exit = %d, want 1", code)
	}
}

// finishOperations plays the part of conduitd: it completes every operation
// requested after the call, with the given state.
func (h *harness) finishOperations(state, errText string, result any) func() {
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			op, err := h.st.ClaimOperation(h.ctx, "fake-conduitd", time.Minute)
			if err != nil || op == nil {
				time.Sleep(20 * time.Millisecond)
				continue
			}
			op.State, op.Error = state, errText
			op.Result, _ = json.Marshal(result)
			if err := h.st.CompleteOperation(h.ctx, op); err != nil {
				return
			}
		}
	}()
	return func() { close(done); wg.Wait() }
}

func TestReconcileWait(t *testing.T) {
	h := newHarness(t)
	stop := h.finishOperations("done", "", app.ReconcileResult{Scanned: 5, Drifted: 1})
	defer stop()

	var op operationView
	h.jsonOf(&op, "reconcile", "--connection", "crm", "--object", "companies", "--wait", "--timeout", "30s")
	var res app.ReconcileResult
	if op.State != "done" || json.Unmarshal(op.Result, &res) != nil || res.Scanned != 5 || res.Drifted != 1 {
		t.Fatalf("operation = %+v", op)
	}
	var args capture.ReconcileArgs
	if err := json.Unmarshal(op.Args, &args); err != nil || args.Tenant != tenant || args.Connection != "crm" || args.ObjectType != "companies" {
		t.Fatalf("args = %+v, %v (the tenant comes from the configuration)", args, err)
	}
	h.wantAudit("operation.request", op.ID.String())

	if code, _, _ := h.ctl("reconcile", "--connection", "crm"); code != 2 {
		t.Fatalf("missing --object exit = %d, want 2", code)
	}
	if code, _, errs := h.ctl("reconcile", "--connection", "nope", "--object", "x"); code != 1 || !strings.Contains(errs, "not in the configuration") {
		t.Fatalf("unknown connection: exit %d, %q", code, errs)
	}
}

func TestReplayWaitReportsFailure(t *testing.T) {
	h := newHarness(t)
	stop := h.finishOperations("failed", "provider unreachable", nil)
	defer stop()
	code, out, _ := h.ctl("replay", "--pipeline", pipeline, "--wait", "--timeout", "30s")
	if code != 1 || !strings.Contains(out, "failed") || !strings.Contains(out, "provider unreachable") {
		t.Fatalf("exit %d, output %q; a failed operation must exit 1 and show its error", code, out)
	}
}

func TestReplayWaitTimesOutWithoutConduitd(t *testing.T) {
	h := newHarness(t)
	code, _, errs := h.ctl("reconcile", "--connection", "crm", "--object", "companies", "--wait", "--timeout", "1ms")
	if code != 1 || !strings.Contains(errs, "still pending") {
		t.Fatalf("exit %d, %q", code, errs)
	}
}

func TestCursorShowAndRewind(t *testing.T) {
	h := newHarness(t)
	k := store.CursorKey{Connection: "crm", Stream: "companies"}
	l, err := h.st.ClaimCursor(h.ctx, k, tenant, "poller-1", 250*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.st.WithIntake(h.ctx, func(tx store.IntakeTx) error { return tx.AdvanceCursor(l, json.RawMessage(`{"after":"100"}`)) }); err != nil {
		t.Fatal(err)
	}

	var cs []cursorView
	h.jsonOf(&cs, "cursor", "show", "--connection", "crm")
	if len(cs) != 1 || cs[0].Stream != "companies" || !strings.Contains(string(cs[0].Position), "100") || cs[0].LeaseOwner != "poller-1" {
		t.Fatalf("cursors = %+v", cs)
	}

	// A running poller holds the cursor: the rewind is refused and says why.
	code, _, errs := h.ctl("cursor", "rewind", "--connection", "crm", "--stream", "companies", "--position", `{"after":"0"}`)
	if code != 1 || !strings.Contains(errs, "held") {
		t.Fatalf("rewind of a held cursor: exit %d, %q", code, errs)
	}
	time.Sleep(300 * time.Millisecond)
	posFile := filepath.Join(t.TempDir(), "pos.json")
	if err := os.WriteFile(posFile, []byte(`{"after":"0"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	h.ok("cursor", "rewind", "--connection", "crm", "--stream", "companies", "--position", "@"+posFile)
	h.wantAudit("cursor.rewind", "crm/companies")
	l2, err := h.st.ClaimCursor(h.ctx, k, tenant, "poller-2", time.Minute)
	if err != nil || string(l2.Position) != `{"after":"0"}` {
		t.Fatalf("cursor after rewind = %+v, %v", l2, err)
	}
	for name, args := range map[string][]string{
		"no position":  {"cursor", "rewind", "--connection", "crm", "--stream", "companies"},
		"bad position": {"cursor", "rewind", "--connection", "crm", "--stream", "companies", "--position", "{"},
		"no stream":    {"cursor", "rewind", "--connection", "crm", "--position", "{}"},
	} {
		if code, _, _ := h.ctl(args...); code != 2 {
			t.Errorf("%s: exit %d, want 2", name, code)
		}
	}
}

func TestMappingValidate(t *testing.T) {
	h := newHarness(t)
	// Offline: nothing but the files is needed, not even the secrets.
	for _, name := range []string{"HUBSPOT_CLIENT_SECRET", "QBO_CLIENT_SECRET", "CLICKUP_API_TOKEN", "OPS_DATABASE_URL", "FORMS_WEBHOOK_SECRET"} {
		t.Setenv(name, "")
	}
	var v validateView
	h.jsonOf(&v, "mapping", "validate")
	if !v.Valid || len(v.Connections) != 5 || len(v.Pipelines) != 1 || len(v.Problems) != 0 {
		t.Fatalf("validate = %+v", v)
	}
	if out := h.ok("mapping", "validate"); !strings.Contains(out, "valid") || !strings.Contains(out, "no provider was contacted") {
		t.Fatalf("text output:\n%s", out)
	}

	// An outbound binding on a connector that cannot write is a violation
	// that only the semantic check finds.
	path := filepath.Join(filepath.Dir(h.config), "pipelines", "client.yaml")
	b, _ := os.ReadFile(path)
	broken := strings.Replace(string(b), "{field: name, path: name, direction: in}", "{field: name, path: name, direction: both}", 1)
	if broken == string(b) {
		t.Fatal("the example no longer has the binding this test alters")
	}
	if err := os.WriteFile(path, []byte(broken), 0o600); err != nil {
		t.Fatal(err)
	}
	code, out, _ := h.ctl("mapping", "validate")
	if code != 1 || !strings.Contains(out, "problem") {
		t.Fatalf("a violating pipeline: exit %d\n%s", code, out)
	}
	h.jsonOf2(t, &v, 1, "mapping", "validate")
	if v.Valid || len(v.Problems) == 0 || !strings.Contains(strings.Join(v.Problems, "\n"), "forms") {
		t.Fatalf("problems = %v", v.Problems)
	}
}

// jsonOf2 is jsonOf for commands expected to exit with a given code.
func (h *harness) jsonOf2(t *testing.T, v any, wantExit int, args ...string) {
	t.Helper()
	code, out, errs := h.ctl(append(args, "--output", "json")...)
	if code != wantExit {
		t.Fatalf("conduitctl %v exited %d, want %d\n%s\n%s", args, code, wantExit, out, errs)
	}
	if err := json.Unmarshal([]byte(out), v); err != nil {
		t.Fatalf("invalid JSON: %v\n%s", err, out)
	}
}

func TestMappingValidateRejectsBadSchemaReference(t *testing.T) {
	h := newHarness(t)
	path := filepath.Join(filepath.Dir(h.config), "pipelines", "client.yaml")
	b, _ := os.ReadFile(path)
	if err := os.WriteFile(path, []byte(strings.Replace(string(b), "entity: client", "entity: nonexistent", 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	var v validateView
	h.jsonOf2(t, &v, 1, "mapping", "validate")
	if v.Valid || len(v.Problems) != 1 || !strings.Contains(v.Problems[0], "nonexistent") {
		t.Fatalf("validate = %+v", v)
	}
}

func TestUsageErrors(t *testing.T) {
	h := newHarness(t)
	for name, args := range map[string][]string{
		"no command":          {},
		"unknown command":     {"frobnicate"},
		"group needs sub":     {"deadletters"},
		"unknown sub":         {"conflicts", "explode"},
		"bad output":          {"status", "--output", "yaml"},
		"unknown flag":        {"status", "--nope"},
		"entity needs target": {"entity", "show"},
		"extra args":          {"status", "extra"},
	} {
		if code, _, errs := h.ctl(args...); code != 2 || errs == "" {
			t.Errorf("%s: exit %d, stderr %q; want 2 with a message", name, code, errs)
		}
	}
	if code, out, _ := h.ctl("help"); code != 0 || !strings.Contains(out, "usage: conduitctl") {
		t.Errorf("help: exit %d", code)
	}
	if code, out, _ := h.ctl("version"); code != 0 || !strings.HasPrefix(out, "conduitctl ") {
		t.Errorf("version: exit %d, %q", code, out)
	}
	// Global flags are accepted after the command as well as before it.
	var out, errb bytes.Buffer
	if code := run(h.ctx, []string{"status", "--config", h.config, "--output", "json"}, strings.NewReader(""), &out, &errb, os.Getenv); code != 0 {
		t.Fatalf("flags after the command: exit %d, %s", code, errb.String())
	}
	var st statusView
	if err := json.Unmarshal(out.Bytes(), &st); err != nil || len(st.Connections) != 5 {
		t.Fatalf("status = %v, %v", st, err)
	}
}
