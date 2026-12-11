package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/conduitsync/conduit/internal/store"
)

const crmPayload = `{"id":"c1","properties":{"name":"Acme Ltd","domain":" ACME.example ","lifecyclestage":"customer","conduit_id":""}}`

func TestStatusAndLag(t *testing.T) {
	h := newHarness(t)
	id := h.entity(crmPayload, rk("crm", "companies", "c1"))
	h.with(id, func(tx store.EntityTx) error {
		return tx.InsertIntent(&store.Intent{ID: uuid.New(), Tenant: tenant, Entity: id, Connection: "books", ObjectType: "Customer",
			Kind: store.IntentCreate, LaneSeq: 1, State: store.IntentFailed, Attempts: 3, LastError: "rejected by provider",
			LastClass: "rejected", NextAttemptAt: time.Now()})
	})
	if err := h.st.Heartbeat(h.ctx, store.NodeInfo{ID: "node-1", Version: "v1", Hostname: "h", StartedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}

	var st statusView
	h.jsonOf(&st, "status")
	var books *connectionView
	for i := range st.Connections {
		if st.Connections[i].ID == "books" {
			books = &st.Connections[i]
		}
	}
	if len(st.Connections) != 5 || books == nil || books.Intents["failed"] != 1 || books.State != "active" {
		t.Fatalf("status = %+v", st)
	}
	if len(st.Nodes) != 1 || st.Nodes[0].ID != "node-1" {
		t.Fatalf("nodes = %+v", st.Nodes)
	}
	text := h.ok("status")
	for _, want := range []string{"CONNECTIONS", "books", "QUEUES", "NODES", "node-1"} {
		if !strings.Contains(text, want) {
			t.Errorf("text status lacks %q:\n%s", want, text)
		}
	}

	var lag lagView
	h.jsonOf(&lag, "lag")
	var found bool
	for _, tl := range lag.Tenants {
		if tl.Tenant == tenant {
			found = true
			if tl.OldestUnapplied == nil || tl.AgeSeconds < 0 {
				t.Fatalf("tenant lag = %+v, want an unapplied event (the seeded one)", tl)
			}
		}
	}
	if !found {
		t.Fatalf("lag lacks the configured tenant: %+v", lag)
	}
	h.ok("lag")
}

func TestEntityShowAndEvents(t *testing.T) {
	h := newHarness(t)
	id := h.entity(crmPayload, rk("crm", "companies", "c1"), rk("ops", "clients", "7"))

	var v entityView
	h.jsonOf(&v, "entity", "show", id.String())
	if v.ID != id || v.Pipeline != pipeline || len(v.Links) != 2 {
		t.Fatalf("entity = %+v", v)
	}
	var byRecord entityView
	h.jsonOf(&byRecord, "entity", "show", "--record", "ops/clients/7")
	if byRecord.ID != id {
		t.Fatalf("entity by record = %s, want %s", byRecord.ID, id)
	}
	if out := h.ok("entity", "show", id.String()); !strings.Contains(out, "crm/companies/c1") {
		t.Fatalf("text output lacks the link:\n%s", out)
	}

	var evs []eventView
	h.jsonOf(&evs, "entity", "events", id.String())
	if len(evs) != 1 || evs[0].Kind != "observed" || !strings.Contains(string(evs[0].Payload), "Acme Ltd") {
		t.Fatalf("events = %+v", evs)
	}
	h.jsonOf(&evs, "entity", "events", id.String(), "--after", "1")
	if len(evs) != 0 {
		t.Fatalf("events after 1 = %+v", evs)
	}
	// Flags may precede or follow positionals.
	h.ok("entity", "events", "--limit", "5", id.String())

	if code, _, errs := h.ctl("entity", "show", uuid.NewString()); code != 1 || errs == "" {
		t.Fatalf("unknown entity: exit %d, stderr %q", code, errs)
	}
}

func TestDeadLettersRequeue(t *testing.T) {
	h := newHarness(t)
	id := h.entity(crmPayload, rk("crm", "companies", "c1"))
	intent := &store.Intent{ID: uuid.New(), Tenant: tenant, Entity: id, Connection: "books", ObjectType: "Customer",
		Kind: store.IntentCreate, LaneSeq: 1, State: store.IntentFailed, Attempts: 8, LastClass: "rejected", NextAttemptAt: time.Now()}
	dl := &store.DeadLetter{Tenant: tenant, Kind: store.DeadIntent, Ref: intent.ID.String(), Entity: &id, Connection: "books", Message: "HTTP 400: duplicate name"}
	h.with(id, func(tx store.EntityTx) error {
		if err := tx.InsertIntent(intent); err != nil {
			return err
		}
		return tx.DeadLetter(dl)
	})

	var list []deadLetterView
	h.jsonOf(&list, "deadletters", "list")
	if len(list) != 1 || list[0].Kind != "intent" || list[0].Connection != "books" || !strings.Contains(list[0].Message, "duplicate") {
		t.Fatalf("dead letters = %+v", list)
	}
	h.jsonOf(&list, "deadletters", "list", "--kind", "fetch")
	if len(list) != 0 {
		t.Fatalf("kind filter returned %+v", list)
	}
	if code, _, _ := h.ctl("deadletters", "list", "--kind", "bogus"); code != 2 {
		t.Fatalf("invalid kind exit = %d, want 2", code)
	}

	h.ok("deadletters", "requeue", list0(t, h).ID.String())
	h.wantAudit("deadletter.requeue", list0(t, h).ID.String())
	h.jsonOf(&list, "deadletters", "list")
	if len(list) != 0 {
		t.Fatalf("requeued item is still listed: %+v", list)
	}
	h.jsonOf(&list, "deadletters", "list", "--all")
	if len(list) != 1 || list[0].RequeuedBy != "tester" {
		t.Fatalf("--all = %+v", list)
	}
	snap, err := h.st.Entity(h.ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Intents) != 1 || snap.Intents[0].State != store.IntentPlanned || snap.Intents[0].Attempts != 0 {
		t.Fatalf("intent after requeue = %+v", snap.Intents)
	}
	if code, _, _ := h.ctl("deadletters", "requeue", "not-a-uuid"); code != 2 {
		t.Fatalf("bad id exit = %d, want 2", code)
	}
	if code, _, _ := h.ctl("deadletters", "requeue", uuid.NewString()); code != 1 {
		t.Fatalf("unknown id exit = %d, want 1", code)
	}
}

// list0 returns the first dead letter including requeued ones.
func list0(t *testing.T, h *harness) deadLetterView {
	t.Helper()
	var l []deadLetterView
	h.jsonOf(&l, "deadletters", "list", "--all")
	if len(l) == 0 {
		t.Fatal("no dead letters")
	}
	return l[0]
}

func TestConflictsResolve(t *testing.T) {
	h := newHarness(t)
	id := h.entity(crmPayload, rk("crm", "companies", "c1"))
	cf := &store.Conflict{ID: uuid.New(), Tenant: tenant, Entity: id, Field: "domain", State: store.ConflictOpen,
		Base: json.RawMessage(`"acme.example"`), OpenedAt: time.Now(),
		Candidates: []store.ConflictCandidate{
			{Source: "crm", Value: json.RawMessage(`"acme.example"`), Version: 3, ModifiedAt: time.Now()},
			{Source: "ops", Value: json.RawMessage(`"acme.test"`), Version: 2, ModifiedAt: time.Now()}}}
	h.with(id, func(tx store.EntityTx) error { return tx.SaveConflict(cf) })

	var list []conflictView
	h.jsonOf(&list, "conflicts", "list", "--pipeline", pipeline)
	if len(list) != 1 || list[0].Field != "domain" || len(list[0].Candidates) != 2 {
		t.Fatalf("conflicts = %+v", list)
	}
	for name, args := range map[string][]string{
		"neither":  {"conflicts", "resolve", cf.ID.String()},
		"both":     {"conflicts", "resolve", cf.ID.String(), "--take", "crm", "--value", `"x"`},
		"bad json": {"conflicts", "resolve", cf.ID.String(), "--value", `{bad`},
	} {
		if code, _, _ := h.ctl(args...); code != 2 {
			t.Errorf("%s: exit %d, want 2", name, code)
		}
	}
	if code, _, errs := h.ctl("conflicts", "resolve", cf.ID.String(), "--take", "tasks"); code != 1 {
		t.Fatalf("taking from a non-candidate: exit %d (%s), want 1", code, errs)
	}
	h.ok("conflicts", "resolve", cf.ID.String(), "--take", "ops")
	h.wantAudit("conflict.resolve", cf.ID.String())
	evs, err := h.st.Events(h.ctx, id, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	last := evs[len(evs)-1]
	if last.Kind != store.EventResolution || !strings.Contains(string(last.Payload), `"take_from":"ops"`) || !strings.Contains(string(last.Payload), `"by":"tester"`) {
		t.Fatalf("resolution event = %+v %s", last, last.Payload)
	}
}

func TestUnmatchedLink(t *testing.T) {
	h := newHarness(t)
	id := h.entity(crmPayload, rk("crm", "companies", "c1"))
	key := rk("books", "Customer", "55")
	err := h.st.WithIntake(h.ctx, func(tx store.IntakeTx) error {
		return tx.RecordUnmatched(&store.Unmatched{Key: key, Tenant: tenant, Pipeline: pipeline, Reason: store.UnmatchedNoOrigin,
			Detail: "no match", Version: 4, Payload: json.RawMessage(`{"Id":"55","DisplayName":"Acme Ltd"}`), ObservedAt: time.Now()})
	})
	if err != nil {
		t.Fatal(err)
	}
	var list []unmatchedView
	h.jsonOf(&list, "unmatched", "list", "--connection", "books")
	if len(list) != 1 || list[0].ExternalID != "55" || list[0].Reason != "no_origin" {
		t.Fatalf("unmatched = %+v", list)
	}
	h.ok("unmatched", "link", "books/Customer/55", "--entity", id.String())
	h.wantAudit("unmatched.link", "books/Customer/55")
	h.jsonOf(&list, "unmatched", "list")
	if len(list) != 0 {
		t.Fatalf("linked record is still unmatched: %+v", list)
	}
	snap, err := h.st.EntityByRecord(h.ctx, key)
	if err != nil || snap.Entity.ID != id {
		t.Fatalf("record resolves to %v, %v; want %s", snap, err, id)
	}
	if code, _, _ := h.ctl("unmatched", "link", "no-slashes"); code != 2 {
		t.Fatalf("malformed record exit = %d, want 2", code)
	}
}

// A recorded reauth_required tells the operator to authorize only an OAuth
// connection of this configuration. For a connection that uses a static
// token here, or one that is not configured, the state is left over from an
// earlier configuration: status says so and prints no OAuth command (which
// would be refused) and no "paused" claim (nothing is paused).
func TestStatusExplainsReauthRequiredByConfiguration(t *testing.T) {
	h := newHarness(t)
	if err := h.st.UpsertConnections(h.ctx, []store.ConnectionInfo{{ID: "old", Tenant: tenant, Kind: "hubspot"}}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"books", "tasks", "old"} {
		if err := h.st.SetConnectionState(h.ctx, id, store.ConnectionReauthRequired, "no credential stored"); err != nil {
			t.Fatal(err)
		}
	}
	var st statusView
	h.jsonOf(&st, "status")
	views := map[string]connectionView{}
	for _, cv := range st.Connections {
		views[cv.ID] = cv
	}
	if v := views["books"]; !strings.Contains(v.Action, "conduitctl auth url --connection books") || v.Note != "" {
		t.Fatalf("books (oauth2): %+v", v)
	}
	if v := views["tasks"]; v.Action != "" || !strings.Contains(v.Note, "auth.type token") || !strings.Contains(v.Note, "not paused") {
		t.Fatalf("tasks (token): %+v", v)
	}
	if v := views["old"]; v.Action != "" || !strings.Contains(v.Note, "not in this configuration") {
		t.Fatalf("old (not configured): %+v", v)
	}
	text := h.ok("status")
	if !strings.Contains(text, "books: polling, fetches, writes and reconciliation are paused") {
		t.Errorf("text status lacks the books action:\n%s", text)
	}
	for _, bad := range []string{"tasks: polling", "auth url --connection tasks", "old: polling", "auth url --connection old"} {
		if strings.Contains(text, bad) {
			t.Errorf("text status contains %q:\n%s", bad, text)
		}
	}
}
