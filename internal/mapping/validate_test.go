package mapping

import (
	"strings"
	"testing"

	"github.com/conduitsync/conduit/internal/canon"
	"github.com/conduitsync/conduit/internal/connector"
)

func validCaps() map[string]connector.Capabilities {
	return map[string]connector.Capabilities{
		"crm":   {Fetch: true, Poll: true, Webhooks: true, Write: true, Lookup: true, Create: connector.CreateUpsert, IdentityMarker: true},
		"books": {Fetch: true, Poll: true, Write: true, Lookup: true, Create: connector.CreateRequestID, DeleteActions: []string{"deactivate"}},
		"tasks": {Fetch: true, Poll: true, Write: true, Lookup: true, Create: connector.CreateLookup, IdentityMarker: true, DeleteActions: []string{"archive", "delete"}},
	}
}

var testKinds = map[string]string{"crm": "hubspot", "books": "qbo", "tasks": "clickup"}

func testSet(t *testing.T, edit func(string) string) *Set {
	t.Helper()
	s, err := canon.ParseSchema([]byte(testSchema))
	if err != nil {
		t.Fatal(err)
	}
	doc := testPipeline
	if edit != nil {
		doc = edit(doc)
	}
	p, err := CompilePipeline(s, []byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	set, err := NewSet(s, []*Pipeline{p})
	if err != nil {
		t.Fatal(err)
	}
	return set
}

func TestValidateCapabilities(t *testing.T) {
	if errs := ValidateCapabilities(testSet(t, nil), validCaps(), testKinds); len(errs) != 0 {
		t.Fatalf("valid configuration rejected: %v", errs)
	}
	cases := []struct {
		name   string
		edit   func(string) string
		caps   func(map[string]connector.Capabilities)
		member string
		rule   string
	}{
		{name: "missing connection", caps: func(c map[string]connector.Capabilities) { delete(c, "tasks") },
			member: "tasks/task", rule: "connection"},
		{name: "outbound without write", caps: func(c map[string]connector.Capabilities) { x := c["crm"]; x.Write = false; c["crm"] = x },
			member: "crm/companies", rule: "outbound-requires-write"},
		{name: "create without mechanism", caps: func(c map[string]connector.Capabilities) { x := c["books"]; x.Create = ""; c["books"] = x },
			member: "books/Customer", rule: "create-requires-create"},
		{name: "create without lookup", caps: func(c map[string]connector.Capabilities) { x := c["tasks"]; x.Lookup = false; c["tasks"] = x },
			member: "tasks/task", rule: "create-requires-lookup"},
		{name: "upsert without identity", caps: func(c map[string]connector.Capabilities) {
			x := c["books"]
			x.Create = connector.CreateUpsert
			c["books"] = x
		},
			member: "books/Customer", rule: "upsert-requires-identity"},
		{name: "create without lookup key",
			edit:   func(s string) string { return strings.Replace(s, "    match: [{key: name, field: name}]\n", "", 1) },
			member: "books/Customer", rule: "create-requires-lookup-key"},
		{name: "create without marker needs fetch", caps: func(c map[string]connector.Capabilities) { x := c["books"]; x.Fetch = false; c["books"] = x },
			member: "books/Customer", rule: "create-without-marker-requires-fetch"},
		{name: "identity without marker", caps: func(c map[string]connector.Capabilities) { x := c["crm"]; x.IdentityMarker = false; c["crm"] = x },
			member: "crm/companies", rule: "identity-requires-marker"},
		{name: "unsupported delete action", caps: func(c map[string]connector.Capabilities) {
			x := c["books"]
			x.DeleteActions = []string{"delete"}
			c["books"] = x
		},
			member: "books/Customer", rule: "delete-action-supported"},
		{name: "origin without capture", caps: func(c map[string]connector.Capabilities) {
			x := c["crm"]
			x.Poll, x.Webhooks = false, false
			c["crm"] = x
		}, member: "crm/companies", rule: "origin-requires-capture"},
		{name: "authoritative system without inbound binding",
			edit: func(s string) string {
				return strings.Replace(s, "name: {conflict: authoritative, system: crm}", "name: {conflict: authoritative, system: tasks}", 1)
			}, member: "tasks", rule: "authoritative-requires-inbound"},
		{name: "default authoritative policy",
			edit: func(s string) string {
				return strings.Replace(s, "version: 1\n", "version: 1\ndefault_policy: {conflict: authoritative, system: crm}\n", 1)
			}, member: "crm", rule: "authoritative-requires-inbound"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			caps := validCaps()
			if tc.caps != nil {
				tc.caps(caps)
			}
			errs := ValidateCapabilities(testSet(t, tc.edit), caps, testKinds)
			if len(errs) == 0 {
				t.Fatal("no error")
			}
			want := "pipeline example-tenant/client-onboarding member " + tc.member + ": " + tc.rule + ":"
			found := false
			for _, e := range errs {
				if strings.Contains(e.Error(), want) {
					found = true
				}
			}
			if !found {
				t.Fatalf("want an error containing %q, got %v", want, errs)
			}
		})
	}
}

func TestValidateMatchKeyInbound(t *testing.T) {
	// The compiler already rejects non-inbound match keys; a programmatic
	// pipeline is still checked.
	set := testSet(t, nil)
	m := set.Pipelines[0].Members[1]
	m.Match = append(m.Match, MatchRule{Key: "balance_key", Field: "active"})
	m.Bindings[2].Direction = DirOut
	errs := ValidateCapabilities(set, validCaps(), testKinds)
	if len(errs) != 1 || !strings.Contains(errs[0].Error(), "match-key-inbound") {
		t.Fatalf("errors %v", errs)
	}
}
