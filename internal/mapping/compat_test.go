package mapping

import (
	"strings"
	"testing"

	"github.com/conduitsync/conduit/internal/canon"
)

func compileEdited(t *testing.T, edit func(string) string) *Pipeline {
	t.Helper()
	return testSet(t, edit).Pipelines[0]
}

func bump(s string) string { return strings.Replace(s, "version: 1\n", "version: 2\n", 1) }

func findingAt(fs []Finding, path string) *Finding {
	for i := range fs {
		if fs[i].Path == path {
			return &fs[i]
		}
	}
	return nil
}

func TestCheckCompatibility(t *testing.T) {
	old := compileEdited(t, nil)
	if fs := CheckCompatibility(old, compileEdited(t, nil)); len(fs) != 0 {
		t.Fatalf("identical documents: %v", fs)
	}
	if fs := CheckCompatibility(nil, old); fs != nil {
		t.Fatalf("first deployment: %v", fs)
	}
	cases := []struct {
		name string
		edit func(string) string
		path string
		sev  Severity
	}{
		{"version not increased", func(s string) string {
			return strings.Replace(s, "op: eq, value: customer}\n    identity", "op: ne, value: lead}\n    identity", 1)
		},
			"version", SeverityBreaking},
		{"member removed", func(s string) string { return bump(s[:strings.Index(s, "  - connection: tasks")]) },
			"members[tasks/task]", SeverityBreaking},
		{"identity changed", func(s string) string {
			return bump(strings.Replace(s, "identity: {path: properties.conduit_id}", "identity: {path: properties.cid}", 1))
		}, "members[crm/companies].identity", SeverityBreaking},
		{"identity removed", func(s string) string {
			return bump(strings.Replace(s, "    identity: {path: properties.conduit_id}\n", "", 1))
		}, "members[crm/companies].identity", SeverityBreaking},
		{"match key renamed", func(s string) string {
			return bump(strings.Replace(s, "match: [{key: domain, field: domain}]", "match: [{key: web, field: domain}]", 1))
		}, "members[crm/companies].match[domain]", SeverityBreaking},
		{"match key re-pointed", func(s string) string {
			return bump(strings.Replace(s, "match: [{key: name, field: name}]", "match: [{key: name, field: active}]", 1))
		}, "members[books/Customer].match[name]", SeverityBreaking},
		{"match key added", func(s string) string {
			return bump(strings.Replace(s, "match: [{key: domain, field: domain}]", "match: [{key: domain, field: domain}, {key: cname, field: name}]", 1))
		}, "members[crm/companies].match[cname]", SeverityReplay},
		{"inbound transform changed", func(s string) string {
			return bump(strings.Replace(s, "transform: [trim, lower]", "transform: [trim]", 1))
		}, "members[crm/companies].fields[domain]", SeverityReplay},
		{"inbound path changed", func(s string) string {
			return bump(strings.Replace(s, "{field: name, path: DisplayName}", "{field: name, path: FullyQualifiedName}", 1))
		}, "members[books/Customer].fields[name]", SeverityReplay},
		{"inbound binding added", func(s string) string {
			return bump(strings.Replace(s, "      - {field: active, path: Active}", "      - {field: active, path: Active}\n      - {field: domain, path: WebAddr}", 1))
		}, "members[books/Customer].fields[domain]", SeverityReplay},
		{"direction becomes inbound", func(s string) string {
			return bump(strings.Replace(s, "{field: name, path: name, direction: out}", "{field: name, path: name}", 1))
		}, "members[tasks/task].fields[name]", SeverityReplay},
		{"default value changed", func(s string) string {
			return bump(strings.Replace(s, "transform: [epoch_ms]}", "transform: [epoch_ms, {default: 0}]}", 1))
		}, "members[crm/companies].fields[onboarded_at]", SeverityReplay},
		{"outbound-only scale change", func(s string) string {
			return bump(strings.Replace(s, "transform: [{scale: 2}]", "transform: [{scale: 3}]", 1))
		}, "members[tasks/task].fields[balance]", SeveritySafe},
		{"policy change", func(s string) string {
			return bump(strings.Replace(s, "domain: {conflict: last_writer}", "domain: {conflict: manual}", 1))
		}, "policies[domain]", SeveritySafe},
		{"filter change", func(s string) string {
			return bump(strings.Replace(s, "filter: {field: stage, op: eq, value: customer}", "filter: {field: stage, op: ne, value: lead}", 1))
		}, "members[crm/companies].filter", SeveritySafe},
		{"member added with create", func(s string) string {
			return bump(s + "  - connection: ops\n    object: clients\n    create: {}\n    fields:\n      - {field: name, path: name}\n")
		}, "members[ops/clients]", SeverityReplay},
		{"member added without create", func(s string) string {
			return bump(s + "  - connection: ops\n    object: clients\n    fields:\n      - {field: name, path: name}\n")
		}, "members[ops/clients]", SeveritySafe},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fs := CheckCompatibility(old, compileEdited(t, tc.edit))
			f := findingAt(fs, tc.path)
			if f == nil || f.Severity != tc.sev {
				t.Fatalf("want %s at %s, got %v", tc.sev, tc.path, fs)
			}
			if tc.path != "version" {
				if v := findingAt(fs, "version"); v != nil {
					t.Fatalf("unexpected version finding %v", v)
				}
			}
		})
	}
}

func TestCheckCompatibilityKindMismatch(t *testing.T) {
	old := compileEdited(t, nil)
	s, err := canon.ParseSchema([]byte(strings.Replace(testSchema, "balance: {type: decimal}", "balance: {type: int}", 1)))
	if err != nil {
		t.Fatal(err)
	}
	p, err := CompilePipeline(s, []byte(bump(testPipeline)))
	if err != nil {
		t.Fatal(err)
	}
	fs := CheckCompatibility(old, p)
	if f := findingAt(fs, "members[books/Customer].fields[balance]"); f == nil || f.Severity != SeverityBreaking {
		t.Fatalf("kind change: %v", fs)
	}
	if MostSevere(fs) != SeverityBreaking {
		t.Fatalf("most severe %s", MostSevere(fs))
	}
}

func TestCheckSchemaCompatibility(t *testing.T) {
	base := `
apiVersion: conduit/v1
kind: CanonicalSchema
version: %s
entities:
  client:
    fields:
%s`
	parse := func(version, fields string) *canon.Schema {
		t.Helper()
		doc := strings.Replace(strings.Replace(base, "%s", version, 1), "%s", fields, 1)
		s, err := canon.ParseSchema([]byte(doc))
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	old := parse("1", "      name:  {type: string}\n      stage: {type: string, enum: [lead, customer]}\n      area:  {type: string}\n      tier:  {type: string}\n")
	if fs := CheckSchemaCompatibility(old, old); len(fs) != 0 {
		t.Fatalf("identical schemas: %v", fs)
	}
	cases := []struct {
		name, version, fields, path string
		sev                         Severity
	}{
		{"kind change", "2", "      name:  {type: int}\n      stage: {type: string, enum: [lead, customer]}\n      area:  {type: string}\n      tier:  {type: string}\n",
			"entities[client].fields[name]", SeverityBreaking},
		{"enum narrowed", "2", "      name:  {type: string}\n      stage: {type: string, enum: [lead]}\n      area:  {type: string}\n      tier:  {type: string}\n",
			"entities[client].fields[stage]", SeverityBreaking},
		{"enum introduced", "2", "      name:  {type: string}\n      stage: {type: string, enum: [lead, customer]}\n      area:  {type: string}\n      tier:  {type: string, enum: [gold]}\n",
			"entities[client].fields[tier]", SeverityBreaking},
		{"enum widened", "2", "      name:  {type: string}\n      stage: {type: string, enum: [lead, customer, churned]}\n      area:  {type: string}\n      tier:  {type: string}\n",
			"entities[client].fields[stage]", SeveritySafe},
		{"rename", "2", "      name:  {type: string}\n      stage: {type: string, enum: [lead, customer]}\n      region: {type: string, renamed_from: [area]}\n      tier:  {type: string}\n",
			"entities[client].fields[area]", SeveritySafe},
		{"rename with kind change", "2", "      name:  {type: string}\n      stage: {type: string, enum: [lead, customer]}\n      region: {type: int, renamed_from: [area]}\n      tier:  {type: string}\n",
			"entities[client].fields[region]", SeverityBreaking},
		{"field removed", "2", "      name:  {type: string}\n      stage: {type: string, enum: [lead, customer]}\n      area:  {type: string}\n",
			"entities[client].fields[tier]", SeveritySafe},
		{"field added", "2", "      name:  {type: string}\n      stage: {type: string, enum: [lead, customer]}\n      area:  {type: string}\n      tier:  {type: string}\n      seats: {type: int, default: 1}\n",
			"entities[client].fields[seats]", SeveritySafe},
		{"version not increased", "1", "      name:  {type: string}\n      stage: {type: string, enum: [lead, customer]}\n      area:  {type: string}\n      tier:  {type: string}\n      seats: {type: int}\n",
			"version", SeverityBreaking},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fs := CheckSchemaCompatibility(old, parse(tc.version, tc.fields))
			f := findingAt(fs, tc.path)
			if f == nil || f.Severity != tc.sev {
				t.Fatalf("want %s at %s, got %v", tc.sev, tc.path, fs)
			}
		})
	}
	removedType := &canon.Schema{Version: 2, Types: map[string]*canon.EntityType{}}
	if fs := CheckSchemaCompatibility(old, removedType); MostSevere(fs) != SeverityBreaking {
		t.Fatalf("type removal: %v", fs)
	}
}
