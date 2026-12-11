package mapping

import (
	"encoding/json"
	"testing"

	"github.com/conduitsync/conduit/internal/canon"
)

const testSchema = `
apiVersion: conduit/v1
kind: CanonicalSchema
version: 1
entities:
  client:
    fields:
      name: {type: string, required: true}
      domain: {type: string}
      stage: {type: string, enum: [lead, customer]}
      balance: {type: decimal}
      active: {type: bool}
      onboarded_at: {type: timestamp}
`

const testPipeline = `
apiVersion: conduit/v1
kind: Pipeline
name: client-onboarding
tenant: example-tenant
version: 1
entity: client
policies:
  name: {conflict: authoritative, system: crm}
  domain: {conflict: last_writer}
members:
  - connection: crm
    object: companies
    origin: true
    filter: {field: stage, op: eq, value: customer}
    identity: {path: properties.conduit_id}
    match: [{key: domain, field: domain}]
    fields:
      - {field: name, path: properties.name}
      - {field: domain, path: properties.domain, transform: [trim, lower]}
      - {field: stage, path: properties.lifecyclestage, direction: in, transform: [{map: {customer: customer, lead: lead, opportunity: lead}, reverse: {lead: lead, customer: customer}}]}
      - {field: active, path: properties.is_active, native: string, transform: [bool_string]}
      - {field: onboarded_at, path: properties.onboarded, transform: [epoch_ms]}
  - connection: books
    object: Customer
    create: {when: {field: stage, op: eq, value: customer}}
    delete_action: deactivate
    match: [{key: name, field: name}]
    fields:
      - {field: name, path: DisplayName}
      - {field: balance, path: Balance, direction: in}
      - {field: active, path: Active}
  - connection: tasks
    object: task
    scope: {list_id: "901"}
    create: {}
    identity: {path: "custom_fields[id=0a52-c486].value"}
    fields:
      - {field: name, path: name, direction: out}
      - {field: balance, path: "custom_fields[id=77aa].value", direction: out, transform: [{scale: 2}]}
`

func compileTest(t *testing.T) *Pipeline {
	t.Helper()
	s, err := canon.ParseSchema([]byte(testSchema))
	if err != nil {
		t.Fatal(err)
	}
	p, err := CompilePipeline(s, []byte(testPipeline))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestCompileAndProject(t *testing.T) {
	p := compileTest(t)
	crm, ok := p.Member("crm", "companies")
	if !ok || !crm.Origin || crm.Identity == nil {
		t.Fatalf("crm member: %+v", crm)
	}
	doc, err := DecodeDocument([]byte(`{"id":"51","properties":{"name":"Acme","domain":"  ACME.example ","lifecyclestage":"opportunity","is_active":"true","onboarded":"1767225600000"}}`))
	if err != nil {
		t.Fatal(err)
	}
	f, errs := crm.Inbound(doc)
	if len(errs) != 0 {
		t.Fatalf("errors: %v", errs[0])
	}
	if f.Get("domain").Str() != "acme.example" || f.Get("stage").Str() != "lead" || !f.Get("active").BoolValue() {
		t.Fatalf("projection: %v", f)
	}
	if f.Get("onboarded_at").Time().UnixMilli() != 1767225600000 {
		t.Fatalf("timestamp: %v", f.Get("onboarded_at"))
	}
	if crm.Filter.Eval(f) {
		t.Fatal("filter should reject stage=lead")
	}
	b, _ := crm.Binding("active")
	out, err := b.Codec.Outbound(canon.Bool(false))
	if err != nil || out != "false" {
		t.Fatalf("outbound bool_string = %#v, %v", out, err)
	}
	tasks, _ := p.Member("tasks", "task")
	bb, _ := tasks.Binding("balance")
	n, err := bb.Codec.Outbound(canon.MustDecimal("12.5"))
	if err != nil {
		t.Fatal(err)
	}
	if n.(json.Number).String() != "0.125" {
		t.Fatalf("scale outbound = %v", n)
	}
	keys := p.PipelineMatchKeys(f)
	if len(keys) != 2 || keys[0].Key != "domain" || keys[0].Value != `"acme.example"` || keys[1].Key != "name" {
		t.Fatalf("match keys: %+v", keys)
	}
}

func TestStructuralErrors(t *testing.T) {
	s, _ := canon.ParseSchema([]byte(testSchema))
	bad := []string{
		`apiVersion: conduit/v1
kind: Pipeline
name: x
tenant: t
version: 1
entity: client
members:
  - {connection: a, object: o, fields: [{field: nope, path: x}]}`,
		`apiVersion: conduit/v1
kind: Pipeline
name: x
tenant: t
version: 1
entity: client
policies: {name: {conflict: authoritative, system: other}}
members:
  - {connection: a, object: o, fields: [{field: name, path: x}]}`,
		`apiVersion: conduit/v1
kind: Pipeline
name: x
tenant: t
version: 1
entity: client
members:
  - {connection: a, object: o, fields: [{field: stage, path: s, transform: [{map: {a: lead, b: lead}}]}]}`,
		`apiVersion: conduit/v1
kind: Pipeline
name: x
tenant: t
version: 1
entity: client
members:
  - {connection: a, object: o, match: [{key: k, field: name}], fields: [{field: name, path: n, direction: out}]}`,
	}
	for i, d := range bad {
		if _, err := CompilePipeline(s, []byte(d)); err == nil {
			t.Errorf("case %d: expected error", i)
		}
	}
}

func TestPathGetSet(t *testing.T) {
	doc := map[string]any{}
	p := MustParsePath("custom_fields[id=a.b].value")
	if err := p.Set(doc, "x"); err != nil {
		t.Fatal(err)
	}
	if err := MustParsePath("Addr.City").Set(doc, "Oslo"); err != nil {
		t.Fatal(err)
	}
	v, ok := p.Get(doc)
	if !ok || v != "x" {
		t.Fatalf("get = %v %v (doc %v)", v, ok, doc)
	}
	if err := p.Set(doc, "y"); err != nil {
		t.Fatal(err)
	}
	if arr := doc["custom_fields"].([]any); len(arr) != 1 {
		t.Fatalf("selector set appended twice: %v", arr)
	}
	if v, _ := MustParsePath("Addr.City").Get(doc); v != "Oslo" {
		t.Fatalf("nested get = %v", v)
	}
	if _, ok := MustParsePath("missing.x").Get(doc); ok {
		t.Fatal("absent path reported present")
	}
}

func TestNativeEquality(t *testing.T) {
	a, _ := DecodeNative([]byte(`{"b":[1.0,"x"],"a":null}`))
	b, _ := DecodeNative([]byte(`{"a":null,"b":[1,"x"]}`))
	if !NativeEqual(a, b) {
		t.Fatal("equal documents compare unequal")
	}
	if NativeEqual("1", json.Number("1")) {
		t.Fatal("string and number compare equal")
	}
}
