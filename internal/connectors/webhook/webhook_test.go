package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/testkit"
)

// Reference vector published with the Standard Webhooks reference library
// (libraries/go/webhook_test.go in github.com/standard-webhooks/standard-webhooks):
// signing this message with this secret at this timestamp yields refSig.
const (
	refSecret  = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"
	refID      = "msg_p5jXN8AQM9LWM0D4loKWxJek"
	refTS      = int64(1614265330)
	refPayload = `{"test": 2432232314}`
	refSig     = "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="
)

const secretEnv = "CONDUIT_WEBHOOK_TEST_SECRET"

const ticketObjects = `objects:
  ticket:
    match_type: ["ticket.created", "ticket.updated"]
    deleted_types: ["ticket.deleted"]
    type_pointer: /type
    record_pointer: /data
    id_pointer: /data/id
    version_pointer: /data/version
    modified_pointer: /data/updated_at
`

func newConnector(t *testing.T, secret, settingsYAML string, now time.Time) *Connector {
	t.Helper()
	c, err := build(t, secret, settingsYAML, now)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

func build(t *testing.T, secret, settingsYAML string, now time.Time) (*Connector, error) {
	t.Helper()
	t.Setenv(secretEnv, secret)
	var doc yaml.Node
	if err := yaml.Unmarshal([]byte(settingsYAML), &doc); err != nil {
		t.Fatal(err)
	}
	cfg := config.Connection{ID: "inbound", Kind: Kind, Settings: *doc.Content[0],
		Webhook: &config.Webhook{Secret: config.Secret{Env: secretEnv}, Tolerance: config.Duration{D: 5 * time.Minute}}}
	got, err := New(cfg, connector.Deps{Clock: testkit.NewFakeClock(now)})
	if err != nil {
		return nil, err
	}
	return got.(*Connector), nil
}

func standardRequest(id string, ts int64, sig string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/webhooks/inbound", nil)
	r.Header.Set("Webhook-Id", id)
	r.Header.Set("Webhook-Timestamp", strconv.FormatInt(ts, 10))
	r.Header.Set("Webhook-Signature", sig)
	return r
}

// sign computes a v1 signature as the Standard Webhooks specification
// defines it, independently of the implementation under test.
func sign(t *testing.T, secret, id string, ts int64, body string) string {
	t.Helper()
	key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(secret, "whsec_"))
	if err != nil {
		t.Fatal(err)
	}
	m := hmac.New(sha256.New, key)
	m.Write([]byte(id + "." + strconv.FormatInt(ts, 10) + "." + body))
	return "v1," + base64.StdEncoding.EncodeToString(m.Sum(nil))
}

func TestStandardWebhooksReferenceVector(t *testing.T) {
	if got := sign(t, refSecret, refID, refTS, refPayload); got != refSig {
		t.Fatalf("test signer disagrees with the published vector: %s", got)
	}
	c := newConnector(t, refSecret, "scheme: standard_webhooks\n"+ticketObjects, time.Unix(refTS, 0))
	if err := c.VerifyWebhook(standardRequest(refID, refTS, refSig), "", []byte(refPayload)); err != nil {
		t.Fatalf("reference vector rejected: %v", err)
	}
	// The reference library's invalid-signature fixtures.
	for _, bad := range []string{"v1,Ceo5qEr07ixe2NLpvHk3FH9bwy/WavXrAFQ/9tdO6mc=", "v1,", "v2,abc"} {
		err := c.VerifyWebhook(standardRequest(refID, refTS, bad), "", []byte(refPayload))
		if !errors.Is(err, ErrNoMatchingSignature) || connector.ClassOf(err) != connector.ClassAuth {
			t.Errorf("signature %q: %v", bad, err)
		}
	}
}

func TestStandardWebhooksVerification(t *testing.T) {
	const secret = "whsec_" + "c2VjcmV0LWtleS1mb3ItdGVzdHMtMDEyMzQ1Njc4OQ==" // base64("secret-key-for-tests-0123456789")
	const rotatedFrom = "whsec_" + "b2xkLXNlY3JldC1iZWZvcmUtcm90YXRpb24tMDE="
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	c := newConnector(t, secret, "scheme: standard_webhooks\n"+ticketObjects, now)
	body := `{"type":"ticket.updated","data":{"id":"T-1","version":3}}`
	ts := now.Unix()
	good := sign(t, secret, "msg_1", ts, body)

	cases := []struct {
		name string
		req  *http.Request
		body string
		want error
	}{
		{"valid", standardRequest("msg_1", ts, good), body, nil},
		{"rotation: old and new signatures, new matches", standardRequest("msg_1", ts, sign(t, rotatedFrom, "msg_1", ts, body)+" "+good), body, nil},
		{"unknown versions are skipped", standardRequest("msg_1", ts, "v1a,AAAA v2a,BBBB "+good), body, nil},
		{"at the tolerance edge (old)", standardRequest("msg_1", ts-300, sign(t, secret, "msg_1", ts-300, body)), body, nil},
		{"at the tolerance edge (future)", standardRequest("msg_1", ts+300, sign(t, secret, "msg_1", ts+300, body)), body, nil},
		{"wrong secret", standardRequest("msg_1", ts, sign(t, rotatedFrom, "msg_1", ts, body)), body, ErrNoMatchingSignature},
		{"tampered body", standardRequest("msg_1", ts, good), strings.Replace(body, `"version":3`, `"version":4`, 1), ErrNoMatchingSignature},
		{"signature for another message id", standardRequest("msg_2", ts, good), body, ErrNoMatchingSignature},
		{"stale timestamp, validly signed", standardRequest("msg_1", ts-301, sign(t, secret, "msg_1", ts-301, body)), body, ErrTimestampTooOld},
		{"future timestamp, validly signed", standardRequest("msg_1", ts+301, sign(t, secret, "msg_1", ts+301, body)), body, ErrTimestampTooNew},
		{"timestamp not an integer", func() *http.Request {
			r := standardRequest("msg_1", ts, good)
			r.Header.Set(HeaderTimestamp, "2026-06-01T12:00:00Z")
			return r
		}(), body, ErrInvalidTimestamp},
		{"missing signature header", func() *http.Request {
			r := standardRequest("msg_1", ts, good)
			r.Header.Del(HeaderSignature)
			return r
		}(), body, ErrMissingHeader},
		{"missing id header", standardRequest("", ts, good), body, ErrMissingHeader},
		{"signature without version", standardRequest("msg_1", ts, strings.TrimPrefix(good, "v1,")), body, ErrNoMatchingSignature},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := c.VerifyWebhook(tc.req, "https://sync.example.com/webhooks/inbound", []byte(tc.body))
			if tc.want == nil {
				if err != nil {
					t.Fatalf("rejected: %v", err)
				}
				return
			}
			if !errors.Is(err, tc.want) || connector.ClassOf(err) != connector.ClassAuth {
				t.Fatalf("err = %v, want %v (class auth)", err, tc.want)
			}
			if strings.Contains(err.Error(), "c2VjcmV0") {
				t.Fatal("error leaks the secret")
			}
		})
	}
}

func TestHMACSHA256HexVerification(t *testing.T) {
	// HMAC-SHA256("key", "The quick brown fox jumps over the lazy dog") is a
	// widely published test value.
	const body = "The quick brown fox jumps over the lazy dog"
	const sig = "f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8"
	c := newConnector(t, "key", "scheme: hmac_sha256_hex\nsignature_header: x-signature\n"+ticketObjects, time.Now())
	req := func(v string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/webhooks/inbound", nil)
		if v != "" {
			r.Header.Set("X-Signature", v)
		}
		return r
	}
	for _, ok := range []string{sig, strings.ToUpper(sig), "sha256=" + sig} {
		if err := c.VerifyWebhook(req(ok), "", []byte(body)); err != nil {
			t.Errorf("signature %q rejected: %v", ok, err)
		}
	}
	cases := map[string]struct {
		sig, body string
		want      error
	}{
		"tampered body":  {sig, body + ".", ErrNoMatchingSignature},
		"wrong secret":   {hexHMAC("other", body), body, ErrNoMatchingSignature},
		"not hex":        {"zz", body, ErrNoMatchingSignature},
		"truncated":      {sig[:62], body, ErrNoMatchingSignature},
		"missing header": {"", body, ErrMissingHeader},
	}
	for name, tc := range cases {
		if err := c.VerifyWebhook(req(tc.sig), "", []byte(tc.body)); !errors.Is(err, tc.want) {
			t.Errorf("%s: err = %v, want %v", name, err, tc.want)
		}
	}
}

func hexHMAC(key, body string) string {
	m := hmac.New(sha256.New, []byte(key))
	m.Write([]byte(body))
	return hex.EncodeToString(m.Sum(nil))
}

func TestParseWebhookSnapshots(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	c := newConnector(t, refSecret, "scheme: standard_webhooks\n"+ticketObjects, now)
	r := standardRequest("msg_42", now.Unix(), "unused")

	hints, err := c.ParseWebhook(r, []byte(`{"type":"ticket.updated","data":{"id":"T-1","version":7,"title":"Printer","n":1.50,"updated_at":"2026-06-01T11:59:59.250+02:00"}}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(hints) != 1 {
		t.Fatalf("hints = %+v", hints)
	}
	h := hints[0]
	wantMod := time.Date(2026, 6, 1, 9, 59, 59, 250_000_000, time.UTC)
	if h.ObjectType != "ticket" || h.ID != "T-1" || h.DedupeKey != "msg_42" || h.Deleted || h.Snapshot == nil || !h.OccurredAt.Equal(wantMod) {
		t.Fatalf("hint = %+v", h)
	}
	s := h.Snapshot
	wantData := map[string]any{"id": "T-1", "version": json.Number("7"), "title": "Printer", "n": json.Number("1.50"), "updated_at": "2026-06-01T11:59:59.250+02:00"}
	if s.Version != 7 || !s.ModifiedAt.Equal(wantMod) || s.Deleted || s.PayloadSchema != 1 || !reflect.DeepEqual(s.Data, wantData) {
		t.Fatalf("snapshot = %+v", s)
	}

	// RFC 3339 versions become Unix milliseconds; integer ids become strings.
	hints, err = c.ParseWebhook(r, []byte(`{"type":"ticket.created","data":{"id":1234,"version":"2026-06-01T10:00:00.123456Z"}}`))
	if err != nil {
		t.Fatal(err)
	}
	s = hints[0].Snapshot
	if s.ID != "1234" || s.Version != time.Date(2026, 6, 1, 10, 0, 0, 123_000_000, time.UTC).UnixMilli() {
		t.Fatalf("snapshot = %+v", s)
	}
	// Quoted 64-bit integer versions are accepted.
	hints, err = c.ParseWebhook(r, []byte(`{"type":"ticket.created","data":{"id":"T","version":"9007199254740993"}}`))
	if err != nil || hints[0].Snapshot.Version != 9007199254740993 {
		t.Fatalf("quoted integer version: %+v, %v", hints, err)
	}

	// Deleted types produce tombstone snapshots, still versioned.
	hints, err = c.ParseWebhook(r, []byte(`{"type":"ticket.deleted","data":{"id":"T-1","version":8}}`))
	if err != nil {
		t.Fatal(err)
	}
	if h := hints[0]; !h.Deleted || !h.Snapshot.Deleted || h.Snapshot.Data != nil || h.Snapshot.Version != 8 {
		t.Fatalf("delete hint = %+v / %+v", h, h.Snapshot)
	}

	// Event types no object claims are acknowledged and ignored.
	hints, err = c.ParseWebhook(r, []byte(`{"type":"invoice.paid","data":{}}`))
	if err != nil || len(hints) != 0 {
		t.Fatalf("unmapped type = %+v, %v", hints, err)
	}
}

func TestParseWebhookRejectsUnorderablePayloads(t *testing.T) {
	c := newConnector(t, refSecret, "scheme: standard_webhooks\n"+ticketObjects, time.Now())
	r := standardRequest("msg_1", time.Now().Unix(), "unused")
	cases := map[string]string{
		"not json":            `{"type":`,
		"trailing data":       `{"type":"ticket.updated","data":{"id":"a","version":1}} {}`,
		"missing id":          `{"type":"ticket.updated","data":{"version":1}}`,
		"empty id":            `{"type":"ticket.updated","data":{"id":"","version":1}}`,
		"fractional id":       `{"type":"ticket.updated","data":{"id":1.5,"version":1}}`,
		"object id":           `{"type":"ticket.updated","data":{"id":{},"version":1}}`,
		"missing version":     `{"type":"ticket.updated","data":{"id":"a"}}`,
		"null version":        `{"type":"ticket.updated","data":{"id":"a","version":null}}`,
		"fractional version":  `{"type":"ticket.updated","data":{"id":"a","version":1.5}}`,
		"zero version":        `{"type":"ticket.updated","data":{"id":"a","version":0}}`,
		"negative version":    `{"type":"ticket.updated","data":{"id":"a","version":-3}}`,
		"unparsable version":  `{"type":"ticket.updated","data":{"id":"a","version":"yesterday"}}`,
		"pre-epoch version":   `{"type":"ticket.updated","data":{"id":"a","version":"1969-12-31T23:59:59Z"}}`,
		"record not object":   `{"type":"ticket.updated","data":[1]}`,
		"bad modified":        `{"type":"ticket.updated","data":{"id":"a","version":1,"updated_at":"noon"}}`,
		"numeric modified":    `{"type":"ticket.updated","data":{"id":"a","version":1,"updated_at":1700000000}}`,
		"overflowing version": `{"type":"ticket.updated","data":{"id":"a","version":99999999999999999999}}`,
	}
	for name, body := range cases {
		hints, err := c.ParseWebhook(r, []byte(body))
		if err == nil || connector.ClassOf(err) != connector.ClassRejected {
			t.Errorf("%s: hints %+v, err %v; want a rejected parse error", name, hints, err)
		}
	}
}

func TestParseWebhookBodyHashDedupe(t *testing.T) {
	c := newConnector(t, "k", "scheme: hmac_sha256_hex\nsignature_header: X-Signature\n"+ticketObjects, time.Now())
	r := httptest.NewRequest(http.MethodPost, "/", nil)
	body := []byte(`{"type":"ticket.updated","data":{"id":"a","version":1}}`)
	hints, err := c.ParseWebhook(r, body)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(body)
	if hints[0].DedupeKey != "sha256:"+hex.EncodeToString(sum[:]) {
		t.Fatalf("dedupe key = %q", hints[0].DedupeKey)
	}
}

func TestJSONPointerRFC6901Examples(t *testing.T) {
	// The example document and pointers of RFC 6901, section 5.
	doc, err := decodeJSON([]byte(`{"foo": ["bar", "baz"], "": 0, "a/b": 1, "c%d": 2, "e^f": 3, "g|h": 4,
	  "i\\j": 5, "k\"l": 6, " ": 7, "m~n": 8}`))
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string]any{
		"/foo/0": "bar", "/": json.Number("0"), "/a~1b": json.Number("1"), "/c%d": json.Number("2"),
		"/e^f": json.Number("3"), "/g|h": json.Number("4"), `/i\j`: json.Number("5"), `/k"l`: json.Number("6"),
		"/ ": json.Number("7"), "/m~0n": json.Number("8"),
	}
	for p, want := range cases {
		ptr, err := parsePointer(p)
		if err != nil {
			t.Fatalf("%q: %v", p, err)
		}
		got, ok := ptr.resolve(doc)
		if !ok || !reflect.DeepEqual(got, want) {
			t.Errorf("%q = %#v (%v), want %#v", p, got, ok, want)
		}
	}
	whole, _ := parsePointer("")
	if got, ok := whole.resolve(doc); !ok || !reflect.DeepEqual(got, doc) {
		t.Error("empty pointer does not resolve to the whole document")
	}
	foo, _ := parsePointer("/foo")
	if got, ok := foo.resolve(doc); !ok || len(got.([]any)) != 2 {
		t.Error("/foo")
	}
	// "~01" decodes to "~1", not "/": ~1 is replaced before ~0.
	p, _ := parsePointer("/~01")
	if p.tokens[0] != "~1" {
		t.Errorf("~01 decoded to %q", p.tokens[0])
	}
	for _, missing := range []string{"/foo/2", "/foo/-", "/foo/01", "/foo/x", "/nope", "/foo/0/deeper", "/a~1b/x"} {
		ptr, err := parsePointer(missing)
		if err != nil {
			t.Fatal(err)
		}
		if v, ok := ptr.resolve(doc); ok {
			t.Errorf("%q resolved to %#v", missing, v)
		}
	}
	for _, bad := range []string{"foo", "/a~2", "/a~"} {
		if _, err := parsePointer(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestNewValidatesConfiguration(t *testing.T) {
	now := time.Now()
	cases := map[string]struct{ secret, yaml, want string }{
		"no scheme":           {refSecret, ticketObjects, "settings.scheme is required"},
		"unknown scheme":      {refSecret, "scheme: md5\n" + ticketObjects, `"md5" is not supported`},
		"invalid whsec":       {"whsec_***", "scheme: standard_webhooks\n" + ticketObjects, "base64"},
		"empty whsec":         {"whsec_", "scheme: standard_webhooks\n" + ticketObjects, "empty"},
		"hex without header":  {"k", "scheme: hmac_sha256_hex\n" + ticketObjects, "signature_header is required"},
		"header for standard": {refSecret, "scheme: standard_webhooks\nsignature_header: X\n" + ticketObjects, "applies only"},
		"no objects":          {refSecret, "scheme: standard_webhooks\n", "at least one object"},
		"no version pointer":  {refSecret, "scheme: standard_webhooks\nobjects:\n  t: {match_type: [a], id_pointer: /id}\n", "version_pointer is required"},
		"no id pointer":       {refSecret, "scheme: standard_webhooks\nobjects:\n  t: {match_type: [a], version_pointer: /v}\n", "id_pointer is required"},
		"bad pointer":         {refSecret, "scheme: standard_webhooks\nobjects:\n  t: {match_type: [a], id_pointer: id, version_pointer: /v}\n", "must be empty or start with '/'"},
		"no types":            {refSecret, "scheme: standard_webhooks\nobjects:\n  t: {id_pointer: /id, version_pointer: /v}\n", "match_type must list"},
		"overlapping types": {refSecret, "scheme: standard_webhooks\nobjects:\n  a: {match_type: [x], id_pointer: /id, version_pointer: /v}\n" +
			"  b: {match_type: [x], id_pointer: /id, version_pointer: /v}\n", "claimed by objects"},
		"unknown key": {refSecret, "scheme: standard_webhooks\nextra: 1\n" + ticketObjects, "extra"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := build(t, tc.secret, tc.yaml, now)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		})
	}

	// Missing secret configuration or an unset variable.
	var doc yaml.Node
	_ = yaml.Unmarshal([]byte("scheme: standard_webhooks\n"+ticketObjects), &doc)
	if _, err := New(config.Connection{ID: "x", Settings: *doc.Content[0]}, connector.Deps{}); err == nil || !strings.Contains(err.Error(), "webhook.secret is required") {
		t.Fatalf("no webhook block: %v", err)
	}
	_, err := New(config.Connection{ID: "x", Settings: *doc.Content[0],
		Webhook: &config.Webhook{Secret: config.Secret{Env: "CONDUIT_WEBHOOK_TEST_UNSET"}}}, connector.Deps{})
	if err == nil || !strings.Contains(err.Error(), "CONDUIT_WEBHOOK_TEST_UNSET is not set") {
		t.Fatalf("unset secret: %v", err)
	}

	c := newConnector(t, refSecret, "scheme: standard_webhooks\n"+ticketObjects, now)
	if caps := c.Capabilities(); !reflect.DeepEqual(caps, connector.Capabilities{Webhooks: true}) {
		t.Fatalf("capabilities = %+v", caps)
	}
	if c.Kind() != "webhook" || c.ID() != "inbound" {
		t.Fatal("kind/id")
	}
	if c.tolerance != 5*time.Minute {
		t.Fatalf("tolerance = %v", c.tolerance)
	}
}

func TestParseWebhookAmbiguousObjects(t *testing.T) {
	// Two objects reading the type from different pointers can both match
	// one payload; that is refused rather than resolved arbitrarily.
	c := newConnector(t, refSecret, `scheme: standard_webhooks
objects:
  a: {match_type: [x], type_pointer: /type, id_pointer: /id, version_pointer: /v}
  b: {match_type: [x], type_pointer: /kind, id_pointer: /id, version_pointer: /v}
`, time.Now())
	r := standardRequest("m", time.Now().Unix(), "unused")
	if _, err := c.ParseWebhook(r, []byte(`{"type":"x","kind":"x","id":"1","v":1}`)); err == nil || !strings.Contains(err.Error(), "matches objects") {
		t.Fatalf("ambiguous payload: %v", err)
	}
	hints, err := c.ParseWebhook(r, []byte(`{"kind":"x","id":"1","v":1}`))
	if err != nil || len(hints) != 1 || hints[0].ObjectType != "b" {
		t.Fatalf("single match = %+v, %v", hints, err)
	}
	if hints[0].Snapshot.Data["kind"] != "x" {
		t.Fatalf("empty record pointer must yield the whole payload: %+v", hints[0].Snapshot.Data)
	}
}
