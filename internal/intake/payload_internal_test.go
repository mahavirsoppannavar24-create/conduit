package intake

import (
	"encoding/json"
	"testing"
)

// Stored payloads may come back re-serialized by the database (jsonb sorts
// keys by length, drops whitespace, keeps number spelling): duplicate
// detection must compare canonical forms.
func TestSamePayloadComparesCanonicalForms(t *testing.T) {
	canonical := json.RawMessage(`{"a":1,"bb":{"c":"x","d":[1,2]}}`)
	for _, stored := range []string{
		`{"bb": {"d": [1, 2], "c": "x"}, "a": 1}`,
		`{"a":1.0,"bb":{"c":"x","d":[1e0,2]}}`,
	} {
		if !samePayload(json.RawMessage(stored), canonical) {
			t.Errorf("%s should equal %s", stored, canonical)
		}
	}
	for _, stored := range []string{`{"a":2,"bb":{"c":"x","d":[1,2]}}`, `null`, `{`} {
		if samePayload(json.RawMessage(stored), canonical) {
			t.Errorf("%s should differ from %s", stored, canonical)
		}
	}
}
