package webhook

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/conduitsync/conduit/internal/connector"
)

func (c *Connector) parseErr(f string, a ...any) error {
	return &connector.Error{Class: connector.ClassRejected, Connection: c.id, Op: "parse_webhook", Message: fmt.Sprintf(f, a...)}
}

// ParseWebhook implements connector.WebhookReceiver. A payload whose event
// type no configured object claims yields no hints and no error: senders
// typically deliver every event type to one endpoint, and refusing the ones
// Conduit does not map would make them retry forever. A payload that is
// claimed but lacks a usable id or version is an error (the ingress answers
// 400): accepting it would record a snapshot that cannot be ordered.
func (c *Connector) ParseWebhook(r *http.Request, body []byte) ([]connector.Hint, error) {
	doc, err := decodeJSON(body)
	if err != nil {
		return nil, c.parseErr("body is not a single JSON document: %v", err)
	}
	var (
		obj       *object
		eventType string
	)
	for _, o := range c.objects {
		v, ok := o.typePtr.resolve(doc)
		if !ok {
			continue
		}
		t, isStr := v.(string)
		if !isStr || !o.types[t] {
			continue
		}
		if obj != nil {
			return nil, c.parseErr("event type %q matches objects %q and %q", t, obj.name, o.name)
		}
		obj, eventType = o, t
	}
	if obj == nil {
		return nil, nil
	}

	idv, ok := obj.id.resolve(doc)
	if !ok {
		return nil, c.parseErr("%s: no id at %s", obj.name, obj.id)
	}
	id, err := scalarID(idv)
	if err != nil {
		return nil, c.parseErr("%s: id at %s: %v", obj.name, obj.id, err)
	}
	vv, ok := obj.version.resolve(doc)
	if !ok {
		return nil, c.parseErr("%s %s: no version at %s", obj.name, id, obj.version)
	}
	version, versionTime, err := parseVersion(vv)
	if err != nil {
		return nil, c.parseErr("%s %s: version at %s: %v", obj.name, id, obj.version, err)
	}
	modified := versionTime
	if obj.modified != nil {
		if mv, ok := obj.modified.resolve(doc); ok && mv != nil {
			s, isStr := mv.(string)
			if !isStr {
				return nil, c.parseErr("%s %s: modified time at %s is not an RFC 3339 string", obj.name, id, obj.modified)
			}
			t, err := time.Parse(time.RFC3339Nano, s)
			if err != nil {
				return nil, c.parseErr("%s %s: modified time at %s: %v", obj.name, id, obj.modified, err)
			}
			modified = t.UTC()
		}
	}

	rec := connector.Record{ObjectType: obj.name, ID: id, Version: version, ModifiedAt: modified, PayloadSchema: 1}
	if obj.deleted[eventType] {
		rec.Deleted = true
	} else {
		rv, ok := obj.record.resolve(doc)
		if !ok {
			return nil, c.parseErr("%s %s: no record at %q", obj.name, id, obj.record.String())
		}
		data, isObj := rv.(map[string]any)
		if !isObj {
			return nil, c.parseErr("%s %s: record at %q is not a JSON object", obj.name, id, obj.record.String())
		}
		rec.Data = data
	}

	hint := connector.Hint{ObjectType: obj.name, ID: id, Deleted: rec.Deleted, OccurredAt: modified, Snapshot: &rec}
	switch c.scheme {
	case SchemeStandardWebhooks:
		// webhook-id is stable across the sender's retries of one message.
		hint.DedupeKey = r.Header.Get(HeaderID)
		if sec, err := strconv.ParseInt(r.Header.Get(HeaderTimestamp), 10, 64); err == nil && hint.OccurredAt.IsZero() {
			hint.OccurredAt = time.Unix(sec, 0).UTC()
		}
	default:
		sum := sha256.Sum256(body)
		hint.DedupeKey = "sha256:" + hex.EncodeToString(sum[:])
	}
	return []connector.Hint{hint}, nil
}

func decodeJSON(body []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("trailing data after the JSON document")
	}
	return v, nil
}

func scalarID(v any) (string, error) {
	switch x := v.(type) {
	case string:
		if x == "" {
			return "", errors.New("empty")
		}
		return x, nil
	case json.Number:
		if _, err := strconv.ParseInt(x.String(), 10, 64); err != nil {
			return "", fmt.Errorf("number %s is not an integer", x)
		}
		return x.String(), nil
	}
	return "", fmt.Errorf("is %s, want a string or an integer", jsonType(v))
}

// parseVersion accepts a positive integer (JSON number, or a string of
// digits for senders that quote 64-bit integers) or an RFC 3339 timestamp,
// converted to Unix milliseconds. Version 0 means "unknown" to the engine,
// so zero and negative versions are refused: the snapshot must be orderable.
func parseVersion(v any) (int64, time.Time, error) {
	switch x := v.(type) {
	case json.Number:
		n, err := strconv.ParseInt(x.String(), 10, 64)
		if err != nil {
			return 0, time.Time{}, fmt.Errorf("number %s is not a 64-bit integer", x)
		}
		if n <= 0 {
			return 0, time.Time{}, fmt.Errorf("version %d is not positive", n)
		}
		return n, time.Time{}, nil
	case string:
		if x != "" && strings.Trim(x, "0123456789") == "" {
			n, err := strconv.ParseInt(x, 10, 64)
			if err != nil || n <= 0 {
				return 0, time.Time{}, fmt.Errorf("version %q is not a positive 64-bit integer", x)
			}
			return n, time.Time{}, nil
		}
		t, err := time.Parse(time.RFC3339Nano, x)
		if err != nil {
			return 0, time.Time{}, fmt.Errorf("%q is neither an integer nor an RFC 3339 timestamp", x)
		}
		ms := t.UnixMilli()
		if ms <= 0 {
			return 0, time.Time{}, fmt.Errorf("timestamp %q is not after the Unix epoch", x)
		}
		return ms, t.UTC(), nil
	}
	return 0, time.Time{}, fmt.Errorf("is %s, want an integer or an RFC 3339 string", jsonType(v))
}

func jsonType(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case bool:
		return "a boolean"
	case json.Number:
		return "a number"
	case string:
		return "a string"
	case []any:
		return "an array"
	case map[string]any:
		return "an object"
	}
	return fmt.Sprintf("%T", v)
}
