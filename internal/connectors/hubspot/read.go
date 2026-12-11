package hubspot

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connector/httpx"
	"github.com/conduitsync/conduit/internal/connector/keyset"
	"github.com/conduitsync/conduit/internal/mapping"
)

// object is the envelope of a CRM object in every API response
// ({"id","properties","createdAt","updatedAt","archived"}). The native
// document is the whole object, decoded separately with json.Number.
type object struct {
	ID         string             `json:"id"`
	Properties map[string]*string `json:"properties"`
	UpdatedAt  string             `json:"updatedAt"`
	Archived   bool               `json:"archived"`
}

// batchError is HubSpot's StandardError inside batch responses.
type batchError struct {
	Status   string `json:"status"`
	Category string `json:"category"`
	Message  string `json:"message"`
	Context  struct {
		IDs []string `json:"ids"`
	} `json:"context"`
}

type batchResponse struct {
	Status  string            `json:"status"`
	Results []json.RawMessage `json:"results"`
	Errors  []batchError      `json:"errors"`
}

// record converts one API object to a record. Archived objects are
// tombstones. Version and ModifiedAt are updatedAt in Unix milliseconds,
// which HubSpot keeps equal to the last-modified property.
func (c *Connector) record(typ string, raw json.RawMessage) (connector.Record, object, error) {
	var o object
	if err := json.Unmarshal(raw, &o); err != nil {
		return connector.Record{}, o, fmt.Errorf("hubspot: decode %s object: %w", typ, err)
	}
	if o.ID == "" {
		return connector.Record{}, o, fmt.Errorf("hubspot: %s object without id", typ)
	}
	ms, err := parseTime(o.UpdatedAt)
	if err != nil {
		if p := o.Properties[c.objects[typ].modified]; p != nil {
			ms, err = parseTime(*p)
		}
		if err != nil {
			return connector.Record{}, o, fmt.Errorf("hubspot: %s %s: no usable updatedAt: %w", typ, o.ID, err)
		}
	}
	rec := connector.Record{ObjectType: typ, ID: o.ID, Version: ms, ModifiedAt: time.UnixMilli(ms).UTC(), PayloadSchema: 1}
	if o.Archived {
		rec.Deleted = true
		return rec, o, nil
	}
	doc, err := mapping.DecodeDocument(raw)
	if err != nil {
		return connector.Record{}, o, err
	}
	rec.Data = doc
	return rec, o, nil
}

// parseTime accepts the two forms HubSpot uses for datetimes: RFC 3339 with
// milliseconds (object timestamps, datetime property values) and Unix
// milliseconds as a decimal string.
func parseTime(s string) (int64, error) {
	if s == "" {
		return 0, fmt.Errorf("empty timestamp")
	}
	if ms, err := strconv.ParseInt(s, 10, 64); err == nil {
		return ms, nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return 0, err
	}
	return t.UnixMilli(), nil
}

func tombstone(typ, id string) connector.Record {
	return connector.Record{ObjectType: typ, ID: id, Deleted: true, PayloadSchema: 1}
}

func readError(c *Connector, op string, err error) error {
	return &connector.Error{Class: connector.ClassRetryable, Connection: c.id, Op: op, Err: err, Sent: true}
}

// Fetch implements connector.Fetcher with POST {prefix}/{type}/batch/read.
// Ids absent from the results (deleted, archived or merged away) are
// returned as tombstones. A merged-away id may resolve to the surviving
// record under a different id; that record is returned as well.
func (c *Connector) Fetch(ctx context.Context, objectType string, ids []string) ([]connector.Record, error) {
	o, err := c.object("fetch", objectType)
	if err != nil {
		return nil, err
	}
	ids = dedupe(ids)
	var out []connector.Record
	for start := 0; start < len(ids); start += batchReadMax {
		end := min(start+batchReadMax, len(ids))
		recs, err := c.fetchBatch(ctx, objectType, o, ids[start:end])
		if err != nil {
			return nil, err
		}
		out = append(out, recs...)
	}
	return out, nil
}

func (c *Connector) fetchBatch(ctx context.Context, typ string, o objectConf, ids []string) ([]connector.Record, error) {
	type input struct {
		ID string `json:"id"`
	}
	body := struct {
		Properties []string `json:"properties"`
		Inputs     []input  `json:"inputs"`
	}{Properties: o.properties}
	for _, id := range ids {
		body.Inputs = append(body.Inputs, input{ID: id})
	}
	b, _ := json.Marshal(body)
	resp, err := c.do(ctx, httpx.Request{
		Op: "batch_read", Method: http.MethodPost, URL: c.objectsURL(typ, "batch", "read"),
		Body: b, Buckets: []string{c.burst},
	})
	if err != nil {
		return nil, err
	}
	var br batchResponse
	if err := json.Unmarshal(resp.Body, &br); err != nil {
		return nil, readError(c, "batch_read", fmt.Errorf("decode response: %w", err))
	}
	for _, e := range br.Errors {
		if e.Category != "OBJECT_NOT_FOUND" {
			// Anything but "not found" must not become a tombstone.
			return nil, &connector.Error{Class: connector.ClassRejected, Connection: c.id, Op: "batch_read",
				Status: resp.Status, Code: e.Category, Message: e.Message, Sent: true}
		}
	}
	found := map[string]bool{}
	var out []connector.Record
	for _, raw := range br.Results {
		rec, _, err := c.record(typ, raw)
		if err != nil {
			return nil, readError(c, "batch_read", err)
		}
		found[rec.ID] = true
		out = append(out, rec)
	}
	for _, id := range ids {
		if !found[id] {
			out = append(out, tombstone(typ, id))
		}
	}
	return out, nil
}

// Streams implements connector.Poller: one stream per object type, when
// polling is configured.
func (c *Connector) Streams() []string {
	if c.poll == nil {
		return nil
	}
	return sortedKeys(c.objects)
}

// CursorAt implements connector.CursorResetter.
func (c *Connector) CursorAt(stream string, t time.Time) (json.RawMessage, error) {
	if _, err := c.object("cursor_at", stream); err != nil {
		return nil, err
	}
	ms := t.UnixMilli()
	if ms < 0 {
		ms = 0
	}
	return keyset.Cursor{TS: ms}.Encode(), nil
}

type filter struct {
	PropertyName string `json:"propertyName"`
	Operator     string `json:"operator"`
	Value        string `json:"value"`
}

type filterGroup struct {
	Filters []filter `json:"filters"`
}

type sortRule struct {
	PropertyName string `json:"propertyName"`
	Direction    string `json:"direction"`
}

type searchRequest struct {
	FilterGroups []filterGroup `json:"filterGroups"`
	Sorts        []sortRule    `json:"sorts"`
	Properties   []string      `json:"properties"`
	Limit        int           `json:"limit"`
}

// searchBody builds the search request for a keyset window. Normal windows
// filter the modification property to [From, Until] sorted ascending; tie
// windows filter it to exactly TS and walk hs_object_id ascending. Both
// re-query from the cursor instead of paging with "after", so the 10,000
// result cap of the search API never applies.
func searchBody(o objectConf, w keyset.Window) searchRequest {
	ms := func(v int64) string { return strconv.FormatInt(v, 10) }
	req := searchRequest{Properties: o.properties, Limit: searchPageLimit}
	if w.Tie {
		f := []filter{{o.modified, "EQ", ms(w.TS)}}
		if w.After != "" {
			f = append(f, filter{"hs_object_id", "GT", w.After})
		}
		req.FilterGroups = []filterGroup{{Filters: f}}
		req.Sorts = []sortRule{{"hs_object_id", "ASCENDING"}}
		return req
	}
	req.FilterGroups = []filterGroup{{Filters: []filter{{o.modified, "GTE", ms(w.From)}, {o.modified, "LTE", ms(w.Until)}}}}
	req.Sorts = []sortRule{{o.modified, "ASCENDING"}}
	return req
}

// maxSearchBody is the size of the largest search body for o (tie window
// with a long id), checked against HubSpot's 3,000 character limit.
func maxSearchBody(o objectConf) int {
	b, _ := json.Marshal(searchBody(o, keyset.Window{Tie: true, TS: 9_999_999_999_999, After: "99999999999999999999"}))
	n := len(b)
	b, _ = json.Marshal(searchBody(o, keyset.Window{From: 9_999_999_999_999, Until: 9_999_999_999_999}))
	return max(n, len(b))
}

// Poll implements connector.Poller with exactly one search request per call
// (the search API has its own, small, per-account rate limit).
func (c *Connector) Poll(ctx context.Context, stream string, position json.RawMessage) (connector.PollPage, error) {
	if c.poll == nil {
		return connector.PollPage{}, connector.Unavailable(c.id, "poll", "polling is not configured for this connection")
	}
	o, err := c.object("poll", stream)
	if err != nil {
		return connector.PollPage{}, err
	}
	cur, err := keyset.Decode(position)
	if err != nil {
		return connector.PollPage{}, &connector.Error{Class: connector.ClassRejected, Connection: c.id, Op: "poll", Err: err}
	}
	c.pollMu.Lock()
	continuing := c.continuing[stream]
	c.pollMu.Unlock()

	now := c.clock.Now()
	w := cur.Window(now, c.poll.Settle.D, c.poll.Overlap.D, continuing)
	if !w.Tie && w.Until < w.From {
		// The cursor is ahead of the settle horizon (clock moved back); wait.
		return connector.PollPage{Cursor: cur.Encode()}, nil
	}
	b, _ := json.Marshal(searchBody(o, w))
	resp, err := c.do(ctx, httpx.Request{
		Op: "search", Method: http.MethodPost, URL: c.objectsURL(stream, "search"),
		Body: b, Buckets: []string{c.search},
	})
	if err != nil {
		return connector.PollPage{}, err
	}
	var sr struct {
		Results []json.RawMessage `json:"results"`
	}
	if err := json.Unmarshal(resp.Body, &sr); err != nil {
		return connector.PollPage{}, readError(c, "search", fmt.Errorf("decode response: %w", err))
	}
	recs := make([]connector.Record, 0, len(sr.Results))
	items := make([]keyset.Item, 0, len(sr.Results))
	for i, raw := range sr.Results {
		rec, obj, err := c.record(stream, raw)
		if err != nil {
			return connector.PollPage{}, readError(c, "search", err)
		}
		mod := rec.Version
		if p := obj.Properties[o.modified]; p != nil {
			if v, err := parseTime(*p); err == nil {
				mod = v
			}
		}
		recs = append(recs, rec)
		items = append(items, keyset.Item{ID: rec.ID, Modified: mod, Index: i})
	}
	next, emit, more := keyset.Step(cur, w, items, len(sr.Results) >= searchPageLimit, now, c.poll.Settle.D)
	page := connector.PollPage{Cursor: next.Encode(), More: more}
	for _, it := range emit {
		page.Records = append(page.Records, recs[it.Index])
	}
	c.pollMu.Lock()
	c.continuing[stream] = more
	c.pollMu.Unlock()
	return page, nil
}

// List implements connector.Lister with GET {prefix}/{type} (live records
// only). The page token is HubSpot's paging.next.after.
func (c *Connector) List(ctx context.Context, objectType, pageToken string) ([]connector.Record, string, error) {
	o, err := c.object("list", objectType)
	if err != nil {
		return nil, "", err
	}
	q := url.Values{}
	q.Set("limit", strconv.Itoa(listPageLimit))
	q.Set("archived", "false")
	q.Set("properties", strings.Join(o.properties, ","))
	if pageToken != "" {
		q.Set("after", pageToken)
	}
	resp, err := c.do(ctx, httpx.Request{
		Op: "list", Method: http.MethodGet, URL: c.objectsURL(objectType) + "?" + q.Encode(),
		Buckets: []string{c.burst},
	})
	if err != nil {
		return nil, "", err
	}
	var lr struct {
		Results []json.RawMessage `json:"results"`
		Paging  *struct {
			Next *struct {
				After string `json:"after"`
			} `json:"next"`
		} `json:"paging"`
	}
	if err := json.Unmarshal(resp.Body, &lr); err != nil {
		return nil, "", readError(c, "list", fmt.Errorf("decode response: %w", err))
	}
	var out []connector.Record
	for _, raw := range lr.Results {
		rec, _, err := c.record(objectType, raw)
		if err != nil {
			return nil, "", readError(c, "list", err)
		}
		if !rec.Deleted {
			out = append(out, rec)
		}
	}
	next := ""
	if lr.Paging != nil && lr.Paging.Next != nil {
		next = lr.Paging.Next.After
	}
	return out, next, nil
}
