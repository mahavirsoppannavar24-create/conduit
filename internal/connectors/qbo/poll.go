package qbo

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/conduitsync/conduit/internal/connector"
)

// Polling reads the CDC endpoint, one stream per configured object type:
//
//	GET /cdc?entities=Customer&changedSince=<since - overlap>
//
// CDC returns the full current payload of every object changed since
// changedSince (deleted ones with status "Deleted"), so a response is
// complete for [changedSince, response time] unless it is truncated. Intuit
// caps a CDC response at 1,000 objects, active objects first and deleted
// ones after them. A response at the cap is treated as truncated: the stream
// switches to the Query API ordered by MetaData.LastUpdatedTime from the
// same changedSince until it has read everything, then resumes CDC.
// Deletions inside a truncated window are not returned by queries; they are
// caught by reconciliation.

// pollCursor is the persisted position of one stream.
type pollCursor struct {
	// Since (Unix ms): every change at or after Since - overlap is re-read.
	Since    int64          `json:"since"`
	Fallback *fallbackState `json:"fallback,omitempty"`
}

// fallbackState pages through the Query API after a truncated CDC response
// with a keyset on LastUpdatedTime.
type fallbackState struct {
	// From (Unix ms): the next query reads LastUpdatedTime >= From.
	From int64 `json:"from"`
	// Seen lists ids at From already emitted (dropped from the next page).
	Seen []string `json:"seen,omitempty"`
	// Start > 1 is tie mode: more than a page of records share From, so the
	// next page is addressed by position within the >= From result.
	Start int `json:"start,omitempty"`
	// Until is the Since to resume CDC from once the fallback completes.
	Until int64 `json:"until"`
}

// Streams implements connector.Poller.
func (c *Connector) Streams() []string {
	if c.poll == nil {
		return nil
	}
	return append([]string(nil), c.s.Objects...)
}

// CursorAt implements connector.CursorResetter.
func (c *Connector) CursorAt(stream string, t time.Time) (json.RawMessage, error) {
	if _, err := c.object("cursor_at", stream); err != nil {
		return nil, err
	}
	return json.Marshal(pollCursor{Since: t.UnixMilli()})
}

// Poll implements connector.Poller.
func (c *Connector) Poll(ctx context.Context, stream string, raw json.RawMessage) (connector.PollPage, error) {
	const op = "poll"
	if c.poll == nil {
		return connector.PollPage{}, connector.Unavailable(c.id, op, "polling is not configured (poll)")
	}
	o, err := c.object(op, stream)
	if err != nil {
		return connector.PollPage{}, err
	}
	now := c.clk.Now()
	var cur pollCursor
	if len(raw) == 0 || string(raw) == "null" {
		// Without a position the stream starts at now (less settle, like every
		// persisted position); existing records are brought in by
		// reconciliation (List), not by a 30-day CDC replay.
		cur.Since = now.Add(-c.poll.Settle.D).UnixMilli()
	} else if err := json.Unmarshal(raw, &cur); err != nil || cur.Since <= 0 {
		return connector.PollPage{}, rejected(c.id, op, "invalid cursor %s", string(raw))
	}
	if cur.Fallback != nil {
		return c.pollQuery(ctx, o, cur)
	}
	since := time.UnixMilli(cur.Since)
	if now.Sub(since) > cdcWindow-cdcMargin {
		return connector.PollPage{}, fmt.Errorf("qbo %s: stream %s position %s is outside the 30-day CDC window: %w",
			c.id, stream, since.UTC().Format(time.RFC3339), connector.ErrResyncRequired)
	}
	changedSince := since.Add(-c.poll.Overlap.D)
	if oldest := now.Add(-(cdcWindow - cdcMargin)); changedSince.Before(oldest) {
		changedSince = oldest
	}
	u := c.endpoint("/cdc", url.Values{
		"entities":     {o.name},
		"changedSince": {changedSince.UTC().Format("2006-01-02T15:04:05.000Z07:00")},
	})
	doc, err := c.do(ctx, op, http.MethodGet, u, nil, false)
	if err != nil {
		return connector.PollPage{}, err
	}
	objs, serverTime, err := cdcObjects(doc, o.name)
	if err != nil {
		return connector.PollPage{}, c.malformed(op, false, "CDCResponse", err)
	}
	recs, err := c.records(op, o.name, objs)
	if err != nil {
		return connector.PollPage{}, err
	}
	// The response covers changes up to the server's response time; the
	// cursor stays settle behind it (and behind our own clock) so that
	// changes still becoming visible are re-read by the overlap.
	ref := now
	if !serverTime.IsZero() && serverTime.Before(ref) {
		ref = serverTime
	}
	next := max(cur.Since, ref.Add(-c.poll.Settle.D).UnixMilli())
	if len(objs) >= maxResults {
		c.log.Warn("qbo CDC response truncated; reading the window through the Query API",
			"connection", c.id, "stream", stream, "changed_since", changedSince.UTC().Format(time.RFC3339))
		nc := pollCursor{Since: cur.Since, Fallback: &fallbackState{From: changedSince.UnixMilli(), Until: next}}
		return c.page(recs, nc, true)
	}
	return c.page(recs, pollCursor{Since: next}, false)
}

func (c *Connector) page(recs []connector.Record, cur pollCursor, more bool) (connector.PollPage, error) {
	b, err := json.Marshal(cur)
	if err != nil {
		return connector.PollPage{}, err
	}
	return connector.PollPage{Records: recs, Cursor: b, More: more}, nil
}

// pollQuery reads one page of the Query API fallback.
func (c *Connector) pollQuery(ctx context.Context, o objectInfo, cur pollCursor) (connector.PollPage, error) {
	const op = "poll_query"
	fb := *cur.Fallback
	start := max(fb.Start, 1)
	stmt := fmt.Sprintf("select * from %s where MetaData.LastUpdatedTime >= %s and Active in (true, false) orderby MetaData.LastUpdatedTime startposition %d maxresults %d",
		o.name, quote(queryTime(fb.From)), start, maxResults)
	objs, err := c.query(ctx, op, o.name, stmt)
	if err != nil {
		return connector.PollPage{}, err
	}
	all, err := c.records(op, o.name, objs)
	if err != nil {
		return connector.PollPage{}, err
	}
	seen := map[string]bool{}
	if start == 1 {
		for _, id := range fb.Seen {
			seen[id] = true
		}
	}
	fromSec := time.UnixMilli(fb.From).Truncate(time.Second).UnixMilli()
	recs := make([]connector.Record, 0, len(all))
	var maxTS int64
	for _, r := range all {
		ts := r.ModifiedAt.UnixMilli()
		if ts > maxTS {
			maxTS = ts
		}
		if ts <= fromSec && seen[r.ID] {
			continue
		}
		recs = append(recs, r)
	}
	if len(objs) < maxResults {
		// The query reached the end of the result: everything changed since
		// the truncated window's start up to now has been read.
		return c.page(recs, pollCursor{Since: max(cur.Since, fb.Until)}, false)
	}
	next := fb
	if maxTS > fromSec {
		next = fallbackState{From: maxTS, Until: fb.Until}
		for _, r := range all {
			if r.ModifiedAt.UnixMilli() == maxTS {
				next.Seen = append(next.Seen, r.ID)
			}
		}
	} else {
		// A full page with a single timestamp: page by position within it.
		next.Start = start + len(objs)
		next.Seen = nil
	}
	return c.page(recs, pollCursor{Since: cur.Since, Fallback: &next}, true)
}

// cdcObjects extracts the objects of objectType and the response time from
// {"CDCResponse":[{"QueryResponse":[{"Customer":[...]}, ...]}],"time":...}.
func cdcObjects(doc map[string]any, objectType string) ([]map[string]any, time.Time, error) {
	var serverTime time.Time
	if s, ok := doc["time"].(string); ok {
		if t, err := parseTime(s); err == nil {
			serverTime = t
		}
	}
	resps, ok := doc["CDCResponse"].([]any)
	if !ok {
		return nil, serverTime, fmt.Errorf("missing CDCResponse array")
	}
	var out []map[string]any
	for _, r := range resps {
		rm, ok := r.(map[string]any)
		if !ok {
			return nil, serverTime, fmt.Errorf("CDCResponse element is %T", r)
		}
		qrs, _ := rm["QueryResponse"].([]any)
		for _, q := range qrs {
			qm, ok := q.(map[string]any)
			if !ok {
				return nil, serverTime, fmt.Errorf("QueryResponse element is %T", q)
			}
			objs, err := entities(qm, objectType)
			if err != nil {
				return nil, serverTime, err
			}
			out = append(out, objs...)
		}
	}
	return out, serverTime, nil
}
