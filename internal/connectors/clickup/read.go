package clickup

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

// taskHead is the part of a task object the connector interprets; the
// native document is the whole task, decoded with json.Number.
type taskHead struct {
	ID           string `json:"id"`
	DateUpdated  string `json:"date_updated"`
	DateCreated  string `json:"date_created"`
	Archived     bool   `json:"archived"`
	CustomFields []struct {
		ID    string          `json:"id"`
		Value json.RawMessage `json:"value"`
	} `json:"custom_fields"`
	// List is the task's home List; Locations are the other Lists of a task
	// in multiple Lists.
	List struct {
		ID string `json:"id"`
	} `json:"list"`
	Locations []struct {
		ID string `json:"id"`
	} `json:"locations"`
}

// inScope reports whether the task's home List or one of its other
// locations is in settings.list_ids; known is false when the task names no
// List at all.
func (c *Connector) inScope(h taskHead) (in, known bool) {
	if h.List.ID != "" {
		known = true
		if c.lists[h.List.ID] {
			return true, true
		}
	}
	for _, l := range h.Locations {
		if l.ID != "" {
			known = true
			if c.lists[l.ID] {
				return true, true
			}
		}
	}
	return false, known
}

type tasksPage struct {
	Tasks    []json.RawMessage `json:"tasks"`
	LastPage *bool             `json:"last_page"`
}

// full reports whether more tasks may follow this page.
func (p tasksPage) full() bool {
	if p.LastPage != nil && *p.LastPage {
		return false
	}
	return len(p.Tasks) >= pageSize
}

// record converts a task object. Version and ModifiedAt come from
// date_updated (Unix ms as a string). Archived tasks are tombstones.
func (c *Connector) record(raw json.RawMessage) (connector.Record, taskHead, error) {
	var h taskHead
	if err := json.Unmarshal(raw, &h); err != nil {
		return connector.Record{}, h, fmt.Errorf("clickup: decode task: %w", err)
	}
	if h.ID == "" {
		return connector.Record{}, h, fmt.Errorf("clickup: task without id")
	}
	ms, err := strconv.ParseInt(h.DateUpdated, 10, 64)
	if err != nil {
		return connector.Record{}, h, fmt.Errorf("clickup: task %s: date_updated %q: %w", h.ID, h.DateUpdated, err)
	}
	rec := connector.Record{ObjectType: ObjectType, ID: h.ID, Version: ms, ModifiedAt: time.UnixMilli(ms).UTC(), PayloadSchema: 1}
	if h.Archived {
		rec.Deleted = true
		return rec, h, nil
	}
	doc, err := mapping.DecodeDocument(raw)
	if err != nil {
		return connector.Record{}, h, err
	}
	rec.Data = doc
	return rec, h, nil
}

func (c *Connector) readError(op string, err error) error {
	return &connector.Error{Class: connector.ClassRetryable, Connection: c.id, Op: op, Sent: true, Err: err}
}

func (c *Connector) taskURL(id string, rest ...string) string {
	u := c.s.APIBase + "/v2/task/" + url.PathEscape(id)
	for _, r := range rest {
		u += "/" + url.PathEscape(r)
	}
	return u
}

// Fetch implements connector.Fetcher with GET /v2/task/{id}; 404 is a tombstone.
//
// Get Task reads any task of the Workspace, while the connection's scope is
// settings.list_ids, and ClickUp webhooks fire for every task of the
// Workspace (or of the webhook's location). A task whose home List and other
// locations are all outside list_ids is reported as a tombstone without its
// document, exactly as if it did not exist: out-of-scope content never
// reaches intake (as an unmatched record or through identity resolution),
// and a linked task moved out of scope reads the same here as in List, which
// omits it. The tombstone keeps the task's date_updated as its version, so a
// later in-scope observation supersedes it.
func (c *Connector) Fetch(ctx context.Context, objectType string, ids []string) ([]connector.Record, error) {
	if err := c.checkType("fetch", objectType); err != nil {
		return nil, err
	}
	var out []connector.Record
	for _, id := range ids {
		resp, err := c.do(ctx, httpx.Request{Op: "get_task", Method: http.MethodGet, URL: c.taskURL(id)})
		if err != nil {
			if connector.ClassOf(err) == connector.ClassNotFound {
				out = append(out, connector.Record{ObjectType: ObjectType, ID: id, Deleted: true, PayloadSchema: 1})
				continue
			}
			return nil, err
		}
		rec, h, err := c.record(resp.Body)
		if err != nil {
			return nil, c.readError("get_task", err)
		}
		in, known := c.inScope(h)
		if !known {
			// Scope cannot be established; returning the document could leak
			// an out-of-scope task, and a tombstone could delete an in-scope
			// one. Rejected: the fetch dead-letters after its retries.
			return nil, c.rejected("get_task", fmt.Sprintf("task %s names no list (list.id, locations); cannot check it against settings.list_ids", h.ID))
		}
		if !in {
			rec.Deleted, rec.Data = true, nil
		}
		out = append(out, rec)
	}
	return out, nil
}

// Streams implements connector.Poller.
func (c *Connector) Streams() []string {
	if c.poll == nil {
		return nil
	}
	return []string{ObjectType}
}

// CursorAt implements connector.CursorResetter.
func (c *Connector) CursorAt(stream string, t time.Time) (json.RawMessage, error) {
	if err := c.checkType("cursor_at", stream); err != nil {
		return nil, err
	}
	return keyset.Cursor{TS: max(t.UnixMilli(), 0)}.Encode(), nil
}

// teamTasksURL builds a Filtered Team Tasks request scoped to the configured
// lists.
func (c *Connector) teamTasksURL(q url.Values) string {
	q.Set("subtasks", "true")
	for _, l := range c.s.ListIDs {
		q.Add("list_ids[]", l)
	}
	return c.s.APIBase + "/v2/team/" + c.s.TeamID + "/task?" + q.Encode()
}

func (c *Connector) teamTasks(ctx context.Context, op string, q url.Values) (tasksPage, error) {
	resp, err := c.do(ctx, httpx.Request{Op: op, Method: http.MethodGet, URL: c.teamTasksURL(q)})
	if err != nil {
		return tasksPage{}, err
	}
	var p tasksPage
	if err := json.Unmarshal(resp.Body, &p); err != nil {
		return tasksPage{}, c.readError(op, fmt.Errorf("decode response: %w", err))
	}
	return p, nil
}

// windowQuery is the Filtered Team Tasks query for a keyset window. Both
// date filters are strict, so [From, Until] becomes gt From-1, lt Until+1.
// Tie windows (one millisecond) are ordered by id so pages are stable.
func (c *Connector) windowQuery(w keyset.Window, reverse bool) url.Values {
	q := url.Values{}
	q.Set("include_closed", strconv.FormatBool(c.includeClosed))
	ms := func(v int64) string { return strconv.FormatInt(v, 10) }
	if w.Tie {
		q.Set("order_by", "id")
		q.Set("date_updated_gt", ms(w.TS-1))
		q.Set("date_updated_lt", ms(w.TS+1))
		q.Set("page", strconv.Itoa(w.Page))
		return q
	}
	q.Set("order_by", "updated")
	q.Set("reverse", strconv.FormatBool(reverse))
	q.Set("date_updated_gt", ms(w.From-1))
	q.Set("date_updated_lt", ms(w.Until+1))
	q.Set("page", "0")
	return q
}

type order int

const (
	orderNone order = iota // fewer than two distinct timestamps
	orderAsc
	orderDesc
	orderMixed
)

func pageOrder(items []keyset.Item) order {
	up, down := false, false
	for i := 1; i < len(items); i++ {
		switch {
		case items[i].Modified > items[i-1].Modified:
			up = true
		case items[i].Modified < items[i-1].Modified:
			down = true
		}
	}
	switch {
	case up && down:
		return orderMixed
	case up:
		return orderAsc
	case down:
		return orderDesc
	}
	return orderNone
}

// Poll implements connector.Poller over Filtered Team Tasks with the keyset
// cursor.
//
// The keyset cursor needs ascending date_updated order for full pages (a full
// page must hold the oldest tasks of the window). ClickUp documents
// order_by=updated and a `reverse` flag but not the direction either one
// yields, so the connector verifies it on every page: a descending page
// flips the flag (and is not used to advance), a page mixing directions is
// an error. A full page whose tasks share one timestamp gives no evidence;
// until the direction is confirmed such a page is checked with one probe for
// older tasks in the window. Pages that are not full contain the whole
// window, so their order does not matter.
func (c *Connector) Poll(ctx context.Context, stream string, position json.RawMessage) (connector.PollPage, error) {
	if c.poll == nil {
		return connector.PollPage{}, connector.Unavailable(c.id, "poll", "polling is not configured for this connection")
	}
	if err := c.checkType("poll", stream); err != nil {
		return connector.PollPage{}, err
	}
	cur, err := keyset.Decode(position)
	if err != nil {
		return connector.PollPage{}, &connector.Error{Class: connector.ClassRejected, Connection: c.id, Op: "poll", Err: err}
	}
	c.pollMu.Lock()
	continuing, reverse, ascending := c.continuing, c.reverse, c.ascending
	c.pollMu.Unlock()

	now := c.clock.Now()
	settle := c.poll.Settle.D
	w := cur.Window(now, settle, c.poll.Overlap.D, continuing)
	if !w.Tie && w.Until < w.From {
		return connector.PollPage{Cursor: cur.Encode()}, nil
	}
	p, err := c.teamTasks(ctx, "filtered_tasks", c.windowQuery(w, reverse))
	if err != nil {
		return connector.PollPage{}, err
	}
	recs := make([]connector.Record, 0, len(p.Tasks))
	items := make([]keyset.Item, 0, len(p.Tasks))
	for i, raw := range p.Tasks {
		rec, _, err := c.record(raw)
		if err != nil {
			return connector.PollPage{}, c.readError("filtered_tasks", err)
		}
		recs = append(recs, rec)
		items = append(items, keyset.Item{ID: rec.ID, Modified: rec.Version, Index: i})
	}
	full := p.full()
	if !w.Tie {
		switch pageOrder(items) {
		case orderMixed:
			return connector.PollPage{}, &connector.Error{Class: connector.ClassRetryable, Connection: c.id, Op: "poll",
				Message: fmt.Sprintf("filtered tasks with order_by=updated&reverse=%v are not ordered by date_updated", reverse)}
		case orderDesc:
			if err := c.flip(reverse); err != nil {
				return connector.PollPage{}, err
			}
			if full {
				// Newest tasks of the window: advancing past them would skip the
				// rest. Re-read the window in the corrected order.
				return c.finish(cur, nil, nil, true), nil
			}
		case orderAsc:
			c.confirm(reverse)
			ascending = true
		case orderNone:
			if full && !ascending && len(items) > 0 && items[0].Modified > w.From {
				lower, err := c.olderExist(ctx, w, items[0].Modified)
				if err != nil {
					return connector.PollPage{}, err
				}
				if lower {
					// Tasks older than this page exist in the window: the
					// page came from the newest end.
					if err := c.flip(reverse); err != nil {
						return connector.PollPage{}, err
					}
					return c.finish(cur, nil, nil, true), nil
				}
			}
		}
	}
	next, emit, more := keyset.Step(cur, w, items, full, now, settle)
	return c.finish(next, emit, recs, more), nil
}

func (c *Connector) finish(next keyset.Cursor, emit []keyset.Item, recs []connector.Record, more bool) connector.PollPage {
	page := connector.PollPage{Cursor: next.Encode(), More: more}
	for _, it := range emit {
		page.Records = append(page.Records, recs[it.Index])
	}
	c.pollMu.Lock()
	c.continuing = more
	c.pollMu.Unlock()
	return page
}

// olderExist probes the window for tasks updated before ms.
func (c *Connector) olderExist(ctx context.Context, w keyset.Window, ms int64) (bool, error) {
	q := url.Values{}
	q.Set("include_closed", strconv.FormatBool(c.includeClosed))
	q.Set("order_by", "updated")
	q.Set("date_updated_gt", strconv.FormatInt(w.From-1, 10))
	q.Set("date_updated_lt", strconv.FormatInt(ms, 10))
	q.Set("page", "0")
	p, err := c.teamTasks(ctx, "filtered_tasks_probe", q)
	if err != nil {
		return false, err
	}
	return len(p.Tasks) > 0, nil
}

// flip switches the reverse flag after a descending page. A second
// descending page after a flip means neither setting sorts ascending.
func (c *Connector) flip(used bool) error {
	c.pollMu.Lock()
	defer c.pollMu.Unlock()
	if c.reverse != used {
		return nil // another poll already flipped it
	}
	if c.flipped {
		return &connector.Error{Class: connector.ClassRetryable, Connection: c.id, Op: "poll",
			Message: "filtered tasks are sorted by date_updated descending with reverse=true and reverse=false"}
	}
	c.reverse, c.flipped, c.ascending = !used, true, false
	c.log.Warn("clickup: order_by=updated sorted descending; flipping reverse", "reverse", c.reverse)
	return nil
}

func (c *Connector) confirm(used bool) {
	c.pollMu.Lock()
	if c.reverse == used {
		c.ascending = true
	}
	c.pollMu.Unlock()
}

// List implements connector.Lister with GET /v2/list/{list_id}/task over
// every configured list. The page token is "<list index>:<page>".
func (c *Connector) List(ctx context.Context, objectType, pageToken string) ([]connector.Record, string, error) {
	if err := c.checkType("list", objectType); err != nil {
		return nil, "", err
	}
	li, pg := 0, 0
	if pageToken != "" {
		a, b, ok := strings.Cut(pageToken, ":")
		var e1, e2 error
		li, e1 = strconv.Atoi(a)
		pg, e2 = strconv.Atoi(b)
		if !ok || e1 != nil || e2 != nil || li < 0 || li >= len(c.s.ListIDs) || pg < 0 {
			return nil, "", c.rejected("list", fmt.Sprintf("invalid page token %q", pageToken))
		}
	}
	q := url.Values{}
	q.Set("page", strconv.Itoa(pg))
	q.Set("include_closed", "true")
	q.Set("subtasks", "true")
	q.Set("archived", "false")
	resp, err := c.do(ctx, httpx.Request{Op: "list_tasks", Method: http.MethodGet,
		URL: c.s.APIBase + "/v2/list/" + c.s.ListIDs[li] + "/task?" + q.Encode()})
	if err != nil {
		return nil, "", err
	}
	var p tasksPage
	if err := json.Unmarshal(resp.Body, &p); err != nil {
		return nil, "", c.readError("list_tasks", fmt.Errorf("decode response: %w", err))
	}
	var out []connector.Record
	for _, raw := range p.Tasks {
		rec, _, err := c.record(raw)
		if err != nil {
			return nil, "", c.readError("list_tasks", err)
		}
		if !rec.Deleted {
			out = append(out, rec)
		}
	}
	next := ""
	switch {
	case p.full():
		next = fmt.Sprintf("%d:%d", li, pg+1)
	case li+1 < len(c.s.ListIDs):
		next = fmt.Sprintf("%d:0", li+1)
	}
	return out, next, nil
}
