// Package keyset implements the incremental-read cursor shared by connectors
// whose sources can only be queried by modification time (HubSpot CRM search,
// ClickUp Filtered Team Tasks).
//
// Such sources have three properties that make naive paging unsafe:
//
//   - Deep pagination is capped or unstable (HubSpot search stops at 10,000
//     results; page numbers shift when records change during the walk).
//   - Many records can share one modification timestamp (bulk imports), so
//     "modified > last seen" skips records and "modified >= last seen" can
//     return the same full page forever.
//   - The search index lags behind writes, so the newest timestamps are not
//     yet complete.
//
// The cursor therefore re-queries from its timestamp instead of paging, keeps
// the ids already emitted at that timestamp so they are not re-emitted
// forever, switches to a tie mode that walks one timestamp by id (or by page
// for APIs without an id filter) when a whole page shares a timestamp, and
// never advances past now minus a settle delay. Every query window is closed
// at the same horizon, so records still inside the index lag window are never
// assumed complete.
//
// Guarantee (checked by the property test): if the source's index lag is at
// most the settle delay, repeated polling emits every record's latest version
// at least once, and the cursor never moves past now minus settle. Duplicates
// are possible (overlap re-reads, page boundaries) and are dropped downstream
// by version and payload.
package keyset

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"time"
)

// Cursor is a keyset position. Its JSON form is persisted in the cursors
// table atomically with the records of the page that produced it.
type Cursor struct {
	// TS is a modification time in Unix milliseconds: records modified at or
	// after TS are (re)read by the next query.
	TS int64 `json:"ts"`
	// IDs are the ids already emitted with modification time exactly TS.
	IDs []string `json:"ids"`
	// TieID is, in tie mode, the last id of the previous tie page; id-keyset
	// sources continue with "id > TieID". Empty at the start of a tie pass.
	TieID string `json:"tie,omitempty"`
	// Page is zero outside tie mode. In tie mode it is the 1-based number of
	// the next tie page; page-numbered sources request page Page-1.
	Page int `json:"page,omitempty"`
	// Seen counts the records returned so far by the current tie pass.
	Seen int `json:"seen,omitempty"`
	// Prev is 1 + the number of records the previous complete tie pass
	// returned (0: no previous pass). Tie mode ends only after a pass that
	// returned as many records as the pass before it. On page-numbered
	// sources a record leaving TS mid-pass shifts later records onto pages
	// already read, so they are skipped; the set at TS can only shrink (new
	// records arrive above the settle horizon), so a pass with an unchanged
	// count saw no removal and therefore returned every record at TS.
	Prev int `json:"prev,omitempty"`
}

// Tie reports whether the cursor is in tie mode.
func (c Cursor) Tie() bool { return c.Page > 0 }

// Item is one record of a page as the cursor sees it.
type Item struct {
	ID string
	// Modified is the value of the property the source filters and sorts by,
	// in Unix milliseconds.
	Modified int64
	// Index is the caller's position of the record in its own page, carried
	// through so the caller can map emitted items back to records.
	Index int
}

// Decode parses a persisted cursor. A nil or empty position yields the zero
// cursor, which reads from the beginning of time.
func Decode(raw json.RawMessage) (Cursor, error) {
	var c Cursor
	if len(bytes.TrimSpace(raw)) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return c, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return Cursor{}, fmt.Errorf("keyset: decode cursor: %w", err)
	}
	if c.TS < 0 || c.Page < 0 || c.Seen < 0 || c.Prev < 0 {
		return Cursor{}, fmt.Errorf("keyset: invalid cursor %s", raw)
	}
	if c.Page == 0 && (c.TieID != "" || c.Seen != 0 || c.Prev != 0) {
		return Cursor{}, fmt.Errorf("keyset: tie fields outside tie mode in %s", raw)
	}
	return c, nil
}

// Encode returns the persisted JSON form.
func (c Cursor) Encode() json.RawMessage {
	if c.IDs == nil {
		c.IDs = []string{}
	}
	b, err := json.Marshal(c)
	if err != nil {
		// A struct of strings and integers always marshals.
		panic(err)
	}
	return b
}

// Horizon returns the newest modification time (Unix ms) a query may treat
// as complete: the last whole millisecond before now minus settle. The
// millisecond containing now-settle is excluded because records can still be
// modified within it; with settle 0 that is the current millisecond.
func Horizon(now time.Time, settle time.Duration) int64 {
	return now.Add(-settle).UnixMilli() - 1
}

// Window is the query the cursor asks the source for.
type Window struct {
	// Tie selects a tie query: records modified exactly at TS, ordered by id,
	// after id After (id-keyset sources) or page Page (0-based, page-numbered
	// sources).
	Tie   bool
	TS    int64
	After string
	Page  int
	// From and Until bound a normal query (inclusive, Unix ms): records with
	// From <= modified <= Until, ordered by modification time ascending.
	From, Until int64
}

// Overlapped reports whether a normal window re-reads history below the
// cursor (overlap absorbing index lag beyond the settle delay).
func (w Window) Overlapped(c Cursor) bool { return !w.Tie && w.From < c.TS }

// Window returns the next query for c. Overlap re-reads that much history
// below TS; it is skipped while continuing a burst of pages (continuing is
// the More flag of the previous Step), because an overlap region holding a
// full page would otherwise be re-read forever.
func (c Cursor) Window(now time.Time, settle, overlap time.Duration, continuing bool) Window {
	if c.Tie() {
		return Window{Tie: true, TS: c.TS, After: c.TieID, Page: c.Page - 1}
	}
	from := c.TS
	if !continuing && overlap > 0 {
		from -= overlap.Milliseconds()
		if from < 0 {
			from = 0
		}
	}
	return Window{From: from, Until: Horizon(now, settle)}
}

// Advance computes the next cursor from a page and returns the items to
// emit. full reports that the page was limited by the page size (more
// records may match the same query). The page must be in the order of the
// query: modification time ascending for normal windows, the source's id
// order for tie windows.
//
// Normal mode: items at TS whose id is in IDs are dropped; TS becomes
// min(max modified in page, now - settle) but never decreases; the ids at
// the new TS are carried. A full page whose items all share one timestamp
// enters tie mode at that timestamp.
//
// Tie mode: known ids are dropped and new ones added to IDs. A full page
// moves to the next tie page. When a pass is exhausted it is repeated unless
// it returned as many records as the previous pass and TS+1 is within the
// settle horizon; then tie mode ends at TS+1.
func Advance(c Cursor, page []Item, full bool, now time.Time, settle time.Duration) (Cursor, []Item) {
	limit := Horizon(now, settle)
	known := make(map[string]bool, len(c.IDs))
	for _, id := range c.IDs {
		known[id] = true
	}
	var emit []Item
	for _, it := range page {
		if it.Modified == c.TS && known[it.ID] {
			continue
		}
		emit = append(emit, it)
	}

	if c.Tie() {
		next := Cursor{TS: c.TS, IDs: append([]string(nil), c.IDs...), TieID: c.TieID, Page: c.Page, Seen: c.Seen, Prev: c.Prev}
		for _, it := range emit {
			if it.Modified == c.TS && !known[it.ID] {
				known[it.ID] = true
				next.IDs = append(next.IDs, it.ID)
			}
		}
		next.IDs = normalize(next.IDs)
		seen := c.Seen + len(page)
		switch {
		case full:
			next.Page, next.Seen = c.Page+1, seen
			if len(page) > 0 {
				next.TieID = page[len(page)-1].ID
			}
		case c.Prev == seen+1 && c.TS+1 <= limit:
			// Stable pass: every record at TS has been emitted.
			next = Cursor{TS: c.TS + 1}
		default:
			// First pass, a pass whose count changed, or a stable pass while TS
			// is still at the horizon: start another pass.
			next.Page, next.TieID, next.Seen, next.Prev = 1, "", 0, seen+1
		}
		return next, emit
	}

	if len(page) == 0 {
		return c, emit
	}
	minM, maxM := page[0].Modified, page[0].Modified
	for _, it := range page[1:] {
		if it.Modified < minM {
			minM = it.Modified
		}
		if it.Modified > maxM {
			maxM = it.Modified
		}
	}
	ts := maxM
	if ts > limit {
		ts = limit
	}
	if ts < c.TS {
		ts = c.TS
	}
	var ids []string
	if ts == c.TS {
		ids = append(ids, c.IDs...)
	}
	for _, it := range page {
		if it.Modified == ts {
			ids = append(ids, it.ID)
		}
	}
	next := Cursor{TS: ts, IDs: normalize(ids)}
	if full && minM == maxM && maxM == ts {
		// Every record of a full page shares one timestamp: re-querying
		// "modified >= ts" can return this same page forever. Walk ts in tie
		// mode; the ids emitted so far are skipped there.
		next.Page = 1
	}
	return next, emit
}

// Step applies Advance for a page read through window w (which must be
// c.Window(...)) and reports whether another page is immediately available.
func Step(c Cursor, w Window, page []Item, full bool, now time.Time, settle time.Duration) (Cursor, []Item, bool) {
	next, emit := Advance(c, page, full, now, settle)
	progressed := !Equal(next, c)
	// A stable pass that must wait for the horizon restarts itself with the
	// same Prev; reading it again immediately would only spin.
	waiting := c.Tie() && !full && next.Tie() && next.Prev == c.Prev
	more := progressed && !waiting && (c.Tie() || next.Tie() || full)
	if full && w.Overlapped(c) {
		// The overlap region alone filled the page; continue from TS without
		// overlap so the burst makes progress.
		more = true
	}
	return next, emit, more
}

// Equal reports whether two cursors denote the same position.
func Equal(a, b Cursor) bool {
	if a.TS != b.TS || a.TieID != b.TieID || a.Page != b.Page || a.Seen != b.Seen || a.Prev != b.Prev || len(a.IDs) != len(b.IDs) {
		return false
	}
	x, y := normalize(append([]string(nil), a.IDs...)), normalize(append([]string(nil), b.IDs...))
	for i := range x {
		if x[i] != y[i] {
			return false
		}
	}
	return true
}

func normalize(ids []string) []string {
	if len(ids) == 0 {
		return nil
	}
	sort.Strings(ids)
	out := ids[:1]
	for _, id := range ids[1:] {
		if id != out[len(out)-1] {
			out = append(out, id)
		}
	}
	return out
}
