package keyset

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// model is a simulated timestamp-indexed source used only by these tests. A
// record's modifications become visible in the index after a lag; the index
// shows the newest visible version, as search indexes do.
type model struct {
	versions map[string][]version
	rng      *rand.Rand
}

type version struct {
	mod, visibleAt int64
}

func (m *model) modify(id string, now, lag int64) {
	m.versions[id] = append(m.versions[id], version{mod: now, visibleAt: now + lag})
}

// indexed returns the visible modification time of every record at now.
func (m *model) indexed(now int64) map[string]int64 {
	out := map[string]int64{}
	for id, vs := range m.versions {
		best := int64(-1)
		for _, v := range vs {
			if v.visibleAt <= now && v.mod > best {
				best = v.mod
			}
		}
		if best >= 0 {
			out[id] = best
		}
	}
	return out
}

// query answers a window the way the real sources do: normal windows sorted
// by modification time with an unspecified (here: random) order among equal
// timestamps; tie windows sorted by id, by id keyset or by page number.
func (m *model) query(w Window, n int, paged bool, now int64) ([]Item, bool) {
	idx := m.indexed(now)
	var items []Item
	for id, mod := range idx {
		if w.Tie {
			if mod == w.TS && (paged || w.After == "" || id > w.After) {
				items = append(items, Item{ID: id, Modified: mod})
			}
		} else if mod >= w.From && mod <= w.Until {
			items = append(items, Item{ID: id, Modified: mod})
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	if !w.Tie {
		m.rng.Shuffle(len(items), func(i, j int) { items[i], items[j] = items[j], items[i] })
		sort.SliceStable(items, func(i, j int) bool { return items[i].Modified < items[j].Modified })
	}
	start := 0
	if w.Tie && paged {
		start = w.Page * n
	}
	if start > len(items) {
		start = len(items)
	}
	items = items[start:]
	if len(items) > n {
		items = items[:n]
	}
	for i := range items {
		items[i].Index = i
	}
	return items, len(items) == n
}

func TestPollingEmitsEveryRecordAndRespectsSettle(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		settle := rapid.Int64Range(0, 30).Draw(t, "settle_ms")
		overlap := rapid.Int64Range(0, 60).Draw(t, "overlap_ms")
		paged := rapid.Bool().Draw(t, "paged_ties")
		records := rapid.IntRange(1, 25).Draw(t, "records")
		fixedN := rapid.IntRange(1, 5).Draw(t, "page_size")
		m := &model{versions: map[string][]version{}, rng: rand.New(rand.NewSource(rapid.Int64().Draw(t, "seed")))}
		settleD, overlapD := time.Duration(settle)*time.Millisecond, time.Duration(overlap)*time.Millisecond

		now := int64(1_000)
		var cur Cursor
		continuing := false
		emitted := map[string]map[int64]bool{}

		poll := func() bool {
			nowT := time.UnixMilli(now)
			w := cur.Window(nowT, settleD, overlapD, continuing)
			n := fixedN
			if !paged {
				n = rapid.IntRange(1, 5).Draw(t, "n")
			}
			page, full := m.query(w, n, paged, now)
			next, emit, more := Step(cur, w, page, full, nowT, settleD)
			if next.TS < cur.TS {
				t.Fatalf("cursor moved backwards: %+v -> %+v", cur, next)
			}
			if horizon := now - settle - 1; next.TS > cur.TS && next.TS > horizon {
				t.Fatalf("cursor %d moved past now-settle %d", next.TS, horizon)
			}
			for _, it := range emit {
				if emitted[it.ID] == nil {
					emitted[it.ID] = map[int64]bool{}
				}
				emitted[it.ID][it.Modified] = true
			}
			// Round-trip through the persisted form, as the poller does.
			dec, err := Decode(next.Encode())
			if err != nil || !Equal(dec, next) {
				t.Fatalf("cursor round trip: %+v -> %+v (%v)", next, dec, err)
			}
			cur, continuing = dec, more
			return more
		}

		steps := rapid.IntRange(1, 150).Draw(t, "steps")
		for i := 0; i < steps; i++ {
			switch rapid.IntRange(0, 2).Draw(t, "action") {
			case 0:
				k := rapid.IntRange(1, records).Draw(t, "burst")
				for j := 0; j < k; j++ {
					id := fmt.Sprintf("%04d", rapid.IntRange(1, records).Draw(t, "id"))
					m.modify(id, now, rapid.Int64Range(0, settle).Draw(t, "lag"))
				}
			case 1:
				now += rapid.Int64Range(0, 10).Draw(t, "dt")
			case 2:
				poll()
			}
		}

		// Quiescence: no more changes, every lag elapsed.
		now += settle + 2
		for round := 0; round < 3; round++ {
			for i := 0; poll(); i++ {
				if i > 10_000 {
					t.Fatalf("polling does not terminate; cursor %+v", cur)
				}
			}
			now++
		}
		for id, vs := range m.versions {
			final := int64(-1)
			for _, v := range vs {
				if v.mod > final {
					final = v.mod
				}
			}
			if !emitted[id][final] {
				t.Fatalf("record %s final version %d never emitted (emitted %v, cursor %+v)", id, final, emitted[id], cur)
			}
		}
	})
}

func TestCursorJSONForm(t *testing.T) {
	c := Cursor{TS: 1700000000123, IDs: []string{"7", "9"}, TieID: "9", Page: 2}
	got := string(c.Encode())
	want := `{"ts":1700000000123,"ids":["7","9"],"tie":"9","page":2}`
	if got != want {
		t.Fatalf("encode = %s, want %s", got, want)
	}
	if got := string(Cursor{}.Encode()); got != `{"ts":0,"ids":[]}` {
		t.Fatalf("zero cursor = %s", got)
	}
	for _, bad := range []string{`{"ts":1,"ids":[],"extra":1}`, `{"ts":-1,"ids":[]}`, `{"ts":1,"ids":[],"tie":"3"}`, `{"ts":1,"ids":[],"seen":2}`, `[1]`} {
		if _, err := Decode(json.RawMessage(bad)); err == nil {
			t.Errorf("Decode(%s) accepted", bad)
		}
	}
	if c, err := Decode(nil); err != nil || !Equal(c, Cursor{}) {
		t.Fatalf("Decode(nil) = %+v, %v", c, err)
	}
}

func items(spec string) []Item {
	var out []Item
	for i, f := range strings.Fields(spec) {
		var id string
		var mod int64
		if _, err := fmt.Sscanf(strings.Replace(f, "@", " ", 1), "%s %d", &id, &mod); err != nil {
			panic(err)
		}
		out = append(out, Item{ID: id, Modified: mod, Index: i})
	}
	return out
}

func ids(it []Item) string {
	var s []string
	for _, x := range it {
		s = append(s, x.ID)
	}
	return strings.Join(s, ",")
}

func TestAdvanceCases(t *testing.T) {
	now := time.UnixMilli(10_000)
	const settle = time.Second // horizon 8999

	// Drops ids already emitted at TS, carries ids at the new TS.
	c := Cursor{TS: 100, IDs: []string{"a"}}
	next, emit := Advance(c, items("a@100 b@100 c@150 d@150"), true, now, settle)
	if ids(emit) != "b,c,d" || next.TS != 150 || strings.Join(next.IDs, ",") != "c,d" || next.Tie() {
		t.Fatalf("advance: emit %s next %+v", ids(emit), next)
	}

	// Never past the horizon; ids beyond it are not carried.
	next, _ = Advance(Cursor{TS: 100}, items("x@8000 y@8500"), false, now, settle)
	if next.TS != 8500 || strings.Join(next.IDs, ",") != "y" {
		t.Fatalf("advance to page max: %+v", next)
	}
	next, _ = Advance(Cursor{TS: 100}, items("x@9500"), false, now, settle)
	if next.TS != 8999 || len(next.IDs) != 0 {
		t.Fatalf("capped at horizon: %+v", next)
	}

	// Never backwards (overlap re-read).
	next, emit = Advance(Cursor{TS: 500, IDs: []string{"p"}}, items("q@450 p@500"), false, now, settle)
	if next.TS != 500 || ids(emit) != "q" || strings.Join(next.IDs, ",") != "p" {
		t.Fatalf("overlap: emit %s next %+v", ids(emit), next)
	}

	// Full page on one timestamp enters tie mode there.
	next, emit = Advance(Cursor{TS: 100}, items("b@200 a@200"), true, now, settle)
	if !next.Tie() || next.TS != 200 || next.Page != 1 || strings.Join(next.IDs, ",") != "a,b" || ids(emit) != "b,a" {
		t.Fatalf("tie entry: %+v emit %s", next, ids(emit))
	}
	w := next.Window(now, settle, time.Minute, false)
	if !w.Tie || w.TS != 200 || w.After != "" || w.Page != 0 {
		t.Fatalf("tie window %+v", w)
	}

	// Tie pages: known ids dropped, next page, last id and count carried.
	tie := next
	next, emit = Advance(tie, items("a@200 b@200 c@200"), true, now, settle)
	if ids(emit) != "c" || next.Page != 2 || next.TieID != "c" || next.Seen != 3 || next.Prev != 0 {
		t.Fatalf("tie page: %+v emit %s", next, ids(emit))
	}
	// First pass ends (4 records): always repeated, remembering the count.
	next, _ = Advance(next, items("d@200"), false, now, settle)
	if next.Page != 1 || next.TieID != "" || next.Seen != 0 || next.Prev != 5 || strings.Join(next.IDs, ",") != "a,b,c,d" {
		t.Fatalf("first pass end: %+v", next)
	}
	// A record left TS during the second pass (3 records): repeated again.
	again, _ := Advance(next, items("a@200 c@200 d@200"), false, now, settle)
	if !again.Tie() || again.Page != 1 || again.Prev != 4 {
		t.Fatalf("shrunk pass: %+v", again)
	}
	// Same count as the previous pass: leaves tie mode at TS+1.
	clean, _ := Advance(again, items("a@200 c@200 d@200"), false, now, settle)
	if clean.Tie() || clean.TS != 201 || len(clean.IDs) != 0 {
		t.Fatalf("tie exit: %+v", clean)
	}
	// Stable pass at the horizon: restarts with the same count and waits.
	atHorizon := Cursor{TS: 8999, IDs: []string{"a"}, Page: 1, Prev: 2}
	stay, _ := Advance(atHorizon, items("a@8999"), false, now, settle)
	if !Equal(stay, atHorizon) {
		t.Fatalf("tie at horizon moved: %+v", stay)
	}
}

func TestStepMore(t *testing.T) {
	now := time.UnixMilli(10_000)
	settle := time.Second
	// A full overlap-only page makes no progress but asks to continue without overlap.
	c := Cursor{TS: 5000, IDs: []string{"z"}}
	w := c.Window(now, settle, 2*time.Second, false)
	if w.From != 3000 || w.Until != 8999 {
		t.Fatalf("window %+v", w)
	}
	next, _, more := Step(c, w, items("a@3100 b@3200"), true, now, settle)
	if !more || next.TS != 5000 {
		t.Fatalf("overlap stall: more=%v next=%+v", more, next)
	}
	if w2 := next.Window(now, settle, 2*time.Second, more); w2.From != 5000 {
		t.Fatalf("continuing window %+v", w2)
	}
	// A partial page ends the burst.
	_, _, more = Step(c, Window{From: 5000, Until: 9000}, items("a@6000"), false, now, settle)
	if more {
		t.Fatal("partial page reported more")
	}
	// A clean tie pass that cannot leave the horizon ends the burst.
	h := Cursor{TS: 8999, IDs: []string{"a", "b", "c"}, Page: 2, TieID: "b", Seen: 2, Prev: 4}
	_, _, more = Step(h, h.Window(now, settle, 0, true), items("c@8999"), false, now, settle)
	if more {
		t.Fatal("waiting tie pass reported more")
	}
}
