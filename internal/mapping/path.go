package mapping

import (
	"fmt"
	"strconv"
	"strings"
)

// Path addresses a value inside a native document.
//
// Syntax: segments separated by '.', each a member name optionally followed
// by selectors. A selector is either an index "[3]" or a match "[key=value]"
// that selects the first array element whose member key equals value (as a
// string). Examples:
//
//	properties.name                         HubSpot property
//	PrimaryEmailAddr.Address                QuickBooks nested object
//	custom_fields[id=0a52c486].value        ClickUp custom field by id
//	email                                   PostgreSQL column
//
// Member names cannot contain '.', '[' or ']'. The textual form returned by
// String is the identity of the path: shadows and patches are keyed by it.
type Path struct {
	text string
	segs []segment
}

type segment struct {
	name string
	sels []selector
}

type selector struct {
	index    int // >= 0 for index selectors
	key, val string
}

func (s selector) isIndex() bool { return s.key == "" }

// ParsePath parses a path expression.
func ParsePath(text string) (Path, error) {
	if text == "" {
		return Path{}, fmt.Errorf("mapping: empty path")
	}
	var p Path
	p.text = text
	for _, raw := range splitTopLevel(text) {
		if raw == "" {
			return Path{}, fmt.Errorf("mapping: path %q: empty segment", text)
		}
		seg, err := parseSegment(raw)
		if err != nil {
			return Path{}, fmt.Errorf("mapping: path %q: %w", text, err)
		}
		p.segs = append(p.segs, seg)
	}
	return p, nil
}

// MustParsePath is ParsePath for constants.
func MustParsePath(text string) Path {
	p, err := ParsePath(text)
	if err != nil {
		panic(err)
	}
	return p
}

// splitTopLevel splits on '.' outside selector brackets, so selector values
// may contain dots.
func splitTopLevel(s string) []string {
	var out []string
	depth, start := 0, 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '[':
			depth++
		case ']':
			depth--
		case '.':
			if depth == 0 {
				out = append(out, s[start:i])
				start = i + 1
			}
		}
	}
	return append(out, s[start:])
}

func parseSegment(raw string) (segment, error) {
	i := strings.IndexByte(raw, '[')
	if i < 0 {
		if strings.ContainsAny(raw, "]") {
			return segment{}, fmt.Errorf("unbalanced ']' in %q", raw)
		}
		return segment{name: raw}, nil
	}
	seg := segment{name: raw[:i]}
	if seg.name == "" {
		return segment{}, fmt.Errorf("selector without member name in %q", raw)
	}
	rest := raw[i:]
	for rest != "" {
		if rest[0] != '[' {
			return segment{}, fmt.Errorf("unexpected %q after selector", rest)
		}
		j := strings.IndexByte(rest, ']')
		if j < 0 {
			return segment{}, fmt.Errorf("unterminated selector in %q", raw)
		}
		body := rest[1:j]
		rest = rest[j+1:]
		if k := strings.IndexByte(body, '='); k >= 0 {
			if k == 0 {
				return segment{}, fmt.Errorf("empty selector key in %q", raw)
			}
			seg.sels = append(seg.sels, selector{index: -1, key: body[:k], val: body[k+1:]})
			continue
		}
		n, err := strconv.Atoi(body)
		if err != nil || n < 0 {
			return segment{}, fmt.Errorf("invalid index %q", body)
		}
		seg.sels = append(seg.sels, selector{index: n})
	}
	return seg, nil
}

// String returns the path text.
func (p Path) String() string { return p.text }

// IsZero reports whether p is the zero Path.
func (p Path) IsZero() bool { return len(p.segs) == 0 }

// Root returns the first member name (for example "properties" or a column name).
func (p Path) Root() string {
	if len(p.segs) == 0 {
		return ""
	}
	return p.segs[0].name
}

// Get returns the value at p in doc. The boolean is false when any step is
// absent; a present JSON null yields (nil, true).
func (p Path) Get(doc map[string]any) (any, bool) {
	var cur any = doc
	for _, seg := range p.segs {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		cur, ok = m[seg.name]
		if !ok {
			return nil, false
		}
		for _, sel := range seg.sels {
			arr, ok := cur.([]any)
			if !ok {
				return nil, false
			}
			if sel.isIndex() {
				if sel.index >= len(arr) {
					return nil, false
				}
				cur = arr[sel.index]
				continue
			}
			found := false
			for _, e := range arr {
				if em, ok := e.(map[string]any); ok && scalarString(em[sel.key]) == sel.val {
					cur, found = em, true
					break
				}
			}
			if !found {
				return nil, false
			}
		}
	}
	return cur, true
}

// Set stores v at p in doc, creating intermediate objects and, for match
// selectors, appending an element {key: value} when none matches. Index
// selectors must address existing elements. Set supports at most one
// selector per segment; Get supports any number.
func (p Path) Set(doc map[string]any, v any) error {
	if len(p.segs) == 0 {
		return fmt.Errorf("mapping: set on empty path")
	}
	cur := doc
	for si, seg := range p.segs {
		last := si == len(p.segs)-1
		if len(seg.sels) == 0 {
			if last {
				cur[seg.name] = v
				return nil
			}
			next, ok := cur[seg.name].(map[string]any)
			if !ok {
				next = map[string]any{}
				cur[seg.name] = next
			}
			cur = next
			continue
		}
		if len(seg.sels) > 1 {
			return fmt.Errorf("mapping: path %q: set supports one selector per segment", p.text)
		}
		sel := seg.sels[0]
		arr, _ := cur[seg.name].([]any)
		idx := -1
		if sel.isIndex() {
			if sel.index >= len(arr) {
				return fmt.Errorf("mapping: path %q: index %d out of range", p.text, sel.index)
			}
			idx = sel.index
		} else {
			for i, e := range arr {
				if em, ok := e.(map[string]any); ok && scalarString(em[sel.key]) == sel.val {
					idx = i
					break
				}
			}
			if idx < 0 {
				arr = append(arr, map[string]any{sel.key: sel.val})
				idx = len(arr) - 1
			}
		}
		cur[seg.name] = arr
		if last {
			arr[idx] = v
			return nil
		}
		em, ok := arr[idx].(map[string]any)
		if !ok {
			em = map[string]any{}
			arr[idx] = em
		}
		cur = em
	}
	return nil
}

func scalarString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case nil:
		return ""
	default:
		b, err := CanonicalJSON(x)
		if err != nil {
			return ""
		}
		return string(b)
	}
}
