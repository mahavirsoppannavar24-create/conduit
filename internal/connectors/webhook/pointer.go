package webhook

import (
	"fmt"
	"strconv"
	"strings"
)

// pointer is a parsed JSON Pointer (RFC 6901). The empty pointer refers to
// the whole document.
type pointer struct {
	text   string
	tokens []string
}

// parsePointer parses the string form of a JSON Pointer. Escapes are
// decoded per section 4: "~1" becomes "/" and then "~0" becomes "~"; any
// other "~" sequence is an error.
func parsePointer(s string) (pointer, error) {
	if s == "" {
		return pointer{}, nil
	}
	if s[0] != '/' {
		return pointer{}, fmt.Errorf("JSON pointer %q must be empty or start with '/'", s)
	}
	raw := strings.Split(s[1:], "/")
	toks := make([]string, len(raw))
	for i, r := range raw {
		for j := 0; j < len(r); j++ {
			if r[j] == '~' && (j+1 == len(r) || (r[j+1] != '0' && r[j+1] != '1')) {
				return pointer{}, fmt.Errorf("JSON pointer %q: invalid escape in token %q", s, r)
			}
		}
		toks[i] = strings.ReplaceAll(strings.ReplaceAll(r, "~1", "/"), "~0", "~")
	}
	return pointer{text: s, tokens: toks}, nil
}

func (p pointer) String() string { return p.text }

// resolve evaluates the pointer against a decoded JSON document (as produced
// by encoding/json with UseNumber). It reports whether the referenced value
// exists; a JSON null that exists is (nil, true).
func (p pointer) resolve(doc any) (any, bool) {
	cur := doc
	for _, tok := range p.tokens {
		switch v := cur.(type) {
		case map[string]any:
			next, ok := v[tok]
			if !ok {
				return nil, false
			}
			cur = next
		case []any:
			i, ok := arrayIndex(tok)
			if !ok || i >= len(v) {
				return nil, false
			}
			cur = v[i]
		default:
			return nil, false
		}
	}
	return cur, true
}

// arrayIndex accepts the RFC 6901 array-index grammar: "0" or a digit
// sequence without a leading zero. "-" (past the end) never resolves.
func arrayIndex(tok string) (int, bool) {
	if tok == "" || (len(tok) > 1 && tok[0] == '0') {
		return 0, false
	}
	for i := 0; i < len(tok); i++ {
		if tok[i] < '0' || tok[i] > '9' {
			return 0, false
		}
	}
	n, err := strconv.Atoi(tok)
	if err != nil {
		return 0, false
	}
	return n, true
}
