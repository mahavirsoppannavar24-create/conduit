package qbo

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connector/httpx"
)

// Intuit fault codes with a meaning for the write protocol.
const (
	codeStaleObject   = "5010" // stale SyncToken
	codeDuplicateName = "6240" // DisplayName in use by a Customer, Vendor or Employee
	codeNotFound      = "610"  // object not found (deleted or made inactive)
)

// fault is Intuit's error body: {"Fault":{"Error":[{"Message","Detail",
// "code","element"}],"type":"ValidationFault"},"time":...}. Authentication
// failures use lower-case keys ({"fault":{"error":[...]}}); encoding/json
// matches keys case-insensitively, which covers both.
type fault struct {
	Type   string       `json:"type"`
	Errors []faultError `json:"Error"`
}

type faultError struct {
	Message string `json:"Message"`
	Detail  string `json:"Detail"`
	Code    string `json:"code"`
	Element string `json:"element"`
}

func (f fault) has(code string) bool {
	for _, e := range f.Errors {
		if e.Code == code {
			return true
		}
	}
	return false
}

func (f fault) firstCode() string {
	if len(f.Errors) > 0 {
		return f.Errors[0].Code
	}
	return ""
}

func (f fault) message() string {
	parts := make([]string, 0, len(f.Errors))
	for _, e := range f.Errors {
		s := e.Message
		if e.Detail != "" && e.Detail != e.Message {
			s += ": " + e.Detail
		}
		if e.Element != "" {
			s += " (element " + e.Element + ")"
		}
		if e.Code != "" {
			s = "code " + e.Code + ": " + s
		}
		parts = append(parts, s)
	}
	msg := strings.Join(parts, "; ")
	if f.Type != "" {
		msg = f.Type + ": " + msg
	}
	if len(msg) > 1024 {
		msg = msg[:1024] + "..."
	}
	return msg
}

// faultOf extracts a fault from a decoded body.
func faultOf(doc map[string]any) (fault, bool) {
	for k, v := range doc {
		if !strings.EqualFold(k, "Fault") || v == nil {
			continue
		}
		b, err := json.Marshal(v)
		if err != nil {
			return fault{}, false
		}
		var f fault
		if json.Unmarshal(b, &f) != nil {
			return fault{}, false
		}
		return f, true
	}
	return fault{}, false
}

func parseFault(body []byte) fault {
	var wrapper map[string]json.RawMessage
	if json.Unmarshal(body, &wrapper) != nil {
		return fault{}
	}
	for k, v := range wrapper {
		if strings.EqualFold(k, "Fault") {
			var f fault
			_ = json.Unmarshal(v, &f)
			return f
		}
	}
	return fault{}
}

// classify refines httpx's default classification of a non-2xx response.
func (c *Connector) classify(op string, resp *httpx.Response, err error, write bool) error {
	var base *connector.Error
	var retryAfter time.Duration
	if errors.As(err, &base) {
		retryAfter = base.RetryAfter
	}
	return c.classifyFault(op, resp, parseFault(resp.Body), retryAfter, write)
}

// classifyFault maps a QuickBooks failure to an error class. Order matters:
// 5010 and 6240 arrive as ValidationFault, so the specific codes are checked
// before the fault type; a 5xx or SystemFault on a write is uncertain even
// when a code is present, because Intuit gives no guarantee that nothing was
// applied.
func (c *Connector) classifyFault(op string, resp *httpx.Response, f fault, retryAfter time.Duration, write bool) error {
	e := &connector.Error{Connection: c.id, Op: op, Status: resp.Status, Code: f.firstCode(), Sent: true, Message: f.message()}
	if e.Message == "" {
		e.Message = snippet(resp.Body)
	}
	typ := strings.ToLower(f.Type)
	switch {
	case resp.Status == http.StatusTooManyRequests:
		e.Class = connector.ClassRetryable
		e.RetryAfter = max(retryAfter, throttlePause)
	case resp.Status == http.StatusUnauthorized || typ == "authenticationfault" || typ == "authentication":
		e.Class = connector.ClassAuth
	case resp.Status >= 500 || typ == "systemfault":
		if write {
			e.Class = connector.ClassUncertain
		} else {
			e.Class = connector.ClassRetryable
		}
	case f.has(codeStaleObject):
		e.Class = connector.ClassConflict
	case f.has(codeDuplicateName):
		e.Class = connector.ClassDuplicate
	case f.has(codeNotFound) || resp.Status == http.StatusNotFound:
		e.Class = connector.ClassNotFound
	case resp.Status == http.StatusForbidden || typ == "authorizationfault":
		e.Class = connector.ClassAuth
	case typ == "validationfault":
		e.Class = connector.ClassRejected
	default:
		e.Class = httpx.DefaultClass(resp.Status, write)
	}
	return e
}

func snippet(b []byte) string {
	const n = 512
	if len(b) > n {
		return string(b[:n]) + "..."
	}
	return string(b)
}

func rejected(conn, op, format string, a ...any) error {
	return &connector.Error{Class: connector.ClassRejected, Connection: conn, Op: op, Message: fmt.Sprintf(format, a...)}
}
