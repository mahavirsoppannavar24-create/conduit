package clickup

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connector/httpx"
	"github.com/conduitsync/conduit/internal/mapping"
)

// standardField maps a native read path of a task to the request field that
// writes it (Create Task / Update Task bodies) and converts the value. Read
// and write shapes differ: status reads as an object and writes as its name;
// priority reads as {"priority":"urgent",...} and writes as 1-4; dates read as
// millisecond strings and write as integers.
type standardField struct {
	key     string
	convert func(any) (any, error)
}

var standardFields = map[string]standardField{
	"name":              {"name", asString},
	"description":       {"description", asString},
	"status.status":     {"status", asString},
	"priority.priority": {"priority", asPriority},
	"due_date":          {"due_date", asInt},
	"start_date":        {"start_date", asInt},
	"time_estimate":     {"time_estimate", asInt},
	"points":            {"points", asNumber},
	"parent":            {"parent", asString},
}

func asString(v any) (any, error) {
	switch x := v.(type) {
	case nil, string:
		return x, nil
	case json.Number:
		return x.String(), nil
	case bool:
		return strconv.FormatBool(x), nil
	}
	return nil, fmt.Errorf("expected a string, got %T", v)
}

func asInt(v any) (any, error) {
	switch x := v.(type) {
	case nil:
		return nil, nil
	case json.Number:
		return x.Int64()
	case string:
		return strconv.ParseInt(x, 10, 64)
	case int:
		return int64(x), nil
	case int64:
		return x, nil
	}
	return nil, fmt.Errorf("expected an integer, got %T", v)
}

func asNumber(v any) (any, error) {
	switch x := v.(type) {
	case nil, json.Number:
		return x, nil
	case string:
		if _, err := strconv.ParseFloat(x, 64); err != nil {
			return nil, err
		}
		return json.Number(x), nil
	case int, int64, float64:
		return x, nil
	}
	return nil, fmt.Errorf("expected a number, got %T", v)
}

// ClickUp priorities: 1 urgent, 2 high, 3 normal, 4 low.
var priorities = map[string]int{"urgent": 1, "high": 2, "normal": 3, "low": 4}

func asPriority(v any) (any, error) {
	if v == nil {
		return nil, nil
	}
	s, ok := v.(string)
	if !ok {
		return nil, fmt.Errorf("expected a priority name, got %T", v)
	}
	p, ok := priorities[s]
	if !ok {
		return nil, fmt.Errorf("unknown priority %q (urgent, high, normal, low)", s)
	}
	return p, nil
}

type fieldOp struct {
	id    string
	value any
}

// split separates a patch into standard task fields and custom-field
// values, rejecting paths ClickUp cannot write.
func (c *Connector) split(op string, patch []connector.PatchOp) (map[string]any, []fieldOp, error) {
	std := map[string]any{}
	var custom []fieldOp
	for _, p := range patch {
		if m := fieldRE.FindStringSubmatch(p.Path); m != nil {
			custom = append(custom, fieldOp{id: m[1], value: p.Value})
			continue
		}
		f, ok := standardFields[p.Path]
		if !ok {
			return nil, nil, c.rejected(op, fmt.Sprintf("path %q is not writable; supported: custom_fields[id=<field>].value and %v", p.Path, sortedFieldPaths()))
		}
		v, err := f.convert(p.Value)
		if err != nil {
			return nil, nil, c.rejected(op, fmt.Sprintf("path %q: %v", p.Path, err))
		}
		std[f.key] = v
	}
	sort.SliceStable(custom, func(i, j int) bool { return custom[i].id < custom[j].id })
	return std, custom, nil
}

func sortedFieldPaths() []string {
	var out []string
	for k := range standardFields {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func (c *Connector) checkMarker(op string, id connector.Identity) error {
	if id.EntityID == "" {
		return c.rejected(op, "identity has no entity id")
	}
	if id.MarkerPath != "" && id.MarkerPath != c.IdentityPath() {
		return c.rejected(op, fmt.Sprintf("member identity path %q does not match settings.identity_field_id (%s)", id.MarkerPath, c.IdentityPath()))
	}
	return nil
}

// Apply implements connector.Writer.
func (c *Connector) Apply(ctx context.Context, req connector.WriteRequest) (connector.WriteResult, error) {
	if err := c.checkType("write", req.ObjectType); err != nil {
		return connector.WriteResult{}, err
	}
	switch req.Kind {
	case connector.WriteCreate:
		return c.create(ctx, req)
	case connector.WriteUpdate:
		return c.update(ctx, req)
	case connector.WriteDelete:
		return c.delete(ctx, req)
	}
	return connector.WriteResult{}, c.rejected("write", fmt.Sprintf("unknown write kind %q", req.Kind))
}

// create: POST /v2/list/{list_id}/task with the identity custom field set to
// the entity id. Not idempotent at ClickUp; see the package documentation.
func (c *Connector) create(ctx context.Context, req connector.WriteRequest) (connector.WriteResult, error) {
	const op = "create_task"
	if err := c.checkMarker(op, req.Identity); err != nil {
		return connector.WriteResult{}, err
	}
	list := req.Scope["list_id"]
	if list == "" && len(c.s.ListIDs) == 1 {
		list = c.s.ListIDs[0]
	}
	if list == "" {
		return connector.WriteResult{}, connector.Unavailable(c.id, op, "creates need scope.list_id on the member when settings.list_ids names several lists")
	}
	if !c.lists[list] {
		return connector.WriteResult{}, connector.Unavailable(c.id, op, fmt.Sprintf("list %s is not in settings.list_ids; a task created there could not be found by identity lookup", list))
	}
	std, custom, err := c.split(op, req.Patch)
	if err != nil {
		return connector.WriteResult{}, err
	}
	type cf struct {
		ID    string `json:"id"`
		Value any    `json:"value"`
	}
	fields := []cf{{ID: c.s.IdentityFieldID, Value: req.Identity.EntityID}}
	for _, f := range custom {
		if f.id != c.s.IdentityFieldID && f.value != nil {
			fields = append(fields, cf{ID: f.id, Value: f.value})
		}
	}
	body := map[string]any{"custom_fields": fields}
	for k, v := range std {
		if v != nil {
			body[k] = v
		}
	}
	if _, ok := body["name"]; !ok {
		return connector.WriteResult{}, c.rejected(op, "creating a task requires a value for path \"name\"")
	}
	b, err := json.Marshal(body)
	if err != nil {
		return connector.WriteResult{}, c.rejected(op, err.Error())
	}
	resp, err := c.do(ctx, httpx.Request{Op: op, Method: http.MethodPost,
		URL: c.s.APIBase + "/v2/list/" + list + "/task", Body: b, Write: true})
	if err != nil {
		return connector.WriteResult{}, err
	}
	rec, _, err := c.record(unwrapTask(resp.Body))
	if err != nil {
		return connector.WriteResult{}, &connector.Error{Class: connector.ClassUncertain, Connection: c.id, Op: op, Status: resp.Status, Sent: true, Err: err}
	}
	return connector.WriteResult{ExternalID: rec.ID, Record: &rec}, nil
}

// unwrapTask accepts a task object at the top level or under "task".
func unwrapTask(b []byte) []byte {
	var probe struct {
		ID   string          `json:"id"`
		Task json.RawMessage `json:"task"`
	}
	if json.Unmarshal(b, &probe) == nil && probe.ID == "" && len(probe.Task) > 0 {
		return probe.Task
	}
	return b
}

// update applies standard fields with PUT /v2/task/{id} and each custom
// field with POST /v2/task/{id}/field/{field_id} (DELETE to clear): ClickUp's
// Update Task does not write custom fields. Requests run sequentially; once
// one has succeeded, any later failure leaves the task partially updated and
// is reported as uncertain, so the engine verifies field by field instead of
// resending.
func (c *Connector) update(ctx context.Context, req connector.WriteRequest) (connector.WriteResult, error) {
	const op = "update_task"
	if req.ExternalID == "" {
		return connector.WriteResult{}, c.rejected(op, "update without external id")
	}
	std, custom, err := c.split(op, req.Patch)
	if err != nil {
		return connector.WriteResult{}, err
	}
	total := len(custom)
	if len(std) > 0 {
		total++
	}
	applied := 0
	fail := func(err error) error {
		if applied == 0 {
			return err
		}
		return &connector.Error{Class: connector.ClassUncertain, Connection: c.id, Op: op, Sent: true,
			Message: fmt.Sprintf("task %s partially updated: %d of %d requests applied before a failure", req.ExternalID, applied, total), Err: err}
	}
	var result *connector.Record
	if len(std) > 0 {
		b, _ := json.Marshal(std)
		resp, err := c.do(ctx, httpx.Request{Op: op, Method: http.MethodPut, URL: c.taskURL(req.ExternalID), Body: b, Write: true})
		if err != nil {
			return connector.WriteResult{}, err
		}
		applied++
		if rec, _, err := c.record(unwrapTask(resp.Body)); err == nil {
			result = &rec
		}
	}
	for _, f := range custom {
		var err error
		if f.value == nil {
			_, err = c.do(ctx, httpx.Request{Op: "remove_field", Method: http.MethodDelete, URL: c.taskURL(req.ExternalID, "field", f.id), Write: true})
		} else {
			b, merr := json.Marshal(map[string]any{"value": f.value})
			if merr != nil {
				return connector.WriteResult{}, fail(c.rejected(op, merr.Error()))
			}
			_, err = c.do(ctx, httpx.Request{Op: "set_field", Method: http.MethodPost, URL: c.taskURL(req.ExternalID, "field", f.id), Body: b, Write: true})
		}
		if err != nil {
			return connector.WriteResult{}, fail(err)
		}
		applied++
	}
	res := connector.WriteResult{ExternalID: req.ExternalID}
	if len(custom) == 0 {
		// The PUT response is the updated task; with custom-field requests
		// after it, it would be stale.
		res.Record = result
	}
	return res, nil
}

func (c *Connector) delete(ctx context.Context, req connector.WriteRequest) (connector.WriteResult, error) {
	const op = "delete_task"
	if req.DeleteAction != "" && req.DeleteAction != "delete" {
		return connector.WriteResult{}, c.rejected(op, fmt.Sprintf("delete action %q is not supported (delete)", req.DeleteAction))
	}
	if req.ExternalID == "" {
		return connector.WriteResult{}, c.rejected(op, "delete without external id")
	}
	if _, err := c.do(ctx, httpx.Request{Op: op, Method: http.MethodDelete, URL: c.taskURL(req.ExternalID), Write: true}); err != nil {
		return connector.WriteResult{}, err
	}
	return connector.WriteResult{ExternalID: req.ExternalID}, nil
}

// LookupByIdentity implements connector.Writer: Filtered Team Tasks with a
// custom_fields filter on the identity field, closed tasks included, scoped
// to the configured lists. Each result is re-checked locally. If more than
// one task carries the id (a duplicate created inside the residual window),
// the earliest created is returned and the duplicate is logged.
func (c *Connector) LookupByIdentity(ctx context.Context, objectType string, id connector.Identity) (*connector.Record, error) {
	const op = "lookup"
	if err := c.checkType(op, objectType); err != nil {
		return nil, err
	}
	if err := c.checkMarker(op, id); err != nil {
		return nil, err
	}
	filter, _ := json.Marshal([]map[string]string{{"field_id": c.s.IdentityFieldID, "operator": "=", "value": id.EntityID}})
	q := url.Values{}
	q.Set("custom_fields", string(filter))
	q.Set("include_closed", "true")
	q.Set("page", "0")
	p, err := c.teamTasks(ctx, op, q)
	if err != nil {
		return nil, err
	}
	path := mapping.MustParsePath(c.IdentityPath())
	var best *connector.Record
	var bestCreated int64
	var matches []string
	for _, raw := range p.Tasks {
		rec, h, err := c.record(raw)
		if err != nil {
			return nil, c.readError(op, err)
		}
		if rec.Deleted {
			continue
		}
		if v, ok := path.Get(rec.Data); !ok || !mapping.NativeEqual(v, id.EntityID) {
			continue
		}
		matches = append(matches, rec.ID)
		created, _ := strconv.ParseInt(h.DateCreated, 10, 64)
		if best == nil || created < bestCreated {
			r := rec
			best, bestCreated = &r, created
		}
	}
	if len(matches) > 1 {
		c.log.Error("clickup: several tasks carry one entity id", "entity", id.EntityID, "tasks", matches, "chosen", best.ID)
	}
	return best, nil
}
