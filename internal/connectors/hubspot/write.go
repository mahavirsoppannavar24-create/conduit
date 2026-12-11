package hubspot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connector/httpx"
)

// Apply implements connector.Writer.
//
//   - create: POST {prefix}/{type}/batch/upsert with one input keyed by the
//     identity property ("idProperty") and the entity id. Resending the same
//     intent updates the record it created, so creates are effectively-once.
//   - update: PATCH {prefix}/{type}/{id}. HubSpot has no conditional update;
//     the residual last-writer window is documented in the architecture.
//   - delete (action archive): DELETE {prefix}/{type}/{id}.
func (c *Connector) Apply(ctx context.Context, req connector.WriteRequest) (connector.WriteResult, error) {
	op := "write"
	if _, err := c.object(op, req.ObjectType); err != nil {
		return connector.WriteResult{}, err
	}
	if err := c.ensureIdentity(ctx, req.ObjectType); err != nil {
		return connector.WriteResult{}, err
	}
	switch req.Kind {
	case connector.WriteCreate:
		return c.create(ctx, req)
	case connector.WriteUpdate:
		return c.update(ctx, req)
	case connector.WriteDelete:
		return c.archive(ctx, req)
	}
	return connector.WriteResult{}, c.rejected(op, fmt.Sprintf("unknown write kind %q", req.Kind))
}

func (c *Connector) rejected(op, msg string) error {
	return &connector.Error{Class: connector.ClassRejected, Connection: c.id, Op: op, Message: msg}
}

// properties converts patch operations on "properties.<name>" paths into a
// HubSpot properties object. HubSpot stores every property value as a
// string and clears a value that is set to the empty string.
func (c *Connector) properties(op string, patch []connector.PatchOp) (map[string]string, error) {
	out := make(map[string]string, len(patch))
	for _, p := range patch {
		name, ok := strings.CutPrefix(p.Path, "properties.")
		if !ok || !nameRE.MatchString(name) {
			return nil, c.rejected(op, fmt.Sprintf("path %q is not writable; HubSpot writes support properties.<name> paths only", p.Path))
		}
		v, err := propertyValue(p.Value)
		if err != nil {
			return nil, c.rejected(op, fmt.Sprintf("path %q: %v", p.Path, err))
		}
		out[name] = v
	}
	return out, nil
}

func propertyValue(v any) (string, error) {
	switch x := v.(type) {
	case nil:
		return "", nil
	case string:
		return x, nil
	case json.Number:
		return x.String(), nil
	case bool:
		return strconv.FormatBool(x), nil
	case int:
		return strconv.Itoa(x), nil
	case int64:
		return strconv.FormatInt(x, 10), nil
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64), nil
	}
	return "", fmt.Errorf("value of type %T cannot be stored in a HubSpot property", v)
}

func (c *Connector) markerPath() string { return "properties." + c.s.IdentityProperty }

func (c *Connector) checkMarker(op string, id connector.Identity) error {
	if id.EntityID == "" {
		return c.rejected(op, "identity has no entity id")
	}
	if id.MarkerPath != "" && id.MarkerPath != c.markerPath() {
		return c.rejected(op, fmt.Sprintf("member identity path %q does not match settings.identity_property (%s)", id.MarkerPath, c.markerPath()))
	}
	return nil
}

func (c *Connector) create(ctx context.Context, req connector.WriteRequest) (connector.WriteResult, error) {
	const op = "upsert"
	if err := c.checkMarker(op, req.Identity); err != nil {
		return connector.WriteResult{}, err
	}
	props, err := c.properties(op, req.Patch)
	if err != nil {
		return connector.WriteResult{}, err
	}
	props[c.s.IdentityProperty] = req.Identity.EntityID
	type input struct {
		IDProperty string            `json:"idProperty"`
		ID         string            `json:"id"`
		Properties map[string]string `json:"properties"`
	}
	b, _ := json.Marshal(struct {
		Inputs []input `json:"inputs"`
	}{[]input{{IDProperty: c.s.IdentityProperty, ID: req.Identity.EntityID, Properties: props}}})
	resp, err := c.do(ctx, httpx.Request{
		Op: op, Method: http.MethodPost, URL: c.objectsURL(req.ObjectType, "batch", "upsert"),
		Body: b, Buckets: []string{c.burst}, Write: true,
	})
	if err != nil {
		return connector.WriteResult{}, err
	}
	var br batchResponse
	if err := json.Unmarshal(resp.Body, &br); err != nil {
		return connector.WriteResult{}, c.uncertain(op, resp.Status, fmt.Errorf("decode response: %w", err))
	}
	if len(br.Errors) > 0 {
		e := br.Errors[0]
		return connector.WriteResult{}, &connector.Error{Class: c.categoryClass(e.Category),
			Connection: c.id, Op: op, Status: resp.Status, Code: e.Category, Message: e.Message, Sent: true}
	}
	if len(br.Results) != 1 {
		return connector.WriteResult{}, c.uncertain(op, resp.Status, fmt.Errorf("upsert returned %d results for one input", len(br.Results)))
	}
	rec, _, err := c.record(req.ObjectType, br.Results[0])
	if err != nil {
		return connector.WriteResult{}, c.uncertain(op, resp.Status, err)
	}
	return connector.WriteResult{ExternalID: rec.ID, Record: &rec}, nil
}

// uncertain reports a 2xx whose body cannot be interpreted: the effect may
// have happened, so the intent must be verified, never resent blindly.
func (c *Connector) uncertain(op string, status int, err error) error {
	return &connector.Error{Class: connector.ClassUncertain, Connection: c.id, Op: op, Status: status, Sent: true, Err: err}
}

func (c *Connector) update(ctx context.Context, req connector.WriteRequest) (connector.WriteResult, error) {
	const op = "update"
	if req.ExternalID == "" {
		return connector.WriteResult{}, c.rejected(op, "update without external id")
	}
	props, err := c.properties(op, req.Patch)
	if err != nil {
		return connector.WriteResult{}, err
	}
	b, _ := json.Marshal(struct {
		Properties map[string]string `json:"properties"`
	}{props})
	resp, err := c.do(ctx, httpx.Request{
		Op: op, Method: http.MethodPatch, URL: c.objectsURL(req.ObjectType, url.PathEscape(req.ExternalID)),
		Body: b, Buckets: []string{c.burst}, Write: true,
	})
	if err != nil {
		return connector.WriteResult{}, err
	}
	rec, _, err := c.record(req.ObjectType, resp.Body)
	if err != nil {
		// The update was applied (2xx); only the echo is unusable.
		return connector.WriteResult{ExternalID: req.ExternalID}, nil
	}
	return connector.WriteResult{ExternalID: rec.ID, Record: &rec}, nil
}

func (c *Connector) archive(ctx context.Context, req connector.WriteRequest) (connector.WriteResult, error) {
	const op = "archive"
	if req.DeleteAction != "" && req.DeleteAction != "archive" {
		return connector.WriteResult{}, c.rejected(op, fmt.Sprintf("delete action %q is not supported (archive)", req.DeleteAction))
	}
	if req.ExternalID == "" {
		return connector.WriteResult{}, c.rejected(op, "delete without external id")
	}
	if _, err := c.do(ctx, httpx.Request{
		Op: op, Method: http.MethodDelete, URL: c.objectsURL(req.ObjectType, url.PathEscape(req.ExternalID)),
		Buckets: []string{c.burst}, Write: true,
	}); err != nil {
		return connector.WriteResult{}, err
	}
	return connector.WriteResult{ExternalID: req.ExternalID}, nil
}

// LookupByIdentity implements connector.Writer: GET {prefix}/{type}/{entity
// id}?idProperty=<identity property>. 404 means no record carries the id.
func (c *Connector) LookupByIdentity(ctx context.Context, objectType string, id connector.Identity) (*connector.Record, error) {
	const op = "lookup"
	o, err := c.object(op, objectType)
	if err != nil {
		return nil, err
	}
	if err := c.checkMarker(op, id); err != nil {
		return nil, err
	}
	if err := c.ensureIdentity(ctx, objectType); err != nil {
		return nil, err
	}
	q := url.Values{}
	q.Set("idProperty", c.s.IdentityProperty)
	q.Set("properties", strings.Join(o.properties, ","))
	resp, err := c.do(ctx, httpx.Request{
		Op: op, Method: http.MethodGet, URL: c.objectsURL(objectType, url.PathEscape(id.EntityID)) + "?" + q.Encode(),
		Buckets: []string{c.burst},
	})
	if err != nil {
		if connector.ClassOf(err) == connector.ClassNotFound {
			return nil, nil
		}
		return nil, err
	}
	rec, obj, err := c.record(objectType, resp.Body)
	if err != nil {
		return nil, readError(c, op, err)
	}
	if v := obj.Properties[c.s.IdentityProperty]; rec.Deleted || v == nil || *v != id.EntityID {
		return nil, nil
	}
	return &rec, nil
}

// Preflight verifies that the credential belongs to settings.portal_id and
// checks the identity property of every object type, and returns the
// problems found. Composition may call it at startup; requests and writes
// check lazily either way.
func (c *Connector) Preflight(ctx context.Context) error {
	if err := c.ensureAccount(ctx); err != nil {
		return err
	}
	var errs []error
	for _, typ := range sortedKeys(c.objects) {
		if err := c.ensureIdentity(ctx, typ); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// ensureIdentity verifies, once per object type, that the identity property
// exists, is a string and enforces unique values. Without hasUniqueValue the
// upsert cannot be trusted to be idempotent and lookups may be ambiguous, so
// writes for the type are refused. A definitive negative result is cached
// for identityRecheck so a fixed property is picked up without a restart;
// transient failures are returned as they are and not cached.
func (c *Connector) ensureIdentity(ctx context.Context, typ string) error {
	now := c.clock.Now()
	c.idMu.Lock()
	st := c.idState[typ]
	c.idMu.Unlock()
	if st.ok {
		return nil
	}
	if st.err != nil && now.Before(st.until) {
		return st.err
	}
	_, err, _ := c.idCheck.Do(typ, func() (any, error) {
		return nil, c.checkIdentity(ctx, typ)
	})
	return err
}

func (c *Connector) checkIdentity(ctx context.Context, typ string) error {
	const op = "property_check"
	u := c.s.APIBase + "/crm/v3/properties/" + url.PathEscape(typ) + "/" + url.PathEscape(c.s.IdentityProperty)
	resp, err := c.do(ctx, httpx.Request{Op: op, Method: http.MethodGet, URL: u, Buckets: []string{c.burst}})
	unavailable := func(reason string) error {
		e := connector.Unavailable(c.id, "write", fmt.Sprintf("%s: writes to %s are disabled", reason, typ))
		c.idMu.Lock()
		c.idState[typ] = identityState{err: e, until: c.clock.Now().Add(identityRecheck)}
		c.idMu.Unlock()
		c.log.Error("hubspot identity property check failed", "object_type", typ, "property", c.s.IdentityProperty, "reason", reason)
		return e
	}
	if err != nil {
		if connector.ClassOf(err) == connector.ClassNotFound {
			return unavailable(fmt.Sprintf("identity property %q does not exist on %s; create it as a single-line text property with unique values", c.s.IdentityProperty, typ))
		}
		return err
	}
	var p struct {
		Name           string `json:"name"`
		Type           string `json:"type"`
		HasUniqueValue bool   `json:"hasUniqueValue"`
	}
	if err := json.Unmarshal(resp.Body, &p); err != nil {
		return readError(c, op, fmt.Errorf("decode property: %w", err))
	}
	if !p.HasUniqueValue {
		return unavailable(fmt.Sprintf("identity property %q on %s does not require unique values (hasUniqueValue is false), so upserts by it are not idempotent", c.s.IdentityProperty, typ))
	}
	if p.Type != "string" {
		return unavailable(fmt.Sprintf("identity property %q on %s has type %q; a string property is required", c.s.IdentityProperty, typ, p.Type))
	}
	c.idMu.Lock()
	c.idState[typ] = identityState{ok: true}
	c.idMu.Unlock()
	return nil
}
