package qbo

import (
	"context"
	"net/http"
	"net/url"
	"strconv"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/mapping"
)

// reservedRoots are document members the connector controls; patches may
// not set them.
var reservedRoots = map[string]bool{"Id": true, "SyncToken": true, "sparse": true, "MetaData": true, "domain": true, "status": true}

// Apply implements connector.Writer.
//
//   - create: POST /{resource}?requestid=<intent id> with the full projection.
//   - update: sparse update {"Id","SyncToken":BaseVersion,"sparse":true,...patch}
//     with the same requestid; a stale SyncToken fails with 5010 (Conflict).
//   - delete (action deactivate): sparse update setting Active=false.
//
// Every attempt of one intent carries the same requestid, so a resend after
// a lost response is answered with the original response instead of being
// applied twice (within Intuit's de-duplication window).
func (c *Connector) Apply(ctx context.Context, req connector.WriteRequest) (connector.WriteResult, error) {
	op := "write_" + string(req.Kind)
	o, err := c.object(op, req.ObjectType)
	if err != nil {
		return connector.WriteResult{}, err
	}
	if req.IntentID == "" || len(req.IntentID) > maxRequestID {
		return connector.WriteResult{}, rejected(c.id, op, "intent id must be 1-%d characters to serve as requestid", maxRequestID)
	}
	var body map[string]any
	switch req.Kind {
	case connector.WriteCreate:
		if req.Identity.MarkerPath != "" {
			return connector.WriteResult{}, rejected(c.id, op, "QuickBooks members cannot carry an identity marker (%s)", req.Identity.MarkerPath)
		}
		if body, err = c.patchDoc(op, req.Patch); err != nil {
			return connector.WriteResult{}, err
		}
	case connector.WriteUpdate:
		if body, err = c.sparse(op, req); err != nil {
			return connector.WriteResult{}, err
		}
		patch, err := c.patchDoc(op, req.Patch)
		if err != nil {
			return connector.WriteResult{}, err
		}
		for k, v := range patch {
			body[k] = v
		}
	case connector.WriteDelete:
		if req.DeleteAction != "deactivate" {
			return connector.WriteResult{}, rejected(c.id, op, "delete action %q is not supported (deactivate)", req.DeleteAction)
		}
		if body, err = c.sparse(op, req); err != nil {
			return connector.WriteResult{}, err
		}
		body["Active"] = false
	default:
		return connector.WriteResult{}, rejected(c.id, op, "unknown write kind %q", req.Kind)
	}
	u := c.endpoint("/"+o.resource, url.Values{"requestid": {req.IntentID}})
	doc, err := c.do(ctx, op, http.MethodPost, u, body, true)
	if err != nil {
		return connector.WriteResult{}, err
	}
	ent, ok := doc[o.name].(map[string]any)
	if !ok {
		return connector.WriteResult{}, c.malformed(op, true, "response has no "+o.name+" object", nil)
	}
	rec, err := c.record(o.name, ent)
	if err != nil {
		return connector.WriteResult{}, c.malformed(op, true, "unexpected entity", err)
	}
	return connector.WriteResult{ExternalID: rec.ID, Record: &rec}, nil
}

// sparse returns the header of a sparse update for req.
func (c *Connector) sparse(op string, req connector.WriteRequest) (map[string]any, error) {
	if !idRE.MatchString(req.ExternalID) {
		return nil, rejected(c.id, op, "external id %q is not a QuickBooks id", req.ExternalID)
	}
	if req.BaseVersion < 0 {
		return nil, rejected(c.id, op, "negative base version")
	}
	// BaseVersion is the SyncToken the patch was computed against. A new
	// record's SyncToken is "0", which is also the engine's "unknown"
	// version; sending it is safe either way: QuickBooks rejects a stale
	// token with 5010 and the engine re-reads the record.
	return map[string]any{
		"Id":        req.ExternalID,
		"SyncToken": strconv.FormatInt(req.BaseVersion, 10),
		"sparse":    true,
	}, nil
}

func (c *Connector) patchDoc(op string, patch []connector.PatchOp) (map[string]any, error) {
	doc := map[string]any{}
	for _, p := range patch {
		path, err := mapping.ParsePath(p.Path)
		if err != nil {
			return nil, rejected(c.id, op, "patch path %q: %v", p.Path, err)
		}
		if reservedRoots[path.Root()] {
			return nil, rejected(c.id, op, "patch may not set %s", path.Root())
		}
		if err := path.Set(doc, p.Value); err != nil {
			return nil, rejected(c.id, op, "patch path %q: %v", p.Path, err)
		}
	}
	return doc, nil
}
