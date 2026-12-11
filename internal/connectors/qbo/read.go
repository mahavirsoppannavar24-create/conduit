package qbo

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"github.com/conduitsync/conduit/internal/connector"
)

var idRE = regexp.MustCompile(`^[0-9]{1,20}$`)

// query runs a Query API statement and returns the entities of objectType.
func (c *Connector) query(ctx context.Context, op, objectType, stmt string) ([]map[string]any, error) {
	doc, err := c.do(ctx, op, http.MethodGet, c.endpoint("/query", url.Values{"query": {stmt}}), nil, false)
	if err != nil {
		return nil, err
	}
	qr, ok := doc["QueryResponse"].(map[string]any)
	if !ok {
		return nil, c.malformed(op, false, "response has no QueryResponse", nil)
	}
	objs, err := entities(qr, objectType)
	if err != nil {
		return nil, c.malformed(op, false, "QueryResponse", err)
	}
	return objs, nil
}

func (c *Connector) records(op, objectType string, objs []map[string]any) ([]connector.Record, error) {
	out := make([]connector.Record, 0, len(objs))
	for _, o := range objs {
		r, err := c.record(objectType, o)
		if err != nil {
			return nil, c.malformed(op, false, "unexpected entity", err)
		}
		out = append(out, r)
	}
	return out, nil
}

// MaxFetchBatch implements connector.Fetcher.
func (c *Connector) MaxFetchBatch() int { return maxFetch }

// Fetch implements connector.Fetcher with one query per call:
//
//	select * from Customer where Id in ('1','2') and Active in (true, false)
//
// Inactive records are included (the default query returns active ones
// only), so a deactivation is observed. Ids absent from the response are
// returned as tombstones.
func (c *Connector) Fetch(ctx context.Context, objectType string, ids []string) ([]connector.Record, error) {
	const op = "fetch"
	o, err := c.object(op, objectType)
	if err != nil {
		return nil, err
	}
	if len(ids) > maxFetch {
		return nil, rejected(c.id, op, "at most %d ids per fetch, got %d", maxFetch, len(ids))
	}
	var lits []string
	for _, id := range ids {
		// QuickBooks ids are numeric; anything else cannot exist and is
		// answered as a tombstone without being interpolated into a query.
		if idRE.MatchString(id) {
			lits = append(lits, quote(id))
		}
	}
	found := map[string]connector.Record{}
	if len(lits) > 0 {
		stmt := fmt.Sprintf("select * from %s where Id in (%s) and Active in (true, false) maxresults %d", o.name, strings.Join(lits, ","), maxFetch)
		objs, err := c.query(ctx, op, o.name, stmt)
		if err != nil {
			return nil, err
		}
		recs, err := c.records(op, o.name, objs)
		if err != nil {
			return nil, err
		}
		for _, r := range recs {
			found[r.ID] = r
		}
	}
	out := make([]connector.Record, len(ids))
	for i, id := range ids {
		if r, ok := found[id]; ok {
			out[i] = r
		} else {
			out[i] = connector.Record{ObjectType: o.name, ID: id, Deleted: true, PayloadSchema: payloadSchema}
		}
	}
	return out, nil
}

// List implements connector.Lister with STARTPOSITION/MAXRESULTS paging
// ordered by creation time, which never changes, so pages do not shift when
// records are edited during the listing. The page token is the next start
// position. Only live records are returned (inactive ones are tombstones
// when inactive_as_deleted is set).
func (c *Connector) List(ctx context.Context, objectType, pageToken string) ([]connector.Record, string, error) {
	const op = "list"
	o, err := c.object(op, objectType)
	if err != nil {
		return nil, "", err
	}
	start := 1
	if pageToken != "" {
		start, err = strconv.Atoi(pageToken)
		if err != nil || start < 1 {
			return nil, "", rejected(c.id, op, "invalid page token %q", pageToken)
		}
	}
	// Inactive records are queried too and filtered here: filtering them in
	// the query would shift later pages whenever a record is deactivated
	// during the listing.
	stmt := fmt.Sprintf("select * from %s where Active in (true, false) orderby MetaData.CreateTime startposition %d maxresults %d", o.name, start, maxResults)
	objs, err := c.query(ctx, op, o.name, stmt)
	if err != nil {
		return nil, "", err
	}
	recs, err := c.records(op, o.name, objs)
	if err != nil {
		return nil, "", err
	}
	live := recs[:0]
	for _, r := range recs {
		if !r.Deleted {
			live = append(live, r)
		}
	}
	next := ""
	if len(objs) >= maxResults {
		next = strconv.Itoa(start + len(objs))
	}
	return live, next, nil
}

// LookupByIdentity implements connector.Writer. QuickBooks has no identity
// marker field; the natural key is DisplayName, which Intuit keeps unique
// across Customer, Vendor and Employee:
//
//	select * from Customer where DisplayName = '<escaped>' and Active in (true, false)
func (c *Connector) LookupByIdentity(ctx context.Context, objectType string, id connector.Identity) (*connector.Record, error) {
	const op = "lookup"
	o, err := c.object(op, objectType)
	if err != nil {
		return nil, err
	}
	var name string
	for _, k := range id.Keys {
		if k.Path == "DisplayName" {
			s, ok := k.Value.(string)
			if !ok || s == "" {
				return nil, rejected(c.id, op, "DisplayName key must be a non-empty string, got %T", k.Value)
			}
			name = s
			break
		}
	}
	if name == "" {
		return nil, rejected(c.id, op, "lookup needs a DisplayName natural key (map the member's match key to DisplayName)")
	}
	stmt := fmt.Sprintf("select * from %s where DisplayName = %s and Active in (true, false)", o.name, quote(name))
	objs, err := c.query(ctx, op, o.name, stmt)
	if err != nil {
		return nil, err
	}
	switch len(objs) {
	case 0:
		return nil, nil
	case 1:
		r, err := c.record(o.name, objs[0])
		if err != nil {
			return nil, c.malformed(op, false, "unexpected entity", err)
		}
		return &r, nil
	}
	return nil, rejected(c.id, op, "%d %s records share the DisplayName; QuickBooks should enforce uniqueness", len(objs), o.name)
}
