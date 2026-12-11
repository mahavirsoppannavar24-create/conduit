package postgres

import (
	"context"
	"fmt"

	"github.com/conduitsync/conduit/internal/connector"
)

// Fetch implements connector.Fetcher. Records carry Version 0: a point read
// cannot be placed in the commit order (pg_current_wal_lsn() races with
// concurrent commits), so the CDC stream stays the only source of versions.
// Absent ids are returned as tombstones.
func (c *Connector) Fetch(ctx context.Context, objectType string, ids []string) ([]connector.Record, error) {
	const op = "fetch"
	t, err := c.table(op, objectType)
	if err != nil {
		return nil, err
	}
	if len(ids) > fetchBatch {
		return nil, rejected(c.id, op, fmt.Sprintf("%d ids exceed the fetch batch of %d", len(ids), fetchBatch))
	}
	if err := c.Validate(ctx); err != nil {
		return nil, err
	}
	// The requested text is returned next to each row so that an id spelled
	// differently from the type's output (an upper-case uuid, "007" for an
	// integer) still pairs with its row instead of producing a false
	// tombstone. The alias contains '.', which no configured column can.
	sql := fmt.Sprintf(`SELECT r.req AS "req.id", %s FROM unnest($1::text[]) AS r(req) JOIN %s t ON t.%s = CAST(r.req AS %s)`,
		t.selectListQualified("t"), t.ident(), col(t.pk), t.colType[t.pk])
	rows, err := c.queryText(ctx, c.pool, sql, ids)
	if err != nil {
		return nil, c.readErr(op, err)
	}
	byReq := make(map[string]connector.Record, len(rows))
	for _, r := range rows {
		rec, err := c.record(ctx, t, r)
		if err != nil {
			return nil, c.readErr(op, err)
		}
		req, _ := r.text("req.id")
		byReq[req] = rec
	}
	out := make([]connector.Record, 0, len(ids))
	for _, id := range ids {
		if rec, ok := byReq[id]; ok {
			out = append(out, rec)
			continue
		}
		out = append(out, connector.Record{ObjectType: objectType, ID: id, Deleted: true, PayloadSchema: 1})
	}
	return out, nil
}

// List implements connector.Lister with a keyset over the primary key. The
// page token is the text of the last primary key returned.
func (c *Connector) List(ctx context.Context, objectType string, pageToken string) ([]connector.Record, string, error) {
	const op = "list"
	t, err := c.table(op, objectType)
	if err != nil {
		return nil, "", err
	}
	if err := c.Validate(ctx); err != nil {
		return nil, "", err
	}
	var rows []rawRow
	if pageToken == "" {
		sql := fmt.Sprintf(`SELECT %s FROM %s ORDER BY %s LIMIT %d`, t.selectList(), t.ident(), col(t.pk), listPage)
		rows, err = c.queryText(ctx, c.pool, sql)
	} else {
		sql := fmt.Sprintf(`SELECT %s FROM %s WHERE %s > %s ORDER BY %s LIMIT %d`,
			t.selectList(), t.ident(), col(t.pk), t.castParam(1, t.pk), col(t.pk), listPage)
		rows, err = c.queryText(ctx, c.pool, sql, pageToken)
	}
	if err != nil {
		return nil, "", c.readErr(op, err)
	}
	out := make([]connector.Record, 0, len(rows))
	for _, r := range rows {
		rec, err := c.record(ctx, t, r)
		if err != nil {
			return nil, "", c.readErr(op, err)
		}
		out = append(out, rec)
	}
	next := ""
	if len(out) == listPage {
		next = out[len(out)-1].ID
	}
	return out, next, nil
}

// LookupByIdentity implements connector.Writer: the row whose identity
// column holds the entity id, or (nil, nil).
func (c *Connector) LookupByIdentity(ctx context.Context, objectType string, id connector.Identity) (*connector.Record, error) {
	const op = "lookup"
	t, err := c.table(op, objectType)
	if err != nil {
		return nil, err
	}
	if t.identity == "" {
		return nil, wrapUnavailable(c.id, op, fmt.Sprintf("object type %q has no identity_column", objectType))
	}
	if id.MarkerPath != "" && id.MarkerPath != t.identity {
		return nil, wrapUnavailable(c.id, op, fmt.Sprintf("member identity path %q differs from identity_column %q of object type %q", id.MarkerPath, t.identity, objectType))
	}
	if id.EntityID == "" {
		return nil, rejected(c.id, op, "identity lookup without an entity id")
	}
	if err := c.Validate(ctx); err != nil {
		return nil, err
	}
	sql := fmt.Sprintf(`SELECT %s FROM %s WHERE %s = %s`, t.selectList(), t.ident(), col(t.identity), t.castParam(1, t.identity))
	rows, err := c.queryText(ctx, c.pool, sql, id.EntityID)
	if err != nil {
		return nil, c.readErr(op, err)
	}
	if len(rows) == 0 {
		return nil, nil
	}
	rec, err := c.record(ctx, t, rows[0])
	if err != nil {
		return nil, c.readErr(op, err)
	}
	return &rec, nil
}
