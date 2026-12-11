package postgres

import (
	"context"
	"fmt"
	"strings"

	"github.com/conduitsync/conduit/internal/connector"
)

// Apply implements connector.Writer.
//
//   - create: INSERT ... ON CONFLICT (identity_column) DO UPDATE ... RETURNING.
//     Replaying the same intent converges on one row whatever happened to the
//     previous attempt, so creates are effectively-once.
//   - update: compare-and-set. The UPDATE matches the primary key and every
//     column listed in WriteRequest.Base with IS NOT DISTINCT FROM; when it
//     matches nothing, the same statement tells a changed row (Conflict) from
//     a missing one (NotFound).
//   - delete (action "delete"): DELETE by primary key; no row is NotFound.
//
// Each request is exactly one SQL statement in an implicit transaction, which
// is what makes the error classification in classify sound.
func (c *Connector) Apply(ctx context.Context, req connector.WriteRequest) (connector.WriteResult, error) {
	op := "write_" + string(req.Kind)
	t, err := c.table(op, req.ObjectType)
	if err != nil {
		return connector.WriteResult{}, err
	}
	if err := c.Validate(ctx); err != nil {
		// Validation happens before anything is sent: whatever its class,
		// the write was not applied. Uncertain cannot arise here because
		// validation only reads (classify with write=false).
		return connector.WriteResult{}, err
	}
	switch req.Kind {
	case connector.WriteCreate:
		return c.upsert(ctx, op, t, req)
	case connector.WriteUpdate:
		return c.update(ctx, op, t, req)
	case connector.WriteDelete:
		return c.delete(ctx, op, t, req)
	}
	return connector.WriteResult{}, rejected(c.id, op, fmt.Sprintf("unknown write kind %q", req.Kind))
}

// patchColumns checks patch paths against the configured columns and binds
// their values. It refuses duplicates so that the SQL is unambiguous.
func (c *Connector) patchColumns(op string, t *table, ops []connector.PatchOp, what string) ([]string, []any, error) {
	cols := make([]string, 0, len(ops))
	vals := make([]any, 0, len(ops))
	seen := map[string]bool{}
	for _, p := range ops {
		if !t.colSet[p.Path] {
			return nil, nil, rejected(c.id, op, fmt.Sprintf("%s path %q is not a configured column of %s", what, p.Path, t.qualified()))
		}
		if seen[p.Path] {
			return nil, nil, rejected(c.id, op, fmt.Sprintf("%s sets column %q twice", what, p.Path))
		}
		seen[p.Path] = true
		v, err := encodeParam(t.colKind[p.Path], p.Value)
		if err != nil {
			return nil, nil, rejected(c.id, op, fmt.Sprintf("%s column %q: %v", what, p.Path, err))
		}
		cols = append(cols, p.Path)
		vals = append(vals, v)
	}
	return cols, vals, nil
}

func (c *Connector) upsert(ctx context.Context, op string, t *table, req connector.WriteRequest) (connector.WriteResult, error) {
	if t.identity == "" {
		return connector.WriteResult{}, wrapUnavailable(c.id, op, fmt.Sprintf("object type %q has no identity_column; creates are upserts keyed by it", req.ObjectType))
	}
	if req.Identity.MarkerPath != t.identity {
		return connector.WriteResult{}, wrapUnavailable(c.id, op, fmt.Sprintf(
			"member identity path %q must be the identity_column %q of object type %q for idempotent creates",
			req.Identity.MarkerPath, t.identity, req.ObjectType))
	}
	if req.Identity.EntityID == "" {
		return connector.WriteResult{}, rejected(c.id, op, "create without an entity id")
	}
	var patch []connector.PatchOp
	for _, p := range req.Patch {
		if p.Path == t.identity {
			// The planner may include the marker path in the projection; it
			// must agree with the identity we key the upsert on.
			if s, ok := p.Value.(string); !ok || s != req.Identity.EntityID {
				return connector.WriteResult{}, rejected(c.id, op, fmt.Sprintf("patch sets identity column %q to %v, not the entity id", t.identity, p.Value))
			}
			continue
		}
		patch = append(patch, p)
	}
	cols, vals, err := c.patchColumns(op, t, patch, "patch")
	if err != nil {
		return connector.WriteResult{}, err
	}
	insertCols := append(append([]string{}, cols...), t.identity)
	args := append(append([]any{}, vals...), req.Identity.EntityID)
	names := make([]string, len(insertCols))
	placeholders := make([]string, len(insertCols))
	for i, cn := range insertCols {
		names[i] = col(cn)
		placeholders[i] = t.castParam(i+1, cn)
	}
	sets := make([]string, 0, len(cols))
	for _, cn := range cols {
		sets = append(sets, fmt.Sprintf("%s = EXCLUDED.%s", col(cn), col(cn)))
	}
	if len(sets) == 0 {
		// DO NOTHING would return no row on conflict; a self-assignment
		// keeps RETURNING uniform.
		sets = append(sets, fmt.Sprintf("%s = EXCLUDED.%s", col(t.identity), col(t.identity)))
	}
	sql := fmt.Sprintf(`INSERT INTO %s (%s) VALUES (%s) ON CONFLICT (%s) DO UPDATE SET %s RETURNING %s`,
		t.ident(), strings.Join(names, ", "), strings.Join(placeholders, ", "),
		col(t.identity), strings.Join(sets, ", "), t.selectList())
	rows, err := c.execWrite(ctx, op, sql, args)
	if err != nil {
		return connector.WriteResult{}, err
	}
	if len(rows) != 1 {
		return connector.WriteResult{}, &connector.Error{Class: connector.ClassUncertain, Connection: c.id, Op: op, Sent: true,
			Message: fmt.Sprintf("upsert returned %d rows", len(rows))}
	}
	return c.result(ctx, op, t, rows[0])
}

func (c *Connector) update(ctx context.Context, op string, t *table, req connector.WriteRequest) (connector.WriteResult, error) {
	if req.ExternalID == "" {
		return connector.WriteResult{}, rejected(c.id, op, "update without an external id")
	}
	if len(req.Patch) == 0 {
		return connector.WriteResult{}, rejected(c.id, op, "update with an empty patch")
	}
	cols, vals, err := c.patchColumns(op, t, req.Patch, "patch")
	if err != nil {
		return connector.WriteResult{}, err
	}
	baseCols, baseVals, err := c.patchColumns(op, t, req.Base, "base")
	if err != nil {
		return connector.WriteResult{}, err
	}
	args := []any{req.ExternalID}
	sets := make([]string, len(cols))
	for i, cn := range cols {
		args = append(args, vals[i])
		sets[i] = fmt.Sprintf("%s = %s", col(cn), t.castParam(len(args), cn))
	}
	conds := []string{fmt.Sprintf("%s = %s", col(t.pk), t.castParam(1, t.pk))}
	for i, cn := range baseCols {
		args = append(args, baseVals[i])
		if t.colKind[cn] == kindJSON {
			// json has no equality operator; jsonb equality is semantic
			// (key order and whitespace insensitive), matching how native
			// JSON values compare.
			conds = append(conds, fmt.Sprintf("%s::jsonb IS NOT DISTINCT FROM CAST($%d::text AS jsonb)", col(cn), len(args)))
			continue
		}
		conds = append(conds, fmt.Sprintf("%s IS NOT DISTINCT FROM %s", col(cn), t.castParam(len(args), cn)))
	}
	nulls := strings.TrimSuffix(strings.Repeat("NULL, ", len(t.columns)), ", ")
	// One statement decides all three outcomes. The EXISTS branch reads the
	// statement snapshot, so a CAS miss on a row that exists reports
	// Conflict; a row deleted concurrently may also report Conflict, which
	// leads to a fetch that observes the deletion.
	sql := fmt.Sprintf(`WITH upd AS (UPDATE %s SET %s WHERE %s RETURNING %s)
SELECT true AS "cas.applied", * FROM upd
UNION ALL
SELECT false, %s WHERE NOT EXISTS (SELECT 1 FROM upd) AND EXISTS (SELECT 1 FROM %s WHERE %s = %s)`,
		t.ident(), strings.Join(sets, ", "), strings.Join(conds, " AND "), t.selectList(),
		nulls, t.ident(), col(t.pk), t.castParam(1, t.pk))
	rows, err := c.execWrite(ctx, op, sql, args)
	if err != nil {
		return connector.WriteResult{}, err
	}
	switch {
	case len(rows) == 0:
		return connector.WriteResult{}, &connector.Error{Class: connector.ClassNotFound, Connection: c.id, Op: op, Sent: true,
			Message: fmt.Sprintf("%s %s does not exist", t.qualified(), req.ExternalID)}
	case len(rows) > 1:
		return connector.WriteResult{}, &connector.Error{Class: connector.ClassUncertain, Connection: c.id, Op: op, Sent: true,
			Message: fmt.Sprintf("compare-and-set update returned %d rows", len(rows))}
	}
	if applied, _ := rows[0].text("cas.applied"); applied != "t" {
		return connector.WriteResult{}, &connector.Error{Class: connector.ClassConflict, Connection: c.id, Op: op, Sent: true,
			Message: fmt.Sprintf("%s %s changed since the base values were read", t.qualified(), req.ExternalID)}
	}
	return c.result(ctx, op, t, rows[0])
}

func (c *Connector) delete(ctx context.Context, op string, t *table, req connector.WriteRequest) (connector.WriteResult, error) {
	if req.DeleteAction != "" && req.DeleteAction != "delete" {
		return connector.WriteResult{}, rejected(c.id, op, fmt.Sprintf("delete action %q is not supported (only \"delete\")", req.DeleteAction))
	}
	if req.ExternalID == "" {
		return connector.WriteResult{}, rejected(c.id, op, "delete without an external id")
	}
	sql := fmt.Sprintf(`DELETE FROM %s WHERE %s = %s RETURNING %s`, t.ident(), col(t.pk), t.castParam(1, t.pk), col(t.pk))
	rows, err := c.execWrite(ctx, op, sql, []any{req.ExternalID})
	if err != nil {
		return connector.WriteResult{}, err
	}
	if len(rows) == 0 {
		return connector.WriteResult{}, &connector.Error{Class: connector.ClassNotFound, Connection: c.id, Op: op, Sent: true,
			Message: fmt.Sprintf("%s %s does not exist", t.qualified(), req.ExternalID)}
	}
	id, _ := rows[0].text(t.pk)
	return connector.WriteResult{ExternalID: id}, nil
}

func (c *Connector) result(ctx context.Context, op string, t *table, r rawRow) (connector.WriteResult, error) {
	rec, err := c.record(ctx, t, r)
	if err != nil {
		// The statement committed; only decoding the returned row failed.
		// Reporting Uncertain sends the intent to verification by fetch,
		// which is the correct recovery for "applied, result unreadable".
		return connector.WriteResult{}, &connector.Error{Class: connector.ClassUncertain, Connection: c.id, Op: op, Sent: true, Err: err}
	}
	return connector.WriteResult{ExternalID: rec.ID, Record: &rec}, nil
}

// execWrite runs one write statement. Pool acquisition is separated from
// execution so that a failure to obtain a connection is unambiguously
// "nothing sent".
func (c *Connector) execWrite(ctx context.Context, op, sql string, args []any) ([]rawRow, error) {
	conn, err := c.pool.Acquire(ctx)
	if err != nil {
		ce := classify(c.id, op, err, false)
		if ce.Class == connector.ClassRejected || ce.Class == connector.ClassAuth {
			return nil, ce
		}
		ce.Class, ce.Sent = connector.ClassRetryable, false
		return nil, ce
	}
	defer conn.Release()
	rows, err := c.queryText(ctx, conn.Conn(), sql, args...)
	if err != nil {
		return nil, classify(c.id, op, err, true)
	}
	return rows, nil
}
