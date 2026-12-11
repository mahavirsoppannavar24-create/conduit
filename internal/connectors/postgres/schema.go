package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
)

// table is one configured object type.
type table struct {
	objectType string
	schema     string
	name       string
	pk         string
	identity   string   // "" when the table has no identity column
	columns    []string // configured columns, primary key and identity included
	colSet     map[string]bool

	// Resolved from the catalog by introspect.
	colType map[string]string // column -> schema-qualified type name without typmod
	colKind map[string]kind
}

func newTable(objectType string, s tableSettings) (*table, error) {
	if objectType == "" {
		return nil, errors.New("settings.tables: empty object type")
	}
	where := fmt.Sprintf("settings.tables.%s", objectType)
	if s.Table == "" {
		return nil, fmt.Errorf("%s.table is required", where)
	}
	if s.PrimaryKey == "" {
		return nil, fmt.Errorf("%s.primary_key is required (a single column)", where)
	}
	t := &table{
		objectType: objectType,
		schema:     s.Schema,
		name:       s.Table,
		pk:         s.PrimaryKey,
		identity:   s.IdentityColumn,
		colSet:     map[string]bool{},
	}
	if t.schema == "" {
		t.schema = "public"
	}
	add := func(c string) error {
		if c == "" {
			return fmt.Errorf("%s.columns: empty column name", where)
		}
		// Native paths address columns by name; a column whose name the
		// path syntax cannot express could never be mapped.
		if strings.ContainsAny(c, ".[]") {
			return fmt.Errorf("%s.columns: column %q contains '.', '[' or ']', which mapping paths cannot address", where, c)
		}
		if !t.colSet[c] {
			t.colSet[c] = true
			t.columns = append(t.columns, c)
		}
		return nil
	}
	if err := add(t.pk); err != nil {
		return nil, err
	}
	if t.identity != "" {
		if err := add(t.identity); err != nil {
			return nil, err
		}
	}
	for _, c := range s.Columns {
		if err := add(c); err != nil {
			return nil, err
		}
	}
	return t, nil
}

func (t *table) qualified() string { return t.schema + "." + t.name }

func (t *table) ident() string { return pgx.Identifier{t.schema, t.name}.Sanitize() }

func col(name string) string { return pgx.Identifier{name}.Sanitize() }

// selectList renders the configured columns in order.
func (t *table) selectList() string {
	parts := make([]string, len(t.columns))
	for i, c := range t.columns {
		parts[i] = col(c)
	}
	return strings.Join(parts, ", ")
}

// selectListQualified renders the configured columns qualified by alias.
func (t *table) selectListQualified(alias string) string {
	parts := make([]string, len(t.columns))
	for i, c := range t.columns {
		parts[i] = alias + "." + col(c)
	}
	return strings.Join(parts, ", ")
}

// castParam renders CAST($n::text AS <column type>). The type name carries
// no typmod on purpose: an explicit cast to varchar(n) or char(n) truncates
// silently, whereas the implicit assignment cast to the column applies the
// typmod and fails loudly on overflow.
func (t *table) castParam(n int, column string) string {
	return fmt.Sprintf("CAST($%d::text AS %s)", n, t.colType[column])
}

// introspect resolves column types and checks the table against the
// settings. It returns a list of human-readable problems (empty when the
// table is usable) or an error when the catalog could not be read.
func (t *table) introspect(ctx context.Context, conn *pgx.Conn, types *typeCache) ([]string, error) {
	var problems []string
	bad := func(f string, a ...any) { problems = append(problems, t.qualified()+": "+fmt.Sprintf(f, a...)) }

	var tableType string
	err := conn.QueryRow(ctx, `SELECT table_type FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2`,
		t.schema, t.name).Scan(&tableType)
	if errors.Is(err, pgx.ErrNoRows) {
		bad("table does not exist or is not visible to the connection user")
		return problems, nil
	}
	if err != nil {
		return nil, err
	}
	if tableType != "BASE TABLE" {
		bad("is a %s; only base tables can be synchronized", strings.ToLower(tableType))
		return problems, nil
	}

	// information_schema.columns lists only columns the user has some
	// privilege on, so "missing" also covers "not readable".
	rows, err := conn.Query(ctx, `
SELECT c.column_name, a.atttypid,
       quote_ident(tn.nspname) || '.' || quote_ident(ty.typname)
  FROM information_schema.columns c
  JOIN pg_catalog.pg_namespace n ON n.nspname = c.table_schema
  JOIN pg_catalog.pg_class r ON r.relnamespace = n.oid AND r.relname = c.table_name
  JOIN pg_catalog.pg_attribute a ON a.attrelid = r.oid AND a.attname = c.column_name AND NOT a.attisdropped
  JOIN pg_catalog.pg_type ty ON ty.oid = a.atttypid
  JOIN pg_catalog.pg_namespace tn ON tn.oid = ty.typnamespace
 WHERE c.table_schema = $1 AND c.table_name = $2`, t.schema, t.name)
	if err != nil {
		return nil, err
	}
	found := map[string]uint32{}
	typeName := map[string]string{}
	for rows.Next() {
		var name, tn string
		var oid uint32
		if err := rows.Scan(&name, &oid, &tn); err != nil {
			rows.Close()
			return nil, err
		}
		found[name] = oid
		typeName[name] = tn
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	colType := map[string]string{}
	colKind := map[string]kind{}
	for _, c := range t.columns {
		oid, ok := found[c]
		if !ok {
			bad("column %q does not exist or is not visible to the connection user", c)
			continue
		}
		k, err := types.kindOf(ctx, oid)
		if err != nil {
			return nil, err
		}
		colType[c] = typeName[c]
		colKind[c] = k
	}

	pkRows, err := conn.Query(ctx, `
SELECT kcu.column_name
  FROM information_schema.table_constraints tc
  JOIN information_schema.key_column_usage kcu
    ON kcu.constraint_schema = tc.constraint_schema AND kcu.constraint_name = tc.constraint_name
   AND kcu.table_schema = tc.table_schema AND kcu.table_name = tc.table_name
 WHERE tc.table_schema = $1 AND tc.table_name = $2 AND tc.constraint_type = 'PRIMARY KEY'
 ORDER BY kcu.ordinal_position`, t.schema, t.name)
	if err != nil {
		return nil, err
	}
	pkCols, err := pgx.CollectRows(pkRows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	switch {
	case len(pkCols) == 0:
		bad("has no primary key; primary_key %q must be the table's primary key", t.pk)
	case len(pkCols) != 1 || pkCols[0] != t.pk:
		bad("primary key is (%s), settings name %q; only single-column primary keys are supported", strings.Join(pkCols, ", "), t.pk)
	}

	if t.identity != "" {
		// ON CONFLICT (col) needs a unique index on exactly that column that
		// is valid, immediate (deferrable constraints cannot be arbiters),
		// and neither partial nor on an expression.
		var idx string
		err := conn.QueryRow(ctx, `
SELECT i.indexrelid::regclass::text
  FROM pg_catalog.pg_index i
  JOIN pg_catalog.pg_class r ON r.oid = i.indrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = r.relnamespace
  JOIN pg_catalog.pg_attribute a ON a.attrelid = r.oid AND a.attname = $3
 WHERE n.nspname = $1 AND r.relname = $2
   AND i.indisunique AND i.indimmediate AND i.indisvalid
   AND i.indpred IS NULL AND i.indexprs IS NULL
   AND i.indnkeyatts = 1 AND i.indkey[0] = a.attnum
 LIMIT 1`, t.schema, t.name, t.identity).Scan(&idx)
		if errors.Is(err, pgx.ErrNoRows) {
			bad("identity_column %q has no unique index on exactly that column (required as the upsert arbiter; partial, expression and deferrable unique indexes do not qualify)", t.identity)
		} else if err != nil {
			return nil, err
		}
	}
	if len(problems) == 0 {
		t.colType = colType
		t.colKind = colKind
	}
	return problems, nil
}

// checkReplication verifies that CDC can represent every change of t: the
// publication covers the table and its configured columns, and the replica
// identity lets deletes carry the primary key.
func (t *table) checkReplication(ctx context.Context, conn *pgx.Conn, publication string) ([]string, error) {
	var problems []string
	bad := func(f string, a ...any) { problems = append(problems, t.qualified()+": "+fmt.Sprintf(f, a...)) }

	var attnames []string
	err := conn.QueryRow(ctx, `SELECT attnames::text[] FROM pg_catalog.pg_publication_tables
 WHERE pubname = $1 AND schemaname = $2 AND tablename = $3`, publication, t.schema, t.name).Scan(&attnames)
	if errors.Is(err, pgx.ErrNoRows) {
		bad("is not part of publication %q", publication)
		return problems, nil
	}
	if err != nil {
		return nil, err
	}
	if attnames != nil {
		have := map[string]bool{}
		for _, a := range attnames {
			have[a] = true
		}
		for _, c := range t.columns {
			if !have[c] {
				bad("column %q is excluded by the column list of publication %q", c, publication)
			}
		}
	}

	var ident string
	var identCols []string
	err = conn.QueryRow(ctx, `
SELECT r.relreplident::text,
       coalesce((SELECT array_agg(a.attname::text)
                   FROM pg_catalog.pg_index i
                   JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
                  WHERE i.indrelid = r.oid AND i.indisreplident), '{}')
  FROM pg_catalog.pg_class r JOIN pg_catalog.pg_namespace n ON n.oid = r.relnamespace
 WHERE n.nspname = $1 AND r.relname = $2`, t.schema, t.name).Scan(&ident, &identCols)
	if err != nil {
		return nil, err
	}
	switch ident {
	case "d", "f": // default (primary key) or full: deletes carry the key
	case "n":
		bad("REPLICA IDENTITY NOTHING: deletes cannot be captured (and fail on the source while the table is published)")
	case "i":
		ok := false
		for _, c := range identCols {
			if c == t.pk {
				ok = true
			}
		}
		if !ok {
			bad("REPLICA IDENTITY USING INDEX does not include primary key %q; deletes could not be attributed to a record", t.pk)
		}
	}
	return problems, nil
}
