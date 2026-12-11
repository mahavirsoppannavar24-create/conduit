// Package postgres connects Conduit to a PostgreSQL database that it both
// reads (logical replication with pgoutput, point reads, keyset listing) and
// writes (identity-keyed upserts, value compare-and-set updates, deletes).
//
// Every value crosses the boundary in PostgreSQL's text representation: the
// replication stream carries text tuples, and every query this package runs
// requests text result format and binds text parameters cast server-side to
// the column type. One decoder (values.go) therefore produces the native
// document for CDC, fetch, list, lookup and RETURNING alike, so the same row
// read through two paths is byte-identical after canonicalisation. Shadows and
// echo suppression depend on that.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/telemetry"
)

// Kind is the connector kind in configuration.
const Kind = "postgres"

const (
	defaultStatusInterval = 10 * time.Second
	defaultMaxBuffered    = 10_000
	fetchBatch            = 500
	listPage              = 500
)

// settings is the `settings:` block of a postgres connection.
type settings struct {
	// DSN is the libpq connection string or URL. The connection user needs
	// SELECT/INSERT/UPDATE/DELETE on the configured tables and, for CDC, the
	// REPLICATION attribute.
	DSN config.Secret `yaml:"dsn"`
	// Publication enables CDC. It must exist (created by the database owner)
	// and publish inserts, updates and deletes of every configured table.
	Publication string `yaml:"publication"`
	// Slot is the logical replication slot (default conduit_<connection id>).
	Slot string `yaml:"slot"`
	// CreateSlot creates the slot on first start when it does not exist
	// (default true). A slot that disappears after progress was recorded is
	// never silently recreated: that is a resynchronization.
	CreateSlot *bool `yaml:"create_slot"`
	// StatusInterval is how often standby status is sent and how often an
	// idle stream durably advances its position past irrelevant WAL.
	StatusInterval config.Duration `yaml:"status_interval"`
	// MaxBufferedRecords bounds the records held in memory for one source
	// transaction. Larger transactions are handed to the sink in chunks that
	// do not advance the position (see decoder).
	MaxBufferedRecords int `yaml:"max_buffered_records"`
	// Tables maps object types to tables.
	Tables map[string]tableSettings `yaml:"tables"`
}

type tableSettings struct {
	Schema     string `yaml:"schema"`
	Table      string `yaml:"table"`
	PrimaryKey string `yaml:"primary_key"`
	// IdentityColumn stores the Conduit entity id; it must carry a unique,
	// non-partial, non-deferrable index. Optional for tables that are only
	// read; creates and identity lookups need it.
	IdentityColumn string   `yaml:"identity_column"`
	Columns        []string `yaml:"columns"`
}

// slotNameRE mirrors PostgreSQL's ReplicationSlotValidateName.
var slotNameRE = regexp.MustCompile(`^[a-z0-9_]{1,63}$`)

// Connector is a PostgreSQL connection. It implements connector.Connector,
// Fetcher, Lister, Writer and (when a publication is configured) CDCSource.
type Connector struct {
	id             string
	log            *slog.Logger
	clk            clock.Clock
	pool           *pgxpool.Pool
	replCfg        *pgconn.Config
	publication    string
	slot           string
	createSlot     bool
	statusInterval time.Duration
	maxBuffered    int

	tables map[string]*table // by object type
	types  *typeCache

	schemaMu sync.Mutex
	schemaOK bool

	metrics *telemetry.Metrics
	lag     lagSampler
}

var (
	_ connector.Connector = (*Connector)(nil)
	_ connector.Fetcher   = (*Connector)(nil)
	_ connector.Lister    = (*Connector)(nil)
	_ connector.Writer    = (*Connector)(nil)
	_ connector.CDCSource = (*Connector)(nil)

	_ connector.CursorResetter = (*Connector)(nil)
)

// sessionParams pin the text output formats the decoder relies on. They are
// sent in the startup packet of every pooled and replication connection, so
// a server or role default cannot change the representation underneath us.
var sessionParams = map[string]string{
	"DateStyle":          "ISO, YMD",
	"TimeZone":           "UTC",
	"IntervalStyle":      "iso_8601",
	"extra_float_digits": "1",
	"bytea_output":       "hex",
}

// New constructs a postgres connector. It validates settings and prepares a
// lazily connecting pool; it performs no I/O. The database schema is checked
// against the settings by Validate, which every operation runs (once, until
// it succeeds) before touching data.
func New(cfg config.Connection, deps connector.Deps) (connector.Connector, error) {
	var s settings
	if err := cfg.DecodeSettings(&s); err != nil {
		return nil, err
	}
	fail := func(f string, a ...any) error {
		return fmt.Errorf("postgres connection %s: %s", cfg.ID, fmt.Sprintf(f, a...))
	}
	if s.DSN.IsZero() {
		return nil, fail("settings.dsn is required (an environment reference such as ${env:OPS_DATABASE_URL})")
	}
	dsn, err := s.DSN.Value()
	if err != nil {
		return nil, fail("settings.dsn: %v", err)
	}
	if len(s.Tables) == 0 {
		return nil, fail("settings.tables must declare at least one object type")
	}
	tables := make(map[string]*table, len(s.Tables))
	seenRel := map[string]string{}
	objTypes := make([]string, 0, len(s.Tables))
	for ot := range s.Tables {
		objTypes = append(objTypes, ot)
	}
	sort.Strings(objTypes)
	for _, ot := range objTypes {
		t, err := newTable(ot, s.Tables[ot])
		if err != nil {
			return nil, fail("%v", err)
		}
		k := t.schema + "." + t.name
		if prev, dup := seenRel[k]; dup {
			return nil, fail("object types %q and %q both map table %s", prev, ot, k)
		}
		seenRel[k] = ot
		tables[ot] = t
	}

	slot := s.Slot
	if slot == "" {
		slot = "conduit_" + strings.ReplaceAll(cfg.ID, "-", "_")
	}
	if !slotNameRE.MatchString(slot) {
		return nil, fail("settings.slot %q is not a valid replication slot name (lower-case letters, digits and underscores, at most 63)", slot)
	}
	createSlot := true
	if s.CreateSlot != nil {
		createSlot = *s.CreateSlot
	}
	interval := s.StatusInterval.D
	if interval == 0 {
		interval = defaultStatusInterval
	}
	if interval < 100*time.Millisecond {
		return nil, fail("settings.status_interval must be at least 100ms")
	}
	maxBuf := s.MaxBufferedRecords
	if maxBuf == 0 {
		maxBuf = defaultMaxBuffered
	}
	if maxBuf < 1 {
		return nil, fail("settings.max_buffered_records must be positive")
	}

	poolCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		// pgconn redacts the password in parse errors.
		return nil, fail("settings.dsn: %v", err)
	}
	maxConns := cfg.MaxInFlight
	if maxConns <= 0 {
		maxConns = 4
	}
	poolCfg.MaxConns = int32(maxConns)
	poolCfg.MinConns = 0
	rp := poolCfg.ConnConfig.RuntimeParams
	for k, v := range sessionParams {
		rp[k] = v
	}
	if rp["application_name"] == "" {
		rp["application_name"] = "conduit:" + cfg.ID
	}
	replCfg := poolCfg.ConnConfig.Config.Copy()
	replCfg.RuntimeParams["replication"] = "database"
	replCfg.RuntimeParams["application_name"] = "conduit-cdc:" + cfg.ID

	pool, err := pgxpool.NewWithConfig(context.Background(), poolCfg)
	if err != nil {
		return nil, fail("pool: %v", err)
	}

	clk := deps.Clock
	if clk == nil {
		clk = clock.Real{}
	}
	// The composition's logger already names the connection.
	log := deps.Logger
	if log == nil {
		log = slog.Default().With("connection", cfg.ID)
	}
	return &Connector{
		id:             cfg.ID,
		log:            log.With("kind", Kind),
		clk:            clk,
		pool:           pool,
		replCfg:        replCfg,
		publication:    s.Publication,
		slot:           slot,
		createSlot:     createSlot,
		statusInterval: interval,
		maxBuffered:    maxBuf,
		tables:         tables,
		types:          newTypeCache(pool),
		metrics:        deps.Metrics,
	}, nil
}

// ID implements connector.Connector.
func (c *Connector) ID() string { return c.id }

// Kind implements connector.Connector.
func (c *Connector) Kind() string { return Kind }

// Capabilities implements connector.Connector. CDC is present only when a
// publication is configured.
func (c *Connector) Capabilities() connector.Capabilities {
	return connector.Capabilities{
		Fetch:             true,
		CDC:               c.publication != "",
		List:              true,
		Write:             true,
		Lookup:            true,
		Create:            connector.CreateUpsert,
		ConditionalUpdate: true,
		IdentityMarker:    true,
		DeleteActions:     []string{"delete"},
		// Writes are single-statement transactions: a committed write is
		// visible to the next read, so a lookup that finds nothing after an
		// uncertain send is authoritative immediately.
		SettleDelay: 0,
	}
}

// MaxFetchBatch implements connector.Fetcher.
func (c *Connector) MaxFetchBatch() int { return fetchBatch }

// Close stops the slot lag sampler, withdraws its gauge and releases the
// connection pool. It is idempotent.
func (c *Connector) Close() error {
	c.stopAckLagSampler()
	c.pool.Close()
	return nil
}

// Preflight implements connector.Preflighter with Validate.
func (c *Connector) Preflight(ctx context.Context) error { return c.Validate(ctx) }

// Validate checks the configured tables against the database catalog:
// tables and columns exist and are visible, the primary key is exactly the
// configured single column, and the identity column carries an index usable
// as an ON CONFLICT arbiter. It caches success; after a failure the next
// call checks again.
func (c *Connector) Validate(ctx context.Context) error {
	c.schemaMu.Lock()
	defer c.schemaMu.Unlock()
	if c.schemaOK {
		return nil
	}
	conn, err := c.pool.Acquire(ctx)
	if err != nil {
		return c.readErr("validate", err)
	}
	defer conn.Release()
	var problems []string
	for _, ot := range c.objectTypes() {
		ps, err := c.tables[ot].introspect(ctx, conn.Conn(), c.types)
		if err != nil {
			return c.readErr("validate", err)
		}
		problems = append(problems, ps...)
	}
	if len(problems) > 0 {
		return &connector.Error{Class: connector.ClassUnavailable, Connection: c.id, Op: "validate",
			Message: "database schema does not match settings: " + strings.Join(problems, "; ")}
	}
	c.schemaOK = true
	return nil
}

func (c *Connector) objectTypes() []string {
	out := make([]string, 0, len(c.tables))
	for ot := range c.tables {
		out = append(out, ot)
	}
	sort.Strings(out)
	return out
}

func (c *Connector) table(op, objectType string) (*table, error) {
	t, ok := c.tables[objectType]
	if !ok {
		return nil, connector.Unavailable(c.id, op, fmt.Sprintf("object type %q is not configured in settings.tables", objectType))
	}
	return t, nil
}

// readErr classifies an error from a read-only operation. Reads are never
// Uncertain: a failed read has no effect and capture retries it.
func (c *Connector) readErr(op string, err error) error {
	var ce *connector.Error
	if errors.As(err, &ce) {
		return err
	}
	return classify(c.id, op, err, false)
}

// queryText runs a query requesting text result format for every column and
// returns the raw rows with their type OIDs; record decodes them.
func (c *Connector) queryText(ctx context.Context, q pgxQuerier, sql string, args ...any) ([]rawRow, error) {
	qa := append([]any{pgx.QueryResultFormats{pgx.TextFormatCode}}, args...)
	rows, err := q.Query(ctx, sql, qa...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	fds := rows.FieldDescriptions()
	var out []rawRow
	for rows.Next() {
		vals := rows.RawValues()
		r := rawRow{names: make([]string, len(fds)), oids: make([]uint32, len(fds)), vals: make([]*string, len(fds))}
		for i, fd := range fds {
			r.names[i] = fd.Name
			r.oids[i] = fd.DataTypeOID
			if vals[i] != nil {
				s := string(vals[i])
				r.vals[i] = &s
			}
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

type pgxQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// rawRow is one result row in text form.
type rawRow struct {
	names []string
	oids  []uint32
	vals  []*string
}

func (r rawRow) text(name string) (string, bool) {
	for i, n := range r.names {
		if n == name && r.vals[i] != nil {
			return *r.vals[i], true
		}
	}
	return "", false
}

// record decodes a row of t's configured columns (version 0: reads outside
// the replication stream carry no ordering information).
func (c *Connector) record(ctx context.Context, t *table, r rawRow) (connector.Record, error) {
	data := make(map[string]any, len(t.columns))
	for i, name := range r.names {
		if !t.colSet[name] {
			continue
		}
		if r.vals[i] == nil {
			data[name] = nil
			continue
		}
		k, err := c.types.kindOf(ctx, r.oids[i])
		if err != nil {
			return connector.Record{}, err
		}
		v, err := decodeText(k, *r.vals[i])
		if err != nil {
			return connector.Record{}, fmt.Errorf("column %s: %w", name, err)
		}
		data[name] = v
	}
	id, ok := r.text(t.pk)
	if !ok {
		return connector.Record{}, fmt.Errorf("row of %s has a null primary key", t.qualified())
	}
	return connector.Record{ObjectType: t.objectType, ID: id, Data: data, PayloadSchema: 1}, nil
}
