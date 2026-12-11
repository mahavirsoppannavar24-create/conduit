package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/conduitsync/conduit/internal/app"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/store/pgstore"
)

func realNow() time.Time { return time.Now().UTC() }

// ctl is the state of one conduitctl invocation.
type ctl struct {
	stdin          io.Reader
	stdout, stderr io.Writer
	getenv         func(string) string
	now            func() time.Time

	configPath string
	output     string

	cfg    *config.Config
	pool   *pgxpool.Pool
	st     *pgstore.Store
	reader *app.Reader
}

// bindGlobal registers the flags every command accepts. They are bound on
// the top-level set and again on each command's set, with the current value
// as the default, so `conduitctl --output json status` and
// `conduitctl status --output json` are equivalent.
func (c *ctl) bindGlobal(fs *flag.FlagSet) {
	fs.StringVar(&c.configPath, "config", c.configPath, "configuration file (default $CONDUIT_CONFIG, else ./conduit.yaml)")
	fs.StringVar(&c.output, "output", c.output, "output format: text or json")
}

// flags returns a FlagSet for a command, with the global flags bound.
func (c *ctl) flags(name string) *flag.FlagSet {
	fs := flag.NewFlagSet("conduitctl "+name, flag.ContinueOnError)
	fs.SetOutput(c.stderr)
	c.bindGlobal(fs)
	return fs
}

// parse parses args, accepting flags before and after positional arguments,
// and returns the positionals. It validates the global flags.
func (c *ctl) parse(fs *flag.FlagSet, args []string) ([]string, error) {
	var pos []string
	for {
		if err := fs.Parse(args); err != nil {
			if err == flag.ErrHelp {
				return nil, err
			}
			return nil, usageError{err.Error()}
		}
		rest := fs.Args()
		if len(rest) == 0 {
			break
		}
		if consumed := len(args) - len(rest); consumed > 0 && args[consumed-1] == "--" {
			pos = append(pos, rest...)
			break
		}
		pos = append(pos, rest[0])
		args = rest[1:]
	}
	switch c.output {
	case "", "text", "json":
	default:
		return nil, usagef("--output must be text or json, got %q", c.output)
	}
	return pos, nil
}

// wantArgs checks the number of positional arguments.
func wantArgs(pos []string, n int, what string) error {
	if len(pos) != n {
		return usagef("expected %s", what)
	}
	return nil
}

func (c *ctl) json() bool { return c.output == "json" }

func (c *ctl) actor() string { return app.Actor(c.getenv) }

// config loads the configuration without demanding its secrets: commands
// resolve only what they use, so an operator is not asked for provider
// credentials to look at a dead-letter queue.
func (c *ctl) config() (*config.Config, error) {
	if c.cfg != nil {
		return c.cfg, nil
	}
	path := c.configPath
	if path == "" {
		path = c.getenv("CONDUIT_CONFIG")
	}
	if path == "" {
		path = "conduit.yaml"
	}
	cfg, err := config.Load(path, config.LoadOptions{})
	if err != nil {
		return nil, err
	}
	c.cfg = cfg
	return cfg, nil
}

// open connects to the database and opens the store. The schema must be at
// the migration head; `conduitctl migrate` applies migrations.
func (c *ctl) open(ctx context.Context) (*pgstore.Store, error) {
	if c.st != nil {
		return c.st, nil
	}
	cfg, err := c.config()
	if err != nil {
		return nil, err
	}
	pool, err := app.OpenPool(ctx, cfg, app.PoolOptions{ApplicationName: "conduitctl " + c.actor(), MaxConns: 4,
		StatementTimeout: cfg.Database.StatementTimeout.D})
	if err != nil {
		return nil, err
	}
	st, err := pgstore.Open(ctx, pool, pgstore.Options{})
	if err != nil {
		pool.Close()
		return nil, err
	}
	c.pool, c.st, c.reader = pool, st, app.NewReader(pool)
	return st, nil
}

func (c *ctl) close() {
	if c.st != nil {
		c.st.Close()
	}
	if c.pool != nil {
		c.pool.Close()
	}
}

// tenantOfConnection finds the tenant that owns a configured connection.
func tenantOfConnection(cfg *config.Config, id string) (string, error) {
	conn, ok := cfg.Connection(id)
	if !ok {
		return "", fmt.Errorf("connection %q is not in the configuration", id)
	}
	return conn.Tenant, nil
}

// parseRecordKey parses conn/type/id; the external id may itself contain
// slashes.
func parseRecordKey(s string) (store.RecordKey, error) {
	parts := strings.SplitN(s, "/", 3)
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return store.RecordKey{}, usagef("record %q must be connection/object_type/external_id", s)
	}
	return store.RecordKey{Connection: parts[0], ObjectType: parts[1], ExternalID: parts[2]}, nil
}

func parseUUID(what, s string) (uuid.UUID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return uuid.Nil, usagef("%s %q is not a UUID", what, s)
	}
	return id, nil
}

// jsonArg reads a JSON document given inline or as @file ("-" is standard
// input via @-).
func (c *ctl) jsonArg(what, v string) (json.RawMessage, error) {
	if v == "" {
		return nil, usagef("%s is required", what)
	}
	var b []byte
	if strings.HasPrefix(v, "@") {
		r, err := c.readFile(v[1:])
		if err != nil {
			return nil, err
		}
		b = r
	} else {
		b = []byte(v)
	}
	if !json.Valid(b) {
		return nil, usagef("%s is not valid JSON", what)
	}
	return json.RawMessage(b), nil
}

func (c *ctl) readFile(path string) ([]byte, error) {
	if path == "-" {
		return io.ReadAll(io.LimitReader(c.stdin, 1<<20))
	}
	return readSmallFile(path)
}
