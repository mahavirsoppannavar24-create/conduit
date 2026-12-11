package testkit

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/conduitsync/conduit/internal/store/migrations"
)

// EnvTestDatabaseURL names the variable holding an administrative
// connection URL for integration tests. Each test gets its own database,
// created from this connection and dropped on cleanup.
const EnvTestDatabaseURL = "CONDUIT_TEST_DATABASE_URL"

// TestDB is a throwaway database.
type TestDB struct {
	Pool *pgxpool.Pool
	// URL connects to the test database (for replication connections and
	// for processes under test).
	URL  string
	Name string
}

// RequirePostgres skips the test when no test database is configured. Use
// it only in tests whose sole purpose is PostgreSQL behaviour; `make test`
// always sets the variable, so these tests run in the normal suite.
func RequirePostgres(t testing.TB) string {
	t.Helper()
	u := os.Getenv(EnvTestDatabaseURL)
	if u == "" {
		t.Skipf("%s is not set; PostgreSQL integration test skipped", EnvTestDatabaseURL)
	}
	return u
}

// NewDB creates a database named conduit_test_<random>, applies the
// migrations and registers cleanup that drops it.
func NewDB(t testing.TB) *TestDB {
	t.Helper()
	admin := RequirePostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	name := "conduit_test_" + hex.EncodeToString(b[:])

	conn, err := pgx.Connect(ctx, admin)
	if err != nil {
		t.Fatalf("pgtest: connect admin: %v", err)
	}
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		conn.Close(ctx)
		t.Fatalf("pgtest: create database: %v", err)
	}
	conn.Close(ctx)

	dbURL, err := withDatabase(admin, name)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := pgxpool.ParseConfig(dbURL)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 8
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("pgtest: pool: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
		cctx, ccancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer ccancel()
		c, err := pgx.Connect(cctx, admin)
		if err != nil {
			t.Errorf("pgtest: cleanup connect: %v", err)
			return
		}
		defer c.Close(cctx)
		// Replication slots pin the database; drop the ones created in it.
		_, _ = c.Exec(cctx, `SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE database = $1 AND NOT active`, name)
		if _, err := c.Exec(cctx, "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)"); err != nil {
			t.Errorf("pgtest: drop database %s: %v", name, err)
		}
	})
	if _, err := migrations.Apply(ctx, pool); err != nil {
		t.Fatalf("pgtest: migrate: %v", err)
	}
	return &TestDB{Pool: pool, URL: dbURL, Name: name}
}

func withDatabase(raw, name string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" {
		return "", fmt.Errorf("pgtest: %s must be a URL (postgres://...)", EnvTestDatabaseURL)
	}
	u.Path = "/" + name
	return u.String(), nil
}
