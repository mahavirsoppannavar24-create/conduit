package app

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/store/migrations"
	"github.com/conduitsync/conduit/internal/store/pgstore"
)

// AuditSchemaMigrate is the audit action recorded when migrations were applied.
const AuditSchemaMigrate = "schema.migrate"

// ApplyMigrations brings the database schema to the head of the embedded
// migrations and returns the versions it applied. It uses a dedicated
// connection without a statement timeout: a schema change on a large table
// may legitimately outlast the timeout that protects the steady-state
// workload. When anything was applied it records an audit entry for actor.
func ApplyMigrations(ctx context.Context, cfg *config.Config, actor, version string) ([]string, error) {
	pool, err := OpenPool(ctx, cfg, PoolOptions{ApplicationName: "conduit migrate", MaxConns: 2})
	if err != nil {
		return nil, err
	}
	defer pool.Close()
	applied, err := migrations.Apply(ctx, pool)
	if err != nil {
		return nil, fmt.Errorf("migrate: %w", err)
	}
	if len(applied) == 0 {
		return nil, nil
	}
	st, err := pgstore.Open(ctx, pool, pgstore.Options{})
	if err != nil {
		return applied, fmt.Errorf("record audit entry: %w", err)
	}
	defer st.Close()
	detail, err := json.Marshal(map[string]any{"applied": applied, "version": version})
	if err != nil {
		return applied, err
	}
	if err := st.Audit(ctx, store.AuditEntry{Actor: actor, Action: AuditSchemaMigrate, Target: "database", Detail: detail}); err != nil {
		return applied, fmt.Errorf("record audit entry: %w", err)
	}
	return applied, nil
}
