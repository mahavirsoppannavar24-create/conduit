package app

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/conduitsync/conduit/internal/config"
)

// PoolOptions tunes OpenPool.
type PoolOptions struct {
	// ApplicationName appears in pg_stat_activity.
	ApplicationName string
	// MaxConns bounds the pool; zero means cfg.Database.MaxConns.
	MaxConns int32
	// StatementTimeout is sent as a startup parameter so it applies to every
	// statement on every connection. Zero disables it; migrations use that,
	// because a schema change on a large table may legitimately take longer
	// than the timeout that protects the steady-state workload.
	StatementTimeout time.Duration
}

// OpenPool connects to the configured database and verifies the connection.
// The returned error never contains the connection string: pgx redacts
// passwords in parse errors and the URL itself is never formatted.
func OpenPool(ctx context.Context, cfg *config.Config, o PoolOptions) (*pgxpool.Pool, error) {
	url, err := cfg.Database.URL.Value()
	if err != nil {
		return nil, fmt.Errorf("database.url: %w", err)
	}
	pc, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("database.url (%s): %w", cfg.Database.URL, err)
	}
	pc.MaxConns = o.MaxConns
	if pc.MaxConns == 0 {
		pc.MaxConns = cfg.Database.MaxConns
	}
	if pc.MaxConns < 1 {
		pc.MaxConns = 1
	}
	rp := pc.ConnConfig.RuntimeParams
	if o.ApplicationName != "" {
		rp["application_name"] = o.ApplicationName
	}
	if o.StatementTimeout > 0 {
		rp["statement_timeout"] = strconv.FormatInt(o.StatementTimeout.Milliseconds(), 10)
	}
	pc.ConnConfig.ConnectTimeout = 10 * time.Second
	// Recycling connections bounds the damage of a failover or a stuck
	// backend, and the jitter keeps the pool from reconnecting in lockstep.
	pc.MaxConnLifetime = time.Hour
	pc.MaxConnLifetimeJitter = 5 * time.Minute
	pc.MaxConnIdleTime = 15 * time.Minute
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, fmt.Errorf("database pool: %w", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("database is not reachable: %w", err)
	}
	return pool, nil
}

// CheckSecrets verifies that every environment variable the configuration
// references is set and not empty, and names all that are not. It runs
// before anything connects, so an operator sees the whole list at once and
// not the first symptom of the first missing value (usually a connection
// error). Secrets inside connector settings (for example a database address
// under settings.dsn) are checked when the connector is constructed.
func CheckSecrets(cfg *config.Config) error {
	seen := map[string]bool{}
	var missing []string
	check := func(s config.Secret) {
		if s.IsZero() || seen[s.Env] {
			return
		}
		seen[s.Env] = true
		if _, err := s.Value(); err != nil {
			missing = append(missing, s.Env)
		}
	}
	check(cfg.Database.URL)
	for _, k := range cfg.Secrets.Local.Keys {
		check(k)
	}
	for _, c := range cfg.Connections() {
		check(c.Auth.ClientID)
		check(c.Auth.ClientSecret)
		check(c.Auth.Token)
		for _, s := range c.SettingsSecrets() {
			check(s)
		}
		if c.Webhook != nil {
			check(c.Webhook.Secret)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	sort.Strings(missing)
	return fmt.Errorf("environment variables are not set or are empty: %s", strings.Join(missing, ", "))
}
