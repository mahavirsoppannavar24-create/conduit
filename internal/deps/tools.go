//go:build tools

// Package deps pins modules that work packages depend on before their first
// import exists in non-test code, so that go.mod and go.sum stay complete
// and `go mod tidy` does not drop them. It is excluded from every build.
package deps

import (
	_ "github.com/jackc/pglogrepl"
	_ "github.com/jackc/pgx/v5/pgconn"
	_ "github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/prometheus/client_golang/prometheus/promhttp"
	_ "go.opentelemetry.io/contrib/bridges/otelslog"
	_ "golang.org/x/oauth2"
	_ "golang.org/x/sync/singleflight"
	_ "pgregory.net/rapid"
)
