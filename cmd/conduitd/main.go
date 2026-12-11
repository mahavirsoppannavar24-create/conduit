// Command conduitd runs the Conduit synchronisation engine.
//
//	conduitd run [--config FILE] [--migrate]
//	conduitd migrate [--config FILE]
//	conduitd version
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/conduitsync/conduit/internal/app"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/version"
)

const usage = `usage: conduitd <command> [flags]

commands:
  run       start the engine
  migrate   apply database migrations and exit
  version   print the version

flags of run and migrate:
  --config FILE   configuration file (default $CONDUIT_CONFIG, else ./conduit.yaml)

flags of run:
  --migrate       apply pending migrations before starting

Every secret named in the configuration is read from the environment; run
refuses to start when one is missing.
`

// Exit codes: 0 success, 1 failure while running, 2 invalid usage.
const (
	exitOK    = 0
	exitError = 1
	exitUsage = 2
)

func main() {
	// run handles termination signals itself: the daemon drains in a defined
	// order, and a one-shot command stops its database work.
	os.Exit(run(context.Background(), os.Args[1:], os.Stdout, os.Stderr, os.Getenv))
}

// run is main without process-global state, so tests can drive it.
func run(ctx context.Context, args []string, stdout, stderr io.Writer, getenv func(string) string) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return exitUsage
	}
	switch args[0] {
	case "run":
		return cmdRun(ctx, args[1:], stderr, getenv)
	case "migrate":
		return cmdMigrate(ctx, args[1:], stdout, stderr, getenv)
	case "version", "--version", "-version":
		fmt.Fprintln(stdout, "conduitd", version.Version)
		return exitOK
	case "help", "--help", "-h", "-help":
		fmt.Fprint(stdout, usage)
		return exitOK
	}
	fmt.Fprintf(stderr, "conduitd: unknown command %q\n\n%s", args[0], usage)
	return exitUsage
}

func configPath(flagValue string, getenv func(string) string) string {
	if flagValue != "" {
		return flagValue
	}
	if v := getenv("CONDUIT_CONFIG"); v != "" {
		return v
	}
	return "conduit.yaml"
}

func newFlags(name string, stderr io.Writer) (*flag.FlagSet, *string) {
	fs := flag.NewFlagSet("conduitd "+name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfgPath := fs.String("config", "", "configuration file")
	return fs, cfgPath
}

func cmdRun(ctx context.Context, args []string, stderr io.Writer, getenv func(string) string) int {
	fs, cfgPath := newFlags("run", stderr)
	migrate := fs.Bool("migrate", false, "apply pending migrations before starting")
	if err := fs.Parse(args); err != nil {
		return exitUsage
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "conduitd run: unexpected argument %q\n", fs.Arg(0))
		return exitUsage
	}
	path := configPath(*cfgPath, getenv)
	cfg, err := config.Load(path, config.LoadOptions{RequireSecrets: true})
	if err != nil {
		fmt.Fprintf(stderr, "conduitd: %v\n", err)
		return exitError
	}
	a, err := app.New(ctx, cfg, app.Options{Version: version.Version, Migrate: *migrate})
	if err != nil {
		fmt.Fprintf(stderr, "conduitd: %v\n", err)
		return exitError
	}
	if err := a.Run(ctx); err != nil {
		fmt.Fprintf(stderr, "conduitd: %v\n", err)
		return exitError
	}
	return exitOK
}

// cmdMigrate needs the database address and nothing else, so it does not
// demand the provider secrets of the configuration: a migration job should
// not have to hold credentials it never uses.
func cmdMigrate(ctx context.Context, args []string, stdout, stderr io.Writer, getenv func(string) string) int {
	fs, cfgPath := newFlags("migrate", stderr)
	if err := fs.Parse(args); err != nil {
		return exitUsage
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "conduitd migrate: unexpected argument %q\n", fs.Arg(0))
		return exitUsage
	}
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	cfg, err := config.Load(configPath(*cfgPath, getenv), config.LoadOptions{})
	if err != nil {
		fmt.Fprintf(stderr, "conduitd: %v\n", err)
		return exitError
	}
	applied, err := app.ApplyMigrations(ctx, cfg, app.Actor(getenv), version.Version)
	for _, v := range applied {
		fmt.Fprintf(stdout, "applied %s\n", v)
	}
	if err != nil {
		fmt.Fprintf(stderr, "conduitd: %v\n", err)
		return exitError
	}
	if len(applied) == 0 {
		fmt.Fprintln(stdout, "database schema is up to date")
	}
	return exitOK
}
