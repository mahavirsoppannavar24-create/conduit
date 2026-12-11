// Command conduitctl is the operator interface of Conduit. It talks to the
// database directly; long-running work (reconciliation, replay) is queued
// as an operation and executed by conduitd. Every command that changes
// state writes an audit entry naming the actor, which is CONDUIT_ACTOR or
// the operating-system user.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/conduitsync/conduit/internal/version"
)

const usage = `usage: conduitctl [--config FILE] [--output text|json] <command> [flags]

Global flags may also follow the command. The configuration file defaults to
$CONDUIT_CONFIG, else ./conduit.yaml. The database address and any other
secret it names are read from the environment.

inspection
  status                                  connections, cursors, queues, intents, nodes
  lag                                     cursor lag and oldest unapplied event per tenant
  entity show <uuid> | --record conn/type/id
  entity events <uuid> [--after N] [--limit N]
  cursor show [--connection X]
  unmatched list [--connection X] [--tenant T] [--reason R]
  deadletters list [--kind K] [--connection X] [--tenant T] [--all]
  conflicts list [--pipeline P] [--tenant T] [--all]

repair
  deadletters requeue <id>
  conflicts resolve <id> (--take <connection> | --value <json>)
  unmatched link <conn/type/id> [--entity <uuid>]
  cursor rewind --connection X --stream Y --position <json|@file>
  replay --pipeline P [--tenant T] [--entity <uuid>] [--below-version N] [--wait]
  reconcile --connection X --object Y [--wait]

configuration
  mapping validate                        check the configuration offline; no provider is contacted
  mapping diff --pipeline P [--tenant T] [--sample N]
                                          compare with the deployed version and preview its effect

credentials
  auth url --connection X                 print the authorization URL of an OAuth connection
  auth import-token --connection X --file token.json   (- reads standard input)
                                          token.json: access_token, refresh_token, expiry,
                                          extra.hub_id or extra.realm_id (checked at import)
  auth status [--connection X]
  secrets rewrap                          re-encrypt stored credentials under the current key

database
  migrate                                 apply pending schema migrations
  prune [--dry-run]                       apply the retention policy
  version
`

// Exit codes: 0 success, 1 failure, 2 invalid usage.
const (
	exitOK    = 0
	exitError = 1
	exitUsage = 2
)

// usageError marks an invalid invocation (exit 2).
type usageError struct{ msg string }

func (e usageError) Error() string { return e.msg }

func usagef(format string, a ...any) error { return usageError{fmt.Sprintf(format, a...)} }

// silentError marks a failure whose details were already printed.
type silentError struct{}

func (silentError) Error() string { return "" }

func main() {
	// Timestamps are printed in UTC whatever the operator's zone, so output
	// can be compared across machines and pasted into tickets.
	time.Local = time.UTC
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr, os.Getenv))
}

// run is main without process-global state, so tests can drive it.
func run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer, getenv func(string) string) int {
	c := &ctl{stdin: stdin, stdout: stdout, stderr: stderr, getenv: getenv, now: realNow}
	defer c.close()

	top := flag.NewFlagSet("conduitctl", flag.ContinueOnError)
	top.SetOutput(io.Discard)
	c.bindGlobal(top)
	if err := top.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprint(stdout, usage)
			return exitOK
		}
		fmt.Fprintf(stderr, "conduitctl: %v\n\n%s", err, usage)
		return exitUsage
	}
	rest := top.Args()
	if len(rest) == 0 {
		fmt.Fprint(stderr, usage)
		return exitUsage
	}
	err := c.dispatch(ctx, rest[0], rest[1:])
	var ue usageError
	switch {
	case err == nil:
		return exitOK
	case errors.Is(err, flag.ErrHelp):
		return exitOK
	case errors.As(err, &ue):
		fmt.Fprintf(stderr, "conduitctl: %v\n", ue.msg)
		return exitUsage
	case errors.As(err, &silentError{}):
		return exitError
	default:
		fmt.Fprintf(stderr, "conduitctl: %v\n", err)
		return exitError
	}
}

type handler func(ctx context.Context, c *ctl, args []string) error

func (c *ctl) dispatch(ctx context.Context, name string, args []string) error {
	groups := map[string]map[string]handler{
		"entity":      {"show": cmdEntityShow, "events": cmdEntityEvents},
		"deadletters": {"list": cmdDeadLettersList, "requeue": cmdDeadLettersRequeue},
		"conflicts":   {"list": cmdConflictsList, "resolve": cmdConflictsResolve},
		"unmatched":   {"list": cmdUnmatchedList, "link": cmdUnmatchedLink},
		"cursor":      {"show": cmdCursorShow, "rewind": cmdCursorRewind},
		"mapping":     {"validate": cmdMappingValidate, "diff": cmdMappingDiff},
		"auth":        {"url": cmdAuthURL, "import-token": cmdAuthImportToken, "status": cmdAuthStatus},
		"secrets":     {"rewrap": cmdSecretsRewrap},
	}
	single := map[string]handler{
		"status": cmdStatus, "lag": cmdLag, "replay": cmdReplay, "reconcile": cmdReconcile,
		"migrate": cmdMigrate, "prune": cmdPrune,
	}
	switch name {
	case "help", "-h", "--help":
		fmt.Fprint(c.stdout, usage)
		return nil
	case "version", "--version":
		fmt.Fprintln(c.stdout, "conduitctl", version.Version)
		return nil
	}
	if h, ok := single[name]; ok {
		return h(ctx, c, args)
	}
	subs, ok := groups[name]
	if !ok {
		return usagef("unknown command %q (see `conduitctl help`)", name)
	}
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		return usagef("%s needs a subcommand: %s", name, strings.Join(sortedKeys(subs), ", "))
	}
	h, ok := subs[args[0]]
	if !ok {
		return usagef("unknown subcommand %q of %s: expected %s", args[0], name, strings.Join(sortedKeys(subs), ", "))
	}
	return h(ctx, c, args[1:])
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
