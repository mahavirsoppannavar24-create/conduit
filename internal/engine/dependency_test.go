package engine

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/conduitsync/conduit/internal/core"
)

// schemaAheadReducer reports every entity as stored by a newer binary, as
// the production reducer does for an entity whose SchemaVersion exceeds the
// pipeline's during a rolling upgrade.
type schemaAheadReducer struct{ core.Reducer }

func (r schemaAheadReducer) Reduce(_ context.Context, in core.Input) (core.Output, error) {
	return core.Output{}, fmt.Errorf("%w: entity %s has schema version %d", core.ErrSchemaAhead,
		in.Snapshot.Entity.ID, in.Pipeline.SchemaVersion+1)
}

// An entity written under a newer schema waits for DependencyRecheck, not
// for the transient-failure backoff: an old worker cannot make progress on
// it, so retrying every BackoffBase would only spin and log errors.
func TestSchemaAheadEntityWaitsForDependencyRecheck(t *testing.T) {
	e := newEnv(t, envOpts{})
	e.seed("Acme", "acme.com")
	w := e.worker("old", nil, func(o *Options) { o.Reducer = schemaAheadReducer{o.Reducer} })

	n, err := w.Step(e.ctx)
	var dep *errDependency
	if n != 1 || !errors.As(err, &dep) {
		t.Fatalf("first step: turns=%d err=%v, want one turn failing with a dependency error", n, err)
	}

	// Well past BackoffBase (1s) and its jitter, but before DependencyRecheck.
	e.clk.Advance(time.Minute)
	if n, err := w.Step(e.ctx); n != 0 || err != nil {
		t.Fatalf("entity claimed again after 1m: turns=%d err=%v", n, err)
	}

	e.clk.Advance(e.options("x", nil).Intents.DependencyRecheck.D)
	if n, _ := w.Step(e.ctx); n != 1 {
		t.Fatalf("entity not re-examined after DependencyRecheck: turns=%d", n)
	}
}
