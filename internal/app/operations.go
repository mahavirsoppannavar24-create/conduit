package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/conduitsync/conduit/internal/capture"
	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/reconcile"
	"github.com/conduitsync/conduit/internal/store"
)

// ReplayArgs is the argument document of an OpReplay operation.
type ReplayArgs struct {
	Tenant   string `json:"tenant"`
	Pipeline string `json:"pipeline"`
	// Entity limits the replay to one entity.
	Entity *uuid.UUID `json:"entity,omitempty"`
	// BelowMappingVersion limits it to entities derived with an older
	// mapping version; zero means all.
	BelowMappingVersion int `json:"below_mapping_version,omitempty"`
}

// ReplayResult is the result document of an OpReplay operation.
type ReplayResult struct {
	Events int64 `json:"events"`
}

// ReconcileResult is the result document of an OpReconcile operation.
type ReconcileResult struct {
	Run             uuid.UUID `json:"run"`
	Scanned         int64     `json:"scanned"`
	InSync          int64     `json:"in_sync"`
	Drifted         int64     `json:"drifted"`
	MissingInSource int64     `json:"missing_in_source"`
	Unlinked        int64     `json:"unlinked"`
	Repaired        int64     `json:"repaired"`
}

// reconciler is the part of reconcile.Runner the operations runner uses.
type reconciler interface {
	Run(ctx context.Context, tenant, connection, objectType string) (*store.ReconcileRun, error)
}

// operations executes the operator-requested long-running work queued in
// conduit.operations: reconciliation runs and log replays. Any replica may
// claim an operation; the claim carries a fence, and completing under a
// stale fence fails, so a slow holder cannot overwrite the result of the
// replica that took over.
//
// The holder renews the claim every ttl/3. A renewal that finds the claim
// taken over (the holder stalled past ttl) cancels the run, and its
// completion is then discarded by the fence. Both kinds are idempotent (a
// second reconcile compares again, a second replay re-derives the same
// fields), so a run that is executed twice is wasteful but not incorrect.
type operations struct {
	ops       store.Ops
	reconcile reconciler
	owner     string
	ttl       time.Duration
	idle      time.Duration
	workers   int
	clk       clock.Clock
	log       *slog.Logger
}

// Run claims and executes operations until ctx ends.
func (o *operations) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	for i := 0; i < max(o.workers, 1); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			failures := 0
			for ctx.Err() == nil {
				handled, err := o.Step(ctx)
				if ctx.Err() != nil {
					return
				}
				switch {
				case err != nil:
					failures++
					o.log.Error("operations: claim or completion failed", "error", err, "consecutive", failures)
					_ = o.clk.Sleep(ctx, min(o.idle*time.Duration(1<<min(failures, 5)), time.Minute))
				case !handled:
					failures = 0
					_ = o.clk.Sleep(ctx, o.idle)
				default:
					failures = 0
				}
			}
		}()
	}
	wg.Wait()
	return nil
}

// Step claims one operation and runs it. handled is false when nothing was
// pending. An error means the claim or the completion write failed, not that
// the operation failed: an operation's own failure is recorded on it.
func (o *operations) Step(ctx context.Context) (handled bool, err error) {
	op, err := o.ops.ClaimOperation(ctx, o.owner, o.ttl)
	if err != nil {
		return false, fmt.Errorf("claim operation: %w", err)
	}
	if op == nil {
		return false, nil
	}
	log := o.log.With("operation", op.ID, "kind", op.Kind, "requested_by", op.RequestedBy)
	log.Info("operation started")
	start := o.clk.Now()
	runCtx, cancelRun := context.WithCancelCause(ctx)
	renewDone := make(chan struct{})
	go func() {
		defer close(renewDone)
		o.renew(runCtx, op, cancelRun, log)
	}()
	result, runErr := o.execute(runCtx, op)
	lost := context.Cause(runCtx)
	cancelRun(nil)
	<-renewDone
	if errors.Is(lost, store.ErrFenced) {
		log.Warn("operation claim lost while running; its result is discarded", "error", lost)
		return true, nil
	}
	if ctx.Err() != nil {
		// Shutting down. Completing now would record a failure for work that
		// was merely interrupted; leaving it running lets the lease expire
		// and another replica claim it.
		log.Warn("operation interrupted by shutdown; it will be claimed again when its lease expires")
		return true, nil
	}
	op.Result = result
	var notRun *reconcile.NotRunError
	switch {
	case errors.As(runErr, &notRun):
		// Not a failure: nothing was attempted. The reason is recorded; the
		// connection state tracker has announced the connection once.
		op.State, op.Error = "skipped", runErr.Error()
		log.Info("operation not run: the connection requires authorization", "connection", notRun.Connection)
	case runErr != nil && connector.IsAuthorizationRequired(runErr):
		op.State, op.Error = "failed", runErr.Error()
		log.Warn("operation stopped: the connection requires authorization", "error", runErr, "duration", o.clk.Now().Sub(start))
	case runErr != nil:
		op.State, op.Error = "failed", runErr.Error()
		log.Error("operation failed", "error", runErr, "duration", o.clk.Now().Sub(start))
	default:
		op.State = "done"
		log.Info("operation done", "duration", o.clk.Now().Sub(start))
	}
	// The completion write must survive a cancellation that arrives while
	// it is in flight, otherwise a finished operation would be run again.
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if err := o.ops.CompleteOperation(cctx, op); err != nil {
		if errors.Is(err, store.ErrFenced) {
			log.Warn("operation completion discarded: the operation was claimed by another replica", "error", err)
			return true, nil
		}
		return true, fmt.Errorf("complete operation %s: %w", op.ID, err)
	}
	return true, nil
}

// renew keeps the claim on op until ctx ends. When the claim was taken over
// it cancels the run with store.ErrFenced as the cause.
func (o *operations) renew(ctx context.Context, op *store.Operation, cancel context.CancelCauseFunc, log *slog.Logger) {
	every := max(o.ttl/3, 10*time.Millisecond)
	for {
		if err := o.clk.Sleep(ctx, every); err != nil {
			return
		}
		err := o.ops.RenewOperation(ctx, op, o.ttl)
		switch {
		case err == nil:
		case errors.Is(err, store.ErrFenced):
			cancel(err)
			return
		case ctx.Err() != nil:
			return
		default:
			// A failed renewal is retried at the next tick; the claim stays
			// valid until ttl, and a lost claim shows up as ErrFenced.
			log.Warn("operation lease renewal failed", "error", err)
		}
	}
}

func (o *operations) execute(ctx context.Context, op *store.Operation) (json.RawMessage, error) {
	switch op.Kind {
	case store.OpReconcile:
		var a capture.ReconcileArgs
		if err := decodeStrict(op.Args, &a); err != nil {
			return nil, fmt.Errorf("reconcile arguments: %w", err)
		}
		if a.Tenant == "" || a.Connection == "" || a.ObjectType == "" {
			return nil, errors.New("reconcile arguments: tenant, connection and object_type are required")
		}
		run, err := o.reconcile.Run(ctx, a.Tenant, a.Connection, a.ObjectType)
		var res json.RawMessage
		if run != nil {
			res, _ = json.Marshal(ReconcileResult{Run: run.ID, Scanned: run.Scanned, InSync: run.InSync,
				Drifted: run.Drifted, MissingInSource: run.MissingInSource, Unlinked: run.Unlinked, Repaired: run.Repaired})
		}
		return res, err
	case store.OpReplay:
		var a ReplayArgs
		if err := decodeStrict(op.Args, &a); err != nil {
			return nil, fmt.Errorf("replay arguments: %w", err)
		}
		if a.Tenant == "" || a.Pipeline == "" {
			return nil, errors.New("replay arguments: tenant and pipeline are required")
		}
		scope := store.ReplayScope{Tenant: a.Tenant, Pipeline: a.Pipeline, BelowMappingVersion: a.BelowMappingVersion}
		if a.Entity != nil {
			id := *a.Entity
			scope.Entity = &id
		}
		n, err := o.ops.ReplayLog(ctx, scope, op.RequestedBy)
		res, _ := json.Marshal(ReplayResult{Events: n})
		return res, err
	}
	return nil, fmt.Errorf("unknown operation kind %q", op.Kind)
}

func decodeStrict(raw json.RawMessage, v any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	return dec.Decode(v)
}
