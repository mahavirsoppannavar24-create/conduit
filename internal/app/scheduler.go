package app

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/conduitsync/conduit/internal/capture"
	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connstate"
	"github.com/conduitsync/conduit/internal/store"
)

// Scheduler periods. They are fixed: heartbeats drive the node list that
// operators read, and the others are coarse enough that tuning them would
// only trade freshness for load.
const (
	// HeartbeatInterval is how often a node refreshes its row in conduit.nodes.
	HeartbeatInterval = 15 * time.Second
	// PruneEvery is the minimum spacing of retention runs across the cluster.
	PruneEvery = 24 * time.Hour
	// pruneCheckEvery is how often a node checks whether a run is due.
	pruneCheckEvery = time.Hour
	// pruneAction is the audit action that spaces retention runs.
	pruneAction = "retention.prune"
	// ResyncRetry is the minimum spacing of reconcile requests the resync
	// watchdog issues for one member while its cursor stays parked.
	ResyncRetry = 10 * time.Minute
)

// reconcileMember is one member the scheduler keeps reconciled.
type reconcileMember struct {
	Tenant     string
	Connection string
	ObjectType string
}

// scheduler issues the periodic work of a node: heartbeats, per-member
// reconcile requests and retention. Cluster-wide singletons (one reconcile
// request per interval, one prune per day) are enforced with advisory locks
// and the database's own record of when each last happened, so any number of
// replicas can run a scheduler without duplicating work.
type scheduler struct {
	ops      store.Ops
	reader   *Reader
	node     store.NodeInfo
	actor    string
	interval time.Duration // reconcile interval; zero disables scheduled reconciliation
	members  []reconcileMember
	ret      config.Retention
	tick     time.Duration
	clk      clock.Clock
	log      *slog.Logger
	// auth tells whether a member's connection is parked. While it is, a
	// request recorded as skipped spaces the next one like any other, so a
	// parked connection gets one skipped reconcile per interval. Once it is
	// not, skipped requests are ignored: the reconciliation they stood for
	// is requested at the next tick. Nil: nothing is parked.
	auth *connstate.Tracker
}

// Run starts the periodic loops and returns when ctx ends.
func (s *scheduler) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	loop := func(name string, every time.Duration, immediate bool, fn func(context.Context) error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if !immediate && s.clk.Sleep(ctx, every) != nil {
				return
			}
			for ctx.Err() == nil {
				if err := fn(ctx); err != nil && ctx.Err() == nil {
					s.log.Warn("scheduler task failed", "task", name, "error", err)
				}
				if s.clk.Sleep(ctx, every) != nil {
					return
				}
			}
		}()
	}
	loop("heartbeat", HeartbeatInterval, true, s.Heartbeat)
	if s.interval > 0 && len(s.members) > 0 {
		loop("reconcile", s.tick, true, s.RequestDueReconciles)
	}
	if len(s.members) > 0 {
		loop("resync watchdog", s.tick, false, s.RequestResyncReconciles)
	}
	loop("prune", pruneCheckEvery, true, s.PruneIfDue)
	wg.Wait()
	return nil
}

// Heartbeat refreshes this node's row.
func (s *scheduler) Heartbeat(ctx context.Context) error {
	return s.ops.Heartbeat(ctx, s.node)
}

// RequestDueReconciles queues a reconcile for every member that has none
// pending or running and none requested within the interval. A member never
// reconciled is due immediately, which is how records that predate the
// deployment are brought in.
func (s *scheduler) RequestDueReconciles(ctx context.Context) error {
	var firstErr error
	for _, m := range s.members {
		if _, err := s.requestIfDue(ctx, m); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// RequestResyncReconciles is the resync watchdog. A cursor in status
// resync_required resumes only after a reconciliation of its connection
// completes (section 16). The poller or CDC runner requests one when it
// parks the cursor; if that run failed, or was lost, the cursor would stay
// parked and the connection silently stop capturing. So while a cursor is
// parked, every member of its connection that can be reconciled gets a
// request whenever none is pending or running and none was requested within
// ResyncRetry.
func (s *scheduler) RequestResyncReconciles(ctx context.Context) error {
	conns, err := s.reader.ResyncRequired(ctx)
	if err != nil {
		return err
	}
	parked := map[string]bool{}
	for _, c := range conns {
		parked[c] = true
	}
	var firstErr error
	covered := map[string]bool{}
	for _, m := range s.members {
		if !parked[m.Connection] {
			continue
		}
		covered[m.Connection] = true
		if _, err := s.request(ctx, m, ResyncRetry, "cursor resync_required"); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	for _, c := range conns {
		if !covered[c] {
			s.log.Error("cursor requires resynchronization but no member of the connection can be reconciled; "+
				"rewind it with `conduitctl cursor rewind` after repairing the data", "connection", c)
		}
	}
	return firstErr
}

func (s *scheduler) requestIfDue(ctx context.Context, m reconcileMember) (requested bool, err error) {
	return s.request(ctx, m, s.interval, "scheduled")
}

// request queues a reconcile of m unless one is pending or running or one
// was requested less than spacing ago.
func (s *scheduler) request(ctx context.Context, m reconcileMember, spacing time.Duration, reason string) (requested bool, err error) {
	key := "reconcile:" + m.Connection + "/" + m.ObjectType
	acquired, err := s.reader.WithLock(ctx, key, func(ctx context.Context) error {
		sched, err := s.reader.ReconcileSchedule(ctx, m.Connection, m.ObjectType)
		if err != nil {
			return err
		}
		hasLast, age := sched.HasRun, sched.RunAge
		if _, parked := s.auth.Parked(m.Connection); parked {
			hasLast, age = sched.HasLast, sched.Age
		}
		if sched.Active || (hasLast && age < spacing) {
			return nil
		}
		args, err := json.Marshal(capture.ReconcileArgs{Tenant: m.Tenant, Connection: m.Connection,
			ObjectType: m.ObjectType, Reason: reason})
		if err != nil {
			return err
		}
		op := &store.Operation{Kind: store.OpReconcile, Args: args, RequestedBy: s.actor}
		if err := s.ops.RequestOperation(ctx, op); err != nil {
			return fmt.Errorf("request reconcile of %s/%s: %w", m.Connection, m.ObjectType, err)
		}
		requested = true
		s.log.Info("reconcile requested", "connection", m.Connection, "object_type", m.ObjectType, "operation", op.ID)
		return nil
	})
	if err != nil {
		return false, err
	}
	_ = acquired
	return requested, nil
}

// PruneIfDue applies the retention policy unless a run (by any node or by
// `conduitctl prune`) happened within PruneEvery.
func (s *scheduler) PruneIfDue(ctx context.Context) error {
	return s.pruneIfDue(ctx, s.clk.Now())
}

func (s *scheduler) pruneIfDue(ctx context.Context, now time.Time) error {
	_, err := s.reader.WithLock(ctx, "prune", func(ctx context.Context) error {
		age, ok, err := s.reader.LastAudit(ctx, pruneAction)
		if err != nil {
			return err
		}
		// A little under a full day: runs started a few minutes apart by the
		// hourly check must not skip a whole day.
		if ok && age < PruneEvery-5*time.Minute {
			return nil
		}
		spec := RetentionSpec(s.ret, now)
		spec.By = s.actor
		// Prune writes the audit entry that spaces future runs, also when the
		// run failed part-way; the error is still returned and logged.
		res, err := s.ops.Prune(ctx, spec)
		if err != nil {
			return fmt.Errorf("prune: %w", err)
		}
		s.log.Info("retention applied", "events", res.Events, "inbox", res.Inbox, "intents", res.Intents)
		return nil
	})
	return err
}

// RetentionSpec converts configured retention into the cut-off times of a
// prune run at now.
func RetentionSpec(r config.Retention, now time.Time) store.PruneSpec {
	return store.PruneSpec{
		EventsBefore:  now.Add(-r.Events.D),
		InboxBefore:   now.Add(-r.Inbox.D),
		IntentsBefore: now.Add(-r.Intents.D),
	}
}
