// Package reconcile compares a member's records at the source with what
// Conduit last observed (link shadows) and repairs the differences through
// ordinary observations.
//
// Reconciliation covers what incremental capture can miss: lost webhooks,
// polling gaps, deletions inside a truncated change window, records that
// existed before the pipeline was deployed, and cursors whose position the
// source can no longer serve. It never writes to a target directly: a
// drifted record is observed with origin reconcile, the merge fast-forwards
// or opens a conflict, and the planner repairs the other members with
// ordinary write intents.
package reconcile

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"time"

	"github.com/conduitsync/conduit/internal/clock"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connstate"
	"github.com/conduitsync/conduit/internal/ids"
	"github.com/conduitsync/conduit/internal/intake"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/telemetry"
)

// CursorRewinder sets a cursor position and marks it active. The
// composition wires it to store.Ops.
type CursorRewinder interface {
	RewindCursor(ctx context.Context, key store.CursorKey, position json.RawMessage, by string) error
}

// Options configures a Runner.
type Options struct {
	Store      store.Store
	Intake     *intake.Intake
	Connectors connector.Resolver
	Pipelines  *mapping.Set
	// Cursors resets resync_required cursors after a successful run. Optional;
	// without it such cursors stay parked for an operator.
	Cursors CursorRewinder
	Clock   clock.Clock
	// PageDelay spaces listing requests to leave rate budget for sync traffic.
	PageDelay time.Duration
	// Overlap is subtracted from the run start when a cursor is reset, so
	// changes indexed late by the source are read again (default 0).
	Overlap func(connection string) time.Duration
	Metrics *telemetry.Metrics
	Logger  *slog.Logger

	// RequestTimeout bounds one List or Fetch call (default 30 s).
	RequestTimeout func(connection string) time.Duration
	// IDs generates run ids (default UUIDv7).
	IDs ids.Source
	// Owner identifies this process in cursor leases taken to read status.
	Owner string
	// Authorization refuses runs of connections without a usable credential
	// (NotRunError) before anything is read or recorded (Tracker.Check).
	// Optional.
	Authorization *connstate.Tracker
}

// NotRunError reports that a run was not started because its connection
// has no usable credential. Nothing was read or recorded; it is neither a
// success nor a failure of reconciliation.
type NotRunError struct {
	Connection string
	Reason     string
}

func (e *NotRunError) Error() string {
	return fmt.Sprintf("not run: connection %s requires authorization (%s)", e.Connection, e.Reason)
}

// Read retry policy for List and Fetch during a run.
const (
	readAttempts   = 5
	readBackoff    = time.Second
	readBackoffMax = time.Minute
	scanPage       = 500
	driftBatch     = 200
)

// Runner executes reconciliation runs. It is safe for concurrent use; the
// caller (the operations queue) ensures one run per member at a time.
type Runner struct {
	o   Options
	log *slog.Logger
	m   *telemetry.Metrics
	ids ids.Source
}

// NewRunner returns a Runner. Store, Intake, Connectors, Pipelines and
// Clock are required.
func NewRunner(o Options) *Runner {
	if o.Store == nil || o.Intake == nil || o.Connectors == nil || o.Pipelines == nil || o.Clock == nil {
		panic("reconcile: Store, Intake, Connectors, Pipelines and Clock are required")
	}
	if o.Owner == "" {
		o.Owner = "reconcile"
	}
	r := &Runner{o: o, log: o.Logger, m: o.Metrics, ids: o.IDs}
	if r.log == nil {
		r.log = slog.New(slog.DiscardHandler)
	}
	if r.m == nil {
		r.m = telemetry.NewTestMetrics()
	}
	if r.ids == nil {
		r.ids = ids.V7()
	}
	return r
}

// run is the state of one reconciliation pass.
type run struct {
	r       *Runner
	rec     *store.ReconcileRun
	p       *mapping.Pipeline
	m       *mapping.Member
	c       connector.Connector
	lister  connector.Lister
	fetcher connector.Fetcher
	t0      time.Time
	seen    map[string]bool
	pending []store.DriftItem
	log     *slog.Logger
}

// Run reconciles one member: list every record, compare it with the link
// shadow, observe what differs or is unknown, confirm linked records that
// were not listed, and record the findings. A run that completes resets the
// connection's resync_required cursors to the run start minus the overlap.
func (r *Runner) Run(ctx context.Context, tenant, connection, objectType string) (*store.ReconcileRun, error) {
	p, m, ok := r.o.Pipelines.ForMember(connection, objectType)
	if !ok {
		return nil, fmt.Errorf("reconcile: %s/%s is not mapped by any pipeline", connection, objectType)
	}
	if p.Tenant != tenant {
		return nil, fmt.Errorf("reconcile: %s/%s belongs to tenant %q, not %q", connection, objectType, p.Tenant, tenant)
	}
	c, ok := r.o.Connectors.Connector(connection)
	if !ok {
		return nil, fmt.Errorf("reconcile: connection %q is not configured", connection)
	}
	lister, ok := c.(connector.Lister)
	if !ok {
		return nil, connector.Unavailable(connection, "list", "connector cannot list records; reconciliation needs a full listing")
	}
	fetcher, _ := c.(connector.Fetcher)
	// Check, not Parked: this process's view may be a refresh behind a
	// connection that another process parked, and a run that starts records
	// a failure when its first List then fails for lack of a credential,
	// although nothing was attempted. Check looks up the token (no provider
	// API request) when the cached view says the connection is usable.
	if reason, parked := r.o.Authorization.Check(ctx, connection); parked {
		return nil, &NotRunError{Connection: connection, Reason: reason}
	}

	st := &run{
		r: r, p: p, m: m, c: c, lister: lister, fetcher: fetcher, seen: map[string]bool{},
		rec: &store.ReconcileRun{ID: r.ids.New(), Tenant: tenant, Connection: connection, ObjectType: objectType, State: "running"},
		log: r.log.With(telemetry.AttrConnection, connection, telemetry.AttrObjectType, objectType),
	}
	st.t0 = r.o.Clock.Now()
	if err := r.o.Store.StartReconcileRun(ctx, st.rec); err != nil {
		return nil, fmt.Errorf("reconcile: start run: %w", err)
	}
	// The run start is compared with link creation times, which the store
	// stamps with its own clock. Taking both from the store keeps the
	// "created after the run started" test free of skew between this
	// process and the database.
	if !st.rec.StartedAt.IsZero() {
		st.t0 = st.rec.StartedAt
	}
	st.log = st.log.With("run", st.rec.ID.String())

	err := st.scan(ctx)
	if err == nil {
		err = st.missing(ctx)
	}
	if ferr := st.flush(ctx); err == nil {
		err = ferr
	}
	st.rec.State = "done"
	if err != nil {
		st.rec.State, st.rec.Error = "failed", err.Error()
	}
	fctx := ctx
	if ctx.Err() != nil {
		var cancel context.CancelFunc
		fctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
	}
	if ferr := r.o.Store.FinishReconcileRun(fctx, st.rec); ferr != nil {
		st.log.Error("recording reconcile run result failed", "error", ferr)
		if err == nil {
			err = ferr
		}
	}
	if err != nil {
		if ctx.Err() != nil {
			// Shutdown or a lost operation claim; the run is resumed later.
			st.log.Info("reconcile run stopped", "error", err)
		} else if connector.IsAuthorizationRequired(err) {
			// The connection lost its credential during the run; the
			// connection state tracker announces it, and later runs are
			// not started until it is authorized.
			st.log.Warn("reconcile run stopped: the connection requires authorization", "error", err)
		} else {
			st.log.Error("reconcile run failed", "error", err)
		}
		return st.rec, err
	}
	st.log.Info("reconcile run done", "scanned", st.rec.Scanned, "in_sync", st.rec.InSync, "drifted", st.rec.Drifted,
		"unlinked", st.rec.Unlinked, "missing_in_source", st.rec.MissingInSource, "repaired", st.rec.Repaired)
	st.resetCursors(ctx)
	return st.rec, nil
}

// scan pages through the listing.
func (st *run) scan(ctx context.Context) error {
	token := ""
	for page := 0; ; page++ {
		if page > 0 && st.r.o.PageDelay > 0 {
			if err := st.r.o.Clock.Sleep(ctx, st.r.o.PageDelay); err != nil {
				return err
			}
		}
		var recs []connector.Record
		var next string
		err := st.read(ctx, "list", func(rctx context.Context) error {
			var err error
			recs, next, err = st.lister.List(rctx, st.rec.ObjectType, token)
			return err
		})
		if err != nil {
			return err
		}
		for _, rec := range recs {
			if rec.ObjectType == "" {
				rec.ObjectType = st.rec.ObjectType
			}
			if rec.Deleted {
				continue // List returns live records only; tolerate tombstones.
			}
			st.rec.Scanned++
			st.seen[rec.ID] = true
			link, err := st.linkOf(ctx, rec.ID)
			if err != nil {
				return err
			}
			if err := st.compare(ctx, rec, link); err != nil {
				return err
			}
		}
		if next == "" {
			return nil
		}
		if next == token {
			return fmt.Errorf("reconcile: %s/%s listing returned the same page token twice", st.rec.Connection, st.rec.ObjectType)
		}
		token = next
	}
}

func (st *run) linkOf(ctx context.Context, id string) (*store.Link, error) {
	var link *store.Link
	key := store.RecordKey{Connection: st.rec.Connection, ObjectType: st.rec.ObjectType, ExternalID: id}
	err := st.r.o.Store.WithIntake(ctx, func(tx store.IntakeTx) error {
		var err error
		link, err = tx.LinkByRecord(key)
		return err
	})
	return link, err
}

// compare classifies a live record and observes it when it differs from
// what Conduit knows.
func (st *run) compare(ctx context.Context, rec connector.Record, link *store.Link) error {
	key := store.RecordKey{Connection: st.rec.Connection, ObjectType: st.rec.ObjectType, ExternalID: rec.ID}
	if link == nil {
		res, err := st.observe(ctx, rec)
		if err != nil {
			return err
		}
		if res.Outcome == intake.OutcomeUnmatched && res.Reason == store.UnmatchedOutOfScope {
			// The filter keeps the record out of the pipeline by design.
			return nil
		}
		repaired := res.Outcome == intake.OutcomeAppended
		st.rec.Unlinked++
		st.drift(store.DriftItem{Key: key, Entity: res.Entity, Kind: store.DriftUnlinked, Repaired: repaired})
		return nil
	}

	nv, err := st.m.NativeValues(rec.Data)
	if err != nil {
		st.log.Warn("listed record cannot be compared", telemetry.AttrExternalID, rec.ID, "error", err)
		return nil
	}
	if !link.Deleted && bytes.Equal(store.HashValues(nv), link.Shadow.Hash()) {
		st.rec.InSync++
		return nil
	}
	paths := diffPaths(nv, link.Shadow)
	res, err := st.observe(ctx, rec)
	if err != nil {
		return err
	}
	switch res.Outcome {
	case intake.OutcomeStale, intake.OutcomeDuplicate:
		// The log already holds this version (or a newer one) and the entity
		// worker has not folded it yet, or the listing lags behind capture.
		// Not drift.
		st.rec.InSync++
		return nil
	}
	entity := link.Entity
	repaired := res.Outcome == intake.OutcomeAppended
	st.rec.Drifted++
	st.drift(store.DriftItem{Key: key, Entity: &entity, Kind: store.DriftField, Paths: paths, Repaired: repaired})
	return nil
}

// missing confirms linked records that the listing did not return.
func (st *run) missing(ctx context.Context) error {
	var cands []*store.Link
	after := ""
	for {
		links, err := st.r.o.Store.ScanLinks(ctx, st.rec.Connection, st.rec.ObjectType, after, scanPage)
		if err != nil {
			return err
		}
		for _, l := range links {
			after = l.Key.ExternalID
			// Links created after the run started may belong to records the
			// listing had already passed; they are not evidence of absence.
			if l.Deleted || st.seen[l.Key.ExternalID] || !l.CreatedAt.Before(st.t0) {
				continue
			}
			cands = append(cands, l)
		}
		if len(links) < scanPage {
			break
		}
	}
	if len(cands) == 0 {
		return nil
	}
	if st.fetcher == nil {
		for _, l := range cands {
			entity := l.Entity
			st.rec.MissingInSource++
			st.drift(store.DriftItem{Key: l.Key, Entity: &entity, Kind: store.DriftMissingInSource})
		}
		st.log.Warn("connector cannot fetch; missing records recorded without repair", "count", len(cands))
		return nil
	}
	size := st.fetcher.MaxFetchBatch()
	if size <= 0 {
		size = 1
	}
	for start := 0; start < len(cands); start += size {
		chunk := cands[start:min(start+size, len(cands))]
		idList := make([]string, len(chunk))
		for i, l := range chunk {
			idList[i] = l.Key.ExternalID
		}
		var recs []connector.Record
		err := st.read(ctx, "fetch", func(rctx context.Context) error {
			var err error
			recs, err = st.fetcher.Fetch(rctx, st.rec.ObjectType, idList)
			return err
		})
		if err != nil {
			return err
		}
		byID := make(map[string]connector.Record, len(recs))
		for _, rec := range recs {
			if rec.ObjectType == "" {
				rec.ObjectType = st.rec.ObjectType
			}
			byID[rec.ID] = rec
		}
		for _, l := range chunk {
			rec, ok := byID[l.Key.ExternalID]
			if !ok {
				st.log.Warn("fetch returned neither record nor tombstone; skipped", telemetry.AttrExternalID, l.Key.ExternalID)
				continue
			}
			if !rec.Deleted {
				// Live but not listed (listing scope or a concurrent create):
				// compare it like a listed record.
				st.rec.Scanned++
				if err := st.compare(ctx, rec, l); err != nil {
					return err
				}
				continue
			}
			res, err := st.observe(ctx, rec)
			if err != nil {
				return err
			}
			entity := l.Entity
			repaired := res.Outcome == intake.OutcomeAppended
			st.rec.MissingInSource++
			st.drift(store.DriftItem{Key: l.Key, Entity: &entity, Kind: store.DriftMissingInSource, Repaired: repaired})
		}
	}
	return nil
}

func (st *run) observe(ctx context.Context, rec connector.Record) (intake.Result, error) {
	var res intake.Result
	err := st.r.o.Store.WithIntake(ctx, func(tx store.IntakeTx) error {
		var err error
		res, err = st.r.o.Intake.Observe(tx, st.rec.Connection, rec, store.OriginReconcile, "reconcile:"+st.rec.ID.String())
		return err
	})
	if errors.Is(err, intake.ErrInvalidRecord) {
		st.log.Warn("record cannot be observed", telemetry.AttrExternalID, rec.ID, "error", err)
		return intake.Result{Outcome: intake.OutcomeIgnored}, nil
	}
	return res, err
}

func (st *run) drift(it store.DriftItem) {
	it.RunID = st.rec.ID
	if it.Repaired {
		st.rec.Repaired++
	}
	st.r.m.ReconcileDrift.WithLabelValues(st.rec.Connection, st.rec.ObjectType, string(it.Kind)).Inc()
	st.pending = append(st.pending, it)
}

func (st *run) flush(ctx context.Context) error {
	if len(st.pending) == 0 {
		return nil
	}
	if ctx.Err() != nil {
		// Findings of an interrupted run are still recorded.
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
	}
	for len(st.pending) > 0 {
		n := min(driftBatch, len(st.pending))
		if err := st.r.o.Store.RecordDrift(ctx, st.pending[:n]); err != nil {
			return fmt.Errorf("reconcile: record drift: %w", err)
		}
		st.pending = st.pending[n:]
	}
	return nil
}

// read runs a provider read with the request timeout, retrying transient
// failures with exponential backoff (honouring Retry-After).
func (st *run) read(ctx context.Context, op string, fn func(context.Context) error) error {
	timeout := 30 * time.Second
	if st.r.o.RequestTimeout != nil {
		if d := st.r.o.RequestTimeout(st.rec.Connection); d > 0 {
			timeout = d
		}
	}
	delay := readBackoff
	for attempt := 1; ; attempt++ {
		rctx, cancel := context.WithTimeout(ctx, timeout)
		err := fn(rctx)
		cancel()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		class := connector.ClassOf(err)
		if st.r.o.Authorization.Report(st.rec.Connection, err) {
			// No usable credential: retrying cannot help.
			return fmt.Errorf("reconcile: %s %s/%s: %w", op, st.rec.Connection, st.rec.ObjectType, err)
		}
		if (class != connector.ClassRetryable && class != connector.ClassUncertain) || attempt >= readAttempts {
			return fmt.Errorf("reconcile: %s %s/%s: %w", op, st.rec.Connection, st.rec.ObjectType, err)
		}
		wait := max(delay, connector.RetryAfterOf(err))
		st.log.Warn("reconcile read failed; retrying", "op", op, "attempt", attempt, "retry_in", wait, "error", err)
		if err := st.r.o.Clock.Sleep(ctx, wait); err != nil {
			return err
		}
		delay = min(delay*2, readBackoffMax)
	}
}

// resetCursors moves the connection's resync_required cursors to the run
// start minus the overlap. Reconciliation just observed the full current
// state of the member, so incremental reading from that point loses
// nothing. A cursor held by a poller is active (pollers release cursors
// that are not active) and is left alone.
func (st *run) resetCursors(ctx context.Context) {
	resetter, ok := st.c.(connector.CursorResetter)
	if !ok {
		return
	}
	var streams []string
	if pl, ok := st.c.(connector.Poller); ok {
		streams = append(streams, pl.Streams()...)
	}
	if _, ok := st.c.(connector.CDCSource); ok {
		streams = append(streams, "cdc")
	}
	sort.Strings(streams)
	if len(streams) == 0 {
		return
	}
	if st.r.o.Cursors == nil {
		st.log.Warn("no cursor rewinder configured; resync_required cursors stay parked")
		return
	}
	overlap := time.Duration(0)
	if st.r.o.Overlap != nil {
		overlap = st.r.o.Overlap(st.rec.Connection)
	}
	at := st.t0.Add(-overlap)
	owner := st.r.o.Owner + "/" + st.rec.ID.String()
	by := "reconcile:" + st.rec.ID.String()
	for _, stream := range streams {
		key := store.CursorKey{Connection: st.rec.Connection, Stream: stream}
		l, err := st.r.o.Store.ClaimCursor(ctx, key, st.rec.Tenant, owner, 30*time.Second)
		if errors.Is(err, store.ErrLeaseHeld) {
			continue
		}
		if err != nil {
			st.log.Warn("reading cursor status failed", telemetry.AttrStream, stream, "error", err)
			continue
		}
		status := l.Status
		if err := st.r.o.Store.ReleaseCursor(ctx, l); err != nil {
			st.log.Warn("releasing cursor failed", telemetry.AttrStream, stream, "error", err)
			continue
		}
		if status != store.CursorResyncRequired {
			continue
		}
		pos, err := resetter.CursorAt(stream, at)
		if err != nil {
			st.log.Error("deriving cursor position failed; cursor stays resync_required", telemetry.AttrStream, stream, "error", err)
			continue
		}
		if err := st.r.o.Cursors.RewindCursor(ctx, key, pos, by); err != nil {
			st.log.Error("cursor reset failed; cursor stays resync_required", telemetry.AttrStream, stream, "error", err)
			continue
		}
		st.log.Info("cursor reset after reconciliation", telemetry.AttrStream, stream, "position", string(pos), "at", at)
	}
}

// diffPaths returns the tracked paths whose listed value differs from the
// shadow value, sorted.
func diffPaths(nv map[string]json.RawMessage, shadow store.Shadow) []string {
	seen := map[string]bool{}
	var out []string
	check := func(p string) {
		if seen[p] {
			return
		}
		seen[p] = true
		a, errA := mapping.CanonicalizeRaw(nv[p])
		b, errB := mapping.CanonicalizeRaw(shadow[p].Value)
		if errA != nil || errB != nil || !bytes.Equal(a, b) {
			out = append(out, p)
		}
	}
	for p := range nv {
		check(p)
	}
	for p := range shadow {
		check(p)
	}
	sort.Strings(out)
	return out
}
