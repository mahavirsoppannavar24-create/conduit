package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/google/uuid"

	"github.com/conduitsync/conduit/internal/app"
	"github.com/conduitsync/conduit/internal/capture"
	"github.com/conduitsync/conduit/internal/store"
)

// ---- dead letters ----

type deadLetterView struct {
	ID         uuid.UUID       `json:"id"`
	Tenant     string          `json:"tenant"`
	Kind       string          `json:"kind"`
	Ref        string          `json:"ref"`
	Entity     *uuid.UUID      `json:"entity,omitempty"`
	Connection string          `json:"connection,omitempty"`
	Class      string          `json:"class,omitempty"`
	Message    string          `json:"message"`
	Detail     json.RawMessage `json:"detail,omitempty"`
	CreatedAt  time.Time       `json:"created_at"`
	RequeuedAt time.Time       `json:"requeued_at,omitzero"`
	RequeuedBy string          `json:"requeued_by,omitempty"`
}

func cmdDeadLettersList(ctx context.Context, c *ctl, args []string) error {
	fs := c.flags("deadletters list")
	kind := fs.String("kind", "", "intent, fetch, event, cursor or identity")
	conn := fs.String("connection", "", "only this connection")
	tenant := fs.String("tenant", "", "only this tenant")
	all := fs.Bool("all", false, "include requeued items")
	limit := fs.Int("limit", 100, "maximum number of items (0: all)")
	pos, err := c.parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return usagef("deadletters list takes no arguments")
	}
	switch store.DeadLetterKind(*kind) {
	case "", store.DeadIntent, store.DeadFetch, store.DeadEvent, store.DeadCursor, store.DeadIdentity:
	default:
		return usagef("--kind must be intent, fetch, event, cursor or identity, got %q", *kind)
	}
	st, err := c.open(ctx)
	if err != nil {
		return err
	}
	dls, err := st.DeadLetters(ctx, store.DeadLetterFilter{Tenant: *tenant, Connection: *conn, Kind: store.DeadLetterKind(*kind),
		IncludeRequeued: *all, Limit: *limit})
	if err != nil {
		return err
	}
	views := make([]deadLetterView, 0, len(dls))
	for _, d := range dls {
		views = append(views, deadLetterView{ID: d.ID, Tenant: d.Tenant, Kind: string(d.Kind), Ref: d.Ref, Entity: d.Entity,
			Connection: d.Connection, Class: d.Class, Message: d.Message, Detail: d.Detail, CreatedAt: d.CreatedAt,
			RequeuedAt: d.RequeuedAt, RequeuedBy: d.RequeuedBy})
	}
	return c.emit(views, func(w io.Writer) {
		tw := table(w)
		row(tw, "ID", "KIND", "CONNECTION", "CLASS", "CREATED", "REQUEUED", "MESSAGE")
		for _, d := range views {
			rq := "-"
			if !d.RequeuedAt.IsZero() {
				rq = ts(d.RequeuedAt) + " by " + d.RequeuedBy
			}
			row(tw, d.ID.String(), d.Kind, orDash(d.Connection), orDash(d.Class), ts(d.CreatedAt), rq, truncate(d.Message, 70))
		}
		tw.Flush()
		if len(views) == 0 {
			fmt.Fprintln(w, "no dead letters")
		}
	})
}

type resultView struct {
	Action string `json:"action"`
	ID     string `json:"id,omitempty"`
	Detail any    `json:"detail,omitempty"`
}

func cmdDeadLettersRequeue(ctx context.Context, c *ctl, args []string) error {
	fs := c.flags("deadletters requeue")
	pos, err := c.parse(fs, args)
	if err != nil {
		return err
	}
	if err := wantArgs(pos, 1, "one dead letter <id>"); err != nil {
		return err
	}
	id, err := parseUUID("dead letter", pos[0])
	if err != nil {
		return err
	}
	st, err := c.open(ctx)
	if err != nil {
		return err
	}
	if err := st.Requeue(ctx, id, c.actor()); err != nil {
		return err
	}
	return c.emit(resultView{Action: "deadletter.requeue", ID: id.String()}, func(w io.Writer) {
		fmt.Fprintf(w, "requeued %s\n", id)
	})
}

// ---- conflicts ----

func cmdConflictsList(ctx context.Context, c *ctl, args []string) error {
	fs := c.flags("conflicts list")
	pipeline := fs.String("pipeline", "", "only this pipeline")
	tenant := fs.String("tenant", "", "only this tenant")
	all := fs.Bool("all", false, "include resolved conflicts")
	limit := fs.Int("limit", 100, "maximum number of conflicts (0: all)")
	pos, err := c.parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return usagef("conflicts list takes no arguments")
	}
	st, err := c.open(ctx)
	if err != nil {
		return err
	}
	f := store.ConflictFilter{Tenant: *tenant, Pipeline: *pipeline, Limit: *limit}
	if !*all {
		f.State = store.ConflictOpen
	}
	cs, err := st.Conflicts(ctx, f)
	if err != nil {
		return err
	}
	views := make([]conflictView, 0, len(cs))
	for _, cf := range cs {
		views = append(views, conflictViewOf(cf))
	}
	return c.emit(views, func(w io.Writer) {
		writeConflicts(w, views)
		if len(views) == 0 {
			fmt.Fprintln(w, "no conflicts")
		}
	})
}

func cmdConflictsResolve(ctx context.Context, c *ctl, args []string) error {
	fs := c.flags("conflicts resolve")
	take := fs.String("take", "", "take the value of the candidate from this connection")
	value := fs.String("value", "", "resolve with this canonical JSON value (or @file)")
	pos, err := c.parse(fs, args)
	if err != nil {
		return err
	}
	if err := wantArgs(pos, 1, "one conflict <id>"); err != nil {
		return err
	}
	if (*take == "") == (*value == "") {
		return usagef("give exactly one of --take <connection> and --value <json>")
	}
	id, err := parseUUID("conflict", pos[0])
	if err != nil {
		return err
	}
	var val json.RawMessage
	if *value != "" {
		if val, err = c.jsonArg("--value", *value); err != nil {
			return err
		}
	}
	st, err := c.open(ctx)
	if err != nil {
		return err
	}
	// The store addresses a conflict by id and field; the field is read from
	// the open conflict so the operator does not have to retype it.
	open, err := st.Conflicts(ctx, store.ConflictFilter{State: store.ConflictOpen})
	if err != nil {
		return err
	}
	var field string
	for _, cf := range open {
		if cf.ID == id {
			field = cf.Field
			break
		}
	}
	if field == "" {
		return fmt.Errorf("conflict %s is not open (it does not exist or was resolved)", id)
	}
	if err := st.ResolveConflict(ctx, store.Resolution{ConflictID: id, Field: field, TakeFrom: *take, Value: val, By: c.actor()}); err != nil {
		return err
	}
	return c.emit(resultView{Action: "conflict.resolve", ID: id.String(), Detail: map[string]string{"field": field}}, func(w io.Writer) {
		fmt.Fprintf(w, "resolved conflict %s (field %s); the engine applies the resolution in order under the entity lease\n", id, field)
	})
}

// ---- unmatched ----

type unmatchedView struct {
	Connection string      `json:"connection"`
	ObjectType string      `json:"object_type"`
	ExternalID string      `json:"external_id"`
	Tenant     string      `json:"tenant"`
	Pipeline   string      `json:"pipeline"`
	Reason     string      `json:"reason"`
	Detail     string      `json:"detail,omitempty"`
	Candidates []uuid.UUID `json:"candidates,omitempty"`
	Version    int64       `json:"version"`
	ObservedAt time.Time   `json:"observed_at"`
}

func cmdUnmatchedList(ctx context.Context, c *ctl, args []string) error {
	fs := c.flags("unmatched list")
	conn := fs.String("connection", "", "only this connection")
	tenant := fs.String("tenant", "", "only this tenant")
	reason := fs.String("reason", "", "out_of_scope, ambiguous, no_origin or invalid")
	limit := fs.Int("limit", 100, "maximum number of records (0: all)")
	pos, err := c.parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return usagef("unmatched list takes no arguments")
	}
	switch store.UnmatchedReason(*reason) {
	case "", store.UnmatchedOutOfScope, store.UnmatchedAmbiguous, store.UnmatchedNoOrigin, store.UnmatchedInvalid:
	default:
		return usagef("--reason must be out_of_scope, ambiguous, no_origin or invalid, got %q", *reason)
	}
	st, err := c.open(ctx)
	if err != nil {
		return err
	}
	us, err := st.Unmatched(ctx, store.UnmatchedFilter{Tenant: *tenant, Connection: *conn, Reason: store.UnmatchedReason(*reason), Limit: *limit})
	if err != nil {
		return err
	}
	views := make([]unmatchedView, 0, len(us))
	for _, u := range us {
		views = append(views, unmatchedView{Connection: u.Key.Connection, ObjectType: u.Key.ObjectType, ExternalID: u.Key.ExternalID,
			Tenant: u.Tenant, Pipeline: u.Pipeline, Reason: string(u.Reason), Detail: u.Detail, Candidates: u.Candidates,
			Version: u.Version, ObservedAt: u.ObservedAt})
	}
	return c.emit(views, func(w io.Writer) {
		tw := table(w)
		row(tw, "RECORD", "PIPELINE", "REASON", "OBSERVED", "DETAIL")
		for _, u := range views {
			row(tw, u.Connection+"/"+u.ObjectType+"/"+u.ExternalID, u.Pipeline, u.Reason, ts(u.ObservedAt), truncate(u.Detail, 60))
		}
		tw.Flush()
		if len(views) == 0 {
			fmt.Fprintln(w, "no unmatched records")
		}
	})
}

func cmdUnmatchedLink(ctx context.Context, c *ctl, args []string) error {
	fs := c.flags("unmatched link")
	entity := fs.String("entity", "", "link to this entity (default: create a new entity)")
	pos, err := c.parse(fs, args)
	if err != nil {
		return err
	}
	if err := wantArgs(pos, 1, "one record connection/type/id"); err != nil {
		return err
	}
	key, err := parseRecordKey(pos[0])
	if err != nil {
		return err
	}
	var target *store.EntityID
	if *entity != "" {
		id, err := parseUUID("--entity", *entity)
		if err != nil {
			return err
		}
		target = &id
	}
	st, err := c.open(ctx)
	if err != nil {
		return err
	}
	id, err := st.LinkUnmatched(ctx, key, target, c.actor())
	if err != nil {
		return err
	}
	return c.emit(resultView{Action: "unmatched.link", ID: id.String(), Detail: key}, func(w io.Writer) {
		fmt.Fprintf(w, "linked %s to entity %s\n", pos[0], id)
	})
}

// ---- cursors ----

func cmdCursorShow(ctx context.Context, c *ctl, args []string) error {
	fs := c.flags("cursor show")
	conn := fs.String("connection", "", "only this connection")
	pos, err := c.parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return usagef("cursor show takes no arguments")
	}
	st, err := c.open(ctx)
	if err != nil {
		return err
	}
	rep, err := st.Status(ctx)
	if err != nil {
		return err
	}
	now := c.now()
	views := []cursorView{}
	for _, cs := range rep.Connections {
		if *conn == "" || cs.ID == *conn {
			views = append(views, cursorViews(now, cs.ID, cs.Cursors)...)
		}
	}
	return c.emit(views, func(w io.Writer) {
		tw := table(w)
		row(tw, "CONNECTION", "STREAM", "STATUS", "ADVANCED", "HELD BY", "POSITION")
		for _, cu := range views {
			row(tw, cu.Connection, cu.Stream, cu.Status, ts(cu.AdvancedAt), orDash(cu.LeaseOwner), truncate(string(cu.Position), 60))
		}
		tw.Flush()
		for _, cu := range views {
			if cu.StatusDetail != "" {
				fmt.Fprintf(w, "%s/%s: %s\n", cu.Connection, cu.Stream, cu.StatusDetail)
			}
		}
	})
}

func cmdCursorRewind(ctx context.Context, c *ctl, args []string) error {
	fs := c.flags("cursor rewind")
	conn := fs.String("connection", "", "connection id")
	stream := fs.String("stream", "", "stream name")
	position := fs.String("position", "", "new position as JSON, or @file")
	pos, err := c.parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 0 || *conn == "" || *stream == "" {
		return usagef("cursor rewind needs --connection, --stream and --position")
	}
	p, err := c.jsonArg("--position", *position)
	if err != nil {
		return err
	}
	st, err := c.open(ctx)
	if err != nil {
		return err
	}
	if err := st.RewindCursor(ctx, store.CursorKey{Connection: *conn, Stream: *stream}, p, c.actor()); err != nil {
		if errors.Is(err, store.ErrLeaseHeld) {
			return fmt.Errorf("%w: the cursor is held by a running conduitd; rewinding takes effect only while no poller holds it, retry after the holder's lease expires", err)
		}
		return err
	}
	return c.emit(resultView{Action: "cursor.rewind", ID: *conn + "/" + *stream, Detail: p}, func(w io.Writer) {
		fmt.Fprintf(w, "cursor %s/%s rewound\n", *conn, *stream)
	})
}

// ---- replay and reconcile: queued operations ----

type operationView struct {
	ID          uuid.UUID       `json:"id"`
	Kind        string          `json:"kind"`
	State       string          `json:"state"`
	RequestedBy string          `json:"requested_by"`
	RequestedAt time.Time       `json:"requested_at"`
	FinishedAt  time.Time       `json:"finished_at,omitzero"`
	Args        json.RawMessage `json:"args,omitempty"`
	Result      json.RawMessage `json:"result,omitempty"`
	Error       string          `json:"error,omitempty"`
}

func operationViewOf(op *store.Operation) operationView {
	return operationView{ID: op.ID, Kind: string(op.Kind), State: op.State, RequestedBy: op.RequestedBy, RequestedAt: op.RequestedAt,
		FinishedAt: op.FinishedAt, Args: op.Args, Result: op.Result, Error: op.Error}
}

func writeOperation(w io.Writer, v operationView) {
	fmt.Fprintf(w, "operation %s (%s): %s\n", v.ID, v.Kind, v.State)
	if v.Error != "" {
		label := "error"
		if v.State == "skipped" {
			label = "reason"
		}
		fmt.Fprintf(w, "  %s: %s\n", label, v.Error)
	}
	if len(v.Result) > 0 {
		fmt.Fprintf(w, "  result: %s\n", v.Result)
	}
}

// requestOperation queues an operation and, with wait, follows it to the end.
func (c *ctl) requestOperation(ctx context.Context, kind store.OperationKind, args any, wait bool, timeout time.Duration) error {
	raw, err := json.Marshal(args)
	if err != nil {
		return err
	}
	st, err := c.open(ctx)
	if err != nil {
		return err
	}
	op := &store.Operation{Kind: kind, Args: raw, RequestedBy: c.actor()}
	if err := st.RequestOperation(ctx, op); err != nil {
		return err
	}
	if !wait {
		v := operationViewOf(op)
		return c.emit(v, func(w io.Writer) {
			writeOperation(w, v)
			fmt.Fprintln(w, "conduitd executes it; follow it with --wait or `conduitctl status`")
		})
	}
	if !c.json() {
		fmt.Fprintf(c.stderr, "operation %s queued; waiting for conduitd\n", op.ID)
	}
	deadline := c.now().Add(timeout)
	for {
		cur, err := st.Operation(ctx, op.ID)
		if err != nil {
			return err
		}
		if cur.State == "done" || cur.State == "failed" || cur.State == "skipped" {
			v := operationViewOf(cur)
			if err := c.emit(v, func(w io.Writer) { writeOperation(w, v) }); err != nil {
				return err
			}
			if cur.State != "done" {
				// failed, or skipped (not run; the reason is printed).
				return silentError{}
			}
			return nil
		}
		if timeout > 0 && c.now().After(deadline) {
			return fmt.Errorf("operation %s is still %s after %s; it keeps running, check `conduitctl status`", op.ID, cur.State, timeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func cmdReplay(ctx context.Context, c *ctl, args []string) error {
	fs := c.flags("replay")
	pipeline := fs.String("pipeline", "", "pipeline name")
	tenant := fs.String("tenant", "", "tenant (default: the tenant that defines the pipeline)")
	entity := fs.String("entity", "", "replay only this entity")
	below := fs.Int("below-version", 0, "only entities derived with an older mapping version")
	wait := fs.Bool("wait", false, "wait for conduitd to finish the operation")
	timeout := fs.Duration("timeout", 30*time.Minute, "how long --wait waits (0: forever)")
	pos, err := c.parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 0 || *pipeline == "" {
		return usagef("replay needs --pipeline")
	}
	cfg, err := c.config()
	if err != nil {
		return err
	}
	t, err := resolveTenant(cfg.Tenants, *tenant, *pipeline, func() ([]string, error) { return pipelineTenants(cfg, *pipeline) })
	if err != nil {
		return err
	}
	a := app.ReplayArgs{Tenant: t, Pipeline: *pipeline, BelowMappingVersion: *below}
	if *entity != "" {
		id, err := parseUUID("--entity", *entity)
		if err != nil {
			return err
		}
		a.Entity = &id
	}
	return c.requestOperation(ctx, store.OpReplay, a, *wait, *timeout)
}

func cmdReconcile(ctx context.Context, c *ctl, args []string) error {
	fs := c.flags("reconcile")
	conn := fs.String("connection", "", "connection id")
	object := fs.String("object", "", "object type")
	wait := fs.Bool("wait", false, "wait for conduitd to finish the operation")
	timeout := fs.Duration("timeout", 30*time.Minute, "how long --wait waits (0: forever)")
	pos, err := c.parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 0 || *conn == "" || *object == "" {
		return usagef("reconcile needs --connection and --object")
	}
	cfg, err := c.config()
	if err != nil {
		return err
	}
	tenant, err := tenantOfConnection(cfg, *conn)
	if err != nil {
		return err
	}
	return c.requestOperation(ctx, store.OpReconcile,
		capture.ReconcileArgs{Tenant: tenant, Connection: *conn, ObjectType: *object, Reason: "requested by " + c.actor()}, *wait, *timeout)
}
