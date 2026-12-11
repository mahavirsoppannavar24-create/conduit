package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"time"

	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connstate"
	"github.com/conduitsync/conduit/internal/store"
)

// ---- status ----

type statusView struct {
	GeneratedAt time.Time        `json:"generated_at"`
	Connections []connectionView `json:"connections"`
	Queues      queuesView       `json:"queues"`
	Nodes       []nodeView       `json:"nodes"`
}

type connectionView struct {
	ID          string `json:"id"`
	Tenant      string `json:"tenant"`
	Kind        string `json:"kind"`
	State       string `json:"state"`
	StateDetail string `json:"state_detail,omitempty"`
	// Action says what an operator does to resume a connection in
	// reauth_required (its work is parked meanwhile).
	Action string `json:"action,omitempty"`
	// Note explains a recorded reauth_required that this configuration
	// does not act on (the connection does not use OAuth here, or is not
	// configured): nothing is paused and no authorization is possible.
	Note          string           `json:"note,omitempty"`
	Cursors       []cursorView     `json:"cursors"`
	Intents       map[string]int64 `json:"intents"`
	OldestUnknown time.Time        `json:"oldest_unknown,omitzero"`
	DeadLetters   int64            `json:"dead_letters"`
	Unmatched     int64            `json:"unmatched"`
}

type cursorView struct {
	Connection   string          `json:"connection,omitempty"`
	Stream       string          `json:"stream"`
	Status       string          `json:"status"`
	StatusDetail string          `json:"status_detail,omitempty"`
	Position     json.RawMessage `json:"position,omitempty"`
	AdvancedAt   time.Time       `json:"advanced_at,omitzero"`
	LagSeconds   *float64        `json:"lag_seconds,omitempty"`
	LeaseOwner   string          `json:"lease_owner,omitempty"`
}

type queuesView struct {
	DueEntities       int64     `json:"due_entities"`
	LeasedEntities    int64     `json:"leased_entities"`
	OldestDueEntity   time.Time `json:"oldest_due_entity,omitzero"`
	DueFetches        int64     `json:"due_fetches"`
	OldestUnapplied   time.Time `json:"oldest_unapplied,omitzero"`
	OpenConflicts     int64     `json:"open_conflicts"`
	PendingOperations int64     `json:"pending_operations"`
}

type nodeView struct {
	ID          string    `json:"id"`
	Version     string    `json:"version"`
	Hostname    string    `json:"hostname"`
	StartedAt   time.Time `json:"started_at"`
	HeartbeatAt time.Time `json:"heartbeat_at"`
}

func cursorViews(now time.Time, connection string, cs []store.CursorStatusInfo) []cursorView {
	out := make([]cursorView, 0, len(cs))
	for _, cu := range cs {
		out = append(out, cursorView{Connection: connection, Stream: cu.Stream, Status: string(cu.Status),
			StatusDetail: cu.StatusDetail, Position: cu.Position, AdvancedAt: cu.AdvancedAt,
			LagSeconds: seconds(now, cu.AdvancedAt), LeaseOwner: cu.LeaseOwner})
	}
	return out
}

// reauthAdvice says what a recorded reauth_required means under cfg. Only
// an OAuth connection of the configuration is paused by it and can be
// authorized; for any other row the state is left over from an earlier
// configuration of the same id.
func reauthAdvice(cfg *config.Config, id string) (action, note string) {
	if cfg == nil {
		return connstate.Action(id, true), ""
	}
	conn, ok := cfg.Connection(id)
	switch {
	case !ok:
		return "", "recorded state reauth_required is left over: the connection is not in this configuration, so nothing runs for it"
	case conn.Auth.Type != "oauth2":
		return "", fmt.Sprintf("recorded state reauth_required is left over from an earlier OAuth configuration: the connection uses auth.type %s here and is not paused; conduitd clears the state when it starts",
			orNoneAuth(conn.Auth.Type))
	}
	return connstate.Action(id, true), ""
}

func orNoneAuth(t string) string {
	if t == "" {
		return "none"
	}
	return t
}

func cmdStatus(ctx context.Context, c *ctl, args []string) error {
	fs := c.flags("status")
	pos, err := c.parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return usagef("status takes no arguments")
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
	v := statusView{GeneratedAt: rep.GeneratedAt, Queues: queuesView(rep.Queues)}
	for _, cs := range rep.Connections {
		cv := connectionView{ID: cs.ID, Tenant: cs.Tenant, Kind: cs.Kind, State: string(cs.State), StateDetail: cs.StateDetail,
			Cursors: cursorViews(now, cs.ID, cs.Cursors), Intents: map[string]int64{}, OldestUnknown: cs.OldestUnknown,
			DeadLetters: cs.DeadLetters, Unmatched: cs.Unmatched}
		for s, n := range cs.Intents {
			cv.Intents[string(s)] = n
		}
		if cs.State == store.ConnectionReauthRequired {
			cv.Action, cv.Note = reauthAdvice(c.cfg, cs.ID)
		}
		v.Connections = append(v.Connections, cv)
	}
	for _, n := range rep.Nodes {
		v.Nodes = append(v.Nodes, nodeView(n))
	}
	return c.emit(v, func(w io.Writer) {
		tw := table(w)
		fmt.Fprintf(w, "status at %s\n\nCONNECTIONS\n", ts(rep.GeneratedAt))
		row(tw, "ID", "TENANT", "KIND", "STATE", "PLANNED", "SENDING", "UNKNOWN", "FAILED", "DEAD", "UNMATCHED")
		for _, cv := range v.Connections {
			row(tw, cv.ID, cv.Tenant, cv.Kind, cv.State, fmt.Sprint(cv.Intents["planned"]), fmt.Sprint(cv.Intents["sending"]),
				fmt.Sprint(cv.Intents["unknown"]), fmt.Sprint(cv.Intents["failed"]), fmt.Sprint(cv.DeadLetters), fmt.Sprint(cv.Unmatched))
		}
		tw.Flush()
		for _, cv := range v.Connections {
			if cv.StateDetail != "" {
				fmt.Fprintf(w, "  %s: %s\n", cv.ID, cv.StateDetail)
			}
			if cv.Action != "" {
				fmt.Fprintf(w, "  %s: polling, fetches, writes and reconciliation are paused (nothing is lost); to resume, %s\n", cv.ID, cv.Action)
			}
			if cv.Note != "" {
				fmt.Fprintf(w, "  %s: %s\n", cv.ID, cv.Note)
			}
		}
		fmt.Fprintln(w, "\nCURSORS")
		tw = table(w)
		row(tw, "CONNECTION", "STREAM", "STATUS", "LAG", "ADVANCED", "HELD BY")
		for _, cv := range v.Connections {
			for _, cu := range cv.Cursors {
				lag := "-"
				if cu.LagSeconds != nil {
					lag = age(now, cu.AdvancedAt)
				}
				row(tw, cv.ID, cu.Stream, cu.Status, lag, ts(cu.AdvancedAt), orDash(cu.LeaseOwner))
			}
		}
		tw.Flush()
		q := v.Queues
		fmt.Fprintf(w, "\nQUEUES\n  entities due %d (oldest %s), leased %d\n  fetches due %d\n  oldest unapplied event %s\n  open conflicts %d, pending operations %d\n",
			q.DueEntities, age(now, q.OldestDueEntity), q.LeasedEntities, q.DueFetches, age(now, q.OldestUnapplied), q.OpenConflicts, q.PendingOperations)
		fmt.Fprintln(w, "\nNODES")
		tw = table(w)
		row(tw, "ID", "VERSION", "STARTED", "HEARTBEAT")
		for _, n := range v.Nodes {
			row(tw, n.ID, n.Version, ts(n.StartedAt), age(now, n.HeartbeatAt)+" ago")
		}
		tw.Flush()
	})
}

// ---- lag ----

type lagView struct {
	GeneratedAt time.Time       `json:"generated_at"`
	Cursors     []cursorView    `json:"cursors"`
	Tenants     []tenantLagView `json:"tenants"`
}

type tenantLagView struct {
	Tenant          string     `json:"tenant"`
	OldestUnapplied *time.Time `json:"oldest_unapplied,omitempty"`
	AgeSeconds      float64    `json:"age_seconds"`
}

func cmdLag(ctx context.Context, c *ctl, args []string) error {
	fs := c.flags("lag")
	pos, err := c.parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return usagef("lag takes no arguments")
	}
	st, err := c.open(ctx)
	if err != nil {
		return err
	}
	rep, err := st.Status(ctx)
	if err != nil {
		return err
	}
	oldest, err := c.reader.OldestUnapplied(ctx)
	if err != nil {
		return err
	}
	now := c.now()
	v := lagView{GeneratedAt: now}
	for _, cs := range rep.Connections {
		v.Cursors = append(v.Cursors, cursorViews(now, cs.ID, cs.Cursors)...)
	}
	cfg, err := c.config()
	if err != nil {
		return err
	}
	tenants := map[string]bool{}
	for _, t := range cfg.Tenants {
		tenants[t.ID] = true
	}
	for t := range oldest {
		tenants[t] = true
	}
	for _, t := range sortedKeys(tenants) {
		tv := tenantLagView{Tenant: t}
		if at, ok := oldest[t]; ok {
			a := at
			tv.OldestUnapplied = &a
			tv.AgeSeconds = now.Sub(at).Seconds()
		}
		v.Tenants = append(v.Tenants, tv)
	}
	sort.SliceStable(v.Cursors, func(i, j int) bool {
		if v.Cursors[i].Connection != v.Cursors[j].Connection {
			return v.Cursors[i].Connection < v.Cursors[j].Connection
		}
		return v.Cursors[i].Stream < v.Cursors[j].Stream
	})
	return c.emit(v, func(w io.Writer) {
		tw := table(w)
		row(tw, "CONNECTION", "STREAM", "STATUS", "LAG")
		for _, cu := range v.Cursors {
			lag := "-"
			if cu.LagSeconds != nil {
				lag = age(now, cu.AdvancedAt)
			}
			row(tw, cu.Connection, cu.Stream, cu.Status, lag)
		}
		tw.Flush()
		fmt.Fprintln(w)
		tw = table(w)
		row(tw, "TENANT", "OLDEST UNAPPLIED EVENT")
		for _, t := range v.Tenants {
			if t.OldestUnapplied == nil {
				row(tw, t.Tenant, "none")
				continue
			}
			row(tw, t.Tenant, age(now, *t.OldestUnapplied)+" ("+ts(*t.OldestUnapplied)+")")
		}
		tw.Flush()
	})
}
