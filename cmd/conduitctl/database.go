package main

import (
	"context"
	"fmt"
	"io"

	"github.com/conduitsync/conduit/internal/app"
	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/version"
)

func cmdMigrate(ctx context.Context, c *ctl, args []string) error {
	fs := c.flags("migrate")
	pos, err := c.parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return usagef("migrate takes no arguments")
	}
	cfg, err := c.config()
	if err != nil {
		return err
	}
	applied, err := app.ApplyMigrations(ctx, cfg, c.actor(), version.Version)
	if err != nil {
		return err
	}
	if applied == nil {
		applied = []string{}
	}
	return c.emit(map[string]any{"applied": applied}, func(w io.Writer) {
		if len(applied) == 0 {
			fmt.Fprintln(w, "database schema is up to date")
		}
		for _, v := range applied {
			fmt.Fprintf(w, "applied %s\n", v)
		}
	})
}

type pruneView struct {
	DryRun        bool   `json:"dry_run"`
	Events        int64  `json:"events"`
	Inbox         int64  `json:"inbox"`
	Intents       int64  `json:"intents"`
	EventsBefore  string `json:"events_before"`
	InboxBefore   string `json:"inbox_before"`
	IntentsBefore string `json:"intents_before"`
}

func cmdPrune(ctx context.Context, c *ctl, args []string) error {
	fs := c.flags("prune")
	dry := fs.Bool("dry-run", false, "count what would be deleted and delete nothing")
	pos, err := c.parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return usagef("prune takes no arguments")
	}
	cfg, err := c.config()
	if err != nil {
		return err
	}
	st, err := c.open(ctx)
	if err != nil {
		return err
	}
	spec := app.RetentionSpec(cfg.Retention, c.now())
	spec.By = c.actor()
	var res store.PruneResult
	if *dry {
		res, err = c.reader.PruneCounts(ctx, spec)
		if err != nil {
			return err
		}
	} else {
		// Prune records the audit entry itself, also after a partial run.
		res, err = st.Prune(ctx, spec)
		if err != nil {
			return err
		}
	}
	v := pruneView{DryRun: *dry, Events: res.Events, Inbox: res.Inbox, Intents: res.Intents,
		EventsBefore: spec.EventsBefore.UTC().Format("2006-01-02T15:04:05Z"), InboxBefore: spec.InboxBefore.UTC().Format("2006-01-02T15:04:05Z"),
		IntentsBefore: spec.IntentsBefore.UTC().Format("2006-01-02T15:04:05Z")}
	return c.emit(v, func(w io.Writer) {
		verb := "deleted"
		if *dry {
			verb = "would delete"
		}
		fmt.Fprintf(w, "%s %d event(s) before %s, %d inbox entr(ies) before %s, %d settled intent(s) before %s\n",
			verb, v.Events, v.EventsBefore, v.Inbox, v.InboxBefore, v.Intents, v.IntentsBefore)
	})
}
