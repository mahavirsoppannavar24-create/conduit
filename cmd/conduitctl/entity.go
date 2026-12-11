package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"time"

	"github.com/google/uuid"

	"github.com/conduitsync/conduit/internal/store"
)

type entityView struct {
	ID             uuid.UUID                  `json:"id"`
	Tenant         string                     `json:"tenant"`
	Type           string                     `json:"type"`
	Pipeline       string                     `json:"pipeline"`
	State          string                     `json:"state"`
	Version        int64                      `json:"version"`
	AppliedSeq     int64                      `json:"applied_seq"`
	SchemaVersion  int                        `json:"schema_version"`
	MappingVersion int                        `json:"mapping_version"`
	CreatedAt      time.Time                  `json:"created_at"`
	UpdatedAt      time.Time                  `json:"updated_at"`
	Fields         map[string]json.RawMessage `json:"fields"`
	FieldMeta      map[string]fieldMetaView   `json:"field_meta"`
	Links          []linkView                 `json:"links"`
	Intents        []intentView               `json:"intents"`
	Conflicts      []conflictView             `json:"conflicts"`
}

type fieldMetaView struct {
	Source     string    `json:"source"`
	Version    int64     `json:"version"`
	ModifiedAt time.Time `json:"modified_at"`
}

type linkView struct {
	Connection    string    `json:"connection"`
	ObjectType    string    `json:"object_type"`
	ExternalID    string    `json:"external_id"`
	Deleted       bool      `json:"deleted"`
	Origin        string    `json:"origin"`
	ShadowVersion int64     `json:"shadow_version"`
	UpdatedAt     time.Time `json:"updated_at"`
}

type intentView struct {
	ID            uuid.UUID `json:"id"`
	Connection    string    `json:"connection"`
	ObjectType    string    `json:"object_type"`
	ExternalID    string    `json:"external_id,omitempty"`
	Kind          string    `json:"kind"`
	State         string    `json:"state"`
	LaneSeq       int64     `json:"lane_seq"`
	Attempts      int       `json:"attempts"`
	Fields        []string  `json:"fields"`
	LastError     string    `json:"last_error,omitempty"`
	LastClass     string    `json:"last_class,omitempty"`
	NextAttemptAt time.Time `json:"next_attempt_at,omitzero"`
}

type conflictView struct {
	ID         uuid.UUID       `json:"id"`
	Tenant     string          `json:"tenant,omitempty"`
	Entity     uuid.UUID       `json:"entity"`
	Field      string          `json:"field"`
	State      string          `json:"state"`
	Base       json.RawMessage `json:"base,omitempty"`
	Candidates []candidateView `json:"candidates"`
	Resolution json.RawMessage `json:"resolution,omitempty"`
	OpenedAt   time.Time       `json:"opened_at"`
	ResolvedAt time.Time       `json:"resolved_at,omitzero"`
	ResolvedBy string          `json:"resolved_by,omitempty"`
}

type candidateView struct {
	Source     string          `json:"source"`
	Value      json.RawMessage `json:"value"`
	Version    int64           `json:"version"`
	ModifiedAt time.Time       `json:"modified_at"`
}

func conflictViewOf(cf *store.Conflict) conflictView {
	v := conflictView{ID: cf.ID, Tenant: cf.Tenant, Entity: cf.Entity, Field: cf.Field, State: string(cf.State), Base: cf.Base,
		Resolution: cf.Resolution, OpenedAt: cf.OpenedAt, ResolvedAt: cf.ResolvedAt, ResolvedBy: cf.ResolvedBy,
		Candidates: []candidateView{}}
	for _, cd := range cf.Candidates {
		v.Candidates = append(v.Candidates, candidateView(cd))
	}
	return v
}

func entityViewOf(s *store.EntitySnapshot) entityView {
	e := s.Entity
	v := entityView{ID: e.ID, Tenant: e.Tenant, Type: e.Type, Pipeline: e.Pipeline, State: string(e.State), Version: e.Version,
		AppliedSeq: e.AppliedSeq, SchemaVersion: e.SchemaVersion, MappingVersion: e.MappingVersion, CreatedAt: e.CreatedAt,
		UpdatedAt: e.UpdatedAt, Fields: e.Fields, FieldMeta: map[string]fieldMetaView{},
		Links: []linkView{}, Intents: []intentView{}, Conflicts: []conflictView{}}
	if v.Fields == nil {
		v.Fields = map[string]json.RawMessage{}
	}
	for f, m := range e.Meta {
		v.FieldMeta[f] = fieldMetaView{Source: m.Source, Version: m.Version, ModifiedAt: m.ModifiedAt}
	}
	for _, l := range s.Links {
		v.Links = append(v.Links, linkView{Connection: l.Key.Connection, ObjectType: l.Key.ObjectType, ExternalID: l.Key.ExternalID,
			Deleted: l.Deleted, Origin: string(l.Origin), ShadowVersion: l.ShadowVersion, UpdatedAt: l.UpdatedAt})
	}
	for _, in := range s.Intents {
		v.Intents = append(v.Intents, intentView{ID: in.ID, Connection: in.Connection, ObjectType: in.ObjectType, ExternalID: in.ExternalID,
			Kind: string(in.Kind), State: string(in.State), LaneSeq: in.LaneSeq, Attempts: in.Attempts, Fields: in.Fields,
			LastError: in.LastError, LastClass: in.LastClass, NextAttemptAt: in.NextAttemptAt})
	}
	for _, cf := range s.Conflicts {
		v.Conflicts = append(v.Conflicts, conflictViewOf(cf))
	}
	return v
}

func cmdEntityShow(ctx context.Context, c *ctl, args []string) error {
	fs := c.flags("entity show")
	record := fs.String("record", "", "look the entity up by record: connection/object_type/external_id")
	pos, err := c.parse(fs, args)
	if err != nil {
		return err
	}
	if (*record == "") == (len(pos) == 0) || len(pos) > 1 {
		return usagef("entity show takes either one <uuid> or --record connection/type/id")
	}
	st, err := c.open(ctx)
	if err != nil {
		return err
	}
	var snap *store.EntitySnapshot
	if *record != "" {
		k, err := parseRecordKey(*record)
		if err != nil {
			return err
		}
		snap, err = st.EntityByRecord(ctx, k)
		if err != nil {
			return err
		}
	} else {
		id, err := parseUUID("entity", pos[0])
		if err != nil {
			return err
		}
		snap, err = st.Entity(ctx, id)
		if err != nil {
			return err
		}
	}
	v := entityViewOf(snap)
	return c.emit(v, func(w io.Writer) {
		fmt.Fprintf(w, "entity %s\n  tenant %s, type %s, pipeline %s (mapping v%d, schema v%d)\n  state %s, version %d, applied seq %d\n  created %s, updated %s\n",
			v.ID, v.Tenant, v.Type, v.Pipeline, v.MappingVersion, v.SchemaVersion, v.State, v.Version, v.AppliedSeq, ts(v.CreatedAt), ts(v.UpdatedAt))
		fmt.Fprintln(w, "\nFIELDS")
		tw := table(w)
		row(tw, "FIELD", "VALUE", "SOURCE", "VERSION", "MODIFIED")
		for _, f := range sortedKeys(v.Fields) {
			m := v.FieldMeta[f]
			row(tw, f, truncate(string(v.Fields[f]), 60), orDash(m.Source), fmt.Sprint(m.Version), ts(m.ModifiedAt))
		}
		tw.Flush()
		fmt.Fprintln(w, "\nLINKS")
		tw = table(w)
		row(tw, "RECORD", "DELETED", "ORIGIN", "SHADOW VERSION", "UPDATED")
		for _, l := range v.Links {
			row(tw, l.Connection+"/"+l.ObjectType+"/"+l.ExternalID, fmt.Sprint(l.Deleted), l.Origin, fmt.Sprint(l.ShadowVersion), ts(l.UpdatedAt))
		}
		tw.Flush()
		if len(v.Intents) > 0 {
			fmt.Fprintln(w, "\nINTENTS")
			tw = table(w)
			row(tw, "ID", "TARGET", "KIND", "STATE", "ATTEMPTS", "LAST ERROR")
			for _, in := range v.Intents {
				row(tw, in.ID.String(), in.Connection+"/"+in.ObjectType, in.Kind, in.State, fmt.Sprint(in.Attempts), truncate(in.LastError, 60))
			}
			tw.Flush()
		}
		if len(v.Conflicts) > 0 {
			fmt.Fprintln(w, "\nOPEN CONFLICTS")
			writeConflicts(w, v.Conflicts)
		}
	})
}

type eventView struct {
	Seq        int64           `json:"seq"`
	Kind       string          `json:"kind"`
	Origin     string          `json:"origin"`
	Connection string          `json:"connection"`
	ObjectType string          `json:"object_type"`
	ExternalID string          `json:"external_id"`
	Version    int64           `json:"version"`
	ModifiedAt time.Time       `json:"modified_at,omitzero"`
	CapturedAt time.Time       `json:"captured_at"`
	Partial    bool            `json:"partial,omitempty"`
	Causation  string          `json:"causation,omitempty"`
	Payload    json.RawMessage `json:"payload,omitempty"`
}

func cmdEntityEvents(ctx context.Context, c *ctl, args []string) error {
	fs := c.flags("entity events")
	after := fs.Int64("after", 0, "only events with a sequence number greater than this")
	limit := fs.Int("limit", 50, "maximum number of events")
	payload := fs.Bool("payload", false, "include payloads in text output (always included in json)")
	pos, err := c.parse(fs, args)
	if err != nil {
		return err
	}
	if err := wantArgs(pos, 1, "one entity <uuid>"); err != nil {
		return err
	}
	id, err := parseUUID("entity", pos[0])
	if err != nil {
		return err
	}
	if *limit < 1 {
		return usagef("--limit must be at least 1")
	}
	st, err := c.open(ctx)
	if err != nil {
		return err
	}
	evs, err := st.Events(ctx, id, *after, *limit)
	if err != nil {
		return err
	}
	views := make([]eventView, 0, len(evs))
	for _, ev := range evs {
		views = append(views, eventView{Seq: ev.Seq, Kind: string(ev.Kind), Origin: string(ev.Origin), Connection: ev.Key.Connection,
			ObjectType: ev.Key.ObjectType, ExternalID: ev.Key.ExternalID, Version: ev.Version, ModifiedAt: ev.ModifiedAt,
			CapturedAt: ev.CapturedAt, Partial: ev.Partial, Causation: ev.Causation, Payload: ev.Payload})
	}
	return c.emit(views, func(w io.Writer) {
		tw := table(w)
		row(tw, "SEQ", "CAPTURED", "KIND", "ORIGIN", "RECORD", "VERSION")
		for _, ev := range views {
			row(tw, fmt.Sprint(ev.Seq), ts(ev.CapturedAt), ev.Kind, ev.Origin, ev.Connection+"/"+ev.ObjectType+"/"+ev.ExternalID, fmt.Sprint(ev.Version))
		}
		tw.Flush()
		if *payload {
			for _, ev := range views {
				fmt.Fprintf(w, "\n#%d %s\n", ev.Seq, string(ev.Payload))
			}
		}
	})
}

func writeConflicts(w io.Writer, cs []conflictView) {
	tw := table(w)
	row(tw, "ID", "ENTITY", "FIELD", "STATE", "OPENED", "CANDIDATES")
	for _, cf := range cs {
		var cands []string
		for _, cd := range cf.Candidates {
			cands = append(cands, cd.Source+"="+truncate(string(cd.Value), 30))
		}
		sort.Strings(cands)
		row(tw, cf.ID.String(), cf.Entity.String(), cf.Field, cf.State, ts(cf.OpenedAt), fmt.Sprint(cands))
	}
	tw.Flush()
}
