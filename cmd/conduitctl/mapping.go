package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"time"

	"github.com/conduitsync/conduit/internal/app"
	"github.com/conduitsync/conduit/internal/core"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
)

// ---- mapping validate ----

type validateView struct {
	Valid       bool                 `json:"valid"`
	Connections []validateConnection `json:"connections"`
	Pipelines   []validatePipeline   `json:"pipelines"`
	Problems    []string             `json:"problems"`
}

type validateConnection struct {
	ID           string   `json:"id"`
	Tenant       string   `json:"tenant"`
	Kind         string   `json:"kind"`
	Constructed  bool     `json:"constructed"`
	Capabilities []string `json:"capabilities,omitempty"`
}

type validatePipeline struct {
	Tenant  string   `json:"tenant"`
	Name    string   `json:"name"`
	Version int      `json:"version"`
	Digest  string   `json:"digest"`
	Entity  string   `json:"entity"`
	Members []string `json:"members"`
}

// cmdMappingValidate checks the configuration exactly as conduitd does at
// start, without a database and without secrets: unset secrets are replaced
// by inert placeholders and no provider is contacted.
func cmdMappingValidate(_ context.Context, c *ctl, args []string) error {
	fs := c.flags("mapping validate")
	pos, err := c.parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return usagef("mapping validate takes no arguments")
	}
	cfg, err := c.config()
	if err != nil {
		return err
	}
	v := validateView{Connections: []validateConnection{}, Pipelines: []validatePipeline{}, Problems: []string{}}
	rep, err := app.Validate(cfg)
	if err != nil {
		v.Problems = append(v.Problems, err.Error())
	} else {
		for _, p := range rep.Pipelines {
			v.Pipelines = append(v.Pipelines, validatePipeline{Tenant: p.Tenant, Name: p.Name, Version: p.Version, Digest: p.Digest, Entity: p.Entity, Members: p.Members})
		}
		for _, cn := range rep.Connections {
			v.Connections = append(v.Connections, validateConnection{ID: cn.ID, Tenant: cn.Tenant, Kind: cn.Kind, Constructed: cn.Constructed, Capabilities: cn.Capabilities})
		}
		for _, p := range rep.Problems {
			v.Problems = append(v.Problems, p.Error())
		}
	}
	v.Valid = len(v.Problems) == 0
	emitErr := c.emit(v, func(w io.Writer) {
		tw := table(w)
		row(tw, "CONNECTION", "TENANT", "KIND", "CAPABILITIES")
		for _, cn := range v.Connections {
			caps := fmt.Sprint(cn.Capabilities)
			if !cn.Constructed {
				caps = "(not constructed)"
			}
			row(tw, cn.ID, cn.Tenant, cn.Kind, caps)
		}
		tw.Flush()
		fmt.Fprintln(w)
		tw = table(w)
		row(tw, "PIPELINE", "VERSION", "ENTITY", "MEMBERS", "DIGEST")
		for _, p := range v.Pipelines {
			row(tw, p.Tenant+"/"+p.Name, fmt.Sprint(p.Version), p.Entity, fmt.Sprint(len(p.Members)), p.Digest[:min(12, len(p.Digest))])
		}
		tw.Flush()
		if v.Valid {
			fmt.Fprintln(w, "\nthe configuration is valid (checked offline; no provider was contacted)")
			return
		}
		fmt.Fprintf(w, "\n%d problem(s):\n", len(v.Problems))
		for _, p := range v.Problems {
			fmt.Fprintf(w, "  - %s\n", p)
		}
	})
	if emitErr != nil {
		return emitErr
	}
	if !v.Valid {
		return silentError{}
	}
	return nil
}

// ---- mapping diff ----

type diffView struct {
	Pipeline       string        `json:"pipeline"`
	Tenant         string        `json:"tenant"`
	Deployed       *versionView  `json:"deployed,omitempty"`
	Files          versionView   `json:"files"`
	Changed        bool          `json:"changed"`
	Findings       []findingView `json:"findings"`
	MostSevere     string        `json:"most_severe,omitempty"`
	VersionProblem string        `json:"version_problem,omitempty"`
	CompileProblem string        `json:"deployed_compile_problem,omitempty"`
	Preview        *previewView  `json:"preview,omitempty"`
}

type versionView struct {
	Version     int       `json:"version"`
	Digest      string    `json:"digest"`
	ActivatedAt time.Time `json:"activated_at,omitzero"`
}

type findingView struct {
	Severity string `json:"severity"`
	Path     string `json:"path"`
	Message  string `json:"message"`
}

// previewView summarises what replaying the sampled entities under the new
// mapping would do. It is computed by core.DryRun: nothing is written.
type previewView struct {
	Sampled         int            `json:"sampled"`
	EntitiesChanged int            `json:"entities_changed"`
	FieldChanges    map[string]int `json:"field_changes"`
	NewIntents      map[string]int `json:"new_intents"`
	NewConflicts    int            `json:"new_conflicts"`
	DeadLetters     int            `json:"dead_letters"`
	Errors          []string       `json:"errors,omitempty"`
}

func cmdMappingDiff(ctx context.Context, c *ctl, args []string) error {
	fs := c.flags("mapping diff")
	pipeline := fs.String("pipeline", "", "pipeline name")
	tenant := fs.String("tenant", "", "tenant (default: the tenant that defines the pipeline)")
	sample := fs.Int("sample", 20, "number of entities to preview the change on (0: none)")
	pos, err := c.parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 0 || *pipeline == "" {
		return usagef("mapping diff needs --pipeline")
	}
	if *sample < 0 {
		return usagef("--sample must not be negative")
	}
	cfg, err := c.config()
	if err != nil {
		return err
	}
	defs, err := app.LoadDefinitions(cfg)
	if err != nil {
		return err
	}
	t, err := resolveTenant(cfg.Tenants, *tenant, *pipeline, func() ([]string, error) {
		var ts []string
		for _, p := range defs.Pipelines.Pipelines {
			if p.Name == *pipeline {
				ts = append(ts, p.Tenant)
			}
		}
		return ts, nil
	})
	if err != nil {
		return err
	}
	newP, ok := defs.Pipelines.Pipeline(t, *pipeline)
	if !ok {
		return fmt.Errorf("pipeline %s/%s is not defined in the configuration", t, *pipeline)
	}
	st, err := c.open(ctx)
	if err != nil {
		return err
	}
	deployed, err := st.Mappings(ctx, t, *pipeline)
	if err != nil {
		return err
	}
	v := diffView{Pipeline: *pipeline, Tenant: t, Files: versionView{Version: newP.Version, Digest: newP.Digest}, Findings: []findingView{}}
	var oldP *mapping.Pipeline
	if len(deployed) > 0 {
		sort.SliceStable(deployed, func(i, j int) bool {
			if deployed[i].Version != deployed[j].Version {
				return deployed[i].Version < deployed[j].Version
			}
			return deployed[i].ActivatedAt.Before(deployed[j].ActivatedAt)
		})
		last := deployed[len(deployed)-1]
		v.Deployed = &versionView{Version: last.Version, Digest: last.Digest, ActivatedAt: last.ActivatedAt}
		v.Changed = last.Digest != newP.Digest
		if p, err := mapping.CompilePipeline(defs.Schema, last.Document); err != nil {
			v.CompileProblem = err.Error()
		} else {
			oldP = p
		}
		if v.Changed && newP.Version <= last.Version {
			v.VersionProblem = fmt.Sprintf("the files declare version %d with different content than the deployed version %d; raise `version` before deploying", newP.Version, last.Version)
		}
	}
	if oldP != nil && v.Changed {
		fnd := mapping.CheckCompatibility(oldP, newP)
		for _, f := range fnd {
			v.Findings = append(v.Findings, findingView{Severity: string(f.Severity), Path: f.Path, Message: f.Message})
		}
		v.MostSevere = string(mapping.MostSevere(fnd))
	}
	if *sample > 0 && (v.Deployed == nil || v.Changed) {
		pv, err := c.previewReplay(ctx, st, newP, *sample)
		if err != nil {
			return err
		}
		v.Preview = pv
	}
	if err := c.emit(v, func(w io.Writer) { writeDiff(w, v) }); err != nil {
		return err
	}
	if v.VersionProblem != "" || (v.Preview != nil && len(v.Preview.Errors) > 0) {
		return silentError{}
	}
	return nil
}

func writeDiff(w io.Writer, v diffView) {
	fmt.Fprintf(w, "pipeline %s/%s\n  files:    version %d, digest %s\n", v.Tenant, v.Pipeline, v.Files.Version, v.Files.Digest[:min(12, len(v.Files.Digest))])
	switch {
	case v.Deployed == nil:
		fmt.Fprintln(w, "  deployed: none; conduitd records the version when it starts")
	default:
		fmt.Fprintf(w, "  deployed: version %d, digest %s (since %s)\n", v.Deployed.Version, v.Deployed.Digest[:min(12, len(v.Deployed.Digest))], ts(v.Deployed.ActivatedAt))
		if !v.Changed {
			fmt.Fprintln(w, "\nno changes")
		}
	}
	if v.CompileProblem != "" {
		fmt.Fprintf(w, "\nthe deployed version no longer compiles against the current schema, so it cannot be compared: %s\n", v.CompileProblem)
	}
	if len(v.Findings) > 0 {
		fmt.Fprintf(w, "\nCHANGES (most severe: %s)\n", v.MostSevere)
		tw := table(w)
		for _, f := range v.Findings {
			row(tw, f.Severity, f.Path, f.Message)
		}
		tw.Flush()
		fmt.Fprintln(w, "  breaking: existing state cannot be carried forward safely; replay: entities need re-deriving; safe: no action")
	}
	if v.VersionProblem != "" {
		fmt.Fprintf(w, "\nVERSION: %s\n", v.VersionProblem)
	}
	if p := v.Preview; p != nil {
		fmt.Fprintf(w, "\nPREVIEW of replay on %d sampled entit%s (computed, nothing written)\n", p.Sampled, map[bool]string{true: "y", false: "ies"}[p.Sampled == 1])
		fmt.Fprintf(w, "  entities whose fields change: %d\n", p.EntitiesChanged)
		for _, f := range sortedKeys(p.FieldChanges) {
			fmt.Fprintf(w, "  field %s changes on %d\n", f, p.FieldChanges[f])
		}
		for _, k := range sortedKeys(p.NewIntents) {
			fmt.Fprintf(w, "  new writes %s: %d\n", k, p.NewIntents[k])
		}
		fmt.Fprintf(w, "  new conflicts: %d, poison observations: %d\n", p.NewConflicts, p.DeadLetters)
		for _, e := range p.Errors {
			fmt.Fprintf(w, "  error: %s\n", e)
		}
	}
}

func (c *ctl) previewReplay(ctx context.Context, st store.Ops, p *mapping.Pipeline, n int) (*previewView, error) {
	ids, err := c.reader.SampleEntities(ctx, p.Tenant, p.Name, n)
	if err != nil {
		return nil, err
	}
	pv := &previewView{Sampled: len(ids), FieldChanges: map[string]int{}, NewIntents: map[string]int{}}
	reducer := core.New(core.Options{})
	now := c.now()
	for _, id := range ids {
		snap, err := st.Entity(ctx, id)
		if err != nil {
			pv.Errors = append(pv.Errors, fmt.Sprintf("entity %s: %v", id, err))
			continue
		}
		latest, err := latestObservations(ctx, st, id)
		if err != nil {
			pv.Errors = append(pv.Errors, fmt.Sprintf("entity %s: %v", id, err))
			continue
		}
		out, err := core.DryRun(ctx, reducer, p, snap, latest, now)
		if err != nil {
			pv.Errors = append(pv.Errors, fmt.Sprintf("entity %s: %v", id, err))
			continue
		}
		changed := changedFields(snap.Entity, out.Entity)
		if len(changed) > 0 {
			pv.EntitiesChanged++
		}
		for _, f := range changed {
			pv.FieldChanges[f]++
		}
		for _, in := range out.NewIntents {
			pv.NewIntents[in.Connection+"/"+in.ObjectType+" "+string(in.Kind)]++
		}
		pv.NewConflicts += len(out.Conflicts)
		pv.DeadLetters += len(out.DeadLetters)
	}
	return pv, nil
}

// latestObservations returns the most recent observed or deleted event of
// every record of the entity: the input a replay re-derives from.
func latestObservations(ctx context.Context, st store.Ops, id store.EntityID) ([]store.Event, error) {
	const page = 500
	latest := map[store.RecordKey]store.Event{}
	var after int64
	for {
		evs, err := st.Events(ctx, id, after, page)
		if err != nil {
			return nil, err
		}
		for _, ev := range evs {
			if ev.Kind == store.EventObserved || ev.Kind == store.EventDeleted {
				latest[ev.Key] = ev
			}
			after = ev.Seq
		}
		if len(evs) < page {
			break
		}
	}
	out := make([]store.Event, 0, len(latest))
	for _, ev := range latest {
		out = append(out, ev)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Seq < out[j].Seq })
	return out, nil
}

// changedFields lists the canonical fields whose stored value differs.
func changedFields(before, after *store.Entity) []string {
	seen := map[string]bool{}
	var out []string
	for f := range before.Fields {
		seen[f] = true
	}
	for f := range after.Fields {
		seen[f] = true
	}
	for f := range seen {
		if !sameJSON(before.Fields[f], after.Fields[f]) {
			out = append(out, f)
		}
	}
	sort.Strings(out)
	return out
}

func sameJSON(a, b json.RawMessage) bool {
	var ca, cb bytes.Buffer
	if json.Compact(&ca, a) != nil || json.Compact(&cb, b) != nil {
		return bytes.Equal(a, b)
	}
	return bytes.Equal(ca.Bytes(), cb.Bytes())
}
