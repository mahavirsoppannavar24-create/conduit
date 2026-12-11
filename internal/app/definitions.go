package app

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/conduitsync/conduit/internal/canon"
	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/mapping"
)

// Definitions is the declarative half of a deployment: the canonical schema
// and the compiled pipelines, with the source document of each pipeline.
// The documents are what Ops.RecordMapping stores, so that a later
// `conduitctl mapping diff` can compile exactly what ran before.
type Definitions struct {
	Config    *config.Config
	Schema    *canon.Schema
	Pipelines *mapping.Set

	documents map[string][]byte
}

// Document returns the source document of a pipeline.
func (d *Definitions) Document(tenant, name string) ([]byte, bool) {
	b, ok := d.documents[tenant+"/"+name]
	return b, ok
}

// LoadDefinitions loads the schema and every pipeline file named by cfg and
// checks that the pipelines fit the configured tenants and connections. It
// reads no secrets and contacts nothing.
func LoadDefinitions(cfg *config.Config) (*Definitions, error) {
	schema, err := canon.LoadSchema(cfg.SchemaPath())
	if err != nil {
		return nil, fmt.Errorf("schema %s: %w", cfg.Schema, err)
	}
	set, err := mapping.LoadPipelines(schema, cfg.PipelinePatterns())
	if err != nil {
		return nil, err
	}
	docs, err := readPipelineDocuments(cfg, schema)
	if err != nil {
		return nil, err
	}
	d := &Definitions{Config: cfg, Schema: schema, Pipelines: set, documents: docs}
	if err := d.checkTopology(); err != nil {
		return nil, err
	}
	return d, nil
}

// readPipelineDocuments re-reads the files LoadPipelines compiled and keys
// the raw documents by tenant and pipeline name.
func readPipelineDocuments(cfg *config.Config, schema *canon.Schema) (map[string][]byte, error) {
	var files []string
	for _, pat := range cfg.PipelinePatterns() {
		m, err := filepath.Glob(pat)
		if err != nil {
			return nil, fmt.Errorf("pipelines: pattern %q: %w", pat, err)
		}
		files = append(files, m...)
	}
	sort.Strings(files)
	docs := map[string][]byte{}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			return nil, fmt.Errorf("pipelines: %w", err)
		}
		p, err := mapping.CompilePipeline(schema, b)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", f, err)
		}
		docs[p.Tenant+"/"+p.Name] = b
	}
	return docs, nil
}

// checkTopology verifies what the pipeline compiler cannot know: that every
// pipeline belongs to a configured tenant and that its members use that
// tenant's connections. A pipeline that reached into another tenant's
// connection would move one customer's data into another's systems.
func (d *Definitions) checkTopology() error {
	owner := map[string]string{}
	for _, c := range d.Config.Connections() {
		owner[c.ID] = c.Tenant
	}
	tenants := map[string]bool{}
	for _, t := range d.Config.Tenants {
		tenants[t.ID] = true
	}
	var errs []error
	for _, p := range d.Pipelines.Pipelines {
		if !tenants[p.Tenant] {
			errs = append(errs, fmt.Errorf("pipeline %s/%s: tenant %q is not configured", p.Tenant, p.Name, p.Tenant))
			continue
		}
		for _, m := range p.Members {
			t, ok := owner[m.Connection]
			switch {
			case !ok:
				errs = append(errs, fmt.Errorf("pipeline %s/%s member %s: connection %q is not configured", p.Tenant, p.Name, m.Key(), m.Connection))
			case t != p.Tenant:
				errs = append(errs, fmt.Errorf("pipeline %s/%s member %s: connection %q belongs to tenant %q", p.Tenant, p.Name, m.Key(), m.Connection, t))
			}
		}
	}
	return errors.Join(errs...)
}
