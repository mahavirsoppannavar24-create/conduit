package main

import (
	"fmt"
	"strings"

	"github.com/conduitsync/conduit/internal/app"
	"github.com/conduitsync/conduit/internal/config"
)

// pipelineTenants lists the tenants whose configuration defines a pipeline
// of that name. It compiles the pipeline files, so an invalid pipeline is
// reported here rather than after the operation was queued.
func pipelineTenants(cfg *config.Config, pipeline string) ([]string, error) {
	defs, err := app.LoadDefinitions(cfg)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, p := range defs.Pipelines.Pipelines {
		if p.Name == pipeline {
			out = append(out, p.Tenant)
		}
	}
	return out, nil
}

// resolveTenant picks the tenant of a pipeline: the flag when given,
// otherwise the only tenant that defines it.
func resolveTenant(tenants []config.Tenant, flagValue, pipeline string, defining func() ([]string, error)) (string, error) {
	if flagValue != "" {
		for _, t := range tenants {
			if t.ID == flagValue {
				return flagValue, nil
			}
		}
		return "", fmt.Errorf("tenant %q is not in the configuration", flagValue)
	}
	ts, err := defining()
	if err != nil {
		return "", err
	}
	switch len(ts) {
	case 0:
		return "", fmt.Errorf("pipeline %q is not defined in the configuration", pipeline)
	case 1:
		return ts[0], nil
	}
	return "", usagef("pipeline %q is defined for several tenants (%s); choose one with --tenant", pipeline, strings.Join(ts, ", "))
}
