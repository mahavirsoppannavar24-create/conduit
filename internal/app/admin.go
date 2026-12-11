package app

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/conduitsync/conduit/internal/connstate"
	"github.com/conduitsync/conduit/internal/telemetry"
)

// newMetricsHandler creates the metric set on a private registry (so tests
// and multiple Apps in one process cannot collide on the default registry)
// together with the Go runtime and process collectors, and the /metrics
// handler over it.
func newMetricsHandler() (*telemetry.Metrics, http.Handler) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	m := telemetry.NewMetrics(reg)
	return m, promhttp.HandlerFor(reg, promhttp.HandlerOpts{Registry: reg})
}

// adminHandler serves the internal listener: /metrics, /healthz, /readyz.
// It carries no operator actions; those go through conduitctl and the
// database.
func (a *App) adminHandler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", a.registry)
	// Liveness says only that the process answers. Dependencies belong to
	// readiness: restarting a pod does not repair a database outage.
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		rep := a.Ready(r.Context())
		w.Header().Set("Content-Type", "application/json")
		if !rep.Ready {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(rep)
	})
	return mux
}

// Readiness is the body of /readyz.
type Readiness struct {
	Ready  bool            `json:"ready"`
	Checks map[string]bool `json:"checks"`
	// Errors names the failing checks.
	Errors map[string]string `json:"errors,omitempty"`
	// AuthorizationRequired lists the connections whose work is parked
	// until an operator stores a credential, with what to do. It does not
	// affect readiness: the process serves webhooks and every other
	// connection, and it resumes the parked work on its own.
	AuthorizationRequired []connstate.Parked `json:"authorization_required,omitempty"`
}

// Ready evaluates readiness: the database answers, every migration of this
// binary is applied, the configuration is loaded, and the process is not
// draining. A node that drains leaves rotation before it stops serving.
func (a *App) Ready(ctx context.Context) Readiness {
	rep := Readiness{Checks: map[string]bool{}, Errors: map[string]string{}}
	check := func(name string, ok bool, err error) {
		rep.Checks[name] = ok
		if !ok && err != nil {
			rep.Errors[name] = err.Error()
		}
	}
	check("config", a.defs != nil && a.cfg != nil, nil)
	check("serving", !a.draining.Load(), errDraining)

	pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	err := a.pool.Ping(pctx)
	check("database", err == nil, err)
	if err == nil {
		head, herr := a.reader.SchemaAtHead(pctx)
		check("migrations", head && herr == nil, herr)
	} else {
		check("migrations", false, nil)
	}
	rep.Ready = true
	for _, ok := range rep.Checks {
		rep.Ready = rep.Ready && ok
	}
	if len(rep.Errors) == 0 {
		rep.Errors = nil
	}
	if parked := a.auth.Snapshot(); len(parked) > 0 {
		rep.AuthorizationRequired = parked
	}
	return rep
}
