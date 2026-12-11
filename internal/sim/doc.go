// Package sim is the deterministic simulation of Conduit's capture, merge
// and write-intent protocol.
//
// The simulation runs the production components (the core reducer, the
// engine worker, intake, the capture fetcher and pollers, and the webhook
// ingress handler) against the in-memory store and simulated external
// systems (internal/testkit/fakesys). A single seed drives every random
// decision: the schedule of user edits, notification delivery, polls, fetch
// and engine steps, worker crashes, clock movement and injected write
// faults. The same seed therefore reproduces the same run exactly.
//
// Everything that is simulated is test code: the simulation lives in this
// package's _test.go files and is never linked into conduitd or conduitctl.
//
// Run it with
//
//	go test -run TestSimulation ./internal/sim/... -args -sim.seeds=2000
//
// and reproduce one seed with -sim.seed=N -sim.profile=default|lag
// -sim.verbose (add -sim.steps=K to cut the chaos phase to its first K
// actions while shrinking a failure). A failing seed prints the exact
// command, including the test it belongs to.
//
// TestSimulation runs random schedules in two profiles: default, where every
// lookup lag is within the settle delay and no duplicate create is allowed,
// and lag, where duplicates in the lookup-only system are allowed only if
// detected. TestSimulationLagWindow forces the precondition of that residual
// window (lost responses of lookup-only creates under lag) and requires that
// it is exercised and that every duplicate is detected.
package sim
