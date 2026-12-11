# Verification status

This document records what has been executed and what has not. Every number
below comes from a command run on 2026-12-10 against the tree as it is in
this repository; the command is given with each result. Nothing here is a
production measurement.

The status falls into three groups:

- **(a) Verified by automated tests in a local environment**: Go, PostgreSQL
  19 with `wal_level=logical`, Java for the model checker. No provider
  account was used.
- **(b) Implemented against provider documentation but not exercised
  against the live provider**, because that needs credentials or
  infrastructure.
- **(c) Not executed**: container builds, Compose, Kubernetes (manifests
  schema-checked offline only), CI.

## (a) Verified locally

### Static checks and build

```sh
make fmt-check    # gofmt -s: no files to format
make lint         # go vet ./... and staticcheck ./...: no findings
make build        # bin/conduitd, bin/conduitctl with CGO_ENABLED=0
```

All three exited 0.

### Test suite

```sh
make test         # CGO_ENABLED=1 go test -race -p 4 -count=1 ./...
```

`make test` exited 0 in 107 s with 33 packages `ok` and 8 without test
files. A second run used `-json` with the same flags, so tests could be
counted. It exited 0 in 106 s with these results:

| | Count |
|---|---|
| Packages with tests | 33 passed, 0 failed (8 further packages have no test files) |
| Top-level tests | 422 passed, 0 failed, 0 skipped |
| Tests including subtests | 1663 passed, 0 failed, 0 skipped |

PostgreSQL integration tests run when `CONDUIT_TEST_DATABASE_URL` is set,
which the Makefile does. They create and drop their own `conduit_test_*`
databases and replication slots. After the runs, no such database or slot
was left behind.

`make test-short` runs the unit and property tests without PostgreSQL. It
exited 0 with 33 packages `ok`.

The packages most sensitive to concurrency and timing were run three times
in a row under the race detector:

```sh
CGO_ENABLED=1 go test -race -p 4 -count=3 \
  ./internal/engine/ ./internal/capture/ ./internal/intake/ ./internal/ingress/ \
  ./internal/oauth/ ./internal/ratelimit/ ./internal/store/pgstore/ ./internal/app/ \
  ./internal/reconcile/ ./internal/connectors/postgres/ ./internal/connstate/ \
  ./tests/pgcrash/ ./tests/e2e/
```

It exited 0 in 55 s: 741 of 741 top-level test runs passed (247 tests, 3
times each), 2514 including subtests, none skipped.

What the suite covers:

- **Write-intent protocol and crash recovery.** `internal/engine` covers
  every transition of the intent state machine, fencing after a lease
  takeover, and verification of uncertain outcomes. It also covers graceful
  shutdown: requests in flight finish and nothing new is sent, and once the
  drain timeout passes a request is recorded `UNKNOWN`. `tests/pgcrash`
  injects process crashes between protocol steps against PostgreSQL.
- **Merge and planning.** `internal/core` has field-level three-way merge,
  conflict policies and planning tests, including property-based tests.
- **Capture.** `internal/capture`, `internal/intake` and `internal/ingress`
  cover webhook hints, the fetcher's lease budget, deferral of identity
  resolution while a create is in flight, and backpressure. Webhook
  deliveries are acknowledged only after a durable commit.
- **PostgreSQL connector.** `internal/connectors/postgres` runs against real
  logical replication (`pgoutput`). It covers slot and publication handling,
  LSN checkpoints, TRUNCATE handling, and the `conduit_cdc_ack_lag_bytes`
  gauge.
- **Store.** `internal/store/pgstore` covers queues, leases, the outbox,
  migrations and retention.
- **OAuth and secrets.** `internal/oauth` and `internal/secrets` cover
  envelope encryption, refresh serialised across two connection pools,
  single-use authorization state, account checks of grants, and the lock
  order between refresh and authorization.
- **Connections without a usable credential.** `internal/oauth` covers a
  QuickBooks and a ClickUp connection that were never authorized: the
  token lookup records `reauth_required` with the reason and makes no
  refresh request, and an import makes the connection active again.
  `internal/connstate` covers the one-time `WARN` and `INFO` lines and the
  per-process cache. `internal/engine` shows that an intent of such a
  connection is never failed or dead-lettered and that nothing is sent
  while it waits. `internal/capture` shows that fetch tasks are deferred
  without dead letters and that pollers do not poll. `internal/reconcile`
  and `internal/app` show that a requested reconciliation is recorded as
  `skipped` with the reason. In `internal/app`, a full `conduitd` with a
  QuickBooks connection pointed at a counting test server makes no request
  while the connection waits, keeps its create `PLANNED`, stays ready, and
  resumes after a token is imported from a second connection pool, without
  a restart: the deferred create is made due again at once and sent, and
  the skipped reconciliation is requested again at the next scheduler tick
  rather than a full interval later. A further test runs two processes
  against one database and checks that they agree on the connection state.
  The edge cases have their own tests:
  - a `reauth_required` row left over from an earlier configuration, on a
    connection that no longer uses OAuth or is no longer configured, pauses
    nothing, is not reported by `/readyz` or the gauge, and is cleared at
    start for a configured connection (`internal/app`, `internal/connstate`);
    `conduitctl status` explains such a row instead of telling the operator
    to authorize (`cmd/conduitctl`);
  - a ClickUp token rejected while another process stores a new one does
    not park the connection, and the start-up check for missing credentials
    does not wait for a refresh in progress (`internal/oauth`);
  - a reconciliation requested before this process's cached view has seen
    a lost credential is recorded `skipped`, not `failed`
    (`internal/reconcile`);
  - the deferral of parked work grows from one recheck interval to at most
    15 minutes, and storing a credential makes the deferred intents and
    unleased fetch tasks of that connection due at once, leaving other
    connections and leased tasks alone (`internal/connstate`,
    `internal/store/pgstore`).
- **Shared rate limiting.** `internal/ratelimit` covers PostgreSQL token
  buckets under concurrent acquirers.

### Contract tests of the SaaS connectors

The HubSpot, QuickBooks Online and ClickUp connectors are tested against
`httptest` servers that serve the request and response formats in the
providers' documentation. The tests cover:

- request construction;
- pagination and cursors;
- idempotency and verification paths;
- error classification;
- rate-limit header handling;
- webhook signature verification and payload parsing.

These tests show that the code matches the documented formats. They do not
show that the documentation matches the live services; see (b).

### End-to-end run of the full composition

```sh
make e2e          # go test -race -count=1 -v ./tests/e2e/
```

It exited 0 (`TestAgencyClientFlowThroughConduitd`, 4.3 s). The test runs
`app.New` and `Run` against PostgreSQL with no simulated component, in this
order:

1. A signed webhook is delivered twice and produces one entity.
2. Rows are created in two PostgreSQL members with different column mappings.
3. Echoes of those inserts arrive through logical replication and plan no
   writes.
4. A direct table edit propagates to the other table.
5. The process stops, a row is edited while it is down, and a new process
   applies the edit from the replication slot.
6. A concurrent edit of a manual-policy field in both tables is parked as a
   conflict, and the operator's resolution propagates.

### Deterministic simulation

```sh
make sim          # go test -count=1 -run 'TestSimulation' ./internal/sim/... -args -sim.seeds=2000
```

It exited 0. The production reducer, engine, intake, fetcher, pollers and
ingress run against an in-memory store and simulated provider systems. The
simulated systems duplicate, drop and reorder notifications, lose write
responses after applying them, return throttling and server errors, and
crash workers. They also remove a system's credential and store it again
later: while it is missing, every request to that system fails before it
is sent, as a token lookup without a credential does, and the shared
connection state reports the system as needing authorization. Every run is
reproducible from its seed. The output of the verbose run (`go test
-count=1 -v -run TestSimulation ./internal/sim/... -args
-sim.seeds=2000`, exit 0, 43 s; `make sim` itself exited 0 in 42 s):

| Profile | Seeds | Entities | Intents | Worker crashes | Lost responses | Notifications dropped / duplicated | Conflicts | Duplicate creates | Duplicates detected | Credential outages | Token lookups without credential |
|---|---|---|---|---|---|---|---|---|---|---|---|
| default | 2000 | 32844 | 555040 | 12869 | 5535 | 32483 / 16290 | 5443 | 0 | 0 | 7294 | 2419 |
| lag | 666 | 10964 | 183341 | 4235 | 1825 | 10653 / 5365 | 1812 | 15 | 15 | 2431 | 787 |
| lag, every lookup-only create loses its response | 40 | 648 | 11712 | 301 | 290 | 646 / 307 | 115 | 6 | 6 | 141 | 48 |

In the `default` profile, lookup visibility lag stays within the settle
delay. No duplicate create occurred and every invariant held, including
convergence after quiescence.

A missing credential never failed an intent or caused a dead letter, in
any profile; the check fails the run if it does. Token lookups without a
credential are requests made before the process's connection state showed
the outage, either through a failed lookup or through the periodic refresh.
There were fewer of them than outages: most outages were noticed by the
refresh before any request.

In the `lag` profiles, the lookup-only target (the ClickUp model) has a
visibility lag longer than the verification window. That is the documented
residual window. Duplicates occur there, and every one was detected and
reported as an identity dead letter. None was silent.

`TestSimulationDeterministic` checks that a seed reproduces the same run.

### Model checking (TLA+)

```sh
make tla TLA2TOOLS_JAR=/path/to/tla2tools.jar
make tla-lag TLA2TOOLS_JAR=/path/to/tla2tools.jar
```

Both targets exited 0. Recorded outputs are in `spec/tla/tlc-output.txt`
and `spec/tla/tlc-output-lag.txt`. The handling of connections without a
usable credential changes when an intent is attempted, not which protocol
transitions exist, so the specification was not changed.

- `IntentProtocol.cfg`: "Model checking completed. No error has been
  found." TLC generated 20,812,467 states, of which 4,479,817 were
  distinct, at a depth of 35, in 17 s with 4 workers. The checked
  invariants include no duplicate create for one identity, no lost intent,
  and shadow state never ahead of an unverified write.
- `IntentProtocolLag.cfg`: TLC reports "Invariant NoDuplicateCreate is
  violated" (TLC exit 12) after 572,223 generated states (183,663 distinct,
  depth 19). The recorded output is from an earlier run that stopped after
  580,620 states (186,390 distinct, depth 19); with 4 workers the point at
  which TLC stops on a violation varies between runs. This counterexample
  is expected. It shows the duplicate-create
  window of lookup-only targets whose visibility lag exceeds the settle
  delay, the same window the simulation's `lag` profile exercises. The
  target fails if the counterexample does not appear.

### Throughput harness (simulation)

`tests/bench` measures the engine and the PostgreSQL store against
simulated targets that answer in memory with no network latency. The
figures therefore bound Conduit's own cost (store round trips, locking,
merge and planning). They are not the throughput of a deployment against
real providers, which provider rate limits bound (see
[integrations.md](integrations.md)). The runs were made on a single host,
with PostgreSQL on the same host and other workloads running concurrently,
so the figures are indicative only. They were measured before the change
that parks connections without a usable credential (one cache lookup per
send and verification) and were not measured again.

```sh
go test -count=1 -run TestThroughputRunner ./tests/bench/ -v \
  -args -bench.entities=500 -bench.workers=1,2,4,8
```

500 entities each need one create, followed by one update round. A worker
is one engine process with 4 turn goroutines.

| Workers | Turns | Intents applied | Elapsed | Turns/s | Intents/s |
|---|---|---|---|---|---|
| 1 | 1500 | 1000 | 3.428 s | 437.6 | 291.7 |
| 2 | 1500 | 1000 | 2.361 s | 635.4 | 423.6 |
| 4 | 1500 | 1000 | 1.186 s | 1264.5 | 843.0 |
| 8 | 1500 | 1000 | 0.760 s | 1973.7 | 1315.8 |

```sh
go test -count=1 -run '^$' -bench . ./...
```

This is the only Go benchmark. `b.N` is the number of entities; seeding is
not timed.

| Benchmark | b.N | ns/op (per entity) | Intents/s | Turns/s |
|---|---|---|---|---|
| `BenchmarkEngine/simulation/workers=1` | 408 | 2,924,774 | 685.4 | 1028 |
| `BenchmarkEngine/simulation/workers=2` | 724 | 1,816,605 | 1104 | 1656 |
| `BenchmarkEngine/simulation/workers=4` | 916 | 1,570,453 | 1277 | 1916 |
| `BenchmarkEngine/simulation/workers=8` | 1087 | 1,078,551 | 1861 | 2791 |

The two tables differ for the 1-worker case: the runner times one 500-entity
pass, while the benchmark's figure comes from its final calibrated pass. The
runs were also made at different moments on a shared host. Treat the
spread between them as the measurement uncertainty.

### Binaries against PostgreSQL

`bin/conduitd` and `bin/conduitctl` were run with the example configuration
(`examples/agency-onboarding`). A copy of it was changed so that nothing
left the host: loopback listeners, a unique replication-slot name, a ClickUp
`api_base` pointing at a closed loopback port, and `api_base` and
`token_url` of QuickBooks and HubSpot pointing at a loopback test server
that answers every request with HTTP 503 and records the method, the path
and a hash of the bearer token. `reconcile.interval` was set to `30s` so
that several scheduled reconciliations fell into the run. The databases
were scratch databases, and placeholder provider credentials were
supplied.

The first run stored no OAuth credential. It lasted about 3.5 minutes,
which covered four scheduler ticks, and then a token was imported for
QuickBooks while `conduitd` kept running.

| Step | Observed |
|---|---|
| `conduitd migrate` | Exit 0, "applied 0001_init", "applied 0002_operation_skipped". A second run: "database schema is up to date". |
| `conduitd run` | `/healthz` 200. `/readyz` 200 with `"ready":true`, all four checks true, and `authorization_required` listing `books` and `crm` with reason and action. `conduit_connection_authorization_required` is 1 for both. |
| Signed webhook to `/webhooks/forms`, then a row inserted into the operations table | 200. The row is captured through logical replication and linked to the entity by natural key (`domain`). Creates are planned for QuickBooks and ClickUp. |
| QuickBooks and HubSpot without a stored credential | At start both are recorded `reauth_required` with "no credential stored; authorize the connection (conduitctl auth url) or import a token (conduitctl auth import-token)", and one `WARN` line each is logged. There was no other `WARN` or `ERROR` line for them and no poll. The test server received 0 requests, and `conduit_provider_requests_total` had no series for them. The QuickBooks create stayed `planned` with 0 attempts and `last_class` `authorization_required`. Each of the four scheduled reconciliations of each connection was recorded `skipped` with the reason and logged at `INFO`. No reconcile run was started for them, and there were no dead letters. |
| ClickUp target unreachable | Requests fail as retryable with the transport error, and the create stays planned (7 attempts by the fourth tick). Its scheduled reconciliations fail with the transport error, logged at `ERROR`. These were the only `ERROR` lines of the run. |
| `conduitctl status`, `auth status` | Both exit 0. `status` lists `books` and `crm` as `reauth_required`. For each it prints the reason, then "polling, fetches, writes and reconciliation are paused (nothing is lost); to resume, authorize with `conduitctl auth url --connection books` (then open the URL) or store a token with `conduitctl auth import-token --connection books --file <token.json>`". `auth status` shows credential `none` and the same commands. |
| `conduitctl reconcile --connection books --object Customer --wait` | Exit 1. The operation is `skipped` with the reason "not run: connection books requires authorization (no credential stored; ...)". |
| `conduitctl auth import-token --connection books` | Exit 0. Within a second `conduitd` logged "connection authorized; resuming its work" and "deferred work of the connection is due again" (1 intent, 0 fetch tasks). The deferred create reached the test server with the imported token, about 1 s after the import, without waiting for its deferral to end. The test server's 503 then left it `unknown` for verification, as a 503 should. At the next scheduler tick, 35 s after the import, a reconciliation of `books` was requested and run; it failed against the 503 server. `crm` was still skipped. `/readyz` listed only `crm`, and the gauge was 0 for `books` and 1 for `crm`. |
| SIGTERM | The log ends with "shutdown requested" and "stopped". |

The second run used the same databases, but `crm` was changed to
`auth.type: token` (a HubSpot private-app token). `conduitd` was started
with a wrapper that recorded its exit code.

| Step | Observed |
|---|---|
| Start | "connection state reauth_required cleared: the connection does not use OAuth in this configuration" for `crm`, at `INFO`. `crm` is `active`, `/readyz` lists no connection under `authorization_required`, and `crm` makes requests (to the test server). |
| A `reauth_required` row inserted for a connection `legacy` that is not configured | `status` shows it with "recorded state reauth_required is left over: the connection is not in this configuration, so nothing runs for it". `/readyz` still lists no connection, and no "requires authorization" line is logged. |
| The `crm` row set back to `reauth_required` while running | `status` prints "recorded state reauth_required is left over from an earlier OAuth configuration: the connection uses auth.type token here and is not paused; conduitd clears the state when it starts". `crm` kept making requests. |
| `conduitctl auth import-token --connection crm` | Exit 1: `connection "crm" does not use OAuth (auth.type is "token")`. |
| SIGTERM | Exit 0; the log ends with "shutdown requested" and "stopped". |

Start-up refusals, checked with the configuration of the second run:

| Step | Observed |
|---|---|
| `conduitd run` with no environment | Exit 1; lists all 11 unset variables, including `OPS_DATABASE_URL` from connector settings. |
| Malformed Standard Webhooks secret | Exit 1: "a Standard Webhooks secret is whsec_ followed by base64". |
| `conduitd run` before migrations | Exit 1: "schema conduit is not installed (run conduitd migrate), or start conduitd run with --migrate". |

The scratch databases and the replication slot were dropped afterwards; no
database or slot with the `conduit` prefix was left.

The README's quick-start commands were run as written: `make build`,
`bin/conduitctl --config examples/agency-onboarding/conduit.yaml mapping
validate` (exit 0, "the configuration is valid (checked offline; no
provider was contacted)"), `make test-short`, `make test`, `make e2e`,
`make sim`, `make tla` and `make tla-lag`.

## (b) Implemented against documentation, not exercised against the providers

- **HubSpot CRM**: OAuth (authorize, token exchange, refresh, introspection
  of `hub_id`), the account check through `/account-info/2026-09/details`,
  CRM object batch read, search, list, batch upsert by unique property,
  update, archive, v3 webhook signatures, and the rate-limit headers.
- **QuickBooks Online**: OAuth with refresh-token rotation, the CDC
  endpoint and Query API fallback, `requestid` idempotency, `SyncToken`
  conditional updates, deactivation, webhook verifier-token signatures (both
  payload formats), and throttling behaviour.
- **ClickUp**: Filtered Team Tasks polling, task reads, creates with the
  identity custom field and verification by custom-field lookup, field-wise
  updates, deletes, webhook signatures, and the rate-limit headers.

For each provider, the details the documentation leaves open are listed
under "Not confirmed" in [integrations.md](integrations.md). They include
webhook payload field names, ordering guarantees of incremental endpoints,
refresh-token grace periods and the visibility lag of lookup indexes. The
residual-window argument for ClickUp creates depends on that lag; the model
check and the simulation show what happens when it is exceeded.

- **The OAuth browser flow**: authorize, then callback, run end to end only
  against a local token server in tests, never with a provider's consent
  screen.
- **OpenTelemetry export** to a collector: the exporter is configured by
  `telemetry.otlp_endpoint`, but no collector was run. Prometheus metrics
  were scraped from `/metrics`.

## (c) Not executed

- **Container image**: `deploy/Dockerfile` was not built.
- **Compose**: `deploy/docker-compose.yml` was not started.
- **Kubernetes**: the manifests under `deploy/k8s` were not applied to a
  cluster. They were checked offline only: `kubectl kustomize deploy/k8s`
  (kubectl v1.37.4) renders 9 resources, and
  `kubeconform -strict -kubernetes-version 1.37.0` reports all 9 valid
  against the Kubernetes API schemas. That shows the manifests are
  well-formed; it does not show that the pods start or pass their probes.
- **CI**: the workflow in `.github/workflows/ci.yml` has not run.

`deploy/deploy_test.go`, which is part of `make test` and passed, checks
these files statically. It checks:

- that the files parse;
- references between the Dockerfile, Compose file, manifests and
  `.env.example`;
- that every variable is documented;
- that no secret values appear;
- probe paths and ports;
- the termination grace period (30 s, above the default 20 s shutdown
  grace).

None of this replaces building and running them.

No cloud deployment, load test against real providers, or long-running soak
test has been performed.
