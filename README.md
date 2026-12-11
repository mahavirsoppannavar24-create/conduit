# Conduit

Conduit keeps one business record consistent across several SaaS systems and
internal databases. A typical case: an agency marks a company as a customer in
its CRM. That client must then exist once, with the same name and details, in
the accounting system, the project tracker and the operations database, and it
has to stay consistent as people keep editing it in any of them.

It consists of an engine (`conduitd`), a set of connectors, an operator CLI
(`conduitctl`), and a written consistency model. It has no GUI and no workflow
builder. It is aimed at engineering teams that run such integrations
themselves and need to be able to explain what happens when something fails.

## What goes wrong with integrations

Point-to-point automations assume that every API call succeeds or fails
cleanly and that notifications arrive once and in order. In practice a request
can time out after the provider applied it. Webhooks are late, duplicated,
reordered or lost. Two people edit the same field in two systems within a
minute. Conduit treats all of this as normal operating conditions.

- Webhooks are hints. Each one triggers a read of the record's current state,
  so duplicated or reordered notifications cannot corrupt anything.
- Every outbound write is a durable *write intent* with a stable identity. A
  write whose outcome is unknown is recorded as `UNKNOWN` and resolved by
  reading the target. Conduit does not resend it blindly.
- Concurrent edits are detected by a field-level three-way merge against
  *shadow state*: the last value Conduit saw or wrote for each field in each
  system. A configured policy decides each conflict, or the field is held for
  an operator.

## Architecture

```mermaid
flowchart LR
  subgraph ext [Sources and targets]
    HS[HubSpot]
    QBO[QuickBooks Online]
    CU[ClickUp]
    PG[(PostgreSQL<br/>logical replication)]
    WH[Signed webhooks]
  end

  subgraph conduitd
    ING[Ingress<br/>verify, dedupe]
    CAP[Fetchers, pollers,<br/>CDC runner]
    INT[Intake<br/>identity resolution]
    ENG[Entity workers<br/>merge, plan, execute, verify]
    REC[Reconciler]
  end

  DB[(PostgreSQL<br/>event log, work queues,<br/>intents, shadows, cursors)]
  CTL[conduitctl]

  HS & QBO & CU & WH -- notifications --> ING
  ING --> DB
  CAP -- fetch / poll / stream --> HS & QBO & CU & PG
  CAP --> INT --> DB
  DB --> ENG
  ENG -- write intents --> HS & QBO & CU & PG
  REC -- list and compare --> HS & QBO & CU & PG
  CTL --> DB
```

PostgreSQL is the only durable component. It holds the event log, the
per-entity work queue (`FOR UPDATE SKIP LOCKED` leases with fencing tokens),
the write intents (the outbox), the capture checkpoints and the shadow state.
There is no message broker. A state transition and the intents it produces
commit in one transaction, and the consistency argument depends on that.
Replicas of `conduitd` coordinate only through the database.

## The parts worth reading

A write is marked `SENDING` in its own transaction before the request is made,
and a timeout is never treated as a failure. To find out what happened,
verification uses the connector's idempotency mechanism: HubSpot upsert by a
unique property, QuickBooks `requestid` plus a name lookup, a ClickUp marker
custom field, or PostgreSQL `ON CONFLICT` and compare-and-set. See
[docs/consistency-model.md](docs/consistency-model.md).

The protocol has a TLA+ model in `spec/tla`. It covers leases, fencing, lost
responses, crashes and lookup visibility lag. One configuration must hold
every invariant. A second configuration must produce a duplicate-create
counterexample, which documents the residual window of lookup-only targets.

A deterministic simulation (`internal/sim`) runs the production reducer,
engine, intake and capture code against simulated systems that duplicate,
reorder, delay and drop notifications, apply writes and then time out, and
crash workers. Every run is reproducible from its seed.

Per-entity ordering works without a broker. Every event insert locks the
entity's work row, so for each entity the sequence order equals the commit
order. This closes the identity-gap race that "read events after the last
sequence number" designs usually miss.

OAuth token refresh runs while holding a row lock, so refreshes are serialised
across replicas. This matters because QuickBooks rotates refresh tokens and a
concurrent refresh loses the grant. Tokens are envelope-encrypted at rest.

Rate limiting is shared. Token buckets live in PostgreSQL with AIMD back-off
driven by provider rate headers and 429 responses. Ingestion pauses when the
work queue is saturated.

## Quick start

No provider credentials are needed for any of this. You need Go 1.27. The
integration tests also need PostgreSQL with `wal_level=logical`, and the model
check needs Java and `tla2tools.jar`.

```sh
make build                   # bin/conduitd, bin/conduitctl (CGO_ENABLED=0)

# Validate the example configuration offline. No database or provider is
# contacted; unset secrets are replaced by inert placeholders.
bin/conduitctl --config examples/agency-onboarding/conduit.yaml mapping validate

make test-short              # unit and property tests; PostgreSQL tests skip
make test                    # full suite with -race (needs cgo and a C
                             # compiler) and PostgreSQL at
                             # CONDUIT_TEST_DATABASE_URL (default
                             # postgres://postgres@127.0.0.1:5432/postgres)
make e2e                     # full conduitd composition against PostgreSQL:
                             # signed webhook ingress, two CDC members, restart
                             # recovery, conflict parking and resolution
make sim                     # deterministic simulation, many seeds
make tla TLA2TOOLS_JAR=/path/to/tla2tools.jar      # invariants must hold
make tla-lag TLA2TOOLS_JAR=/path/to/tla2tools.jar  # counterexample must appear
```

The integration tests create and drop their own `conduit_test_*` databases
through `CONDUIT_TEST_DATABASE_URL`. To run the engine itself, see
[docs/deployment.md](docs/deployment.md). `tests/e2e` contains a complete
configuration that uses only PostgreSQL and a signed webhook.

## Configuration

Configuration is three kinds of file:

- `conduit.yaml`: database, listeners, worker sizing, retry policy,
  backpressure, retention, telemetry, key-encryption keys, and the tenants
  with their connections.
- A canonical schema (`schema.yaml`): entity types and typed fields.
- Pipelines (`pipelines/*.yaml`): versioned declarative mappings between each
  member system's objects and the canonical entity. They define identity
  markers, natural keys, transforms, create and delete rules, and a conflict
  policy per field.

Secrets never appear in these files. A secret is written as `${env:NAME}`, and
`conduitd` refuses to start if a referenced variable is unset.
`examples/agency-onboarding` is the complete agency pipeline (CRM to
accounting to project management to operations database), and `.env.example`
lists its variables. The full reference is
[docs/configuration.md](docs/configuration.md).

## What you need to run it

- PostgreSQL for Conduit's own state. The engine is tested against PostgreSQL
  19.
- For each connection you configure: a HubSpot app (OAuth) or private-app
  token; a QuickBooks Online app (OAuth) and its webhook verifier token; a
  ClickUp token or OAuth app, a text custom field for the identity marker, and
  a webhook secret; for PostgreSQL members, a role with `REPLICATION` and a
  publication. Details are in [docs/integrations.md](docs/integrations.md).
- A public HTTPS address for webhooks and OAuth callbacks
  (`http.public_base_url`), if any provider sends webhooks.

`conduitd` starts without stored OAuth credentials. A connection that is not
yet authorized waits: nothing is sent to that provider, its fetches and writes
stay queued, and each reconciliation of it is recorded as `skipped` with the
reason. `conduitctl auth status` prints the command that authorizes it. Once
it is authorized the queued work resumes without a restart, and the skipped
reconciliation is requested again at the next scheduler tick.

## What it guarantees

These are stated precisely in
[docs/consistency-model.md](docs/consistency-model.md):

- Durable capture before acknowledgement.
- At-least-once processing with idempotent effects.
- No resend of an uncertain write before verification.
- Per-entity serial processing under fenced leases.
- Field-level convergence when changes stop and the systems are reachable.
- Content-based echo suppression.
- At most one non-superseded create per target member per entity in Conduit's
  own state.

## What it does not guarantee

- Effects are not exactly-once. HubSpot updates have no conditional form and
  are last-writer-wins at HubSpot.
- ClickUp tasks can be duplicated. A create can duplicate if the custom-field
  index lags longer than the verification window. Conduit detects and reports
  such a duplicate but cannot prevent it.
- The `last_writer` policy is not clock-independent. It trusts provider
  timestamps.
- QuickBooks creates are not verified by a stable identity. Created records
  are verified by `DisplayName`.

The SaaS connectors have been exercised only against documented request and
response formats. They have not been run against live provider accounts.
Results of executed test runs are recorded in
[docs/verification.md](docs/verification.md).

## Repository layout

```
cmd/conduitd             engine process: run, migrate, version
cmd/conduitctl           operator CLI
internal/app             composition: wiring, scheduler, operations queue, readiness
internal/core            merge, planning, dry run (pure; no I/O)
internal/engine          entity turns, write-intent state machine, verification
internal/intake          identity resolution and event append
internal/capture         webhook gate, fetcher, poller, CDC runner
internal/ingress         webhook and OAuth callback HTTP handlers
internal/reconcile       drift detection and repair
internal/mapping         pipeline model, transforms, validation, compatibility
internal/canon           canonical value types and schema
internal/connector       connector contracts, error classes, httpx client, keyset cursor
internal/connectors      hubspot, qbo, clickup, postgres, webhook
internal/store           store contracts; pgstore (PostgreSQL), migrations
internal/oauth, secrets  OAuth flows and refresh; envelope encryption
internal/ratelimit       PostgreSQL-coordinated token buckets
internal/telemetry       metrics, logging, tracing
internal/sim             deterministic simulation (test code)
internal/testkit         test-only store, simulated systems, helpers
spec/tla                 TLA+ model of the write-intent protocol and TLC output
tests/                   PostgreSQL crash suite, end-to-end test, throughput harness
deploy/                  Dockerfile, docker-compose, Kubernetes manifests
examples/                agency-onboarding configuration and operations-database DDL
```

## Documentation

- [docs/architecture.md](docs/architecture.md): components, data flow,
  algorithms and trade-offs
- [docs/consistency-model.md](docs/consistency-model.md): guarantees,
  mechanisms, residual windows and limitations
- [docs/integrations.md](docs/integrations.md): each connector's credentials,
  webhooks, settings and failure behaviour
- [docs/configuration.md](docs/configuration.md): configuration reference
- [docs/deployment.md](docs/deployment.md): running, migrations, deployment
  definitions, observability and operations
- [docs/verification.md](docs/verification.md): what was executed and what was
  not
