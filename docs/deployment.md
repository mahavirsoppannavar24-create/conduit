# Deployment and operations

This document covers building and running Conduit, database migrations, the
deployment definitions in `deploy/`, observability, and day-to-day
operation with `conduitctl`. The execution status of the container,
Compose, Kubernetes and CI definitions is recorded in
[verification.md](verification.md).

## Building

```sh
make build        # bin/conduitd and bin/conduitctl; CGO_ENABLED=0, -trimpath
```

The version is taken from `git describe` and embedded at link time.
`conduitd version` and `conduitctl version` print it.

The container image holds both binaries. Its entrypoint is `conduitd`, with
default arguments `run --config /etc/conduit/conduit.yaml`. It is built in a
multi-stage build on `golang:1.27` and
`gcr.io/distroless/static-debian12:nonroot`, runs as UID 65532, and exposes
18300 and 18301.

```sh
docker build -f deploy/Dockerfile --build-arg VERSION=1.0.0 -t conduit .
```

## Requirements

- **PostgreSQL for Conduit's state.** One database holds the `conduit`
  schema. The role in `CONDUIT_DATABASE_URL` needs to create that schema
  when migrations run. Workers use `LISTEN/NOTIFY` on a dedicated session,
  so connect directly or through session pooling. Across any network that
  is not private to the deployment, use `sslmode=verify-full` (with
  `sslrootcert` for a private CA): `sslmode=require` encrypts but does not
  authenticate the server, so it does not stop an active man-in-the-middle.
  The same applies to the DSNs of PostgreSQL members.
- **PostgreSQL members** (the databases Conduit reads through CDC) need
  `wal_level = logical`, a free replication slot and WAL sender per
  connection, and a role with `REPLICATION`. See
  [integrations.md](integrations.md#postgresql-kind-postgres).
- **Network.** Outbound HTTPS to the providers, and PostgreSQL to the state
  and member databases. Inbound HTTPS to the public listener for webhooks
  and OAuth callbacks, terminated by your ingress or load balancer. Keep the
  admin listener internal.
- **Time.** Run replicas with synchronised clocks. Leases use the database
  clock, but settle delays use process clocks (see
  [consistency-model.md](consistency-model.md#clocks)).

## Database migrations

Migrations are embedded in the binaries (`internal/store/migrations`). The
runner is forward-only. Migrations are serialised by a session advisory lock,
each file is applied in its own transaction, and each applied version is
recorded with a checksum. A changed checksum for an applied version is an
error.

There are three ways to apply them:

```sh
conduitd migrate --config conduit.yaml     # needs only the database URL
conduitd run --config conduit.yaml --migrate
conduitctl migrate
```

Without `--migrate`, `conduitd run` refuses to start against a database
that is not at the migration head of the binary. `/readyz` reports
`"migrations": false` in that state. Run migrations before rolling out a new
version. Kubernetes does this with a Job; see below.

| Version | Change |
|---|---|
| `0001_init` | Schema `conduit`. |
| `0002_operation_skipped` | Allows operation state `skipped` (an operation that was not run, with the reason). It only widens a check constraint. |

## Running `conduitd`

```sh
export CONDUIT_DATABASE_URL=... CONDUIT_KEK_K1=...   # plus every ${env:...} the config names
conduitd run --config conduit.yaml
```

Start-up runs these steps in order, and the first failure stops the start:

1. Load the configuration and require every referenced environment
   variable.
2. Load the schema and pipelines.
3. Construct the connectors and check capabilities.
4. Connect to the database and check or apply migrations.
5. Record the connections and pipeline versions. A version number reused
   with different content is refused.
6. Bind both listeners. A port conflict is a start-up error.

Connector preflight checks run in the background afterwards: the HubSpot
identity property, and the PostgreSQL tables and publication. A
provider outage does not stop webhooks from being captured.

A process runs these components:

- entity workers (`workers.entity`);
- fetch workers (`workers.fetch`);
- one poller per polled connection and stream;
- one CDC runner per PostgreSQL member with a publication;
- the operations runner (reconciliation and replay requested by
  `conduitctl` or the scheduler);
- the scheduler: a heartbeat every 15 s, reconcile requests, retention at
  most daily, and the resync watchdog;
- the backpressure gate.

### Replicas

Any number of replicas can run against one database. Entities, fetch tasks,
cursors and operations are claimed under fenced leases, so each cursor is
streamed or polled by exactly one replica at a time. Periodic singletons
(reconcile requests, retention) are coordinated through the database.
Replicas need no other coordination and no sticky routing: any replica can
receive any webhook.

### Shutdown

On SIGTERM or SIGINT, shutdown proceeds in this order:

1. Readiness turns false.
2. The public listener stops accepting connections, and in-flight webhook
   captures finish, so every acknowledged delivery is durable.
3. Workers stop claiming and start no new provider request. Requests
   already in flight finish under their own timeout and their outcome is
   recorded normally, for up to half the shutdown grace (10 s by default).
   A request still running then is interrupted and recorded `UNKNOWN`, to
   be verified by the next holder; if even that cannot be recorded before
   the store closes, the intent stays `SENDING` and is recovered the same
   way after its lease expires.
4. Leases and cursors are released.

The process waits at most 20 s for this sequence, then closes the store,
connectors, pool and trace exporter. A second signal terminates at once. Set
the orchestrator's grace period above 20 s; the manifests use 30 s.

### Sizing the database pool

`database.max_conns` (default 20) must cover the concurrent holders in one
process:

- entity workers;
- fetch workers;
- one connection per poller while it commits a page;
- one per CDC stream;
- the operations runner and scheduler;
- the readiness check.

On top of that, an OAuth refresh can hold a connection for up to about 40 s
(10 s lock wait plus a 30 s token call). The example uses 24 for
8 + 4 workers, 4 pollers and one CDC stream. The replication connections of
CDC members are separate connections to the member databases.

## Docker Compose

`deploy/docker-compose.yml` runs the agency-onboarding example locally. It
has three services:

- `postgres` for Conduit's state;
- `ops-postgres`, an operations database with `wal_level=logical`,
  initialised from `examples/agency-onboarding/ops-db/schema.sql`;
- `conduitd`, started with `run --migrate` and the example configuration
  mounted read-only at `/etc/conduit`.

```sh
cp .env.example .env              # replace every CHANGE_ME
docker compose --env-file .env -f deploy/docker-compose.yml up --build
```

Published ports are bound to loopback:

| Port | Service |
|---|---|
| 18300 | public listener |
| 18301 | admin listener |
| 18302 | state database |
| 18303 | operations database |

The `conduitd` container is read-only, drops all capabilities and sets
`no-new-privileges`.

The SaaS connections of the example need real credentials. Every variable
must hold a well-formed value for `conduitd` to start. The key-encryption
key must be 32 base64-encoded bytes, and the forms secret must be a
Standard Webhooks `whsec_` secret; both are checked at start. Until the
providers are authorized (`conduitctl auth url`) and can reach
`public_base_url`, those connections log precise authorization errors and
retry, and the database-backed parts run. Running the example with Compose
does not start any simulated provider.

## Kubernetes

`deploy/k8s/` is a kustomization in namespace `conduit`:

| Resource | Content |
|---|---|
| `namespace.yaml`, `serviceaccount.yaml` | Namespace; a service account without an automounted token. |
| ConfigMap `conduit-config` | Generated from `deploy/k8s/config/`, copies of the example configuration kept equal by a test. It is content-hashed, so a configuration change rolls the Deployment. |
| `secret.template.yaml` | Keys only; not part of the kustomization. Create the Secret `conduit-secrets` from your secret manager, or `kubectl -n conduit create secret generic conduit-secrets --from-env-file=.env`. |
| `migrate-job.yaml` | Job `conduit-migrate` running `conduitd migrate`. |
| `deployment.yaml` | 2 replicas, rolling update with `maxUnavailable: 0`. Non-root, read-only root filesystem, all capabilities dropped. Startup and liveness probes on `/healthz`, readiness on `/readyz` (admin port). `terminationGracePeriodSeconds: 30`. Prometheus scrape annotations. |
| `service.yaml` | `conduit-public` (18300) and `conduit-admin` (18301). |
| `poddisruptionbudget.yaml` | `minAvailable: 1`. |
| `networkpolicy.yaml` | Ingress: 18300 from anywhere, 18301 from the `monitoring` namespace. Egress: DNS, 443 and 5432. |

```sh
kubectl apply -f secret.yaml                 # your Secret
kubectl -n conduit delete job conduit-migrate --ignore-not-found   # before upgrading
kubectl apply -k deploy/k8s
```

Set the image in `kustomization.yaml` (`images:`) to the one you built and
pushed. Pods that start before the migration Job finishes refuse to run and
restart until the schema is current, so applying everything at once
converges. Route your ingress to `conduit-public`, and set
`http.public_base_url` to its external HTTPS address.

## Continuous integration

`.github/workflows/ci.yml` has two jobs:

- **`go`**: starts PostgreSQL 19 with logical decoding, then runs
  `make fmt-check vet lint test build`.
- **`deploy-definitions`**: builds the image, checks the Compose file with
  `docker compose config`, and renders the Kubernetes manifests with
  `kubectl kustomize`.

Locally, `make lint` runs `go vet` and `staticcheck` (installed into `bin/`
at a pinned version).

## Observability

### Health

- **`GET /healthz`** returns `ok` while the process answers. It is
  liveness only and deliberately ignores dependencies.
- **`GET /readyz`** returns JSON:
  `{"ready":…,"checks":{"config","database","migrations","serving"},"errors":{…}}`.
  It answers 503 unless the database answers, the schema is at the
  binary's migration head, the configuration is loaded and the process is
  not draining. Connections that wait for authorization do not make the
  process unready; they are listed under `authorization_required`, each
  with `connection`, `reason`, `action` and `since`.

### Metrics

`GET /metrics` on the admin listener serves Prometheus format. It includes
the Go runtime and process collectors.

| Metric | Labels | Use |
|---|---|---|
| `conduit_webhook_requests_total` | connection, outcome | Delivery outcomes: `accepted`, `duplicate`, `bad_signature`, `rejected_backpressure`, `error`. |
| `conduit_webhook_events_skipped_total` | connection, reason | Events inside accepted deliveries that were skipped: `foreign_account` (another HubSpot portal or QuickBooks realm), `unread_type` (an object type the connection does not read). |
| `conduit_observations_total` | connection, object_type, origin | Records captured, by path (webhook, poll, cdc, verify, reconcile, replay). |
| `conduit_stale_observations_total` | connection, object_type | Observations dropped as older than the latest captured. |
| `conduit_unmatched_records_total` | connection, object_type, reason | Records that could not be linked. |
| `conduit_cursor_lag_seconds` | connection, stream | Age of the newest change covered by a poll or CDC cursor. |
| `conduit_poll_duration_seconds` | connection, stream | One poll page including durable capture. |
| `conduit_cdc_ack_lag_bytes` | connection | WAL between the server end and the slot's confirmed position, sampled from `pg_replication_slots` every `status_interval` by each node that has run CDC for the connection, including while CDC is paused. Aggregate with `max`. |
| `conduit_queue_due` | queue | Due work items (`entity`, `fetch`). |
| `conduit_backpressure_active` | tenant | 1 while ingestion is paused. |
| `conduit_entity_turns_total`, `conduit_entity_turn_seconds` | outcome | Turn outcomes and duration. |
| `conduit_event_apply_lag_seconds` | | Delay from capture to the commit that applies the event, one sample per applied event. |
| `conduit_fenced_commits_total` | component | Commits refused after a lease takeover. Expected during failover; persistent growth indicates stalled holders. |
| `conduit_intents` | connection, state | Non-terminal intents. Watch `state="unknown"`. |
| `conduit_intent_transitions_total` | connection, kind, from, to | State-machine transitions. |
| `conduit_intent_attempts` | connection, kind | Send attempts of settled intents. |
| `conduit_unknown_resolved_total` | connection, resolution | How uncertain outcomes resolved (applied, not applied, superseded). |
| `conduit_identity_conflicts_total` | connection, object_type | Created records already linked to another entity. |
| `conduit_field_changes_total` | pipeline, field, source | Canonical changes by source. |
| `conduit_echoes_suppressed_total` | connection | Observations equal to the shadow. |
| `conduit_conflicts_opened_total`, `conduit_conflicts_open` | pipeline, field, policy | Detected and open conflicts. |
| `conduit_provider_requests_total`, `conduit_provider_request_seconds` | connection, op, status_class | Provider API traffic and latency. |
| `conduit_rate_limit_wait_seconds`, `conduit_rate_limit_pauses_total` | bucket | Time waiting for tokens; throttle pauses. |
| `conduit_oauth_refreshes_total` | connection, outcome | Token refreshes. |
| `conduit_connection_authorization_required` | connection | 1 while the connection has no usable credential and its work is parked until an operator authorizes it. |
| `conduit_dead_letters` | kind | Unresolved dead letters. |
| `conduit_reconcile_drift_total` | connection, object_type, kind | Drift found by reconciliation. |

Useful alerts:

- `conduit_intents{state="unknown"}` non-zero for longer than a few settle
  delays: a target cannot be read.
- `conduit_dead_letters` increasing.
- `conduit_conflicts_open` above zero: operator action needed.
- `conduit_cursor_lag_seconds` above the poll interval plus overlap.
- `conduit_cdc_ack_lag_bytes` growing: the source retains WAL.
- `conduit_backpressure_active` equal to 1.
- `conduit_connection_authorization_required` equal to 1: run the command
  shown by `conduitctl auth status`.
- `/readyz` failing.

### Logs

Logs are structured `log/slog` output on standard error, in JSON by default,
with stable keys: `tenant`, `connection`, `object_type`, `external_id`,
`entity`, `intent`, `fence`, `stream`, `class`, `pipeline` and `component`.
Secrets are never logged; `config.Secret` prints only its variable name.

### Traces

Set `telemetry.otlp_endpoint` to export spans over OTLP/HTTP. Spans:

- `capture.fetch`: one fetch batch;
- `capture.poll`: one poll page;
- `capture.cdc_commit`: one CDC transaction commit;
- `entity.turn`;
- `intent.send`;
- `intent.verify`.

## Operating with `conduitctl`

`conduitctl` connects to the database named by the configuration. It needs
the database URL, plus the key-encryption keys for `auth` and `secrets`
commands. Output is text or JSON (`--output json`). Exit codes are 0
(success), 1 (failure) and 2 (usage). Every mutating command writes
`conduit.audit_log`, with the actor from `CONDUIT_ACTOR` or the OS user.
Long operations (reconcile, replay) are queued and executed by a running
`conduitd`; `--wait` follows one to completion.

| Task | Command |
|---|---|
| Overall state: connections, cursors, queues, intents by state, nodes | `conduitctl status` |
| Capture lag and oldest unapplied event per tenant | `conduitctl lag` |
| Inspect an entity, its links, shadows and intents | `conduitctl entity show <uuid>` or `--record conn/type/id` |
| Event history of an entity | `conduitctl entity events <uuid> [--after N] [--limit N]` |
| Dead letters | `conduitctl deadletters list [--kind K] [--connection X]`; `requeue <id>` |
| Conflicts | `conduitctl conflicts list`; `resolve <id> --take <connection>` or `--value <json>` |
| Unmatched records | `conduitctl unmatched list [--reason R]`; `link <conn/type/id> [--entity <uuid>]` |
| Cursors | `conduitctl cursor show`; `rewind --connection X --stream Y --position <json or @file>` |
| Reconcile one member now | `conduitctl reconcile --connection X --object Y [--wait]` |
| Re-derive after a mapping change | `conduitctl replay --pipeline P [--entity <uuid>] [--below-version N] [--wait]` |
| Validate configuration (offline) | `conduitctl mapping validate` |
| Compare with the deployed pipeline and preview | `conduitctl mapping diff --pipeline P [--sample N]` |
| OAuth | `conduitctl auth url --connection X`; `auth import-token --connection X --file token.json`; `auth status` |
| Key rotation | `conduitctl secrets rewrap` |
| Retention | `conduitctl prune [--dry-run]` |

A cursor rewind cannot move a CDC stream before the slot's confirmed
position. Use reconciliation for history that the slot no longer holds.

A reconcile operation for a connection that waits for authorization is not
run. It ends in state `skipped`, with the reason, and `--wait` exits 1.
Once the connection is authorized, the scheduler ignores skipped requests
and requests the reconciliation at its next tick (one minute);
`conduitctl reconcile` runs one at once.

### Connections waiting for authorization

An OAuth connection with no stored credential, or with a rejected grant, is
`reauth_required`. `conduitd` logs one `WARN` line when it notices, sends
nothing to that provider, and keeps the connection's work queued. Nothing
is dead-lettered or failed because of it. `conduitctl status` and
`conduitctl auth status` show the state, the reason and the command to run:

```sh
conduitctl auth url --connection books        # then open the printed URL
conduitctl auth import-token --connection books --file token.json
```

When the credential is stored the connection becomes `active` in the same
transaction. Each running `conduitd` notices it (the one that served the
callback at once, the others within about 2 seconds), logs one `INFO` line
("connection authorized; resuming its work") and makes the connection's
deferred writes and fetches due at once ("deferred work of the connection
is due again", with counts). Polling resumes within a minute, and the
skipped reconciliation is requested at the next scheduler tick. No restart
is needed. While a connection stays parked, its queued items are looked at
after one minute at first and then less often, at most every 15 minutes.

A `reauth_required` row of a connection that does not use OAuth in the
running configuration (for example one switched to `auth.type: token`) is
left over from an earlier configuration. It parks nothing; `conduitd` sets
it back to `active` at start and logs this at `INFO`. `conduitctl status`
labels it, and rows of connections that are no longer configured, as left
over, without an authorization command. See
[architecture.md](architecture.md#connections-that-need-authorization).

### Onboarding a connection

1. Add the connection and pipeline members, then run
   `conduitctl mapping validate`.
2. If an existing pipeline changes, increase its `version`, run
   `conduitctl mapping diff`, and plan a replay if the diff reports replay
   findings.
3. Set the environment variables and deploy.
4. For OAuth connections, run `conduitctl auth url --connection <id>` and
   complete the authorization in a browser. `conduitctl auth status` should
   then show a stored credential.
5. Register the webhook at the provider:
   `{public_base_url}/webhooks/<id>`.
6. Existing records are brought in by reconciliation if `reconcile.interval`
   is set, or on demand with `conduitctl reconcile`. Records with no
   counterpart appear in `conduitctl unmatched list`.

### Replication slots

A replication slot retains WAL on the member database while Conduit is not
consuming it: during downtime, under backpressure, or with a stuck stream.
On member databases, bound this with `max_slot_wal_keep_size`. A slot
invalidated by that limit is detected as `resync_required`. Conduit then
recreates the slot, reconciles the member, and resumes the stream. Watch
`conduit_cdc_ack_lag_bytes`.

### Retention

Retention runs at most once a day across the cluster. It prunes:

- events older than `retention.events`, except the latest event per record;
- inbox entries older than `retention.inbox`;
- settled intents older than `retention.intents`.

`conduitctl prune --dry-run` counts what would be removed. Queue tables are
updated frequently, so make sure autovacuum keeps up on `entity_work`,
`fetch_tasks` and `intents`.
