# Configuration

A deployment is configured by three kinds of files:

- `conduit.yaml`: process, database, workers, policies, tenants and
  connections.
- A canonical schema file, referenced by `schema:`.
- Pipeline files, referenced by glob patterns in `pipelines:`.

Relative paths resolve against the directory of `conduit.yaml`. The file
path comes from `--config`, then `$CONDUIT_CONFIG`, then `./conduit.yaml`.
`examples/agency-onboarding/` is a complete, valid configuration.

Unknown keys are rejected in every file, including connector `settings`.
Check a configuration with:

```sh
conduitctl --config conduit.yaml mapping validate
```

This runs the same loading, connector construction and capability checks
that `conduitd` runs at start. It uses no database and contacts no provider:
unset secrets are replaced by placeholders for the duration of the check.
The exit status is 0 when the configuration is valid and 1 otherwise.

## Secrets

Every secret is written as an environment reference, `${env:NAME}`.
Literal values in secret fields are rejected when the file is loaded.
Environment references may also appear anywhere inside connector
`settings`, for example a PostgreSQL `dsn`.

`conduitd run` refuses to start if any referenced variable is unset or
empty, and lists every missing variable. `conduitd migrate` and most
`conduitctl` commands need only the variables they use (typically
`CONDUIT_DATABASE_URL`).

## `conduit.yaml`

### `database`

| Key | Default | Meaning |
|---|---|---|
| `url` | required | `${env:…}` reference to the PostgreSQL URL of Conduit's own database. |
| `max_conns` | `20` | Pool size per process. Each entity worker, fetch worker, poller and CDC stream holds at most one connection at a time. An OAuth refresh holds one for up to 40 s (lock wait plus token call). |
| `statement_timeout` | `30s` | Bounds every statement the engine issues. |

### `http` (public listener)

| Key | Default | Meaning |
|---|---|---|
| `listen` | `:18300` | Address for `POST /webhooks/{connection}` and `GET /oauth/callback`. |
| `public_base_url` | | Externally visible absolute URL of this listener. Required when any connection has a webhook. HubSpot v3 signatures cover the URL, so this must be exactly the address the provider calls. OAuth redirect URIs are this value plus `/oauth/callback`. |
| `max_body_bytes` | `1048576` | Larger webhook bodies get 413. |
| `read_timeout` | `10s` | HTTP read timeout. |
| `ingest_timeout` | `3s` | Bounds the capture transaction of one webhook delivery. Providers time out deliveries (HubSpot after 5 s). |

### `admin` (internal listener)

| Key | Default | Meaning |
|---|---|---|
| `listen` | `:18301` | `/metrics`, `/healthz`, `/readyz`. Keep it off the public network. |

### `workers`

| Key | Default | Meaning |
|---|---|---|
| `entity` | `8` | Concurrent entity turns per process. |
| `fetch` | `4` | Concurrent fetch-task loops per process. |
| `lease_ttl` | `90s` | Lease of entities, fetch tasks and cursors. Renewed every third. |
| `renew_margin` | `20s` | Lease time an intent must have left, beyond its request timeout, before it is sent. Must be less than half of `lease_ttl`. |
| `claim_batch` | `8` | Entities claimed per query. |
| `turn_events` | `256` | Events folded per reduce step. |
| `lane_parallelism` | `4` | Concurrent target writes within one entity turn. |
| `idle_poll` | `2s` | Longest wait between claims when no notification arrives. LISTEN/NOTIFY shortens it; correctness does not depend on it. |

### `intents`

| Key | Default | Meaning |
|---|---|---|
| `backoff_base` | `1s` | First retry delay. Must be positive and not above `backoff_max`. |
| `backoff_max` | `15m` | Retry delay cap. Delays double per attempt, with ±20 % jitter. |
| `max_attempts` | `20` | Sends after which a retryable failure becomes `FAILED`. At least 1. `UNKNOWN` intents are never failed for this reason. |
| `dependency_recheck` | `5m` | Re-evaluation interval of an intent that cannot run for a configuration reason, for example a connection that is not configured or cannot write. |

### `backpressure` (per tenant)

| Key | Default | Meaning |
|---|---|---|
| `high_watermark` | `50000` | Due entity work items at which pollers and CDC streams pause. |
| `low_watermark` | `high_watermark / 2` | Level at which they resume. Must be below `high_watermark`. |
| `ingress_reject_at` | `200000` | Due fetch tasks at which webhooks are answered 503 with `Retry-After: 30`. |

### `retention`

Retention is applied at most once a day across the cluster, or on demand
with `conduitctl prune`.

| Key | Default | Meaning |
|---|---|---|
| `events` | `720h` | Events older than this are pruned. The latest event per record is always kept, because replay needs it. |
| `inbox` | `168h` | Webhook de-duplication entries. Must exceed the longest provider redelivery horizon. |
| `intents` | `336h` | Settled intents. |

### `reconcile`

| Key | Default | Meaning |
|---|---|---|
| `interval` | `0` (no schedule) | Spacing of scheduled reconciliation per member. With a positive interval, members that were never reconciled are reconciled at start, which brings in records that predate the deployment. With zero, runs happen only through `conduitctl reconcile` or the resync watchdog. A scheduled run of a connection that waits for authorization is recorded as `skipped` and not run. |
| `page_delay` | `250ms` | Pause between listing requests, to leave rate budget for sync traffic. |

### `telemetry`

| Key | Default | Meaning |
|---|---|---|
| `log_level` | `info` | `debug`, `info`, `warn`, `error`. |
| `log_format` | `json` | `json` or `text`, on standard error. |
| `otlp_endpoint` | empty | OTLP/HTTP trace endpoint URL. Tracing is off when empty. |
| `service_name` | `conduitd` | Trace resource name. |
| `trace_sample_ratio` | `1` | Fraction of traces sampled. |

### `secrets`

Key-encryption keys for stored OAuth tokens. They are required as soon as
any connection uses `auth.type: oauth2`.

```yaml
secrets:
  provider: local          # the only provider
  local:
    current: k1            # encrypts new data; must name a declared key
    keys:
      k1: ${env:CONDUIT_KEK_K1}   # base64 of exactly 32 random bytes
```

To rotate a key:

1. Add a key, for example `k2: ${env:CONDUIT_KEK_K2}`.
2. Set `current: k2` and deploy.
3. Run `conduitctl secrets rewrap`.
4. Remove `k1` once no credential uses it; `conduitctl auth status` shows
   each credential's key id.

Generate a key with `openssl rand -base64 32`.

### `schema`, `pipelines`

```yaml
schema: schema.yaml
pipelines:
  - pipelines/*.yaml
```

### `tenants` and connections

```yaml
tenants:
  - id: example-agency                # [a-z][a-z0-9-]*, unique
    connections:
      - id: crm                       # [a-z][a-z0-9-]*, unique across tenants
        kind: hubspot                 # hubspot | qbo | clickup | postgres | webhook
        settings: {...}               # connector-specific; see integrations.md
        auth:
          type: oauth2                # oauth2 | token | none (default none)
          client_id: ${env:HUBSPOT_CLIENT_ID}
          client_secret: ${env:HUBSPOT_CLIENT_SECRET}
          scopes: [crm.objects.companies.read, crm.objects.companies.write]
          # authorize_url, token_url: optional HTTPS overrides
          # token: ${env:...}         # for type: token
        webhook:                      # omit to disable webhook ingress
          secret: ${env:HUBSPOT_CLIENT_SECRET}
          tolerance: 5m               # where the scheme signs a timestamp
        poll:                         # omit to disable polling
          interval: 1m                # default 30s
          overlap: 2m                 # default 2m; re-read window for index lag
          settle: 30s                 # default 30s; cursor stays this far behind now
        rate_limits:                  # override default buckets by suffix
          burst: {capacity: 100, rate_per_sec: 10}
        max_in_flight: 4              # concurrent requests per process (default 4)
        request_timeout: 30s          # per provider request (default 30s)
```

Validation rules:

- `request_timeout + workers.renew_margin < workers.lease_ttl` for every
  connection, so a lease cannot expire while its holder has a request in
  flight, unless the holder itself is stalled.
- `oauth2` requires `client_id`, `client_secret` and `secrets.local.current`.
- `token` requires `auth.token`.
- `webhook` requires `webhook.secret` and `http.public_base_url`.

An `oauth2` connection does not need a stored credential to start.
`conduitd` starts, marks a connection without one `reauth_required`, and
parks its work until the connection is authorized with `conduitctl auth
url` or `conduitctl auth import-token`; see
[deployment.md](deployment.md#connections-waiting-for-authorization).

Bucket suffixes for `rate_limits` are:

| Connector | Suffixes |
|---|---|
| HubSpot | `burst`, `search` |
| QuickBooks Online | `minute`, `second` |
| ClickUp | `minute` |

Connector settings, required auth types and defaults are listed per
connector in [integrations.md](integrations.md).

## Canonical schema

```yaml
apiVersion: conduit/v1
kind: CanonicalSchema
version: 1
entities:
  client:
    fields:
      name:         {type: string, required: true}
      domain:       {type: string}
      stage:        {type: string, enum: [lead, customer, churned]}
      balance:      {type: decimal}
      active:       {type: bool, default: true}
      onboarded_at: {type: timestamp}
```

Field types:

| Type | Values |
|---|---|
| `string` | UTF-8 text, optionally constrained by `enum`. |
| `int` | Integers. |
| `decimal` | Exact decimals, normalised. |
| `bool` | `true` or `false`. |
| `date` | `YYYY-MM-DD`. |
| `timestamp` | UTC, millisecond precision. |

Options:

- `required`: a create is not planned until every required field has a
  value.
- `default`
- `enum`
- `renamed_from`: a list of earlier names.
- `doc`

Increase `version` with every change. The compatible changes are:

- adding a field;
- renaming a field with `renamed_from`;
- removing a field;
- widening an enum;
- changing `required` or `default`.

Stored entities are upcast when read. Kind changes, enum narrowing and
removing an entity type are breaking.

## Pipelines

A pipeline maps one canonical entity type to members in several
connections. Example (abridged from `examples/agency-onboarding`):

```yaml
apiVersion: conduit/v1
kind: Pipeline
name: client-onboarding
tenant: example-agency
version: 1                       # increase whenever the document changes
entity: client
delete_policy: tombstone         # tombstone | propagate
default_policy: {conflict: manual}
policies:
  name:   {conflict: authoritative, system: crm}
  domain: {conflict: last_writer}
members:
  - connection: crm
    object: companies
    origin: true                 # may create entities
    filter: {field: stage, op: eq, value: customer}
    identity: {path: properties.conduit_id}
    match:
      - {key: domain, field: domain}
    fields:
      - {field: name, path: properties.name}
      - {field: domain, path: properties.domain, transform: [trim, lower]}
  - connection: books
    object: Customer
    create: {when: {field: stage, op: eq, value: customer}}
    delete_action: deactivate
    match:
      - {key: name, field: name}   # QuickBooks lookup uses the DisplayName key
    fields:
      - {field: name, path: DisplayName}
      - {field: balance, path: Balance, direction: in}
```

### Member keys

| Key | Meaning |
|---|---|
| `connection`, `object` | The member's connection and object type. |
| `origin` | Records of this member that match nothing create a new entity. Requires a capture capability (webhooks, poll or CDC). |
| `filter` | Predicate over the member's inbound canonical values. Only matching records enter the pipeline; linked records stay linked when they stop matching. |
| `identity.path` | Native path where the record stores the Conduit entity id (identity marker). Requires a connector with identity-marker support. Needed for upsert creates. |
| `match` | Natural keys `{key, field}` in priority order, used to link records to existing entities. The field must be bound inbound. |
| `create` | Present: Conduit may create records in this member. `when` is an optional predicate over canonical values. Requires the connector's create and lookup capabilities, and an identity path or a match key. |
| `delete_action` | What a delete does in this member (`archive`, `deactivate`, `delete`, per connector). |
| `scope` | Connector-specific write scope, for example `{list_id: "…"}` for ClickUp. |
| `fields` | Bindings, see below. |

### Field bindings

```yaml
- field: stage                    # canonical field
  path: properties.lifecyclestage # native path; selectors like custom_fields[id=…].value
  direction: in                   # both (default) | in | out
  native: string                  # auto (default) | string: write every scalar as a string
  transform:
    - map: {customer: customer, opportunity: lead}
      reverse: {customer: customer, lead: lead}
```

- `in` bindings feed the canonical value and are never written.
- `out` bindings are written and never read into the canonical value.
- `both` does both.

Transforms are listed in inbound order:

| Transform | Inbound | Outbound |
|---|---|---|
| `trim`, `lower`, `upper` | normalise a string | unchanged |
| `empty_null` | `""` becomes null | unchanged |
| `default: v` | null becomes `v` | unchanged |
| `bool_string` | `"true"`/`"false"` (any case) become booleans; `""` becomes null | boolean to string |
| `epoch_ms`, `epoch_s` | Unix time to timestamp | timestamp to Unix time |
| `date_layout: L`, `timestamp_layout: L` | parse with Go layout `L` | format with `L` |
| `scale: n` | multiply by 10^n (n in ±18, non-zero) | divide |
| `map: {…}`, optional `reverse: {…}` | value mapping; an unmapped value is a field error (dead letter), not passed through | reverse mapping; `map` must be injective unless `reverse` is given |

The normalising steps apply inbound only. A native value that differs only
by such normalisation is not treated as a change by the member, and the
planner rewrites the native value to the canonical form.

### Predicates

Predicates are used by `filter` and `create.when`:

- `{field, op, value}` or `{field, op, values}`, with `op` one of `eq`,
  `ne`, `in`, `not_in`, `exists`, `missing`;
- `{all: [...]}`, `{any: [...]}`, `{not: ...}`.

### Conflict policies

| Policy | Behaviour on a concurrent change to one field |
|---|---|
| `manual` (default) | Keep the current value, open a conflict, hold the field until `conduitctl conflicts resolve`. |
| `authoritative` + `system: <connection>` | The named connection's value wins; other members are rewritten. The system must bind the field inbound. |
| `last_writer` | The later provider modification time wins; ties and missing times go to the connection id that sorts first. Trusts provider clocks. |

### Validation and versioning

At start, `conduitd` and `conduitctl mapping validate` check that:

- every member's connection exists;
- outbound bindings target writable connectors;
- `create` has the connector's create and lookup capabilities;
- upsert creates have an identity path;
- a creating member has an identity path or a match key;
- `identity` targets connectors with identity markers;
- a creating member without an identity marker has fetch;
- `delete_action` is supported;
- `origin` members can capture;
- `authoritative` systems bind the field inbound;
- match keys are bound inbound.

`conduitd` records each pipeline version in the database at start. It
refuses to start when a version number was previously deployed with
different content. Before deploying a change, run:

```sh
conduitctl mapping diff --pipeline client-onboarding [--sample 20]
```

The command classifies every difference from the deployed version:

- **breaking:** a member removed, an identity path changed, a match key
  renamed, a field kind mismatch, a changed document without a version
  increase;
- **replay:** an inbound binding added or its path or transforms changed, a
  match key added, a creating member added;
- **safe:** outbound-only changes, policies, filters, scope.

It then previews the effect on sampled entities: canonical changes and the
intents that would be planned. The preview is computed by a dry run and
writes nothing.

The command exits non-zero for a version problem or preview errors. It
exits zero for breaking findings, so read the report. Changes classed as
replay take effect for existing entities only after
`conduitctl replay --pipeline <name>`.

## Environment variables

| Variable | Used by | Meaning |
|---|---|---|
| `CONDUIT_CONFIG` | `conduitd`, `conduitctl` | Configuration path (default `./conduit.yaml`). |
| `CONDUIT_DATABASE_URL` | as referenced by `database.url` | Conduit's database. |
| `CONDUIT_KEK_<ID>` | as referenced by `secrets.local.keys` | Key-encryption keys (base64, 32 bytes). |
| `CONDUIT_ACTOR` | `conduitctl`, `conduitd migrate` | Name recorded in the audit log (default: the operating-system user). |
| `CONDUIT_TEST_DATABASE_URL` | tests | Administrative URL; tests create and drop `conduit_test_*` databases. The server needs `wal_level=logical` for the change-capture tests. |
| provider secrets | as referenced | See `.env.example` for the example deployment. |
