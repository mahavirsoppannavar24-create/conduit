# Integrations

Conduit ships five connector kinds. This document lists, for each one:

- what it reads and writes;
- the credentials, scopes and webhook setup it needs;
- its `settings` keys;
- how it authenticates;
- how it classifies failures, which determines the write-intent state
  machine described in [architecture.md](architecture.md).

The effect guarantees and residual windows per connector are summarised in
[consistency-model.md](consistency-model.md#per-connector-effect-guarantees).

**Verification status.** The HubSpot, QuickBooks Online and ClickUp
connectors are implemented against the providers' published API references.
They have been tested with HTTP test servers that reproduce the documented
request and response formats, error bodies, rate headers and webhook
signatures (including published signature examples where the provider gives
one). They have not been run against live provider accounts. Behaviour the
documentation leaves open is listed under "Not confirmed" for each
connector. The PostgreSQL connector is tested against a real server with
logical replication.

## Common behaviour

### Capabilities

A connector exposes only what is configured. A connection without `poll`
does not poll, and a connection without `webhook` has no webhook endpoint.
Nothing is emulated.

`conduitctl mapping validate` prints each connection's capabilities:

| Capability | Meaning |
|---|---|
| `fetch` | Read records by id. Verification of updates and deletes; webhook-triggered reads. |
| `poll` | Incremental polling with a durable cursor. |
| `cdc` | Change stream (PostgreSQL logical replication). |
| `webhooks` | Signed notifications at `POST /webhooks/{connection}`. |
| `list` | Full listing, used by reconciliation. |
| `write`, `lookup` | Updates, and lookup by identity for create verification. |
| `create:<mechanism>` | `upsert`, `request_id` or `lookup`; see the guarantees. |
| `conditional-update` | Updates are compare-and-set against the base version or values. |
| `identity-marker` | The record can store the Conduit entity id (`identity.path` in the pipeline). |
| `delete:<action>` | Supported `delete_action` values. |

The pipeline validator rejects configurations that need a capability the
connector does not have. Examples: a `create` member whose connector cannot
look up by identity, an `identity` path on a connector without an identity
marker, an `origin` member with no capture capability, or a `delete_action`
the connector does not support.

### Error classes

Every connector returns errors with one of these classes:

| Class | Meaning | Effect on a write intent |
|---|---|---|
| `Retryable` | Provably not applied: never sent, rolled back, or a documented not-applied status such as 429 | back to `PLANNED` with backoff (honouring `Retry-After`); `FAILED` after `intents.max_attempts` |
| `Uncertain` | May have been applied: timeout or reset after the request was written, 5xx on a write | `UNKNOWN`, verified by reading the target |
| `Rejected` | The provider refused the request (validation) | `FAILED` with a dead letter |
| `Conflict` | Stale version or base | update: `SUPERSEDED` and the record is re-read; create: `UNKNOWN` |
| `Duplicate` | Uniqueness violation | create: `UNKNOWN` (may be our own earlier attempt); update: `FAILED` |
| `NotFound` | Record does not exist | update/delete: `SUPERSEDED` and re-read (the tombstone arrives through intake); create: `FAILED` |
| `Auth` | Credentials missing, rejected or insufficient | back to `PLANNED` after 5 minutes; the attempt is not counted |
| `Unavailable` | Configuration problem (for example an unsupported object type or a missing prerequisite) | `FAILED` with a dead letter |

Reads are never `Uncertain`, because a read has no effect. The fetcher
retries transient read failures without limit, with backoff from 2 s to
10 min. `Auth`, `Rejected` and `Unavailable` read failures are retried up to
8 times and then dead-lettered.

### HTTP client

All SaaS connectors use one HTTP client (`internal/connector/httpx`). It:

- decides `Retryable` versus `Uncertain` for transport failures by whether
  the request was written to the network (`httptrace` `WroteRequest`);
- acquires rate-limit tokens from the shared buckets before each request,
  and waits at most 5 s; beyond that it returns `Retryable` with nothing
  sent;
- reports provider throttling headers and 429 responses back to the
  buckets;
- bounds concurrent requests per connection per process (`max_in_flight`)
  and response sizes;
- retries exactly once after a 401 with a refreshed OAuth token. This is
  safe because a 401 means the request was not processed.

### Webhooks

Conduit does not create webhook subscriptions at the providers. Register
them yourself, with the target URL
`{http.public_base_url}/webhooks/{connection id}`. Every webhook connection
needs `webhook.secret` (an environment reference) and
`http.public_base_url`. Signatures are compared in constant time.

Schemes with a signed timestamp enforce `webhook.tolerance` (default 5 min).
Schemes without a signed timestamp (QuickBooks, ClickUp,
`hmac_sha256_hex`) cannot reject a replayed delivery. For those schemes a
replay is absorbed in two ways: the inbox de-duplication key drops it, and
for the SaaS providers it only causes a re-read of the record.

### OAuth

For `auth.type: oauth2` connections:

1. Run `conduitctl auth url --connection <id>`. It prints the provider's
   authorization URL. The `state` parameter is signed with a key derived
   from the current key-encryption key and is valid for 15 minutes.
2. The redirect URI is `{http.public_base_url}/oauth/callback`. Register it
   in the provider app.
3. `conduitd` serves the callback. It verifies the state, exchanges the
   code, checks the account (the QuickBooks realm against
   `settings.realm_id`, the HubSpot `hub_id` against `settings.portal_id`,
   resolved by token introspection when the token response omits it),
   stores the token encrypted, and marks the connection active. `auth url`
   refuses to start a flow while that setting is missing.
   A state completes at most one authorization: a replayed callback is
   refused before its code is exchanged. Each completed callback writes an
   `oauth.callback` audit entry that records the replaced credential
   version, if any. The state is not bound to the browser that opens the
   URL (`conduitctl` prints it and `conduitd` serves the callback), so
   treat the printed URL as sensitive until it has been used.
4. Alternatively, `conduitctl auth import-token --connection <id> --file
   token.json` stores a token obtained elsewhere. The file is JSON with
   `access_token`, `refresh_token`, `token_type`, `expiry`,
   `refresh_expiry`, `scope` and `extra`; `-` reads standard input.

`auth.authorize_url` and `auth.token_url` override the default endpoints,
for example for a sandbox. Both must be HTTPS, except on loopback hosts.
Refresh is serialised across processes by a row lock on the credential
(see [architecture.md](architecture.md#oauth-and-secrets)). `invalid_grant`
marks the connection `reauth_required`. `conduitctl auth status` shows each
OAuth connection's state, whether a credential is stored, its key id and its
expiry times.

A connection that was never authorized, or whose grant was rejected, is
parked: `conduitd` records it as `reauth_required` with the reason, sends
no request to the provider for it, and keeps its queued fetches and writes
waiting instead of failing them. A reconciliation of the connection is not
queued: each scheduled or requested one is recorded as `skipped`, with the
reason. Other connections are not affected, and the process stays ready.
`conduitctl auth status` and `conduitctl status` print the command to run.
Authorizing the connection (callback or `import-token`) resumes its work
without a restart. Each running `conduitd` makes the waiting fetches and
writes due as soon as it notices the authorization (the process that
stored the credential at once, the others within about 2 seconds).
Polling resumes within a minute. The scheduler requests the reconciliation
that was skipped at its next tick, within a minute, including the first
reconciliation of a new deployment. See
[architecture.md](architecture.md#connections-that-need-authorization).

## HubSpot CRM (`kind: hubspot`)

**What it does.** It synchronises CRM objects: `companies`, `contacts`,
`deals`, and custom objects addressed by name or by `objectTypeId`.

| Operation | Request |
|---|---|
| Fetch | `POST {prefix}/{type}/batch/read`, up to 100 ids. Ids missing from the result and archived records are tombstones. |
| Poll | `POST {prefix}/{type}/search`, one request per poll, `limit` 200, filtered and sorted by the modification property (`lastmodifieddate` for contacts, `hs_lastmodifieddate` otherwise). Keyset cursor with overlap; tie mode filters on `hs_object_id`. One stream per object type. The first poll of a new stream reads from the beginning. |
| List | `GET {prefix}/{type}?limit=100&archived=false`, paged with `after`. |
| Create | `POST {prefix}/{type}/batch/upsert` with one input: `idProperty` = the identity property, `id` = the entity id. |
| Lookup | `GET {prefix}/{type}/{entity id}?idProperty=<identity property>`; 404 means none. |
| Update | `PATCH {prefix}/{type}/{id}`. Values are sent as strings; an empty string clears a value. |
| Delete | `delete_action: archive`, `DELETE {prefix}/{type}/{id}`. |

`{prefix}` defaults to `/crm/v3/objects`.

**Prerequisite.** Each synchronised object type needs a custom property of
type string with unique values (`hasUniqueValue: true`) that holds the
Conduit entity id. The default property name is `conduit_id`. The connector
checks it through `GET /crm/v3/properties/{type}/{property}` at start-up and
again before the first write or lookup of each type. While the property is
missing, not unique or not a string, writes and lookups of that type fail as
`Unavailable` with a precise message, and the check is repeated after
5 minutes. Without a unique property, upserts would not be idempotent.

**Settings.**

| Key | Default | Meaning |
|---|---|---|
| `portal_id` | required | Account id. It qualifies rate-limit buckets. Every credential is checked against it before first use (`GET /account-info/2026-09/details`, once per token), OAuth grants also at the callback, and webhook events of other portals are skipped. |
| `objects.<type>.properties` | | Properties to read. The identity and modification properties are always added. |
| `objects.<type>.modified_property` | see above | Property used for polling. |
| `objects.<type>.object_type_id` | | `objectTypeId` (`2-…`) of a custom object configured by name; required for generic `object.*` webhook subscriptions. |
| `identity_property` | `conduit_id` | Unique text property that holds the entity id. |
| `api_base` | `https://api.hubapi.com` | API host. Must use https; plain http is accepted only for loopback hosts. |
| `api_path_prefix` | `/crm/v3/objects` | CRM objects path prefix. |
| `app_type` | from `auth.type` | `public` (OAuth app) or `private` (static token); selects the default burst limit. |
| `webhook_versions` | `[v3]` | Accepted signature versions. `v1` and `v2` sign no timestamp and can be replayed. |

**Authentication.**

- With `auth.type: oauth2` (public app), the authorize URL is
  `https://app.hubspot.com/oauth/authorize` and the token URL is
  `https://api.hubapi.com/oauth/2026-03/token`. Client credentials are sent
  in the form body. `auth.scopes` is required. For the objects you
  synchronise, list the read and write scopes, plus a schema-read scope for
  the identity-property check. The example lists
  `crm.objects.companies.read`, `crm.objects.companies.write` and
  `crm.schemas.companies.read`.
- With `auth.type: token` (private app), the access token is sent as a
  Bearer token.

**Webhooks.** Configure the app's webhook target as above. `webhook.secret`
is the app's client secret.

- A v3 signature is base64 HMAC-SHA256 over method, URI, body and timestamp.
  The URI is the full public URL, with the characters HubSpot lists
  percent-decoded.
- `X-HubSpot-Request-Timestamp` must be within the tolerance.
- Events for other portals, association changes and unconfigured object
  types are skipped, so the rest of the batch is not redelivered.
- Deletions claim the record is gone. A merge hints the surviving record and
  claims the merged-away ids are gone; the fetch decides either way.
- The dedupe key is `subscriptionType|objectId|propertyName|occurredAt|eventId`.

**Rate limits.** Requests draw from two buckets:

- `hubspot:{portal}:burst`: 110 per 10 s for public apps, 100 per 10 s for
  private apps. Override it with `rate_limits.burst`.
- `hubspot:{portal}:search`: 5 per second, used only by search requests.
  Override it with `rate_limits.search`.

`X-HubSpot-RateLimit-Max` and `-Remaining` feed the burst bucket. A
`-Daily-Remaining` of 0 pauses it until the next UTC midnight. A 429 pauses
the bucket named by the body's `policyName`:

- `TEN_SECONDLY_ROLLING`: for the interval, or 10 s;
- `SECONDLY`: for 1 s;
- `DAILY`: until the next UTC midnight.

**Failure classification.**

| Response | Class |
|---|---|
| 429 | `Retryable` |
| 400, 422 | `Rejected` |
| 401, 403 | `Auth` |
| 404 | `NotFound` |
| 409 on upsert (another unique property clashes) | `Rejected` |
| 409 on update | `Conflict` |
| 5xx on a write | `Uncertain` |
| 5xx on a read | `Retryable` |

Errors inside a 207 batch response map by category:

| Category | Class |
|---|---|
| `VALIDATION_ERROR`, `CONFLICT`, `INVALID_EMAIL`, `PROPERTY_DOESNT_EXIST` | `Rejected` |
| `OBJECT_NOT_FOUND` | `NotFound` |
| `RATE_LIMITS` | `Retryable` |
| any other | `Uncertain` |

**Guarantees.** Creates are effectively once. Updates are unconditional, so
last write wins at HubSpot.

**Not confirmed.**

- Whether the date-versioned object paths accept the same bodies as
  `/crm/v3/objects`. The prefix is configurable for that reason.
- Whether HubSpot rotates refresh tokens. Any returned refresh token is
  persisted.
- `Retry-After` on 429. It is undocumented; the pause comes from
  `policyName`.
- The daily limit resets at midnight in the account's time zone, which the
  connector does not know. The UTC approximation can be off by the zone
  offset, and the next 429 corrects it.
- The search index lag, documented only qualitatively. The defaults are
  settle 30 s and overlap 2 min.
- Whether `eventId` is unique per delivery. The dedupe key therefore
  combines several fields.
- The full list of 207 batch error categories.
- That an empty string clears every property type.
- That the schema-read scope is the one the property check needs.
- Which field name the v3 webhook payload carries for the event type. The
  webhooks guide's example uses `eventType`, its field table
  `subscriptionType`; both are accepted.
- The scope that `GET /account-info/2026-09/details` requires. A 403 or 404
  leaves the token unverified: an error is logged and the check is repeated
  after 5 minutes.

## QuickBooks Online (`kind: qbo`)

**What it does.** It synchronises the name-list entities `Customer`,
`Vendor` and `Employee`. These entities share a unique `DisplayName`,
`Active`, `SyncToken`, CDC and webhook support. Other entities are rejected
when the configuration is loaded. All paths are under
`/v3/company/{realm}` with `minorversion`.

| Operation | Request |
|---|---|
| Fetch | Query `select * from T where Id in (...) and Active in (true, false)`, up to 100 ids. Absent ids are tombstones. |
| Poll | `GET /cdc?entities=T&changedSince=…`, one stream per object type. Records with `status: "Deleted"` are tombstones. When the response is complete, the cursor advances to the response time minus `poll.settle`. A response of 1,000 objects is treated as truncated: the stream switches to a Query API keyset on `MetaData.LastUpdatedTime` from the same point, then resumes CDC. A position older than the 30-day CDC window (minus a 10-minute margin) returns `ErrResyncRequired` without a request. A new stream starts at the current time; history comes from reconciliation. |
| List | Query API paged with `STARTPOSITION` / `MAXRESULTS 1000`, ordered by creation time. |
| Create | `POST /{entity}?requestid=<intent id>`. Intuit returns the original response for a repeated `requestid`. |
| Lookup | Query `select * from T where DisplayName = '…' and Active in (true, false)`. The pipeline member must map a `match` key to `DisplayName`. |
| Update | Sparse update with `Id`, `SyncToken` = base version, `sparse: true`, and `requestid`. |
| Delete | `delete_action: deactivate`: sparse update with `Active: false`. Name-list entities cannot be hard-deleted through the API. |

**Settings.**

| Key | Default | Meaning |
|---|---|---|
| `realm_id` | required | Company id. Must match OAuth callbacks and webhook events. |
| `environment` | `production` | `production` or `sandbox`; selects the API host. |
| `minor_version` | `75` | Sent with every request. Values below 75 are rejected (Intuit discontinued minor versions 1 to 74). |
| `objects` | required | Subset of `Customer`, `Vendor`, `Employee`. |
| `inactive_as_deleted` | `true` | Report `Active=false` records as tombstones. |
| `api_base` | per environment | HTTPS override of the API host. |

**Authentication.** Only `auth.type: oauth2` is supported.

- The authorize URL is `https://appcenter.intuit.com/connect/oauth2`, with
  scope `com.intuit.quickbooks.accounting` by default.
- The token URL is
  `https://oauth.platform.intuit.com/oauth2/v1/tokens/bearer`, with HTTP
  Basic client credentials.
- Access tokens last about an hour. Refresh tokens rotate, which is why
  refresh is serialised across processes. `x_refresh_token_expires_in` is
  stored as the refresh expiry.
- The callback's `realmId` must equal `settings.realm_id`.

**Webhooks.** `webhook.secret` is the app's verifier token from the Intuit
developer dashboard.

- `intuit-signature` is base64 HMAC-SHA256 of the raw body. No timestamp is
  signed.
- Both CloudEvents notifications (`qbo.customer.updated.v1` and similar,
  deduplicated by event `id`) and legacy `eventNotifications` (deduplicated
  by `realm|name|id|operation|lastUpdated`) are accepted.
- `Delete` and `Merge` operations claim the record is gone, and a merge's
  surviving record is re-read.
- Events of other realms or unconfigured entities are skipped, not
  rejected. An Intuit app has one webhook URL. If several QuickBooks
  connections share one app, each connection's endpoint must receive the
  notifications; otherwise use one app per connection.

**Rate limits.** Two buckets apply:

- `qbo:{realm}:minute`: 500 per minute.
- `qbo:{realm}:second`: 10 per second.

Override them with `rate_limits.minute` and `rate_limits.second`.
`max_in_flight` (default 4) bounds concurrency per process. A 429 pauses
both buckets for 60 s, or longer if `Retry-After` says so.

**Failure classification.** Fault codes are checked before fault types:

| Response | Class |
|---|---|
| 429 | `Retryable` (at least 60 s) |
| 401, `AuthenticationFault`, 403, `AuthorizationFault` | `Auth` |
| 5xx or `SystemFault` on a write | `Uncertain` (even with a code) |
| 5xx or `SystemFault` on a read | `Retryable` |
| fault 5010 (stale `SyncToken`) | `Conflict` |
| fault 6240 (duplicate name) | `Duplicate` |
| fault 610, HTTP 404 | `NotFound` |
| other `ValidationFault` | `Rejected` |

A fault inside a 2xx body is classified as a 400.

**Guarantees.**

- Creates are effectively once while `DisplayName` identifies the record.
- Updates are conditional on `SyncToken`.

A create can collide with a `Vendor` or `Employee` of the same name, because
`DisplayName` is unique across these entities. In that case the lookup,
which covers only the configured entity, finds nothing, and the create is
resent once. A second duplicate fails the intent with an identity dead
letter (`duplicate_unresolved`) instead of cycling. A customer created
outside Conduit with the same `DisplayName` is adopted as the entity's
record by the lookup.

**Not confirmed.**

- The de-duplication window of `requestid`. Conduit never relies on it
  alone.
- Whether the previous refresh token stays valid for a grace period after
  rotation. Without one, a refresh whose result could not be committed
  leaves the connection `reauth_required`.
- The exact CloudEvents names for merge and delete, and the location of the
  merged-away id.
- The timestamp literal formats accepted by the query filter on
  `MetaData.LastUpdatedTime`. The UTC `Z` form is used.
- Whether fault 610 always refers to the target record rather than a
  referenced one.
- Whether a sparse update of one sub-field of a nested aggregate (for
  example `BillAddr.City`) merges or replaces the aggregate. Bind whole
  aggregates.
- The behaviour of an explicit JSON null in a sparse update.
- The ordering of records created in the same second. A list page boundary
  can repeat or skip such a record; reconciliation repeats runs.

## ClickUp (`kind: clickup`)

**What it does.** It synchronises tasks (object type `task`) in the lists
named by `settings.list_ids`. Mapping paths can address custom fields with
selectors, for example `custom_fields[id=<field id>].value`.

| Operation | Request |
|---|---|
| Fetch | `GET /v2/task/{id}`, one task per request. 404 is a tombstone. A task whose home List and locations are all outside `list_ids` is also a tombstone, so moving a linked task out of the synchronised lists reads as its deletion (propagated under `delete_policy: propagate`). |
| Poll | Filtered Team Tasks, `GET /v2/team/{team_id}/task` with `order_by=updated`, `date_updated_gt`, `list_ids[]`, `include_closed`, `subtasks=true` and `page`. Keyset cursor; ties are paged by id. One stream. |
| List | `GET /v2/list/{list_id}/task?page=N&include_closed=true&subtasks=true` for each configured list. |
| Create | `POST /v2/list/{list_id}/task`, with the identity custom field set to the entity id. The list comes from the member's `scope.list_id`, or is the single configured list; it must be one of `list_ids`, because lookups are scoped to them. |
| Lookup | Filtered Team Tasks with a `custom_fields` filter on the identity field, including closed tasks, scoped to `list_ids`. If several tasks carry the id, the earliest-created one is returned and an error is logged. |
| Update | `PUT /v2/task/{id}` for standard fields, then `POST` or `DELETE /v2/task/{id}/field/{field_id}` for each custom field. A failure after any request succeeded is `Uncertain` (partially applied); verification compares field by field. |
| Delete | `delete_action: delete`, `DELETE /v2/task/{id}`. |

**Prerequisite.** A custom field of type text on the configured lists holds
the entity id. Its UUID goes in `identity_field_id`.

**Settings.**

| Key | Default | Meaning |
|---|---|---|
| `team_id` | required | Workspace id. |
| `list_ids` | required | Lists that scope polling, listing, lookups and creates. |
| `identity_field_id` | required | UUID of the identity text custom field. |
| `rate_per_minute` | `100` | Plan limit per token: 100 (Free, Unlimited, Business), 1,000 (Business Plus), 10,000 (Enterprise). |
| `include_closed` | `true` | Include closed tasks in polls. |
| `poll_reverse` | `true` | Initial `reverse` flag for `order_by=updated`; see below. |
| `api_base` | `https://api.clickup.com/api` | API base. Must use https; plain http is accepted only for loopback hosts. |

**Authentication.**

- `auth.type: token`: a personal token (`pk_…`), sent as
  `Authorization: <token>`.
- `auth.type: oauth2`: the authorize URL is `https://app.clickup.com/api`
  and the token URL is `https://api.clickup.com/api/v2/oauth/token`, with a
  JSON body. OAuth tokens are sent as `Authorization: Bearer <token>`. They
  do not expire and come without a refresh token, so a rejected token marks
  the connection `reauth_required`.

**Webhooks.** `webhook.secret` is the secret ClickUp returns when the
webhook is created.

- `X-Signature` is hex HMAC-SHA256 of the raw body. No timestamp is signed.
- Task events become hints, and `taskDeleted` claims deletion. List, folder,
  space and goal events are ignored.
- The dedupe key is `event|task_id|history_items[0].id`, or the body's
  SHA-256 when there are no history items.

**Rate limits.** ClickUp limits requests per token, so there is one bucket
per token, sized by `rate_per_minute`; override it with
`rate_limits.minute`. For a personal token the key is
`clickup:tok-{first 16 hex digits of the token's SHA-256}:minute`, so
connections that share a token share the bucket and the key does not reveal
the token. For OAuth the key is `clickup:conn-{connection}:minute`, because
each connection holds its own grant.
`X-RateLimit-Limit`, `-Remaining` and `-Reset` feed the bucket. An exhausted
window or a 429 pauses the bucket until the reset time.

**Failure classification.**

| Response | Class |
|---|---|
| 429 | `Retryable` (until `X-RateLimit-Reset`) |
| 400 | `Rejected` |
| 401, 403 | `Auth` |
| 404 | `NotFound` |
| 5xx on a write | `Uncertain` |
| 5xx on a read | `Retryable` |

**Guarantees.**

- Creates are at least once. The lookup-only mechanism uses a 60 s settle
  delay and two spaced lookups. A duplicate is possible if the custom-field
  filter has not indexed the task by the second lookup; such duplicates are
  detected and reported.
- Updates are unconditional, so last write wins per request.

**Not confirmed.**

- Which direction `reverse=true` yields for `order_by=updated`. The
  connector checks the order of every page. A descending page flips the
  flag in memory, logs a warning and re-reads without advancing the cursor;
  a mixed order is a retryable error. Verify the direction against your
  workspace and pin `poll_reverse`.
- Whether the order of tasks sharing one `date_updated` is stable across
  pages. The keyset tie rule tolerates shifts.
- The presence of `last_page` on paged endpoints. A page of 100 is treated
  as full when the field is absent.
- The response shape of `PUT /v2/task/{id}`.
- The 404 body for deleted tasks.
- Value formats of custom fields per field type. Values are passed through
  unchanged.
- The indexing lag of the custom-field filter after a create, which bounds
  the duplicate window.
- Archiving through the API. Only `delete` is offered as a delete action.
- Whether Filtered Team Tasks with `list_ids[]` returns tasks whose
  secondary location is in scope while their home List is not. Fetch
  treats such tasks as in scope; listing (Get Tasks without
  `include_timl`) does not return them, so reconciliation confirms them
  through Fetch.

## PostgreSQL (`kind: postgres`)

**What it does.** It synchronises rows of configured tables. Each table is
one object type, with a single-column primary key as the external id.
Changes are captured through logical replication (`pgoutput`) when a
publication is configured. Writes are single SQL statements.

| Operation | Statement |
|---|---|
| CDC | Replication connection; the slot is created on first start if absent. Records of one source transaction are committed to Conduit together with the transaction's end LSN, and the LSN is confirmed to the server only after that commit. Record version = commit LSN. Unchanged TOASTed columns are omitted and the record is marked partial. |
| Fetch | `SELECT … WHERE pk = ANY($1)`. Version 0; the CDC stream is authoritative for ordering. |
| List | Keyset by primary key. |
| Create | `INSERT … ON CONFLICT (identity_column) DO UPDATE … RETURNING`. |
| Lookup | `SELECT … WHERE identity_column = $1`. |
| Update | `UPDATE … WHERE pk = $1 AND col IS NOT DISTINCT FROM $base …` over the patched columns. No row and the row exists: `Conflict`. No row and no row exists: `NotFound`. |
| Delete | `delete_action: delete`, `DELETE … WHERE pk = $1`. |

Values are read in text format and written through server-side casts to the
column type. Session settings are pinned on every connection: `DateStyle`
ISO, `TimeZone` UTC, ISO 8601 intervals, and hex `bytea`.

**Prerequisites.**

- `wal_level = logical` on the server, if CDC is used.
- A role with `LOGIN`, `REPLICATION` (for CDC), and `SELECT`, `INSERT`,
  `UPDATE`, `DELETE` on the tables.
- A publication, created by the table owner, that publishes inserts,
  updates and deletes of every configured table. The connector verifies the
  publication and its tables at start.
- A replica identity that includes the primary key. The default identity is
  sufficient.
- For creates and identity lookups: an identity column with a unique index
  that is neither partial nor deferrable.

`examples/agency-onboarding/ops-db/schema.sql` shows a complete setup.

**Settings.**

| Key | Default | Meaning |
|---|---|---|
| `dsn` | required | `${env:NAME}` reference to a libpq URL or connection string. |
| `publication` | | Enables CDC when set. |
| `slot` | `conduit_<connection id>` | Replication slot (`[a-z0-9_]`, at most 63 characters). |
| `create_slot` | `true` | Create the slot on first start. A slot that disappears after progress was recorded is never silently recreated: that is a resynchronisation. |
| `status_interval` | `10s` | Standby status interval; at least 100 ms. |
| `max_buffered_records` | `10000` | Records held in memory per source transaction. Larger transactions are committed in chunks that do not advance the position. |
| `tables.<type>.schema`, `.table`, `.primary_key` | required | Table and its single-column primary key. |
| `tables.<type>.identity_column` | | Column holding the entity id. Needed for creates and identity markers. |
| `tables.<type>.columns` | | Columns that are read and written. |

**Authentication.** `auth.type: none`; credentials are in the DSN.

**Failure classification.** Each write is a single statement in an implicit
transaction, so the server's answer is decisive:

- An `ERROR` response means the statement was rolled back. Transient
  conditions (serialization failure, deadlock, lock or statement timeout,
  resource exhaustion) are `Retryable`. Unique violations on other columns
  and other permanent errors are `Rejected`. Credential errors are `Auth`.
- A `FATAL` or `PANIC` response, or a transport failure after the request
  was sent (including a deadline while waiting for the reply), is
  `Uncertain`.
- A failure to obtain a connection is `Retryable`.
- Reads are never `Uncertain`.

**Resynchronisation.** These conditions report `ErrResyncRequired`:

- a missing or invalidated slot;
- a `TRUNCATE` of a synchronised table, which is committed with a position
  past the truncating transaction.

The cursor is parked, reconciliation runs, and the stream resumes from the
slot's confirmed position.

**Not exercised.** The `streaming` and `binary` pgoutput options are not
used. Partitioned tables and `publish_via_partition_root` are not tested.

## Generic signed webhook (`kind: webhook`)

**What it does.** It accepts records pushed by any system that signs its
webhooks. It is ingress only: there is no fetch, poll or write. Each
delivery carries the record itself as a snapshot, which intake observes in
the ingress transaction.

**Settings.**

| Key | Default | Meaning |
|---|---|---|
| `scheme` | required | `standard_webhooks` or `hmac_sha256_hex`. |
| `signature_header` | | Header carrying the hex signature (`hmac_sha256_hex` only). |
| `objects.<type>.match_type` | | Event types (value at `type_pointer`) that carry a record of this type. |
| `objects.<type>.type_pointer` | `/type` | JSON pointer to the event type. |
| `objects.<type>.record_pointer` | `""` (whole payload) | JSON pointer to the record object. |
| `objects.<type>.id_pointer` | required | JSON pointer to the record id (string or integer). |
| `objects.<type>.version_pointer` | required | JSON pointer to an integer version, or an RFC 3339 time (converted to Unix ms). |
| `objects.<type>.modified_pointer` | | JSON pointer to an RFC 3339 modification time, used by `last_writer`. |
| `objects.<type>.deleted_types` | | Event types that announce deletion. |

**Authentication.** `auth.type: none`. `webhook.secret` holds the signing
secret.

- **`standard_webhooks`** follows the Standard Webhooks specification. It
  uses the headers `webhook-id`, `webhook-timestamp` and
  `webhook-signature`. The signed content is `id.timestamp.body`, with
  HMAC-SHA256 keyed by the base64-decoded secret after the `whsec_` prefix.
  The secret must decode to 24 to 64 bytes. Any matching `v1` entry passes.
  The timestamp must be within `webhook.tolerance`. The dedupe key is
  `webhook-id`. The specification's published test vector is part of the test suite.
- **`hmac_sha256_hex`** is hex HMAC-SHA256 of the raw body. An optional
  `sha256=` prefix is accepted, and case does not matter. The dedupe key is
  the SHA-256 of the body. No timestamp is signed, so replays are bounded
  only by the retention of the inbox (`retention.inbox`). This scheme is not
  a published standard.

**Failure behaviour.** A payload without a parsable id or version is
rejected with 400. Ordering relies on the version, so the source must
increase it monotonically per record.
