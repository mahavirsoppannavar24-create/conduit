# Architecture

This document describes how Conduit is built and why. The guarantees that
the design provides are stated separately and more precisely in
[consistency-model.md](consistency-model.md).

## Vocabulary

| Term | Meaning |
|---|---|
| Connection | One configured system instance (a HubSpot portal, a QuickBooks company, a ClickUp workspace, a PostgreSQL database, a webhook source), owned by a tenant. |
| Canonical entity | The logical business record (for example a client), with typed fields defined by the canonical schema. Identified by a UUIDv7. |
| Pipeline | Versioned mapping between one canonical entity type and the objects of several connections. |
| Member | One `(connection, object type)` in a pipeline, with its field bindings, identity, match keys and create/delete rules. |
| Record | One object in a member system, addressed by `(connection, object type, external id)`. |
| Link | The binding of a record to an entity. A link carries the record's shadow. |
| Shadow | Per tracked native path: the last value Conduit observed in the record (`Value`), and the value it sent in the confirmed write that produced it (`Written`). Also the record version the shadow reflects. |
| Lane | `(entity, connection, object type)`: the sequence of write intents for one member of one entity. At most one intent per lane is in flight. |
| Write intent | A durable record of one outbound effect (create, update, delete) with a stable id, a patch, the base it was computed against, and a state. |
| Record version | A per-record ordering token from the source: HubSpot `updatedAt`, QuickBooks `SyncToken`, ClickUp `date_updated`, PostgreSQL commit LSN, or a configured field of a webhook payload. 0 means unknown. |

## Components

```mermaid
flowchart TB
  subgraph pub [Public listener]
    ING[ingress<br/>POST /webhooks/:connection<br/>GET /oauth/callback]
  end
  subgraph Capture
    GATE[capture.Gate<br/>backpressure]
    FET[capture.Fetcher<br/>fetch tasks]
    POL[capture.Poller<br/>one per connection and stream]
    CDC[capture.CDC<br/>one per PostgreSQL member]
    INT[intake<br/>identity resolution]
  end
  subgraph Processing
    ENG[engine.Worker<br/>entity turns]
    CORE[core.Reducer<br/>merge and plan, pure]
  end
  subgraph bg [Background]
    OPS[operations runner<br/>reconcile, replay]
    REC[reconcile.Runner]
    SCH[scheduler<br/>heartbeat, reconcile, retention, resync watchdog]
  end
  CONN[connectors<br/>hubspot, qbo, clickup, postgres, webhook]
  HTTPX[httpx client<br/>sent detection, rate limiter, 401 refresh]
  RL[ratelimit.PG]
  OA[oauth.Manager]
  ST[(pgstore<br/>PostgreSQL)]
  CTL[conduitctl]

  ING --> GATE
  ING --> INT
  ING --> ST
  FET --> CONN
  POL --> CONN
  CDC --> CONN
  FET & POL & CDC --> INT --> ST
  ENG --> CORE
  ENG --> ST
  ENG --> CONN
  CONN --> HTTPX --> RL --> ST
  HTTPX --> OA --> ST
  SCH --> ST
  OPS --> REC --> CONN
  REC --> INT
  CTL --> ST
```

| Package | Responsibility |
|---|---|
| `internal/ingress` | Webhook HTTP endpoint: verify signature, parse hints, write inbox entries and fetch tasks, respond only after commit. OAuth callback. |
| `internal/capture` | Fetcher (turns fetch tasks into observations), Poller (incremental polling with cursors), CDC runner (logical replication), Gate (backpressure). |
| `internal/intake` | Resolves a record to an entity (link, identity marker, natural keys, creation by an origin member) and appends an event, inside the capture transaction. |
| `internal/core` | Pure reducer: upcast, three-way merge against shadows, conflict policies, planning of write intents, settlement by observation. No I/O. |
| `internal/engine` | Entity turns: lease, fold events through the reducer, persist, execute lane heads, verify uncertain outcomes. |
| `internal/store`, `pgstore` | Durable model and the only production store. Event log, queues, intents, links, cursors, operations, audit log. |
| `internal/reconcile` | Lists a member's records, compares content hashes with shadows, re-observes drifted records, confirms missing ones. |
| `internal/connectors/*` | Provider adapters implementing optional capabilities (Fetcher, Poller, Lister, CDCSource, WebhookReceiver, Writer). |
| `internal/connector/httpx` | HTTP client used by every SaaS connector. Classifies failures by whether the request was written to the network. |
| `internal/ratelimit` | Token buckets shared across processes through `conduit.rate_buckets`. |
| `internal/oauth`, `internal/secrets` | Authorization-code flow, refresh under a cross-process lock, envelope encryption at rest. |
| `internal/app` | Composition: wiring, connector registry, scheduler, operations queue, readiness, offline validation. |
| `cmd/conduitd`, `cmd/conduitctl` | Engine process and operator CLI. The CLI talks to the database directly. Long operations are queued for `conduitd`. |

## Data flow

A change goes through a sequence of commit units. Each unit is one
PostgreSQL transaction, and everything a later unit needs has been committed
by an earlier one.

```mermaid
sequenceDiagram
  autonumber
  participant P as Provider
  participant I as Ingress
  participant F as Fetcher
  participant N as Intake
  participant DB as PostgreSQL
  participant W as Entity worker
  participant T as Target system

  P->>I: webhook (signed)
  I->>I: verify signature, parse hints
  I->>DB: tx: inbox row (dedupe) + fetch task
  I-->>P: 200 (after commit)
  F->>DB: claim fetch task (lease, fence)
  F->>P: read current record
  F->>N: Observe(record)
  N->>DB: tx: link or resolve identity, append event,<br/>bump entity_work, complete fetch task
  W->>DB: claim entity (lease, new fence)
  W->>DB: tx (fenced): fold events, merge, persist<br/>canonical state, shadows, conflicts, PLANNED intents
  W->>DB: tx (fenced): intent PLANNED -> SENDING
  W->>T: write (idempotency identity = intent id / entity id)
  alt definite outcome
    W->>DB: tx (fenced): APPLIED + link/shadow, or PLANNED (retry), FAILED, SUPERSEDED
  else timeout, reset, 5xx on write
    W->>DB: tx (fenced): UNKNOWN, due at sent_at + settle delay
    W->>T: lookup by identity / fetch record
    W->>DB: tx (fenced): APPLIED, PLANNED (same id), or SUPERSEDED + observation
  end
  W->>DB: release lease (due at next attempt, or drop work row)
```

Polling and CDC enter at the intake step. A poll page's events and the new
cursor position commit together. A CDC transaction's events and its LSN
commit together, and only then is the LSN confirmed to the replication
slot. A generic signed webhook carries the record itself (a snapshot with a
version), so intake runs inside the ingress transaction.

## Capture

### Webhook ingress

`POST /webhooks/{connection}` runs these steps:

1. Resolve the connection. A connection that is unknown or has no webhook
   configured gets 404.
2. Read the body under `http.max_body_bytes`. A larger body gets 413.
3. Verify the signature against `http.public_base_url` plus the request
   URI. A failed check gets 401, and the body is not echoed.
4. Parse the body into hints. A body that cannot be parsed gets 400.
5. If the tenant's fetch backlog has reached
   `backpressure.ingress_reject_at`, answer 503 with `Retry-After: 30`.
   Nothing was recorded, and the provider retries.
6. Process all hints in one transaction bounded by `http.ingest_timeout`.
   Duplicate dedupe keys are skipped by the inbox table. A snapshot goes
   through intake. Any other hint enqueues a fetch task for the record.
7. Respond 200 only after commit. A store error gets 503.

Fetch tasks coalesce per record key. A new hint for a queued task bumps the
task's generation. A task whose generation moved while it was being fetched
is re-armed instead of completed, so a change made after the provider
served the read is never lost.

Webhooks are hints, with one exception: the generic connector delivers
snapshots with a version. A notification never writes field values directly.
It causes a read of the authoritative current state, so duplication and
reordering of notifications cannot produce a wrong value.

### Polling

There is one poller per `(connection, stream)`. HubSpot and QuickBooks use
one stream per object type, and ClickUp uses one stream for tasks. A poller:

1. claims the cursor lease and renews it every third of `workers.lease_ttl`;
2. pauses while the tenant is above the backpressure high watermark;
3. reads one page;
4. commits all observations and the new cursor position in one transaction;
5. continues at once if the page reported more, or sleeps `poll.interval`.

Timestamp-ordered sources (HubSpot search, ClickUp filtered tasks) share a
keyset cursor (`internal/connector/keyset`). Each poll re-queries from
`ts - overlap` instead of paging deeply, which avoids page shifts and
HubSpot's search result cap. The cursor never moves past `now - settle`.
Ids already emitted at the boundary timestamp are remembered. Pages in
which every record has the same timestamp switch to a tie mode. Tie mode
exits only after two consecutive complete passes agree, which tolerates
records leaving the timestamp in the middle of a pass. QuickBooks uses its
CDC endpoint, with a Query API fallback when a response is truncated (see
[integrations.md](integrations.md)).

A source that can no longer serve a cursor reports `ErrResyncRequired`.
This happens when a QuickBooks position is older than the CDC window or a
replication slot was lost. The cursor is then parked as `resync_required`,
a dead letter is written, and a reconciliation is requested. When the
reconciliation completes, the cursor is rewound to the start of that run
minus the overlap. While a cursor is parked, the scheduler re-requests a
reconciliation at most every 10 minutes.

### CDC (PostgreSQL)

The CDC runner holds the `(connection, "cdc")` cursor lease and streams
`pgoutput` (protocol 1) from a logical replication slot. Records of one
source transaction are buffered and handed to intake together with the
transaction's end LSN. The LSN is confirmed to the server only after that
commit returned. On restart, transactions at or below the stored position
are skipped. Unchanged TOASTed columns are omitted, and the record is marked
partial so that the merge leaves those paths alone. A missing or invalidated
slot, or a `TRUNCATE` of a synchronised table, results in
`ErrResyncRequired`.

### Intake and identity resolution

`Observe` runs inside the capture transaction and resolves a record in this
order:

1. **Version check.** If the latest captured event for the same record has a
   higher version, the record is stale and nothing is written. The same
   version, kind and content is a duplicate.
2. **Existing link.** The event is appended to the linked entity.
3. **Identity marker.** If the member has an identity path (for example a
   `conduit_id` property or custom field) and the value names an entity of
   this pipeline that has no record in this member yet, the record is linked
   to it. A marker naming an entity that already has a different record in
   this member is an identity conflict. The record is stored as unmatched
   (`ambiguous`) and dead-lettered.
4. **Filter.** A record outside the member's filter is unmatched
   (`out_of_scope`). The filter gates entry only, so linked records stay
   linked.
5. **Natural keys.** Transaction advisory locks are taken on the key values
   in sorted order, then entities are looked up by key in priority order.
   Exactly one candidate is linked. Several candidates make the record
   unmatched (`ambiguous`).
6. **Deferral.** A member without an identity marker (QuickBooks) that has a
   create in flight defers resolution and re-fetches the record later
   (default 30 s). A record created by Conduit whose response was lost must
   not become a second entity.
7. **Creation.** An origin member creates the entity, publishes its natural
   keys at once (so a concurrent record from another member resolves to it
   once this transaction commits), links the record and appends the event.
8. Otherwise the record is unmatched (`no_origin`). Its latest snapshot is
   kept for operators, and `conduitctl unmatched link` links it by hand.

## Entity processing

### Leases and fencing

`entity_work` holds one row per entity with pending work. Workers claim due
rows with `FOR UPDATE SKIP LOCKED`. Every claim draws a new value from the
global sequence `conduit.fence_seq`. Lease expiry is judged by the
database's clock. Every fenced transaction starts by locking the work row
where `fence` and `lease_owner` match. When no row matches, the transaction
fails with `ErrFenced` and writes nothing.

Because fences are never reused, queue rows can be deleted when an entity
goes idle without ABA problems. A holder whose lease expired but was not
reclaimed may still commit. Fencing protects against takeover, not against
wall-clock expiry. The worker renews its lease every third of the TTL, and
a renewal that finds the lease taken over cancels the turn. Before marking
an intent `SENDING`, the worker requires the lease to have more time left
than the connection's request timeout plus `workers.renew_margin`. If it
does not, it renews or ends the turn. Configuration validation enforces
`request_timeout + renew_margin < lease_ttl` for every connection.

### Event ordering

PostgreSQL assigns identity values at insert time, not commit time. Without
a rule, the following can happen. Transaction T1 inserts sequence 10.
Transaction T2 inserts sequence 11 and commits first. A worker processes 11
and records it as applied. Then T1 commits 10, which is never processed.

Conduit's rule is that every transaction that appends an event for entity E
first upserts E's `entity_work` row (bumping `gen`, keeping the earliest
`due_at`). The worker's fence check locks the same row. Per entity,
sequence order therefore equals commit order, and a worker that holds the
row sees every smaller sequence. Events appended by the engine itself
(verification observations) run under the same lock by construction.

When the worker releases a lease, it compares `gen` with the value it saw
at claim time. If they differ, the entity is due now. Otherwise the row is
deleted when nothing is pending, or rescheduled at the next attempt time.

### The turn

```
turn(lease):
  start lease renewal (every lease_ttl / 3)
  repeat up to 8 rounds:
    FOLD (one fenced transaction; repeated while the batch was full, up to 16 batches):
      SENDING intents under an older fence -> UNKNOWN (dead holder), due at sent_at + settle delay
      events := next turn_events events after AppliedSeq
      out := core.Reduce(pipeline, snapshot, decoded events, capabilities, now, fence)
      persist canonical state, shadows, links, conflicts, settled and superseded intents, new PLANNED intents
    EXECUTE:
      lane heads that are PLANNED or UNKNOWN and due, at most lane_parallelism concurrently
        PLANNED -> send;  UNKNOWN -> verify
      stop if no intent settled or became due again
      (a settled intent changes shadows, so the next fold re-plans without new events)
  release(next due = earliest lane-head attempt time; zero when idle)
```

If a stored payload cannot be decoded, the event gets a dead letter of kind
`event` and is skipped. `ErrFenced` at any point abandons the turn without
further writes.

### Merge

For each observation of member `m`, the reducer first applies the staleness
and duplicate checks against the link's shadow version. It then runs a
three-way merge for each inbound field binding. The inputs are the observed
native value `n`, the shadow entry `b` (`Value`, `Written`), and the current
canonical value `C`:

```
if b present and (n == b.Value or n == b.Written), or n equals an in-flight patch value:
    unchanged (echo of our own write, or no change)
c' := in(n)                                  # conversion error: field error, keep C, dead letter
if b present and in(b.Value) == c':          unchanged (formatting-only difference)
if b absent:
    C null        -> adopt c'
    c' == C       -> converged
    else          -> concurrent change: apply policy
elif out(C) is in sync with b:               fast-forward, C := c' (only m changed)
elif c' == C:                                converged (both made the same change)
else:                                        concurrent change: apply policy
```

The conflict policies are:

- **`authoritative` with a system S.** If `m` is S, its value is taken.
  Otherwise C is kept and the planner rewrites `m`.
- **`last_writer`.** The later provider modification time wins. If the
  times are equal or either is unknown, the value from the connection id
  that sorts first wins.
- **`manual`** (the default). C is kept and a conflict is opened with the
  base and the candidates. While the conflict is open, the field is held:
  it is not planned to any member, and further observations only update the
  candidates. `conduitctl conflicts resolve` releases the field.

After the bindings are merged, the shadow of every tracked path is set from
the observation. `Written` survives while the observed value still equals
`Value` or `Written`. A path whose conversion failed keeps its old shadow,
and paths the member no longer tracks are pruned. If an observation shows
the whole patch of an UNKNOWN update in this lane, that intent is settled
as applied. For an UNKNOWN create, the condition is that intake has linked
the record by its marker.

`Written` exists because providers normalise values. For example, Conduit
writes `" Acme "` and the provider stores `"Acme"`. The next observation
equals `Value`, the desired value equals `Written`, and the planner does
not rewrite the value forever.

### Planning

At the end of every reduce, the planner diffs each member:

1. Tombstoned links and deleted entities are skipped. No intent is added to
   a lane with an active delete, or with a create that may already have
   reached the target.
2. The desired native value of each outbound binding is `out(C[f])`. Fields
   held by open conflicts are skipped, and so are fields never set. A null
   that was set explicitly is written as a clear.
3. The effective base is the shadow overlaid with the patches of the lane's
   `SENDING` and `UNKNOWN` intents: planning assumes that in-flight writes
   land. The shadow itself never advances for an unconfirmed write.
4. With a link, an `update` intent is planned for the paths not in sync,
   carrying the base values and the shadow version for conditional updates.
5. Without a link, a `create` is planned when all of these hold: the member
   allows create, its `when` predicate holds, every required outbound field
   is non-null, and no non-superseded create exists in the lane. The create
   carries the identity marker path and the natural keys.
6. A lane has at most one `PLANNED` intent. A plan identical to the existing
   one keeps it. A different plan supersedes it. A create that was sent once
   keeps its id forever.
7. An effect identical to the lane's most recent `FAILED` intent is not
   planned again until an operator requeues it or the data changes.

A second reduce with no new observations plans nothing.

### Write-intent state machine

```mermaid
stateDiagram-v2
  [*] --> PLANNED
  PLANNED --> SENDING: lane head, lease long enough (commit before request)
  PLANNED --> SUPERSEDED: newer plan
  SENDING --> APPLIED: 2xx
  SENDING --> PLANNED: Retryable (backoff), Auth (5 min, attempt not counted), no usable credential (1 min, attempt not counted)
  SENDING --> UNKNOWN: Uncertain, timeout, Duplicate or Conflict on create, dead holder
  SENDING --> SUPERSEDED: Conflict or NotFound on update/delete (refetch)
  SENDING --> FAILED: Rejected, Unavailable, NotFound on create, Duplicate on update, attempts exhausted, repeated Duplicate after empty lookup
  UNKNOWN --> APPLIED: lookup finds record / fetch shows patch / observation shows patch
  UNKNOWN --> PLANNED: verified absent after settle delay (same intent id)
  UNKNOWN --> SUPERSEDED: fetch shows other content or record gone (observation appended)
  UNKNOWN --> UNKNOWN: read error (backoff), first empty lookup (lookup-only)
  FAILED --> PLANNED: operator requeue
  APPLIED --> [*]
  SUPERSEDED --> [*]
```

A connection without a usable credential is parked (see
[Connections that need authorization](#connections-that-need-authorization)).
Its intents do not change state while it is parked: a `PLANNED` intent is
not marked `SENDING`, and an `UNKNOWN` intent is not verified. Both keep
their attempts and markers and are deferred: first by one minute, then by
as long as the connection has been parked, at most 15 minutes. They are made
due at once when the connection is authorized. A send whose token lookup
fails is not counted as an attempt, so waiting for an operator never fails
an intent.

`UNKNOWN` is never moved to `FAILED` without a verification read. A
verification read that keeps failing leaves the intent `UNKNOWN`, with
backoff that grows with the time since the send. Such an intent is visible
in `conduitctl status` and in the `conduit_intents{state="unknown"}` gauge.

Verification works as follows:

- An **UNKNOWN create** is verified with `LookupByIdentity` by entity id or
  natural key. A found record is linked and the intent is applied. An empty
  lookup is trusted only after `sent_at + settle delay`. For lookup-only
  targets (ClickUp), it must also be confirmed by a second empty lookup one
  settle delay later. The intent then returns to `PLANNED` with the same id,
  so a request-id target de-duplicates the resend.
- An **UNKNOWN update or delete** is verified with `Fetch`. If the record
  shows the patch, or is gone for a delete, the intent is applied. If it
  shows other content, the intent is superseded and the record is appended
  as an observation, so the merge decides what to write next. The old patch
  is never resent blindly.

When a create's outcome is recorded, the link is inserted. Intake may
already have linked the record by its marker (after a lost response); in
that case the existing link is kept. If the created record is linked to a
different entity, or the entity already has a different record in that
member, the intent is still applied and an `identity` dead letter names
both records.

`backoff(a) = min(backoff_max, backoff_base * 2^(a-1))`, with uniform
jitter in [0.8, 1.2].

### Crash recovery

| Crash point | State left | Recovery |
|---|---|---|
| during fold, before commit | unchanged | next holder folds again |
| after PLANNED committed | PLANNED | next holder sends |
| after SENDING committed, before the request | SENDING under the old fence | becomes UNKNOWN; lookup after the settle delay finds nothing; PLANNED; resent with the same id |
| request applied, response lost or crash before the outcome | SENDING | becomes UNKNOWN; lookup or fetch finds the effect; APPLIED with no second effect |
| after the outcome committed, before release | terminal state | lease expires; next holder finds nothing to do |
| fetch: after the read, before commit | fetch task leased | lease expires; task re-claimed and re-fetched |
| poll: after the read, before commit | old cursor | page re-read; intake drops duplicates |
| CDC: after commit, before the standby acknowledgement | LSN stored, slot behind | streaming resumes from the slot; transactions at or below the stored LSN are skipped |

The engine exposes hook points after the fold, after marking `SENDING`,
after the send, after the outcome, after the verification read, and before
release. Crash tests and the simulation abort turns at each of these points.

## Reconciliation

Incremental capture can miss changes: lost webhooks, polling gaps, deletions
inside a truncated QuickBooks window, records that predate the deployment,
and cursors that need resynchronisation. Reconciliation catches these. For
each member whose connector can list records, a run:

1. pages through `List`, sleeping `reconcile.page_delay` between pages;
2. compares a hash of each linked record's tracked native values with the
   link's shadow hash, and observes drifted records with origin `reconcile`
   (the merge fast-forwards or opens a conflict, and the planner repairs the
   other members with ordinary intents);
3. observes unlinked records, so identity resolution may link or create
   them;
4. confirms live links that were not listed with `Fetch`, and observes the
   ones that are gone as deletions;
5. stores drift items and run counters, and rewinds any `resync_required`
   cursor of the connection.

Reconciliation never writes to a target directly. Runs are queued in
`conduit.operations`. When `reconcile.interval` is positive, the
scheduler requests one per member at that spacing, and immediately for a
member never reconciled. An
operator can request one with `conduitctl reconcile`. Any replica claims a
run under a fenced lease that it renews, and a run that is taken over
discards its result.

## Rate limiting and backpressure

Buckets live in `conduit.rate_buckets`. A request acquires tokens from all
of its buckets atomically, for example the per-minute and per-second
buckets of a QuickBooks company, in one transaction that row-locks the
buckets in key order and uses the database clock. A throttle signal (a 429)
halves the bucket's AIMD factor, empties it and pauses it for the
provider's retry interval. The factor then recovers by 0.1 per recovery
interval (30 s by default). Rate headers that report the remaining quota
cap the bucket's tokens, and a remaining quota of zero with a reset time
pauses the bucket until the reset.
Each process may pre-acquire a small share of a bucket for up to one second
to save round trips. Pre-acquired tokens are discarded on feedback.

`httpx` waits at most 5 s for tokens inside a request. Beyond that it
returns `Retryable` with nothing sent, and the intent or fetch is
rescheduled. `max_in_flight` bounds concurrent requests per connection per
process.

Ingestion backpressure is per tenant. Pollers and CDC runners pause when due
entity work reaches `backpressure.high_watermark` and resume at the low
watermark; a paused CDC stream leaves WAL on the slot. Webhook ingress
answers 503 when due fetch tasks reach `backpressure.ingress_reject_at`.
Backpressure delays work; it never drops it.

## OAuth and secrets

Stored credentials use envelope encryption. Each credential row has its own
random 256-bit data key and is sealed with AES-256-GCM, with the connection
id as additional authenticated data. The data key is wrapped by a
key-encryption key from `secrets.local.keys`, an environment variable
holding 32 base64-encoded bytes. `conduitctl secrets rewrap` re-wraps data
keys under the current key without re-encrypting payloads. A wrong key or a
tampered row is an error, never an empty token.

A token refresh runs inside a transaction that holds `SELECT ... FOR UPDATE`
on the credential row (lock timeout 10 s). The provider call (timeout 30 s)
is made while the lock is held. If another process refreshed in the
meantime, its token is reused. Within one process, refreshes are
single-flighted. This serialisation is required for QuickBooks, which
rotates refresh tokens: two concurrent refreshes would invalidate the grant.
`invalid_grant` marks the connection `reauth_required`. ClickUp OAuth tokens
do not expire, so a rejected token also marks the connection
`reauth_required`.

### Connections that need authorization

A connection with no usable credential is parked until an operator
authorizes it. "No usable credential" covers three cases:

- an OAuth connection that was never authorized (no credential row);
- an OAuth connection whose grant was rejected (`invalid_grant`, or a
  rejected non-expiring ClickUp token);
- a static token whose environment variable is unset.

For OAuth connections the state is durable. The connection row in
`conduit.connections` is set to `reauth_required`, and `state_detail` says
why. For a missing credential the detail is "no credential stored;
authorize the connection (conduitctl auth url) or import a token
(conduitctl auth import-token)". Start-up records this for every OAuth
connection without a credential, before any work starts. A token lookup
that finds no credential records it too. A token lookup of a connection in
`reauth_required` fails at once, without a request to the token endpoint.
A `disabled` connection is not parked; it stays disabled.

Start-up finds the OAuth connections without a credential with a plain
read and locks only those rows, so it never waits for a replica that is
refreshing an authorized connection. If a row lock is not granted within
the lock timeout, start-up logs it at `INFO` and continues; the first token
lookup of that connection records the state.

Only the OAuth connections of the running configuration are parked from
the database. A `reauth_required` row of any other connection (one that now
uses `auth.type: token`, a PostgreSQL connection reusing an id, or a row no
longer configured) is left over from an earlier configuration and parks
nothing. Start-up sets such rows of configured connections back to `active`
and logs it at `INFO`; rows of connections that are not configured are left
alone. `conduitctl status` labels both as left over and prints no
authorization command for them.

A ClickUp token rejected by the provider parks the connection only if it is
still the stored token. The comparison is made under the connection and
credential row locks, in the order the authorization callback and import
use, so an authorization that stores a new token concurrently is never
parked by a rejection of the token it replaced.

Each process keeps a cache of the parked connections and reads it from
PostgreSQL every 2 seconds. A component that sees a token lookup fail with
an authorization error parks the connection in its own process at once.
While a connection is parked:

| Component | Behaviour |
|---|---|
| Poller | Does not poll. It reports state `authorization_required` and looks again after the recheck interval (one minute, or the poll interval if shorter). |
| CDC stream | Does not open the stream. |
| Fetcher | Releases the connection's fetch tasks for the deferral without counting an attempt. No dead letter. |
| Engine | Does not send or verify. Intents keep their state, attempts and markers, and `last_class` is `authorization_required` unless a verification marker is set. A send whose token lookup failed returns to `PLANNED` and is not counted. |
| Reconciliation | A scheduled or requested run is not started. The operation is recorded as `skipped`, with the reason in its error column. When the cached state says the connection is usable, the run first looks up the token (no provider API request); if that lookup fails for lack of authorization, the run is not started either, so a cache that is a refresh behind never turns a run into a recorded failure. |
| Preflight | Skips the connection. |

The deferral of queued work (intents, fetch tasks) is one minute at first
and then as long as the connection has been parked so far, at most 15
minutes, so a backlog that waits days for an operator is claimed and
written back at most four times an hour. Entering the parked state logs one
`WARN` line per process with the connection, the reason and the action to
take. Leaving it logs one `INFO` line. The gauge
`conduit_connection_authorization_required{connection}` is 1 while the
connection is parked. The process stays live and ready; `/readyz` lists
the parked connections under `authorization_required`.

Recovery needs no restart. Storing a credential (OAuth callback or
`conduitctl auth import-token`) sets the connection `active` in the same
transaction. The process that stored it notices at once; other processes
notice at their next cache refresh. Each process that notices makes the
connection's deferred work due at once: intents and unleased fetch tasks
whose last error says they were deferred for authorization, and the
entities of those intents. Start-up does the same for every connection that
is not parked, in case the credential was stored while no process ran.
Pollers resume at their next look. The scheduler ignores skipped
reconciliation requests once the connection is authorized, so the
reconciliation that was skipped, including the first one of a new
deployment, is requested at the next scheduler tick (one minute), not one
`reconcile.interval` later.

A process whose cache is stale (the credential was just stored by another
process) may defer an item once more; it makes the work due again itself
when its own refresh observes the authorization, so the item waits at most
the remaining deferral if the wake-up fails. A process whose cache does
not yet show a new parked state makes at most one more token lookup, which
fails before any request is sent.

A static token whose variable is unset cannot change while the process
runs. `conduitd` refuses to start with an unset variable, so this case only
arises in embeddings that skip that check. It is parked until restart.

Transient failures of the token endpoint (network errors, 5xx, 429) are not
authorization errors. They remain retryable with backoff and do not park
the connection.

## Schema evolution and replay

- **Canonical schema.** `version` must increase when the schema changes.
  Adding fields, renaming with `renamed_from`, removing fields, widening
  enums and changing `required` or defaults are compatible. Kind changes,
  enum narrowing and removed entity types are breaking. Entity fields are
  upcast when read: renamed keys are moved, defaults filled and removed
  fields dropped.
- **Pipelines.** `version` must increase when the document changes.
  `conduitd` records every pipeline version at start and refuses a version
  number reused with different content. `conduitctl mapping diff` compares
  the files with the deployed version. It classifies each change as
  breaking, replay or safe, and previews the effect on sampled entities
  with a dry run that writes nothing.
- **Replay.** `conduitctl replay` appends, for each link in scope, a copy of
  the record's latest observed event with origin `replay`. A replay
  re-derives only the fields whose current value came from that record.
  Values that came from other systems are not overwritten by a mapping
  change.
- **Connector payloads.** Events carry a payload schema number, and
  connectors may implement an upcaster. Every shipped connector still emits
  version 1.

## Decisions and trade-offs

**PostgreSQL as log, queue and outbox; no broker.** The consistency argument
needs "the state transition and the intents it produces commit atomically".
A broker would still need a transactional outbox and a relay to provide
that. The costs are:

- write amplification (an event, the work row and intent rows per change);
- wake-up by polling or LISTEN/NOTIFY;
- vacuum pressure on hot queue tables;
- one primary as the throughput ceiling.

This is acceptable for this workload. Provider rate limits cap useful
throughput: on the order of 10 requests per second per HubSpot account,
10 per second and 500 per minute per QuickBooks company, and 100 per minute
per ClickUp token on lower plans. One PostgreSQL primary handles far more
small transactions than that. A log such as Kafka or NATS JetStream becomes
justified for high-volume change fan-out to many consumers, for retention
beyond what fits in a table, or for external consumers of the change
stream. LISTEN/NOTIFY only shortens idle waits; correctness never depends on
it. `tests/bench` measures the engine's own ceiling against simulated
targets, and its results belong in [verification.md](verification.md).

**Hints, not payloads.** Reading the current record costs one request per
change and buys immunity to webhook ordering and duplication. Generic
webhooks are the exception: there is nothing to read back, so they must
carry a monotonic version.

**Shadow with `Value` and `Written` per path.** Provider normalisation is
absorbed without echo loops, and echo suppression works by content, without
relying on actor ids.

**Lanes with one write in flight, and supersession of PLANNED intents.**
Each entity has a bounded number of intents, and a stale patch cannot race
a newer plan to the same record.

**Invariants in storage, not only in code.** A partial unique index allows
one non-superseded create per lane in any state, forever
(`intents_one_create`). Further constraints allow one open conflict per
field and one record per member per entity.

**Global fence sequence.** Fences are never reused, so idle queue rows can
be deleted.

**Settle delay and double lookup for lookup-only creates.** The residual
duplicate window is modelled in TLA+ instead of being hidden. One
configuration shows when it is closed, and the other shows when it breaks.

**Version 0 for PostgreSQL fetch and list.** A version read outside the
change stream could not be made consistent with commit LSNs. Such
observations are compared by content only, and the CDC stream is
authoritative for ordering.

**Replay re-derives only fields that came from the replayed record.**

**Own forward-only migration runner.** It uses an advisory lock, checksums
and one transaction per file, and needs no extra dependency.

**The CLI talks to the database.** There is no admin API to secure. Long
operations are queued and executed by `conduitd`, and every mutating command
writes `conduit.audit_log`.

**Default conflict policy `manual`.** Onboarding a system whose data differs
loses nothing silently. Pipelines opt into `authoritative` or `last_writer`
per field.
