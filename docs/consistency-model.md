# Consistency model

This document states what Conduit guarantees about captured changes,
outbound writes and the convergence of linked records. It also states the
conditions under which each guarantee holds and what is not guaranteed. The
mechanisms are described in [architecture.md](architecture.md), and the
per-provider details are in [integrations.md](integrations.md). Results of
executed test and model-checking runs are recorded in
[verification.md](verification.md).

Conduit does not claim exactly-once delivery or exactly-once effects. It
claims at-least-once processing. Each write is *effectively once* only where
the target offers a mechanism to make it so. The mechanism is named for each
connector below, together with the residual window where one remains.

## Model and assumptions

- **One database of record.** All of Conduit's state is in one PostgreSQL
  database: events, links, shadows, intents, cursors, queues and
  credentials. "Durably recorded" means committed in that database. The
  durability of a commit is PostgreSQL's (`synchronous_commit`, replication
  and backups are the operator's choice).
- **Lease expiry is judged by the database clock.** Every state change of an
  entity is made in a transaction that first checks the lease fence.
- **Provider reads are authoritative**, subject to each provider's
  visibility lag. Conduit reads current state to learn what a record
  contains. It never infers state from a notification's payload, except
  generic webhook snapshots, which must carry a version.
- **Error classification is conservative.** A connector reports `Retryable`
  for a write only when the request provably did not reach the provider (the
  HTTP client saw no bytes written, a connection was never obtained, or the
  database rolled the statement back) or the provider documents the response
  as not applied (429). Everything else that is not a definite answer is
  `Uncertain`.
- **Record versions are comparable only within one record.** A version of 0
  means unknown. Such an observation is never stale and is compared by
  content only.

## Guarantees

Each guarantee is listed with the mechanism that provides it and how it is
checked. "Simulation" refers to `internal/sim`, which runs the production
reducer, engine, intake, fetcher, poller and ingress handler against
simulated systems with injected faults and checks invariants after
quiescence. "Crash tests" are `internal/engine` (on the in-memory store) and
`tests/pgcrash` (on PostgreSQL); both abort turns at every engine hook point.

### G1. Durable capture before acknowledgement

**Statement.** Conduit acknowledges a change notification to its source only
after the evidence is committed:

- A webhook answered 2xx has had its inbox entries and fetch tasks, or its
  snapshot events, committed before the response is written.
- A poll cursor advances in the same transaction as the events of the page
  it covers.
- A PostgreSQL replication position is confirmed to the server only after
  the events of the transactions it covers and the stored position are
  committed.

Every non-2xx webhook answer (401, 400, 413, 503) leaves nothing recorded,
and the provider's own retry applies.

**Exclusions, by design.** Some events are acknowledged but not recorded:

- events for object types that no pipeline maps;
- events for other accounts in a shared delivery, such as another HubSpot
  portal or another QuickBooks realm, which are skipped so that the rest of
  the batch is not redelivered.

**Checked by:** ingress tests (store failure answers 503 and records
nothing; duplicate deliveries are recorded once), cursor fencing cases of
the store contract suite, the CDC connector and runner tests against real
logical replication, the end-to-end test (a process restart applies a
change made while it was down from the replication slot), and the crash
recovery table in [architecture.md](architecture.md#crash-recovery).

### G2. Notifications are hints

**Statement.** Duplicated, reordered, delayed or lost webhook notifications
cannot cause a wrong field value:

- A notification only schedules a read of the record's current state.
- A duplicate with the same dedupe key is dropped by the inbox.
- An observation whose version is older than the latest captured one for
  that record is dropped as stale.
- Lost notifications are covered by polling, CDC or reconciliation,
  depending on the connector.

Generic webhooks carry the record itself. For them the guarantee holds only
if the configured version field increases monotonically per record.

**Checked by:** simulation (duplicate, reorder, delay and drop of
notifications), ingress and intake tests.

### G3. Per-entity serial processing in commit order

**Statement.** For each entity, at most one worker can commit at any time:
every engine transaction checks that it holds the current fence, and a
superseded holder's commits fail with nothing written. Events are folded in
sequence order, sequence order equals commit order for that entity, and no
committed event is skipped. Different entities are processed in parallel.

There is no ordering guarantee across entities.

**Mechanism.** `FOR UPDATE SKIP LOCKED` claims, fences from a global
sequence that is never reused, and the work-row lock taken by every event
insert (see [architecture.md](architecture.md#event-ordering)).

**Checked by:** store contract suite (fencing, release generations, event
order under concurrent intake on PostgreSQL), the TLA+ invariant
`FencedWritesOnly`, and the simulation invariant "AppliedSeq equals the
entity's last event sequence" after quiescence.

### G4. Every outbound effect is a recorded intent

**Statement.** Conduit makes no write to a target system unless a write
intent for it is committed in state `SENDING` under the current fence, with
a stable intent id. Every intent ends in exactly one terminal state:
`APPLIED`, `SUPERSEDED` or `FAILED`. A `FAILED` intent always has a dead
letter, and it returns to `PLANNED` only by operator requeue.

Each intent is retried until it reaches a terminal state: at least once, and
up to `intents.max_attempts` sends for definite retryable failures.
Authentication failures do not count as attempts.

**Checked by:** engine state-machine and crash tests, TLA+ `NoLostIntent`,
and the simulation invariant "every intent is terminal after quiescence".

### G5. Uncertain outcomes are verified, never guessed

**Statement.** An intent whose send outcome is uncertain is in state
`UNKNOWN`. This covers a timeout, a connection reset after the request was
written, a 5xx answer to a write, or a worker that died between `SENDING`
and recording an outcome. An `UNKNOWN` intent:

- is never resent before a verification read has shown the effect absent;
- is never moved to `FAILED` without such a read;
- when resent, is resent with the same intent id (QuickBooks `requestid`,
  the HubSpot upsert key and the PostgreSQL identity value derive from the
  intent and entity ids).

A create is shown absent by an empty identity lookup at least one settle
delay after it was sent. For lookup-only targets, the lookup must also be
repeated one settle delay later. An update is shown absent when a fetch
returns different content. In that case the intent is superseded and the
fetched record goes through the merge, so the old patch is never resent
blindly.

If verification reads keep failing, the intent stays `UNKNOWN` with backoff.
It is visible in `conduitctl status` and in `conduit_intents{state="unknown"}`.

**Checked by:** the TLA+ model (lost responses, late application after a
client timeout, crashes and takeovers at every step), engine crash tests,
and simulation with apply-then-timeout faults.

### G6. No duplicate create in Conduit's own state

**Statement.** For each entity and member there is at most one create
intent that is not superseded, in any state, for the life of the entity.
The database enforces this with the partial unique index
`intents_one_create`. A create that was sent once is never superseded. Each
entity has at most one linked record per member
(`entity_links_one_per_member`).

Whether the target system can end up with two records is a separate
question. It depends on the connector's create mechanism; see the table
below.

**Checked by:** migration and store contract tests, TLA+ `NoDuplicateCreate`
(for the mechanisms and lag bounds of `IntentProtocol.cfg`), and the
simulation invariant "at most one record per entity per member" in the
default profile.

### G7. Shadow state is never ahead of an unverified write

**Statement.** A link's shadow changes only on two occasions:

- an observation of the record;
- an `APPLIED` outcome, from the write's response or from a verification
  read.

A write that is `SENDING` or `UNKNOWN` never advances the shadow. The
planner instead computes against an *effective base*, which is the shadow
overlaid with the in-flight patches. Values in a write's response or
verification read for paths the write did not patch are not absorbed into
the shadow. The record is appended as an observation, so changes by other
actors go through the merge and are not overwritten.

**Checked by:** TLA+ `ShadowNotAheadOfUnverified`, core and engine tests.

### G8. Echo suppression by content

**Statement.** An observation of a record that equals the shadow plans no
intent. The comparison is per path, against `Value` (what was last seen) or
`Written` (what Conduit sent in the confirmed write that produced it), or
against an in-flight patch of the same lane. This holds regardless of which
actor the provider reports for the change. Provider normalisation of a
value Conduit wrote (whitespace, case, number formatting) does not cause a
rewrite loop.

**Checked by:** core property tests (write, observe the echo, no new
intent; provider normalisation), simulation.

### G9. Convergence

**Statement.** Assume no new external changes are made and each target
eventually answers requests definitively. Then:

- every intent eventually reaches a terminal state;
- every live link's tracked outbound paths hold values in sync with the
  canonical values (`out(C)`).

There are two exceptions:

- fields held by an open `manual` conflict, which keep their values in every
  member until an operator resolves the conflict;
- lanes whose last effect is `FAILED`, which keep their values until an
  operator requeues or the data changes.

Concurrent changes to one field are resolved by the field's policy
(`authoritative`, `last_writer` or `manual`). The comparison is a three-way
merge against the shadow, not a comparison of wall-clock times alone.

Convergence is per field and per member. Conduit does not update several
members atomically. Between the first and the last write of a change, the
members disagree.

**Checked by:** core property tests (quiescence, re-fold and planning
idempotence, policy commutativity where the policy is commutative), and
simulation (convergence of every live link after quiescence; conflicts open
only on `manual` fields that were edited in two places).

## Per-connector effect guarantees

| Member | Create mechanism | Create guarantee | Update guarantee | Residual window |
|---|---|---|---|---|
| HubSpot | `batch/upsert` with `idProperty` = a unique text property holding the entity id | Effectively once. A resend updates the same record. Writes are refused (`Unavailable`) while the property is missing, not unique or not a string. | Unconditional `PATCH`; last write wins at HubSpot | A user edit to the same property between Conduit's read and its `PATCH` is overwritten, and HubSpot has no conditional update. The overwrite is not observed as a conflict. |
| QuickBooks Online | `requestid` = intent id; uncertain creates verified by `DisplayName` lookup (active and inactive) | Effectively once while `DisplayName` identifies the record | Conditional: sparse update with `SyncToken`. A stale token (fault 5010) supersedes the intent and re-reads the record. | If the created customer is renamed between a lost response and the lookup, and Intuit's `requestid` de-duplication no longer applies (its window is undocumented), the resend creates a second customer. A customer created by someone else with the same `DisplayName` is adopted as the entity's record. |
| ClickUp | Text custom field holding the entity id; lookup by that field after the settle delay, confirmed by a second lookup | At least once, with a bounded duplicate risk | Unconditional per request: one `PUT` for standard fields plus one request per custom field. A partially applied update is `Uncertain` and verified field by field. | A duplicate task is created if the task created by an uncertain request is still not returned by the custom-field filter at the second lookup (about 2 × 60 s after sending, with defaults). The duplicate is detected (identity dead letter or ambiguous unmatched record), not prevented. |
| PostgreSQL | `INSERT ... ON CONFLICT (identity_column) DO UPDATE` | Effectively once | Conditional: the `UPDATE` matches every patched column against its base value (`IS NOT DISTINCT FROM`). A mismatch is a conflict; a missing row is not-found. | None for creates. The compare-and-set covers the patched columns only; concurrent changes to other columns are not detected by the write, and they reach the merge through CDC. |
| Generic webhook | none (ingress only) | n/a | n/a | Snapshots must carry a monotonic per-record version. |

The TLA+ specification `spec/tla/IntentProtocol.tla` models all three
create mechanisms: upsert, request id and lookup-only. It includes lookup
visibility lag, lost responses, late application after a client timeout,
crashes, lease expiry and fenced takeover. `IntentProtocol.cfg` bounds the
lag within what two spaced lookups cover, and all invariants must hold.
`IntentProtocolLag.cfg` uses a larger lag in lookup-only mode, and TLC must
report a `NoDuplicateCreate` violation. `make tla-lag` fails if TLC does not
find that counterexample, so the documented window cannot silently
disappear from the model. The simulation's `lag` profile exercises the same
window and requires every duplicate it produces to be detected.

## Deletes

Each member declares a `delete_action` (`archive` for HubSpot, `deactivate`
for QuickBooks, `delete` for ClickUp and PostgreSQL). Each pipeline declares
a `delete_policy`:

- **`tombstone`.** A deleted record tombstones its link. Conduit stops
  writing to and never recreates a record in that member. Other members are
  not touched. If the record reappears (QuickBooks reactivation), the link is
  revived and merged against the old shadow.
- **`propagate`.** A deletion in one member plans the configured delete
  action for every other live member that has one.

Under either policy, an entity whose links are all tombstoned is marked
deleted, and nothing further is planned for it.

A hard-deleted record is indistinguishable from a record that has left a
connector's read scope, for example a ClickUp task moved to an unconfigured
list. Both arrive as a not-found or tombstone. Delete verification relies on
deletes being idempotent at every supported target.

## Clocks

- Leases, rate-limit buckets and retention cut-offs use the database clock.
- `last_writer` compares the providers' modification timestamps (HubSpot
  `updatedAt`, QuickBooks `LastUpdatedTime`, ClickUp `date_updated`, commit
  time for PostgreSQL CDC). It therefore trusts the provider clocks and their
  millisecond resolution. Equal or missing timestamps are decided by the
  connection id that sorts first.
- Settle delays and retry times are measured with the clock of the
  `conduitd` process that records them. Clock skew between replicas
  lengthens or shortens the effective settle delay by the skew. This matters
  only for lookup-only creates; run replicas with synchronised clocks.

## Not guaranteed

- Exactly-once effects at targets without a conditional or idempotent write
  path. HubSpot and ClickUp updates are last-writer-wins at the provider.
- Atomic multi-member updates or cross-entity ordering. References between
  entities (for example a task that points at a company's record in another
  system) are not modelled.
- Automatic resolution of concurrent edits under `manual`. The field is held
  until an operator resolves it with `conduitctl conflicts resolve`.
- Bounded latency. Rate limits and backpressure delay work and never drop
  it, so lag grows under load and is visible in `conduitctl lag` and the
  cursor lag metrics.
- Immediate detection of deletions hidden by a truncated QuickBooks change
  window. The next reconciliation finds them.
- Provider normalisation that is first seen on the verification path of an
  `UNKNOWN` update. The normalised value differs from the patch, so the
  intent is superseded and the value is merged as if another actor had
  changed it.
- Recovery from a lost OAuth refresh-token rotation. If a refresh succeeded
  at the provider but the commit of the rotated token failed, the next
  refresh may be rejected, and the connection then needs re-authorization
  (`reauth_required`).
- Parking of every credential problem. A connection without a usable
  credential is parked (see the architecture document, "Connections that
  need authorization"), with three exceptions: a `disabled` connection
  keeps its state and its authentication errors; a static token rejected by
  the provider (HTTP 401) is an authentication error, not parked, because
  only the deployment's secret can fix it; and a static token whose
  variable is unset stays parked until the process restarts.

## Operator-visible states

| State | Where it is visible | Resolution |
|---|---|---|
| `UNKNOWN` intent | `conduitctl status`, `conduit_intents{state="unknown"}` | Automatic, by verification. It persists only while the target cannot be read. |
| `FAILED` intent | dead letter of kind `intent`; `conduitctl deadletters list` | `conduitctl deadletters requeue <id>` after fixing the cause, or a data change |
| Identity dead letter (duplicate record, record linked to another entity, unresolved duplicate name) | `conduitctl deadletters list --kind identity` | Operator decides: merge or delete the extra record at the provider, or link with `conduitctl unmatched link` |
| Open conflict | `conduitctl conflicts list`, `conduit_conflicts_open` | `conduitctl conflicts resolve <id> --take <connection>` or `--value <json>` |
| Unmatched record (`no_origin`, `ambiguous`, `invalid`, `out_of_scope`) | `conduitctl unmatched list` | Fix the data or mapping, or `conduitctl unmatched link` |
| Cursor `resync_required` | `conduitctl cursor show`, dead letter of kind `cursor` | Automatic reconciliation and cursor rewind; retried every 10 minutes while parked |
| Connection `reauth_required` | `conduitctl status`, `conduitctl auth status` | `conduitctl auth url` and complete the authorization, or `conduitctl auth import-token` |
