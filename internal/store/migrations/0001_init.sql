-- Conduit durable state. Every table lives in schema "conduit" so a
-- deployment can share a database with other applications.
--
-- Invariants enforced here rather than in code where the database can do it:
--   * one link per (connection, object type, external id) and one record per
--     (entity, connection, object type)                   -> entity_links keys
--   * at most one non-superseded create per lane          -> intents_one_create
--   * at most one open conflict per (entity, field)       -> conflicts_one_open
--   * fences are globally unique and never reused         -> fence_seq

CREATE SEQUENCE conduit.fence_seq AS bigint;

CREATE TABLE conduit.connections (
    id            text PRIMARY KEY,
    tenant_id     text NOT NULL,
    kind          text NOT NULL,
    state         text NOT NULL DEFAULT 'active' CHECK (state IN ('active', 'reauth_required', 'disabled')),
    state_detail  text NOT NULL DEFAULT '',
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now()
);

-- OAuth and static credentials, envelope-encrypted: ciphertext is AES-256-GCM
-- under a per-row data key, which is wrapped by the key provider's key
-- key_id. version increments on every write (compare-and-set and AAD).
CREATE TABLE conduit.credentials (
    connection_id       text PRIMARY KEY REFERENCES conduit.connections (id),
    key_id              text NOT NULL,
    wrapped_key         bytea NOT NULL,
    nonce               bytea NOT NULL,
    ciphertext          bytea NOT NULL,
    version             bigint NOT NULL DEFAULT 1,
    access_expires_at   timestamptz,
    refresh_expires_at  timestamptz,
    updated_at          timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE conduit.entities (
    id               uuid PRIMARY KEY,
    tenant_id        text NOT NULL,
    entity_type      text NOT NULL,
    pipeline         text NOT NULL,
    fields           jsonb NOT NULL DEFAULT '{}',
    field_meta       jsonb NOT NULL DEFAULT '{}',
    schema_version   integer NOT NULL,
    mapping_version  integer NOT NULL,
    applied_seq      bigint NOT NULL DEFAULT 0,
    version          bigint NOT NULL DEFAULT 0,
    state            text NOT NULL DEFAULT 'active' CHECK (state IN ('active', 'deleted')),
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX entities_pipeline ON conduit.entities (tenant_id, pipeline, mapping_version);

CREATE TABLE conduit.entity_links (
    connection_id       text NOT NULL,
    object_type         text NOT NULL,
    external_id         text NOT NULL,
    entity_id           uuid NOT NULL REFERENCES conduit.entities (id),
    tenant_id           text NOT NULL,
    shadow              jsonb NOT NULL DEFAULT '{}',
    shadow_hash         bytea NOT NULL,
    shadow_version      bigint NOT NULL DEFAULT 0,
    shadow_modified_at  timestamptz,
    deleted             boolean NOT NULL DEFAULT false,
    origin              text NOT NULL CHECK (origin IN ('observed', 'created', 'operator')),
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (connection_id, object_type, external_id),
    CONSTRAINT entity_links_one_per_member UNIQUE (entity_id, connection_id, object_type)
);

CREATE TABLE conduit.match_keys (
    entity_id    uuid NOT NULL REFERENCES conduit.entities (id) ON DELETE CASCADE,
    key_name     text NOT NULL,
    key_value    text NOT NULL,
    tenant_id    text NOT NULL,
    entity_type  text NOT NULL,
    PRIMARY KEY (entity_id, key_name, key_value)
);
CREATE INDEX match_keys_lookup ON conduit.match_keys (tenant_id, entity_type, key_name, key_value);

-- The per-entity log. seq order equals commit order per entity because
-- writers lock the entity's entity_work row before inserting (see
-- store.IntakeTx).
CREATE TABLE conduit.events (
    seq                 bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id           text NOT NULL,
    entity_id           uuid NOT NULL REFERENCES conduit.entities (id),
    connection_id       text NOT NULL,
    object_type         text NOT NULL,
    external_id         text NOT NULL,
    kind                text NOT NULL CHECK (kind IN ('observed', 'deleted', 'resolution')),
    origin              text NOT NULL CHECK (origin IN ('webhook', 'poll', 'cdc', 'verify', 'reconcile', 'replay', 'operator')),
    source_version      bigint NOT NULL,
    source_modified_at  timestamptz,
    payload_schema      integer NOT NULL DEFAULT 1,
    partial             boolean NOT NULL DEFAULT false,
    payload             jsonb,
    causation           text NOT NULL DEFAULT '',
    captured_at         timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX events_entity ON conduit.events (entity_id, seq);
CREATE INDEX events_record ON conduit.events (connection_id, object_type, external_id, seq DESC);
CREATE INDEX events_captured ON conduit.events (captured_at);

-- Entity work queue. A row exists while the entity has due or leased work.
CREATE TABLE conduit.entity_work (
    entity_id         uuid PRIMARY KEY REFERENCES conduit.entities (id),
    tenant_id         text NOT NULL,
    due_at            timestamptz NOT NULL,
    gen               bigint NOT NULL DEFAULT 1,
    fence             bigint NOT NULL DEFAULT 0,
    lease_owner       text,
    lease_expires_at  timestamptz,
    created_at        timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX entity_work_due ON conduit.entity_work (due_at);
CREATE INDEX entity_work_tenant_due ON conduit.entity_work (tenant_id, due_at);

-- Fetch tasks coalesce hints per record.
CREATE TABLE conduit.fetch_tasks (
    connection_id     text NOT NULL,
    object_type       text NOT NULL,
    external_id       text NOT NULL,
    tenant_id         text NOT NULL,
    due_at            timestamptz NOT NULL,
    gen               bigint NOT NULL DEFAULT 1,
    fence             bigint NOT NULL DEFAULT 0,
    lease_owner       text,
    lease_expires_at  timestamptz,
    attempts          integer NOT NULL DEFAULT 0,
    reason            text NOT NULL DEFAULT '',
    hint_deleted      boolean NOT NULL DEFAULT false,
    last_error        text NOT NULL DEFAULT '',
    created_at        timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (connection_id, object_type, external_id)
);
CREATE INDEX fetch_tasks_due ON conduit.fetch_tasks (due_at);
CREATE INDEX fetch_tasks_tenant_due ON conduit.fetch_tasks (tenant_id, due_at);

-- Webhook de-duplication by provider event identity.
CREATE TABLE conduit.inbox (
    connection_id  text NOT NULL,
    dedupe_key     text NOT NULL,
    received_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (connection_id, dedupe_key)
);
CREATE INDEX inbox_received ON conduit.inbox (received_at);

CREATE TABLE conduit.cursors (
    connection_id     text NOT NULL,
    stream            text NOT NULL,
    tenant_id         text NOT NULL,
    position          jsonb NOT NULL DEFAULT 'null',
    status            text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'paused', 'resync_required', 'failed')),
    status_detail     text NOT NULL DEFAULT '',
    fence             bigint NOT NULL DEFAULT 0,
    lease_owner       text,
    lease_expires_at  timestamptz,
    advanced_at       timestamptz,
    updated_at        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (connection_id, stream)
);

CREATE TABLE conduit.intents (
    id                  uuid PRIMARY KEY,
    tenant_id           text NOT NULL,
    entity_id           uuid NOT NULL REFERENCES conduit.entities (id),
    connection_id       text NOT NULL,
    object_type         text NOT NULL,
    external_id         text NOT NULL DEFAULT '',
    kind                text NOT NULL CHECK (kind IN ('create', 'update', 'delete')),
    lane_seq            bigint NOT NULL,
    state               text NOT NULL CHECK (state IN ('planned', 'sending', 'unknown', 'applied', 'failed', 'superseded')),
    patch               jsonb NOT NULL,
    base                jsonb NOT NULL DEFAULT '[]',
    fields              text[] NOT NULL,
    identity            jsonb NOT NULL DEFAULT '{}',
    base_version        bigint NOT NULL DEFAULT 0,
    delete_action       text NOT NULL DEFAULT '',
    scope               jsonb NOT NULL DEFAULT '{}',
    attempts            integer NOT NULL DEFAULT 0,
    next_attempt_at     timestamptz NOT NULL,
    sent_at             timestamptz,
    last_error          text NOT NULL DEFAULT '',
    last_class          text NOT NULL DEFAULT '',
    fence               bigint NOT NULL,
    result_external_id  text NOT NULL DEFAULT '',
    result_version      bigint NOT NULL DEFAULT 0,
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now(),
    settled_at          timestamptz,
    CONSTRAINT intents_lane_order UNIQUE (entity_id, connection_id, object_type, lane_seq)
);
-- The no-duplicate-create invariant at the storage level: a lane has at most
-- one create that is not superseded, in any state, forever.
CREATE UNIQUE INDEX intents_one_create ON conduit.intents (entity_id, connection_id, object_type)
    WHERE kind = 'create' AND state <> 'superseded';
CREATE INDEX intents_active ON conduit.intents (entity_id) WHERE state IN ('planned', 'sending', 'unknown');
CREATE INDEX intents_inflight_create ON conduit.intents (connection_id, object_type)
    WHERE kind = 'create' AND state IN ('sending', 'unknown');
CREATE INDEX intents_settled ON conduit.intents (settled_at) WHERE settled_at IS NOT NULL;

CREATE TABLE conduit.conflicts (
    id           uuid PRIMARY KEY,
    tenant_id    text NOT NULL,
    entity_id    uuid NOT NULL REFERENCES conduit.entities (id),
    field        text NOT NULL,
    state        text NOT NULL CHECK (state IN ('open', 'resolved')),
    base         jsonb,
    candidates   jsonb NOT NULL,
    resolution   jsonb,
    opened_at    timestamptz NOT NULL DEFAULT now(),
    resolved_at  timestamptz,
    resolved_by  text NOT NULL DEFAULT ''
);
CREATE UNIQUE INDEX conflicts_one_open ON conduit.conflicts (entity_id, field) WHERE state = 'open';

CREATE TABLE conduit.unmatched (
    connection_id   text NOT NULL,
    object_type     text NOT NULL,
    external_id     text NOT NULL,
    tenant_id       text NOT NULL,
    pipeline        text NOT NULL,
    reason          text NOT NULL CHECK (reason IN ('out_of_scope', 'ambiguous', 'no_origin', 'invalid')),
    detail          text NOT NULL DEFAULT '',
    candidates      uuid[] NOT NULL DEFAULT '{}',
    source_version  bigint NOT NULL,
    payload         jsonb,
    observed_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (connection_id, object_type, external_id)
);

CREATE TABLE conduit.dead_letters (
    id             uuid PRIMARY KEY,
    tenant_id      text NOT NULL,
    kind           text NOT NULL CHECK (kind IN ('intent', 'fetch', 'event', 'cursor', 'identity')),
    ref            text NOT NULL,
    entity_id      uuid,
    connection_id  text NOT NULL DEFAULT '',
    error_class    text NOT NULL DEFAULT '',
    message        text NOT NULL,
    detail         jsonb,
    created_at     timestamptz NOT NULL DEFAULT now(),
    requeued_at    timestamptz,
    requeued_by    text NOT NULL DEFAULT ''
);
CREATE INDEX dead_letters_open ON conduit.dead_letters (created_at) WHERE requeued_at IS NULL;

-- Deployment-wide token buckets (see internal/ratelimit).
CREATE TABLE conduit.rate_buckets (
    key             text PRIMARY KEY,
    capacity        double precision NOT NULL CHECK (capacity > 0),
    refill_per_sec  double precision NOT NULL CHECK (refill_per_sec > 0),
    tokens          double precision NOT NULL,
    factor          double precision NOT NULL DEFAULT 1 CHECK (factor > 0 AND factor <= 1),
    throttled_at    timestamptz,
    paused_until    timestamptz,
    updated_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE conduit.operations (
    id                uuid PRIMARY KEY,
    kind              text NOT NULL CHECK (kind IN ('reconcile', 'replay')),
    args              jsonb NOT NULL DEFAULT '{}',
    state             text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'running', 'done', 'failed')),
    requested_by      text NOT NULL,
    requested_at      timestamptz NOT NULL DEFAULT now(),
    lease_owner       text,
    lease_expires_at  timestamptz,
    fence             bigint NOT NULL DEFAULT 0,
    started_at        timestamptz,
    finished_at       timestamptz,
    result            jsonb,
    error             text NOT NULL DEFAULT ''
);
CREATE INDEX operations_pending ON conduit.operations (requested_at) WHERE state IN ('pending', 'running');

CREATE TABLE conduit.reconcile_runs (
    id                 uuid PRIMARY KEY,
    tenant_id          text NOT NULL,
    connection_id      text NOT NULL,
    object_type        text NOT NULL,
    state              text NOT NULL CHECK (state IN ('running', 'done', 'failed')),
    started_at         timestamptz NOT NULL DEFAULT now(),
    finished_at        timestamptz,
    scanned            bigint NOT NULL DEFAULT 0,
    in_sync            bigint NOT NULL DEFAULT 0,
    drifted            bigint NOT NULL DEFAULT 0,
    missing_in_source  bigint NOT NULL DEFAULT 0,
    unlinked           bigint NOT NULL DEFAULT 0,
    repaired           bigint NOT NULL DEFAULT 0,
    error              text NOT NULL DEFAULT ''
);
CREATE INDEX reconcile_runs_member ON conduit.reconcile_runs (connection_id, object_type, started_at DESC);

CREATE TABLE conduit.drift_items (
    run_id         uuid NOT NULL REFERENCES conduit.reconcile_runs (id) ON DELETE CASCADE,
    connection_id  text NOT NULL,
    object_type    text NOT NULL,
    external_id    text NOT NULL,
    entity_id      uuid,
    kind           text NOT NULL CHECK (kind IN ('field_drift', 'missing_in_source', 'unlinked')),
    paths          text[] NOT NULL DEFAULT '{}',
    repaired       boolean NOT NULL DEFAULT false,
    PRIMARY KEY (run_id, connection_id, object_type, external_id)
);

CREATE TABLE conduit.mapping_versions (
    tenant_id     text NOT NULL,
    pipeline      text NOT NULL,
    version       integer NOT NULL,
    digest        text NOT NULL,
    document      text NOT NULL,
    activated_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, pipeline, version)
);

CREATE TABLE conduit.audit_log (
    id      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    at      timestamptz NOT NULL DEFAULT now(),
    actor   text NOT NULL,
    action  text NOT NULL,
    target  text NOT NULL,
    detail  jsonb
);

CREATE TABLE conduit.nodes (
    id            text PRIMARY KEY,
    version       text NOT NULL,
    hostname      text NOT NULL,
    started_at    timestamptz NOT NULL,
    heartbeat_at  timestamptz NOT NULL
);
