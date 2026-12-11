-- Operations database of the agency-onboarding example.
--
-- Conduit reads this table through logical replication (publication
-- conduit_ops) and writes to it with INSERT and UPDATE. The server must run
-- with wal_level = logical.

CREATE TABLE IF NOT EXISTS public.clients (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- Conduit's entity id. The unique index is what makes a retried create
    -- idempotent; it must not be partial or deferrable.
    conduit_id   uuid UNIQUE,
    name         text NOT NULL,
    domain       text,
    stage        text CHECK (stage IN ('lead', 'customer', 'churned')),
    balance      numeric(14, 2),
    onboarded_at timestamptz
);

CREATE INDEX IF NOT EXISTS clients_domain_idx ON public.clients (lower(domain));

-- Publications are created by the table owner. Skipped when it exists.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'conduit_ops') THEN
        CREATE PUBLICATION conduit_ops FOR TABLE public.clients;
    END IF;
END
$$;

-- The role in `OPS_DATABASE_URL` needs LOGIN, REPLICATION and these grants.
-- Run once as an administrator, with a password from your secret store:
--
--   CREATE ROLE conduit_ops LOGIN REPLICATION PASSWORD '<password>';
--   GRANT SELECT, INSERT, UPDATE, DELETE ON public.clients TO conduit_ops;
