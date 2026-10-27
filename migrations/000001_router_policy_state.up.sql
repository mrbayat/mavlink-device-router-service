CREATE TABLE router_policy_state (
    id smallint PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    revision bigint NOT NULL,
    snapshot jsonb NOT NULL,
    snapshot_hash varchar(64) NOT NULL,
    published_at timestamptz NOT NULL,
    applied_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL
);
