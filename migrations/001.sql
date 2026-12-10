BEGIN;

CREATE TABLE tenants (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name TEXT NOT NULL,
    api_key_hash BYTEA UNIQUE NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE usage_events (
    tenant_id BIGINT NOT NULL REFERENCES tenants(id),
    event_id UUID NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    quantity BIGINT NOT NULL CHECK (quantity >= 0),
    event_type SMALLINT NOT NULL CHECK (event_type BETWEEN 1 AND 5),
    metadata JSONB,
    PRIMARY KEY (tenant_id, event_id)
) PARTITION BY HASH (tenant_id);

DO $$
BEGIN
    FOR i IN 0..15 LOOP
        EXECUTE format(
            'CREATE TABLE usage_events_p%s PARTITION OF usage_events
             FOR VALUES WITH (MODULUS 16, REMAINDER %s)', i, i
        );
    END LOOP;
END $$;

-- Secondary index: tenant and occurrence time only.
CREATE INDEX idx_usage_events_tenant_time
    ON usage_events (tenant_id, occurred_at DESC);

COMMIT;