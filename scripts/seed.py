import argparse
from datetime import date

import psycopg

from app.config import Settings

TENANT_COUNT = 10_000
TENANT_PREFIX = "usage-metering-local-seed-v1-"

# Each ten-row group assigns three events to enterprise, four to medium, and three to small.
INSERT_EVENTS = """
    WITH samples AS MATERIALIZED (
        SELECT n, md5(%s || ':' || n::text) AS digest,
            CASE
                WHEN n %% 10 < 3 THEN 1 + (n / 10 * 3 + n %% 10) %% 10
                WHEN n %% 10 < 7 THEN 11 + (n / 10 * 4 + n %% 10 - 3) %% 990
                ELSE 1001 + (n / 10 * 3 + n %% 10 - 7) %% 9000
            END AS tenant_slot
        FROM generate_series(%s::bigint, %s::bigint) AS series(n)
    ), event_values AS (
        SELECT (%s::bigint[])[tenant_slot] AS tenant_id,
            digest::uuid AS event_id,
            ('x' || substr(digest, 1, 8))::bit(32)::bigint AS clock,
            ('x' || substr(digest, 9, 8))::bit(32)::bigint AS units,
            ('x' || substr(digest, 17, 8))::bit(32)::bigint AS arrival,
            ('x' || substr(digest, 25, 8))::bit(32)::bigint %% 100 AS kind
        FROM samples
    ), timed_events AS (
        SELECT *,
            (%s::date - 90 + (clock %% 90)::int) +
            CASE WHEN (clock / 90) %% 10 < 8
                THEN interval '8 hours' + ((clock / 900) %% 36000) * interval '1 second'
                ELSE ((clock / 900) %% 86400) * interval '1 second'
            END AS occurred_at
        FROM event_values
    )
    INSERT INTO public.usage_events (tenant_id, event_id, occurred_at, ingested_at, quantity, event_type, metadata)
    SELECT tenant_id, event_id, occurred_at,
        occurred_at + CASE WHEN arrival %% 20 = 0
            THEN interval '1 hour' + (arrival %% 82800) * interval '1 second'
            ELSE (arrival %% 20) * interval '1 second'
        END,
        CASE
            WHEN kind < 50 THEN 1 + units %% 10
            WHEN kind < 75 THEN 1 + units %% 7200
            WHEN kind < 97 THEN 1024 * (1 + units %% 1048576)
            ELSE 1 + units %% 5
        END,
        CASE
            WHEN kind < 50 THEN 1 WHEN kind < 75 THEN 2 WHEN kind < 90 THEN 3
            WHEN kind < 97 THEN 4 ELSE 5
        END,
        CASE WHEN units %% 10 < 3
            THEN jsonb_build_object('source', 'local-seed', 'region', (ARRAY['us', 'eu', 'apac'])[1 + units %% 3])
        END
    FROM timed_events
    ON CONFLICT (tenant_id, event_id) DO NOTHING
"""


def seed_tenants(connection) -> list[int]:
    with connection.transaction():
        connection.execute(
            """
            INSERT INTO public.tenants (name, api_key_hash)
            SELECT %s || slot, sha256(convert_to(gen_random_uuid()::text || gen_random_uuid()::text, 'UTF8'))
            FROM generate_series(1, %s) AS seed(slot)
            WHERE NOT EXISTS (SELECT FROM public.tenants WHERE name = %s || slot)
            """,
            (TENANT_PREFIX, TENANT_COUNT, TENANT_PREFIX),
        )
        rows = connection.execute(
            """
            SELECT tenant.id
            FROM generate_series(1, %s) AS seed(slot)
            JOIN public.tenants AS tenant ON tenant.name = %s || slot
            ORDER BY slot
            """,
            (TENANT_COUNT, TENANT_PREFIX),
        ).fetchall()
        if len(rows) != TENANT_COUNT:
            raise SystemExit("Duplicate tenant names in the local seed namespace")
    return [row[0] for row in rows]


def main():
    parser = argparse.ArgumentParser(description="Add deterministic local usage events to DATABASE_URL")
    parser.add_argument("--events", type=int, default=1_000_000, help="target event count for this seed and anchor")
    parser.add_argument("--batch-size", type=int, default=50_000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--anchor", type=date.fromisoformat, default=date(2026, 1, 1), help="exclusive end date in UTC")
    args = parser.parse_args()
    if not 0 < args.events < 2**63 or not 0 < args.batch_size <= 500_000:
        parser.error("events must be a positive BIGINT and batch size must be between 1 and 500000")

    dsn = Settings().database_url.get_secret_value()
    stream = f"usage-metering-v1:{args.seed}:{args.anchor.isoformat()}"
    inserted = 0
    with psycopg.connect(dsn, autocommit=True, options="-c timezone=UTC -c synchronous_commit=on") as connection:
        if not connection.execute("SELECT pg_try_advisory_lock(183420, 3)").fetchone()[0]:
            raise SystemExit("Another local seed process is already running on this database")
        tenant_ids = seed_tenants(connection)
        for start in range(0, args.events, args.batch_size):
            end = min(start + args.batch_size, args.events)
            result = connection.execute(INSERT_EVENTS, (stream, start, end - 1, tenant_ids, args.anchor))
            inserted += result.rowcount
            print(f"Processed {end:,}/{args.events:,} events ({inserted:,} inserted)", flush=True)
        connection.execute("ANALYZE public.usage_events")


if __name__ == "__main__":
    main()
