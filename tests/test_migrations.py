from uuid import uuid4

import psycopg

from app.auth import hash_api_key
from scripts.migrate import BASELINE, MIGRATIONS, migrate


def test_migrate_adopts_existing_schema_and_preserves_data(temporary_database):
    with temporary_database() as url, psycopg.connect(url, autocommit=True) as connection:
        connection.execute((MIGRATIONS / BASELINE).read_text())
        tenant_id = connection.execute(
            "INSERT INTO public.tenants (name, api_key_hash) VALUES (%s, %s) RETURNING id",
            ("Existing tenant", hash_api_key("existing-key")),
        ).fetchone()[0]
        event_id = uuid4()
        connection.execute(
            "INSERT INTO public.usage_events (tenant_id, event_id, occurred_at, quantity, event_type) "
            "VALUES (%s, %s, now(), 8, 1)",
            (tenant_id, event_id),
        )
        connection.execute(
            """
            CREATE TABLE public.metering_schema_migrations (
                filename text PRIMARY KEY, checksum text NOT NULL,
                applied_at timestamptz NOT NULL DEFAULT now()
            );
            INSERT INTO public.metering_schema_migrations (filename, checksum)
                VALUES ('004_application_auth_access.sql', 'historical-checksum');
            """
        )

        access_sql = "SELECT datacl FROM pg_database WHERE datname = current_database()"
        schema_sql = """
            SELECT c.oid, c.relname, c.relacl
            FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'public' AND c.relname ~ '^(tenants|usage_events|idx_usage_events)'
            ORDER BY c.oid
        """
        access_before = connection.execute(access_sql).fetchone()
        schema_before = connection.execute(schema_sql).fetchall()

        migrate(connection)
        migrate(connection)

        assert connection.execute(access_sql).fetchone() == access_before
        assert connection.execute(schema_sql).fetchall() == schema_before
        assert connection.execute(
            "SELECT event_id, quantity FROM public.usage_events WHERE tenant_id = %s", (tenant_id,)
        ).fetchall() == [(event_id, 8)]
        assert connection.execute(
            "SELECT name FROM public.tenants WHERE id = %s", (tenant_id,)
        ).fetchone() == ("Existing tenant",)
        assert connection.execute(
            "SELECT checksum FROM public.metering_schema_migrations "
            "WHERE filename = '004_application_auth_access.sql'"
        ).fetchone() == ("historical-checksum",)
        assert connection.execute(
            "SELECT count(*) FROM public.metering_schema_migrations WHERE filename = %s", (BASELINE,)
        ).fetchone() == (1,)
        assert connection.execute(
            "SELECT count(*) FROM pg_constraint "
            "WHERE conrelid = 'public.usage_events'::regclass AND contype = 'f'"
        ).fetchone() == (1,)
