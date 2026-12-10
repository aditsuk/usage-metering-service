import argparse
import hashlib

import psycopg
from psycopg.conninfo import conninfo_to_dict

from scripts.db import ROOT, admin_connection, env, provision_login, scalar

BASELINE = "001.sql"


def check_existing_baseline(connection) -> None:
    definitions = connection.execute(
        """
        SELECT pg_get_partkeydef('public.usage_events'::regclass),
            (SELECT count(*) FROM pg_partition_tree('public.usage_events') WHERE isleaf),
            ARRAY(SELECT pg_get_indexdef(indexrelid) FROM pg_index
                  WHERE indrelid = 'public.usage_events'::regclass ORDER BY 1),
            ARRAY(SELECT pg_get_constraintdef(oid) FROM pg_constraint
                  WHERE conrelid = 'public.usage_events'::regclass ORDER BY 1),
            ARRAY(SELECT attname::text || ':' || format_type(atttypid, atttypmod)
                  FROM pg_attribute WHERE attrelid = 'public.usage_events'::regclass
                    AND attnum > 0 AND NOT attisdropped ORDER BY attnum)
        """
    ).fetchone()
    partition_key, leaves, indexes, constraints, columns = definitions
    if (
        partition_key != "HASH (tenant_id)" or leaves != 16
        or indexes != [
            "CREATE INDEX idx_usage_events_tenant_time ON ONLY public.usage_events USING btree (tenant_id, occurred_at DESC)",
            "CREATE UNIQUE INDEX usage_events_pkey ON ONLY public.usage_events USING btree (tenant_id, event_id)",
        ]
        or not any(value.startswith("FOREIGN KEY (tenant_id) REFERENCES tenants(id)") for value in constraints)
        or columns != [
            "tenant_id:bigint", "event_id:uuid", "occurred_at:timestamp with time zone",
            "ingested_at:timestamp with time zone", "quantity:bigint", "event_type:smallint", "metadata:jsonb",
        ]
    ):
        raise RuntimeError("Existing usage_events schema does not match migration 001. Inspect before migrating.")


def migrate(connection) -> None:
    with connection.transaction():
        # Serialize schema changes within this database.
        connection.execute("SELECT pg_advisory_xact_lock(183420, 1)")
        connection.execute("SET LOCAL search_path = public, pg_catalog")
        connection.execute("SET LOCAL lock_timeout = '5s'")
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS public.metering_schema_migrations (
                filename text PRIMARY KEY, checksum text NOT NULL, applied_at timestamptz NOT NULL DEFAULT now()
            )
            """
        )
        applied = dict(connection.execute(
            "SELECT filename, checksum FROM public.metering_schema_migrations"
        ).fetchall())
        for path in sorted((ROOT / "migrations").glob("*.sql")):
            source = path.read_text()
            checksum = hashlib.sha256(path.read_bytes()).hexdigest()
            if path.name in applied:
                if applied[path.name] != checksum:
                    raise RuntimeError(f"Applied migration has changed: {path.name}")
                continue
            if path.name == BASELINE:
                objects = connection.execute(
                    "SELECT to_regclass('public.tenants'), to_regclass('public.usage_events')"
                ).fetchone()
                if any(objects):
                    if not all(objects):
                        raise RuntimeError("Existing schema is missing part of migration 001")
                    check_existing_baseline(connection)
                    print(f"Adopting existing {path.name}", flush=True)
                else:
                    # Preserve the original standalone migration while using the runner's transaction.
                    connection.execute(source.strip().removeprefix("BEGIN;").removesuffix("COMMIT;"))
            else:
                connection.execute(source)
            connection.execute(
                "INSERT INTO public.metering_schema_migrations (filename, checksum) VALUES (%s, %s)",
                (path.name, checksum),
            )
            print(f"Applied {path.name}", flush=True)


def main():
    parser = argparse.ArgumentParser(description="Migrate the configured PostgreSQL database")
    parser.add_argument("--provision", action="store_true", help="also provision the login in DATABASE_URL")
    args = parser.parse_args()
    with admin_connection() as connection:
        migrate(connection)
        if args.provision:
            url = env("DATABASE_URL")
            login = conninfo_to_dict(url)
            if login.get("dbname") != scalar(connection, "SELECT current_database()"):
                raise SystemExit("DATABASE_URL and ADMIN_DATABASE_URL must target the same database")
            provision_login(connection, login["user"], login["password"])
            with psycopg.connect(url, connect_timeout=5) as application_connection:
                if not scalar(application_connection, "SELECT pg_has_role(current_user, 'usage_app', 'USAGE')"):
                    raise SystemExit("DATABASE_URL did not connect as an application role")


if __name__ == "__main__":
    main()
