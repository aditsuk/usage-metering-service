import os
from pathlib import Path

import psycopg
from dotenv import load_dotenv
from psycopg import sql

ROOT = Path(__file__).resolve().parents[1]


def env(name: str) -> str:
    load_dotenv()
    if not (value := os.environ.get(name)):
        raise SystemExit(f"Set {name} in the environment or .env")
    return value


def scalar(connection, query, params=None):
    return connection.execute(query, params).fetchone()[0]


def provision_login(connection, role: str, password: str) -> None:
    if role in {"postgres", "usage_app"} or len(password) < 24:
        raise ValueError("Use a separate login and a password of at least 24 characters")
    with connection.transaction():
        connection.execute("SELECT pg_advisory_xact_lock(183420, 2)")
        existing = connection.execute(
            """
            SELECT rolcanlogin AND rolinherit AND NOT (rolsuper OR rolbypassrls OR rolcreatedb
                OR rolcreaterole OR rolreplication)
                AND NOT EXISTS (
                    SELECT FROM pg_auth_members m JOIN pg_roles parent ON parent.oid = m.roleid
                    WHERE m.member = r.oid AND parent.rolname <> 'usage_app'
                )
            FROM pg_roles r WHERE rolname = %s
            """,
            (role,),
        ).fetchone()
        if existing is not None and not existing[0]:
            raise ValueError("Configured application login has incompatible privileges")
        if existing is None:
            verifier = connection.pgconn.encrypt_password(
                password.encode(), role.encode(), b"scram-sha-256"
            ).decode()
            connection.execute(
                sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(sql.Identifier(role), sql.Literal(verifier))
            )
        connection.execute(sql.SQL("GRANT usage_app TO {}").format(sql.Identifier(role)))
        database = scalar(connection, "SELECT current_database()")
        connection.execute(
            sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(
                sql.Identifier(database), sql.Identifier(role)
            )
        )


def create_database(connection, database: str) -> None:
    connection.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database)))


def admin_connection():
    return psycopg.connect(env("ADMIN_DATABASE_URL"), autocommit=True)
