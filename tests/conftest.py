import os
import secrets
from contextlib import contextmanager
from dataclasses import dataclass
from uuid import uuid4

import httpx
import psycopg
import pytest
from dotenv import load_dotenv
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from app.auth import hash_api_key
from app.config import Settings
from app.main import create_app
from scripts.migrate import migrate


@dataclass
class Tenant:
    id: int
    key: str

    @property
    def headers(self):
        return {"X-API-Key": self.key}


@pytest.fixture(scope="session")
def temporary_database():
    load_dotenv()
    management_url = os.environ.get("TEST_ADMIN_DATABASE_URL")
    if not management_url or conninfo_to_dict(management_url).get("dbname") != "postgres":
        pytest.fail("Set TEST_ADMIN_DATABASE_URL to the maintenance database named postgres")

    @contextmanager
    def create():
        name = f"metering_test_{uuid4().hex}"
        with psycopg.connect(management_url, autocommit=True) as cluster:
            cluster.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
            try:
                yield make_conninfo(management_url, dbname=name)
            finally:
                cluster.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))

    return create


@pytest.fixture(scope="session")
def database(temporary_database):
    with temporary_database() as url:
        with psycopg.connect(url, autocommit=True) as connection:
            migrate(connection)
        yield url


@pytest.fixture
def admin(database):
    with psycopg.connect(database, autocommit=True) as connection:
        yield connection


@pytest.fixture
def tenants(admin):
    def create_tenant(active=True):
        key = secrets.token_urlsafe(32)
        tenant_id = admin.execute(
            "INSERT INTO public.tenants (name, api_key_hash, is_active) VALUES (%s, %s, %s) RETURNING id",
            ("Integration test", hash_api_key(key), active),
        ).fetchone()[0]
        return Tenant(tenant_id, key)
    return create_tenant


@pytest.fixture
async def api(database):
    app = create_app(Settings(
        database_url=database,
        db_pool_min_size=1,
        db_pool_max_size=1,
        db_acquire_timeout_seconds=0.1,
        db_statement_timeout_ms=250,
        db_lock_timeout_ms=100,
        max_request_bytes=65536,
    ))
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            yield client, app
