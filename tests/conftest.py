import os
import secrets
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
from scripts.db import create_database, provision_login
from scripts.migrate import migrate


@dataclass
class Tenant:
    id: int
    key: str

    @property
    def headers(self):
        return {"X-API-Key": self.key}


@pytest.fixture(scope="session")
def database():
    load_dotenv()
    management_url = os.environ.get("TEST_ADMIN_DATABASE_URL")
    if not management_url or conninfo_to_dict(management_url).get("dbname") != "postgres":
        pytest.fail("Set TEST_ADMIN_DATABASE_URL to the maintenance database named postgres")

    suffix = uuid4().hex
    name = f"metering_test_{suffix}"
    role = f"meter_test_{suffix}"
    password = secrets.token_urlsafe(32)
    admin_url = make_conninfo(management_url, dbname=name)
    app_url = make_conninfo(admin_url, user=role, password=password)
    with psycopg.connect(management_url, autocommit=True) as cluster:
        create_database(cluster, name)
        try:
            with psycopg.connect(admin_url, autocommit=True) as admin:
                migrate(admin)
                provision_login(admin, role, password)
            yield admin_url, app_url
        finally:
            cluster.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
            cluster.execute(sql.SQL("DROP ROLE IF EXISTS {}").format(sql.Identifier(role)))


@pytest.fixture
def admin(database):
    with psycopg.connect(database[0], autocommit=True) as connection:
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
        database_url=database[1],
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
