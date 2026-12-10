import asyncio
from uuid import UUID, uuid4

import psycopg
import pytest

START = "2026-01-01T00:00:00Z"
END = "2026-01-02T00:00:00Z"
RANGE = {"from": START, "to": END}


def event(**fields):
    return {
        "event_id": str(uuid4()), "occurred_at": START, "event_type": 1,
        "quantity": 3, **fields,
    }


async def test_single_ingestion(api, tenants):
    client, _ = api
    tenant = tenants()
    payload = event(metadata={"source": "gateway", "flags": [True, None]})
    response = await client.post("/v1/events", headers=tenant.headers, json=payload)
    assert response.status_code == 200
    assert response.json() == {"received": 1, "inserted": 1, "duplicates": 0}
    assert response.headers["X-Request-ID"]
    listed = await client.get("/v1/events", headers=tenant.headers, params=RANGE)
    assert listed.json()["events"][0].items() >= payload.items()
    assert listed.json()["events"][0]["ingested_at"].endswith("Z")


async def test_full_batch_and_first_write_wins(api, tenants):
    client, _ = api
    tenant = tenants()
    first = event()
    payload = {"events": [first, {**first, "quantity": 77}] + [event() for _ in range(498)]}
    response = await client.post("/v1/events/batch", headers=tenant.headers, json=payload)
    assert response.json() == {"received": 500, "inserted": 499, "duplicates": 1}
    response = await client.post("/v1/events/batch", headers=tenant.headers, json=payload)
    assert response.json() == {"received": 500, "inserted": 0, "duplicates": 500}
    response = await client.get("/v1/events", headers=tenant.headers, params={**RANGE, "limit": 500})
    assert next(row for row in response.json()["events"] if row["event_id"] == first["event_id"])["quantity"] == 3


async def test_concurrent_duplicate_ingestion(api, tenants):
    client, app = api
    tenant = tenants()
    await app.state.pool.resize(2, 4)
    await app.state.pool.wait()
    payload = event()
    results = await asyncio.gather(*(
        client.post("/v1/events", headers=tenant.headers, json=payload) for _ in range(12)
    ))
    assert {result.status_code for result in results} == {200}
    assert sum(result.json()["inserted"] for result in results) == 1
    assert sum(result.json()["duplicates"] for result in results) == 11


async def test_same_event_id_and_cross_tenant_access(api, tenants):
    client, _ = api
    first, second = tenants(), tenants()
    shared = event()
    for tenant, quantity in [(first, 11), (second, 22)]:
        response = await client.post("/v1/events", headers=tenant.headers, json={**shared, "quantity": quantity})
        assert response.json()["inserted"] == 1
    for tenant, quantity in [(first, 11), (second, 22)]:
        response = await client.get("/v1/events", headers=tenant.headers, params=RANGE)
        assert [row["quantity"] for row in response.json()["events"]] == [quantity]
        response = await client.get("/v1/usage/summary", headers=tenant.headers, params=RANGE)
        assert response.json()["buckets"] == [
            {"bucket_start": START, "event_count": 1, "total_quantity": quantity},
        ]
    invalid = await client.post("/v1/events", headers=first.headers, json=event(tenant_id=second.id))
    assert invalid.status_code == 422


@pytest.mark.parametrize("fields", [
    {"quantity": -1}, {"quantity": 2**63}, {"quantity": 1.0}, {"quantity": True},
    {"occurred_at": "2026-01-01T00:00:00"}, {"occurred_at": 100},
    {"event_type": 6}, {"event_type": True}, {"event_type": "1"},
    {"metadata": {"large": "é" * 4096}}, {"metadata": {"invalid": "\u0000"}},
    {"event_id": "not-a-uuid"},
])
async def test_invalid_event(api, tenants, fields):
    client, _ = api
    response = await client.post("/v1/events", headers=tenants().headers, json=event(**fields))
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"


async def test_batch_validation_and_body_limits(api, tenants):
    client, _ = api
    tenant = tenants()
    for events in ([], [event()] * 501, [event(), event(quantity=-1)]):
        response = await client.post("/v1/events/batch", headers=tenant.headers, json={"events": events})
        assert response.status_code == 422
    response = await client.get("/v1/events", headers=tenant.headers, params=RANGE)
    assert response.json()["events"] == []

    async def chunks():
        yield b"x" * 32768
        yield b"x" * 32769

    response = await client.post("/v1/events", headers=tenant.headers, content=chunks())
    assert response.status_code == 413
    response = await client.post(
        "/v1/events", headers={**tenant.headers, "Content-Type": "application/json"}, content=b"{",
    )
    assert response.status_code == 422


async def test_atomic_database_batch_rollback(api, tenants, admin):
    client, _ = api
    tenant = tenants()
    with admin.transaction():
        admin.execute(
            "ALTER TABLE public.usage_events ADD CONSTRAINT test_rollback CHECK (quantity <> 421) NOT VALID"
        )
    try:
        response = await client.post(
            "/v1/events/batch", headers=tenant.headers,
            json={"events": [event(event_id=str(UUID(int=1))), event(event_id=str(UUID(int=2)), quantity=421)]},
        )
        assert response.status_code == 500
        response = await client.get("/v1/events", headers=tenant.headers, params=RANGE)
        assert response.json()["events"] == []
    finally:
        admin.execute("ALTER TABLE public.usage_events DROP CONSTRAINT test_rollback")


async def test_unauthorized_and_health(api, tenants):
    client, _ = api
    for headers in ({}, {"X-API-Key": "k" * 43}, tenants(active=False).headers):
        for path in ("/v1/events", "/v1/usage/summary"):
            response = await client.get(path, headers=headers, params=RANGE)
            assert response.status_code == 401
            assert response.json()["error"]["code"] == "unauthorized"
        response = await client.post("/v1/events", headers=headers, json=event())
        assert response.status_code == 401
    for endpoint, status in [("live", "live"), ("ready", "ready")]:
        assert (await client.get(f"/health/{endpoint}")).json() == {"status": status}


def test_role_privileges_without_rls(database):
    with psycopg.connect(database[1], autocommit=True) as connection:
        privileges = connection.execute(
            """
            SELECT NOT (r.rolsuper OR r.rolbypassrls), c.relowner <> r.oid,
                c.relrowsecurity, c.relforcerowsecurity
            FROM pg_roles r, pg_class c WHERE r.rolname = current_user
              AND c.oid = 'public.usage_events'::regclass
            """
        ).fetchone()
        assert privileges == (True, True, False, False)
        for statement in [
            "SELECT * FROM public.usage_events_p0",
            "SELECT api_key_hash FROM public.tenants",
            "DELETE FROM public.usage_events",
        ]:
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                connection.execute(statement)


async def test_pooled_connection_tenant_isolation(api, tenants):
    client, _ = api
    first, second = tenants(), tenants()
    assert (await client.post("/v1/events", headers=first.headers, json=event())).status_code == 200
    assert (await client.get("/v1/events", headers=second.headers, params=RANGE)).json()["events"] == []
    assert (await client.get("/v1/usage/summary", headers=second.headers, params=RANGE)).json()["buckets"] == []
    assert len((await client.get("/v1/events", headers=first.headers, params=RANGE)).json()["events"]) == 1


async def test_summary_and_half_open_ranges(api, tenants):
    client, _ = api
    tenant = tenants()
    payload = [
        event(quantity=2**63 - 1),
        event(occurred_at="2026-01-01T05:35:00+05:30", quantity=2**63 - 1),
        event(occurred_at="2026-01-01T01:00:00Z", event_type=2, quantity=4),
        event(occurred_at="2025-12-31T23:59:59Z"),
        event(occurred_at=END),
    ]
    assert (await client.post("/v1/events/batch", headers=tenant.headers, json={"events": payload})).status_code == 200
    response = await client.get("/v1/usage/summary", headers=tenant.headers, params=RANGE)
    assert response.json() == {"granularity": "day", "buckets": [
        {"bucket_start": START, "event_count": 3, "total_quantity": 2 * (2**63 - 1) + 4},
    ]}
    response = await client.get(
        "/v1/usage/summary", headers=tenant.headers, params={**RANGE, "granularity": "hour", "event_type": 1},
    )
    assert response.json() == {"granularity": "hour", "buckets": [
        {"bucket_start": START, "event_count": 2, "total_quantity": 2 * (2**63 - 1)},
    ]}
    response = await client.get("/v1/events", headers=tenant.headers, params={**RANGE, "event_type": 2})
    assert [row["event_type"] for row in response.json()["events"]] == [2]
    for params in [{**RANGE, "to": START}, {**RANGE, "from": "2025-01-01T00:00:00Z"}]:
        response = await client.get("/v1/events", headers=tenant.headers, params=params)
        assert response.status_code == 422


async def test_cursor_with_tied_timestamps(api, tenants):
    client, _ = api
    first, second = tenants(), tenants()
    ids = [str(UUID(int=n)) for n in [1, 5, 2, 4, 3]]
    response = await client.post(
        "/v1/events/batch", headers=first.headers, json={"events": [event(event_id=value) for value in ids]},
    )
    assert response.json()["inserted"] == len(ids)
    params = {**RANGE, "limit": 2}
    page = await client.get("/v1/events", headers=first.headers, params=params)
    first_cursor = page.json()["next_cursor"]
    seen = []
    while True:
        payload = page.json()
        seen.extend(row["event_id"] for row in payload["events"])
        if payload["next_cursor"] is None:
            break
        page = await client.get(
            "/v1/events", headers=first.headers, params={**params, "cursor": payload["next_cursor"]},
        )
    assert seen == sorted(ids, reverse=True)
    for tenant, filters, cursor in [
        (second, params, first_cursor), (first, {**params, "event_type": 1}, first_cursor),
        (first, params, "invalid!"), (first, params, "a" * 256),
    ]:
        invalid = await client.get("/v1/events", headers=tenant.headers, params={**filters, "cursor": cursor})
        assert invalid.status_code == 422


async def test_database_contention_and_recovery(api, admin, tenants):
    client, app = api
    tenant = tenants()
    async with app.state.pool.connection():
        response = await client.get("/health/ready")
        assert response.status_code == 503
        assert response.headers["Retry-After"] == "1"

    with admin.transaction():
        admin.execute("LOCK TABLE public.usage_events IN ACCESS EXCLUSIVE MODE")
        response = await client.post("/v1/events", headers=tenant.headers, json=event())
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "database_unavailable"
    assert (await client.post("/v1/events", headers=tenant.headers, json=event())).status_code == 200
    await app.state.pool.close()
    assert (await client.get("/health/ready")).status_code == 503
    assert (await client.get("/health/live")).status_code == 200
