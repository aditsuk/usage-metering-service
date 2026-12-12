from typing import Annotated

from fastapi import APIRouter, Query, Request
from pydantic import AwareDatetime

from app.auth import TenantId
from app.database import DatabaseConnection
from app.schemas import EventBatch, EventInput, EventPage, EventType, Granularity, IngestionResult, UsageSummary
from app.services import events

router = APIRouter()
FromTime = Annotated[AwareDatetime, Query(alias="from")]
ToTime = Annotated[AwareDatetime, Query(alias="to")]


@router.post("/v1/events", tags=["events"])
async def ingest_event(tenant_id: TenantId, connection: DatabaseConnection, event: EventInput) -> IngestionResult:
    return await events.ingest(connection, tenant_id, [event])


@router.post("/v1/events/batch", tags=["events"])
async def ingest_batch(tenant_id: TenantId, connection: DatabaseConnection, batch: EventBatch) -> IngestionResult:
    return await events.ingest(connection, tenant_id, batch.events)


@router.get("/v1/events", tags=["events"])
async def list_events(
    request: Request,
    tenant_id: TenantId,
    connection: DatabaseConnection,
    start: FromTime,
    end: ToTime,
    event_type: EventType | None = None,
    limit: Annotated[int | None, Query(ge=1)] = None,
    cursor: Annotated[str | None, Query(min_length=1, max_length=256)] = None,
) -> EventPage:
    return await events.page(connection, tenant_id, request.app.state.settings, start, end, event_type, limit, cursor)


@router.get("/v1/usage/summary", tags=["usage"])
async def usage_summary(
    request: Request,
    tenant_id: TenantId,
    connection: DatabaseConnection,
    start: FromTime,
    end: ToTime,
    granularity: Granularity = Granularity.DAY,
    event_type: EventType | None = None,
) -> UsageSummary:
    return await events.summary(
        connection, tenant_id, start, end, event_type, granularity,
        request.app.state.settings.max_range_days,
    )


@router.get("/health/live", tags=["health"])
async def live() -> dict[str, str]:
    return {"status": "live"}


@router.get("/health/ready", tags=["health"])
async def ready(connection: DatabaseConnection) -> dict[str, str]:
    await connection.execute("SELECT 1")
    return {"status": "ready"}
