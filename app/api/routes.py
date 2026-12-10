from typing import Annotated

from fastapi import APIRouter, Query, Request
from pydantic import AwareDatetime

from app.auth import KeyDigest
from app.schemas import EventBatch, EventInput, EventPage, EventType, Granularity, IngestionResult, UsageSummary
from app.services import events

router = APIRouter()
FromTime = Annotated[AwareDatetime, Query(alias="from")]
ToTime = Annotated[AwareDatetime, Query(alias="to")]


@router.post("/v1/events", tags=["events"])
async def ingest_event(request: Request, digest: KeyDigest, event: EventInput) -> IngestionResult:
    return await events.ingest(request, digest, [event])


@router.post("/v1/events/batch", tags=["events"])
async def ingest_batch(request: Request, digest: KeyDigest, batch: EventBatch) -> IngestionResult:
    return await events.ingest(request, digest, batch.events)


@router.get("/v1/events", tags=["events"])
async def list_events(
    request: Request,
    digest: KeyDigest,
    start: FromTime,
    end: ToTime,
    event_type: EventType | None = None,
    limit: Annotated[int | None, Query(ge=1)] = None,
    cursor: Annotated[str | None, Query(min_length=1, max_length=256)] = None,
) -> EventPage:
    return await events.page(request, digest, start, end, event_type, limit, cursor)


@router.get("/v1/usage/summary", tags=["usage"])
async def usage_summary(
    request: Request,
    digest: KeyDigest,
    start: FromTime,
    end: ToTime,
    granularity: Granularity = Granularity.DAY,
    event_type: EventType | None = None,
) -> UsageSummary:
    return await events.summary(request, digest, start, end, event_type, granularity)


@router.get("/health/live", tags=["health"])
async def live() -> dict[str, str]:
    return {"status": "live"}


@router.get("/health/ready", tags=["health"])
async def ready(request: Request) -> dict[str, str]:
    async with request.app.state.pool.connection() as connection:
        await connection.execute("SELECT 1")
    return {"status": "ready"}
