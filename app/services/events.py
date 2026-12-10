import base64
import binascii
import hashlib
import json
from datetime import UTC, datetime, timedelta
from uuid import UUID

from fastapi import Request

from app.auth import tenant_connection
from app.exceptions import ApiError
from app.repositories import events as repository
from app.schemas import EventInput, EventPage, EventType, Granularity, IngestionResult, UsageSummary


def time_range(start: datetime, end: datetime, maximum_days: int) -> tuple[datetime, datetime]:
    try:
        start, end = start.astimezone(UTC), end.astimezone(UTC)
    except (OverflowError, ValueError) as exc:
        raise ApiError(422, "invalid_range", "Range is outside the supported UTC timestamps") from exc
    if start >= end or end - start > timedelta(days=maximum_days):
        raise ApiError(422, "invalid_range", f"Require from < to and a range of at most {maximum_days} days")
    return start, end


def cursor_scope(tenant_id: int, start: datetime, end: datetime, event_type: EventType | None) -> str:
    scope = json.dumps([tenant_id, start.isoformat(), end.isoformat(), event_type])
    return hashlib.sha256(scope.encode()).hexdigest()


def encode_cursor(scope: str, timestamp: datetime, event_id: UUID) -> str:
    payload = json.dumps([1, scope, timestamp.isoformat(), str(event_id)], separators=(",", ":"))
    return base64.urlsafe_b64encode(payload.encode()).decode().rstrip("=")


def decode_cursor(cursor: str, scope: str, start: datetime, end: datetime) -> tuple[datetime, UUID]:
    try:
        decoded = base64.b64decode(cursor + "=" * (-len(cursor) % 4), altchars=b"-_", validate=True)
        version, cursor_scope_value, timestamp_value, uuid_value = json.loads(decoded)
        timestamp = datetime.fromisoformat(timestamp_value)
        event_id = UUID(uuid_value)
        if (
            version != 1 or cursor_scope_value != scope or timestamp.utcoffset() is None
            or not start <= timestamp < end or encode_cursor(scope, timestamp, event_id) != cursor
        ):
            raise ValueError
    except (ValueError, TypeError, AttributeError, OverflowError, binascii.Error, RecursionError) as exc:
        raise ApiError(422, "invalid_cursor", "Cursor is invalid for this event query") from exc
    return timestamp, event_id


async def ingest(request: Request, digest: bytes, events: list[EventInput]) -> IngestionResult:
    async with tenant_connection(request, digest) as (connection, tenant_id):
        inserted = await repository.insert_events(connection, tenant_id, events)
    return IngestionResult(received=len(events), inserted=inserted, duplicates=len(events) - inserted)


async def page(
    request: Request, digest: bytes, start: datetime, end: datetime,
    event_type: EventType | None, limit: int | None, cursor: str | None,
) -> EventPage:
    settings = request.app.state.settings
    start, end = time_range(start, end, settings.max_range_days)
    limit = limit if limit is not None else settings.default_page_size
    if limit > settings.max_page_size:
        raise ApiError(422, "invalid_limit", f"limit must be at most {settings.max_page_size}")
    async with tenant_connection(request, digest) as (connection, tenant_id):
        scope = cursor_scope(tenant_id, start, end, event_type)
        position = decode_cursor(cursor, scope, start, end) if cursor else None
        rows = await repository.list_events(connection, tenant_id, start, end, event_type, position, limit + 1)
    next_cursor = None
    if len(rows) > limit:
        rows = rows[:limit]
        next_cursor = encode_cursor(scope, rows[-1]["occurred_at"], rows[-1]["event_id"])
    return EventPage(events=rows, next_cursor=next_cursor)


async def summary(
    request: Request, digest: bytes, start: datetime, end: datetime,
    event_type: EventType | None, granularity: Granularity,
) -> UsageSummary:
    start, end = time_range(start, end, request.app.state.settings.max_range_days)
    async with tenant_connection(request, digest) as (connection, tenant_id):
        rows = await repository.summarize(connection, tenant_id, start, end, event_type, granularity)
    return UsageSummary(granularity=granularity, buckets=rows)
