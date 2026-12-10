from datetime import datetime
from uuid import UUID

from psycopg.types.json import Jsonb

from app.schemas import EventInput, EventType, Granularity


async def insert_events(connection, tenant_id: int, events: list[EventInput]) -> int:
    result = await connection.execute(
        """
        INSERT INTO public.usage_events
            (tenant_id, event_id, occurred_at, quantity, event_type, metadata)
        SELECT DISTINCT ON (event_id) %s, event_id, occurred_at, quantity, event_type, metadata
        FROM unnest(%s::uuid[], %s::timestamptz[], %s::bigint[], %s::smallint[], %s::jsonb[])
            WITH ORDINALITY AS batch(event_id, occurred_at, quantity, event_type, metadata, position)
        ORDER BY event_id, position
        ON CONFLICT (tenant_id, event_id) DO NOTHING
        """,
        (
            tenant_id,
            [event.event_id for event in events],
            [event.occurred_at for event in events],
            [event.quantity for event in events],
            [int(event.event_type) for event in events],
            [Jsonb(event.metadata) if event.metadata is not None else None for event in events],
        ),
    )
    return result.rowcount


async def list_events(
    connection, tenant_id: int, start: datetime, end: datetime,
    event_type: EventType | None, position: tuple[datetime, UUID] | None, limit: int,
):
    query = """
        SELECT event_id, occurred_at, ingested_at, quantity, event_type, metadata
        FROM public.usage_events
        WHERE tenant_id = %s AND occurred_at >= %s AND occurred_at < %s
    """
    parameters = [tenant_id, start, end]
    if event_type is not None:
        query += " AND event_type = %s"
        parameters.append(int(event_type))
    if position is not None:
        timestamp, event_id = position
        query += " AND occurred_at <= %s AND (occurred_at, event_id) < (%s, %s)"
        parameters.extend((timestamp, timestamp, event_id))
    query += " ORDER BY occurred_at DESC, event_id DESC LIMIT %s"
    parameters.append(limit)
    return await (await connection.execute(query, parameters)).fetchall()


async def summarize(
    connection, tenant_id: int, start: datetime, end: datetime,
    event_type: EventType | None, granularity: Granularity,
):
    query = """
        SELECT date_trunc(%s, occurred_at, 'UTC') AS bucket_start,
            count(*) AS event_count, sum(quantity) AS total_quantity
        FROM public.usage_events
        WHERE tenant_id = %s AND occurred_at >= %s AND occurred_at < %s
    """
    parameters = [granularity.value, tenant_id, start, end]
    if event_type is not None:
        query += " AND event_type = %s"
        parameters.append(int(event_type))
    query += " GROUP BY 1 ORDER BY 1"
    return await (await connection.execute(query, parameters)).fetchall()
