from collections.abc import AsyncIterator
from contextvars import ContextVar
from time import perf_counter
from typing import Annotated

from fastapi import Depends, Request
from psycopg import AsyncConnection
from psycopg.rows import DictRow, dict_row
from psycopg_pool import AsyncConnectionPool

from app.config import Settings


request_timings: ContextVar[dict[str, float] | None] = ContextVar("request_timings", default=None)


class TimedConnection(AsyncConnection):
    async def execute(self, *args, **kwargs):
        timings = request_timings.get()
        if timings is None:
            return await super().execute(*args, **kwargs)
        started = perf_counter()
        try:
            return await super().execute(*args, **kwargs)
        finally:
            timings["db_roundtrip"] = timings.get("db_roundtrip", 0) + (perf_counter() - started) * 1000


def create_pool(settings: Settings) -> AsyncConnectionPool:
    options = (
        f"-c statement_timeout={settings.db_statement_timeout_ms} "
        f"-c lock_timeout={settings.db_lock_timeout_ms} "
        "-c timezone=UTC -c synchronous_commit=on -c search_path=pg_catalog"
    )
    return AsyncConnectionPool(
        conninfo=settings.database_url.get_secret_value(),
        connection_class=TimedConnection if settings.benchmark_timings else AsyncConnection,
        kwargs={
            "autocommit": True,
            "row_factory": dict_row,
            "connect_timeout": settings.db_connect_timeout_seconds,
            "application_name": "usage-metering-api",
            "options": options,
        },
        min_size=settings.db_pool_min_size,
        max_size=settings.db_pool_max_size,
        max_waiting=settings.db_pool_max_waiting,
        timeout=settings.db_acquire_timeout_seconds,
        open=False,
    )


async def get_connection(request: Request) -> AsyncIterator[AsyncConnection[DictRow]]:
    pool = request.app.state.pool
    timings = request_timings.get()
    if timings is None:
        async with pool.connection() as connection:
            yield connection
        return

    started = perf_counter()
    try:
        async with pool.connection() as connection:
            timings["pool_acquire"] = (perf_counter() - started) * 1000
            stats = pool.get_stats()
            timings["pool_busy"] = (stats["pool_size"] - stats["pool_available"]) / stats["pool_max"]
            yield connection
    finally:
        timings.setdefault("pool_acquire", (perf_counter() - started) * 1000)


DatabaseConnection = Annotated[AsyncConnection[DictRow], Depends(get_connection, scope="function")]
