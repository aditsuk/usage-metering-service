from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from app.config import Settings


def create_pool(settings: Settings) -> AsyncConnectionPool:
    options = (
        f"-c statement_timeout={settings.db_statement_timeout_ms} "
        f"-c lock_timeout={settings.db_lock_timeout_ms} "
        "-c timezone=UTC -c synchronous_commit=on -c search_path=pg_catalog"
    )
    return AsyncConnectionPool(
        conninfo=settings.database_url.get_secret_value(),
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
