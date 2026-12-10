import json
import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from psycopg import Error as DatabaseError, OperationalError
from psycopg_pool import PoolClosed, PoolTimeout, TooManyRequests
from starlette.exceptions import HTTPException
from starlette.responses import JSONResponse

logger = logging.getLogger("metering")


class JsonLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "message": record.getMessage(),
            **getattr(record, "fields", {}),
        }
        return json.dumps(payload)


def configure_logging() -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonLogFormatter())
    logger.handlers[:] = [handler]
    logger.setLevel(logging.INFO)
    logger.propagate = False


@dataclass
class ApiError(Exception):
    status: int
    code: str
    message: str
    headers: dict[str, str] = field(default_factory=dict)


def error_response(status, code, message, *, headers=None, details=None):
    error = {"code": code, "message": message}
    if details is not None:
        error["details"] = details
    return JSONResponse({"error": error}, status_code=status, headers=headers)


def install_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(ApiError)
    async def api_error(_request: Request, exc: ApiError):
        return error_response(exc.status, exc.code, exc.message, headers=exc.headers)

    @app.exception_handler(RequestValidationError)
    async def validation_error(_request: Request, exc: RequestValidationError):
        details = [
            {"field": ".".join(map(str, error["loc"])), "type": error["type"]}
            for error in exc.errors()[:50]
        ]
        return error_response(422, "validation_error", "Request validation failed", details=details)

    @app.exception_handler(HTTPException)
    async def http_error(_request: Request, exc: HTTPException):
        return error_response(exc.status_code, "http_error", exc.detail, headers=exc.headers)

    async def database_error(_request: Request, exc: Exception):
        sqlstate = getattr(exc, "sqlstate", None)
        transient = (
            isinstance(exc, (PoolTimeout, TooManyRequests, PoolClosed, OperationalError))
            or (sqlstate or "").startswith("08")
            or sqlstate in {"40001", "40P01", "53300", "55P03", "57014", "57P01", "57P02", "57P03"}
        )
        logger.log(
            logging.WARNING if transient else logging.ERROR,
            "database_error",
            extra={"fields": {"sqlstate": sqlstate, "exception": type(exc).__name__}},
        )
        if transient:
            return error_response(
                503, "database_unavailable", "Database temporarily unavailable",
                headers={"Retry-After": "1"},
            )
        return error_response(500, "internal_error", "Internal server error")

    for exception in (DatabaseError, PoolTimeout, TooManyRequests, PoolClosed):
        app.add_exception_handler(exception, database_error)
