import time
from contextlib import asynccontextmanager
from uuid import uuid4

from fastapi import FastAPI

from app.api.routes import router
from app.config import Settings
from app.database import create_pool, request_timings
from app.exceptions import configure_logging, error_response, install_error_handlers, logger


class RequestMiddleware:
    def __init__(self, app, max_bytes: int, benchmark_timings: bool = False):
        self.app = app
        self.max_bytes = max_bytes
        self.benchmark_timings = benchmark_timings

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        started = time.monotonic()
        request_id = uuid4().hex
        status = 500
        response_started = False
        timings = {} if self.benchmark_timings else None
        token = request_timings.set(timings) if timings is not None else None

        async def send_with_id(message):
            nonlocal status, response_started
            if message["type"] == "http.response.start":
                status = message["status"]
                response_started = True
                message["headers"].append((b"x-request-id", request_id.encode()))
                if timings is not None:
                    fields = [f"app;dur={(time.monotonic() - started) * 1000:.3f}"]
                    fields.extend(f"{name};dur={value:.3f}" for name, value in timings.items() if name != "pool_busy")
                    if "pool_busy" in timings:
                        fields.append(f'pool_busy;desc="{timings["pool_busy"]:.4f}"')
                    message["headers"].append((b"server-timing", ", ".join(fields).encode()))
            await send(message)

        try:
            if scope["method"] == "POST" and scope["path"] in ("/v1/events", "/v1/events/batch"):
                await self.read_bounded_body(scope, receive, send_with_id)
            else:
                await self.app(scope, receive, send_with_id)
        except Exception as exc:
            logger.error(
                "unhandled_request_error",
                extra={"fields": {"request_id": request_id, "exception": type(exc).__name__}},
            )
            if response_started:
                raise
            response = error_response(500, "internal_error", "Internal server error")
            await response(scope, receive, send_with_id)
        finally:
            if token is not None:
                request_timings.reset(token)
            logger.info(
                "request",
                extra={"fields": {
                    "request_id": request_id, "method": scope["method"],
                    "route": getattr(scope.get("route"), "path", None), "status": status,
                    "duration_ms": round((time.monotonic() - started) * 1000, 2),
                }},
            )

    async def read_bounded_body(self, scope, receive, send):
        body = bytearray()
        too_large = error_response(413, "request_too_large", "Request body exceeds the configured limit")
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            chunk = message.get("body", b"")
            if len(body) + len(chunk) > self.max_bytes:
                await too_large(scope, receive, send)
                return
            body.extend(chunk)
            if not message.get("more_body", False):
                break

        payload = bytes(body)

        async def replay():
            nonlocal payload
            if payload is None:
                return await receive()
            message = {"type": "http.request", "body": payload, "more_body": False}
            payload = None
            return message

        await self.app(scope, replay, send)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()
    configure_logging()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        pool = create_pool(settings)
        app.state.pool = pool
        try:
            await pool.open(wait=True, timeout=settings.db_startup_timeout_seconds)
            yield
        finally:
            await pool.close()

    app = FastAPI(title="Usage Metering Service", version="1.0", lifespan=lifespan)
    app.state.settings = settings
    app.add_middleware(RequestMiddleware, max_bytes=settings.max_request_bytes, benchmark_timings=settings.benchmark_timings)
    install_error_handlers(app)
    app.include_router(router)
    return app
