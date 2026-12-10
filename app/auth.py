import hashlib
import re
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import Depends, Request, Security
from fastapi.security import APIKeyHeader

from app.exceptions import ApiError

API_KEY_PATTERN = re.compile(r"[a-zA-Z0-9_-]{43,128}")
api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


def hash_api_key(key: str) -> bytes:
    return hashlib.sha256(key.encode("ascii")).digest()


def unauthorized() -> ApiError:
    return ApiError(401, "unauthorized", "A valid API key is required", {"WWW-Authenticate": "ApiKey"})


async def api_key_digest(key: Annotated[str | None, Security(api_key_header)]) -> bytes:
    if key is None or not API_KEY_PATTERN.fullmatch(key):
        raise unauthorized()
    return hash_api_key(key)


KeyDigest = Annotated[bytes, Depends(api_key_digest)]


@asynccontextmanager
async def tenant_connection(request: Request, digest: bytes):
    async with request.app.state.pool.connection() as connection:
        result = await connection.execute(
            "SELECT public.authenticate_usage_key(%s) AS tenant_id", (digest,)
        )
        tenant_id = (await result.fetchone())["tenant_id"]
        if tenant_id is None:
            raise unauthorized()
        yield connection, tenant_id
