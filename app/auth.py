import hashlib
import re
from hmac import compare_digest
from typing import Annotated

from fastapi import Depends, Security
from fastapi.security import APIKeyHeader

from app.database import DatabaseConnection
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


async def authenticate_tenant(digest: KeyDigest, connection: DatabaseConnection) -> int:
    result = await connection.execute(
        "SELECT id, api_key_hash, is_active FROM public.tenants WHERE api_key_hash = %s",
        (digest,),
    )
    credentials = await result.fetchone()
    if (
        credentials is None
        or not compare_digest(digest, credentials["api_key_hash"])
        or not credentials["is_active"]
    ):
        raise unauthorized()
    return credentials["id"]


TenantId = Annotated[int, Depends(authenticate_tenant)]
