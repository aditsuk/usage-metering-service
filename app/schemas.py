import json
from datetime import UTC, datetime
from enum import IntEnum, StrEnum
from typing import Annotated, Any
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator

MAX_BATCH_SIZE = 500
MAX_METADATA_BYTES = 8192


class EventType(IntEnum):
    API_REQUEST = 1
    COMPUTE_SECONDS = 2
    STORAGE_BYTES = 3
    DATA_EGRESS_BYTES = 4
    JOB_RUN = 5


class Granularity(StrEnum):
    HOUR = "hour"
    DAY = "day"


class EventInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: UUID
    occurred_at: AwareDatetime
    event_type: EventType
    quantity: Annotated[int, Field(strict=True, ge=0, le=2**63 - 1)]
    metadata: dict[str, Any] | None = None

    @field_validator("event_type", mode="before")
    @classmethod
    def numeric_event_type(cls, value):
        if not isinstance(value, int) or isinstance(value, bool):
            raise ValueError("event type must be an integer")
        return value

    @field_validator("occurred_at", mode="before")
    @classmethod
    def timestamp_string(cls, value):
        if not isinstance(value, (str, datetime)) or isinstance(value, str) and "T" not in value:
            raise ValueError("expected an ISO 8601 timestamp with a timezone")
        return value

    @field_validator("occurred_at")
    @classmethod
    def normalize_timestamp(cls, value: datetime) -> datetime:
        try:
            return value.astimezone(UTC)
        except (OverflowError, ValueError) as exc:
            raise ValueError("timestamp is outside the supported UTC range") from exc

    @field_validator("metadata")
    @classmethod
    def validate_metadata(cls, value):
        if value is None:
            return value
        try:
            encoded = json.dumps(value, separators=(",", ":"), allow_nan=False, ensure_ascii=False)
            if len(encoded.encode("utf-8")) > MAX_METADATA_BYTES:
                raise ValueError("metadata exceeds 8192 UTF-8 bytes")
            # JSONB cannot represent U+0000, including in nested object keys.
            pending = [value]
            while pending:
                item = pending.pop()
                if isinstance(item, dict):
                    pending.extend(item.keys())
                    pending.extend(item.values())
                elif isinstance(item, list):
                    pending.extend(item)
                elif isinstance(item, str) and "\x00" in item:
                    raise ValueError("metadata contains U+0000")
        except (UnicodeError, RecursionError) as exc:
            raise ValueError("metadata must be valid UTF-8 JSON") from exc
        return value


class EventBatch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    events: Annotated[list[EventInput], Field(min_length=1, max_length=MAX_BATCH_SIZE)]


class IngestionResult(BaseModel):
    received: int
    inserted: int
    duplicates: int


class EventRecord(BaseModel):
    event_id: UUID
    occurred_at: AwareDatetime
    ingested_at: AwareDatetime
    event_type: EventType
    quantity: int
    metadata: Any


class EventPage(BaseModel):
    events: list[EventRecord]
    next_cursor: str | None


class UsageBucket(BaseModel):
    bucket_start: AwareDatetime
    event_count: int
    total_quantity: int


class UsageSummary(BaseModel):
    granularity: Granularity
    buckets: list[UsageBucket]
