from typing import Self

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: SecretStr
    db_pool_min_size: int = Field(default=2, ge=0, le=32)
    db_pool_max_size: int = Field(default=8, ge=1, le=64)
    db_pool_max_waiting: int = Field(default=32, ge=1, le=1024)
    db_acquire_timeout_seconds: float = Field(default=0.5, gt=0, le=60)
    db_connect_timeout_seconds: int = Field(default=3, ge=2, le=60)
    db_startup_timeout_seconds: float = Field(default=10, gt=0, le=120)
    db_statement_timeout_ms: int = Field(default=5000, ge=1, le=120000)
    db_lock_timeout_ms: int = Field(default=2000, ge=1, le=120000)
    max_request_bytes: int = Field(default=2 * 1024 * 1024, ge=1024, le=16 * 1024 * 1024)
    max_page_size: int = Field(default=500, ge=1, le=1000)
    default_page_size: int = Field(default=100, ge=1, le=1000)
    max_range_days: int = Field(default=90, ge=1, le=366)
    benchmark_timings: bool = False

    @model_validator(mode="after")
    def validate_limits(self) -> Self:
        if self.db_pool_min_size > self.db_pool_max_size:
            raise ValueError("DB_POOL_MIN_SIZE exceeds DB_POOL_MAX_SIZE")
        if self.default_page_size > self.max_page_size:
            raise ValueError("DEFAULT_PAGE_SIZE exceeds MAX_PAGE_SIZE")
        return self
