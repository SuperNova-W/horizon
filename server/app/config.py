from pydantic import SecretStr
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="HORIZON_", extra="ignore")

    # Read-only connection for the public Horizon API. Horizon has no sign-in
    # (decided 2026-11-14), so there are no auth settings here.
    api_database_url: SecretStr | None = None
    publication_cache_size: int = Field(default=256, ge=1, le=4096)
    publication_cache_ttl_seconds: float = Field(default=60, gt=0, le=3600)
    publication_cache_max_inflight: int = Field(default=32, ge=1, le=256)
    publication_cache_max_waiters: int = Field(default=64, ge=1, le=512)
    publication_cache_loader_timeout_seconds: float = Field(default=5, gt=0, le=30)
