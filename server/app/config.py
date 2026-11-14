from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="HORIZON_", extra="ignore")

    # Read-only connection for the public Horizon API. Horizon has no sign-in
    # (decided 2026-11-14), so there are no auth settings here.
    api_database_url: SecretStr | None = None
