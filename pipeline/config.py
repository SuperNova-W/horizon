"""Settings for the pipeline.

Scoped to the source APIs and feature-store connection, rather than a shared
settings object that accumulates every service's configuration.

The dotenv path is resolved once at import from ``HORIZON_ENV_FILE``, so
``tests/conftest.py`` clearing it keeps a developer's real Gitea URL and tokens
out of every test run.
"""

from __future__ import annotations

import os
from functools import lru_cache

from typing import Literal

from pydantic import AliasChoices, Field
from pydantic_settings import BaseSettings, SettingsConfigDict

_ENV_FILE = os.environ.get("HORIZON_ENV_FILE", ".env") or None


class PipelineConfigError(RuntimeError):
    """A required setting is missing or blank.

    Raised at the point of use rather than at import, so ``dagster dev`` still
    boots and shows the asset graph on a machine that has no database URL.
    """


class PipelineSettings(BaseSettings):
    """Environment-backed pipeline settings.

    Every field is optional so that loading ``Definitions`` never fails on a
    half-configured machine. Reach for the ``require_*`` accessors when a value
    is genuinely needed; they fail loudly and name the variable to set.
    """

    model_config = SettingsConfigDict(
        env_prefix="",
        case_sensitive=False,
        # BaseSettings otherwise accepts `database_url` as an implicit alias
        # for the process-wide DATABASE_URL, which may point at People Portal.
        # Only the explicit Horizon/legacy feature-store names are valid.
        populate_by_name=False,
        extra="ignore",
        env_ignore_empty=True,
        env_file=_ENV_FILE,
        env_file_encoding="utf-8",
    )

    # Two names each, not three: the HORIZON_ name is canonical, and the PHI_ name
    # is what existing horizon/.env files already set. A bare GITEA_URL was dropped
    # in review -- a name that generic invites a collision with any other tool.
    gitea_url: str | None = Field(
        default=None,
        validation_alias=AliasChoices("HORIZON_GITEA_URL", "PHI_GITEA_URL"),
        description="Base URL of the Gitea instance, e.g. https://git.example.com.",
    )
    gitea_api_token: str | None = Field(
        default=None,
        repr=False,
        validation_alias=AliasChoices("HORIZON_GITEA_API_TOKEN", "PHI_GITEA_API_TOKEN"),
        description="Read-only Gitea API token.",
    )
    authentik_url: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "HORIZON_AUTHENTIK_URL",
            "PEOPLEPORTAL_AUTHENTIK_ENDPOINT",
        ),
        description="Base URL of the Authentik instance used by People Portal.",
    )
    authentik_api_token: str | None = Field(
        default=None,
        repr=False,
        validation_alias=AliasChoices(
            "HORIZON_AUTHENTIK_API_TOKEN",
            "PEOPLEPORTAL_AUTHENTIK_TOKEN",
        ),
        description="Read-only Authentik API token for the People Portal roster.",
    )
    database_url: str | None = Field(
        default=None,
        repr=False,
        validation_alias=AliasChoices(
            "HORIZON_DATABASE_URL",
            "GITEA_ANALYTICS_DATABASE_URL",
        ),
        description="Postgres URL for the Horizon ownership feature store.",
    )
    anthropic_api_key: str | None = Field(
        default=None,
        repr=False,
        validation_alias=AliasChoices("ANTHROPIC_API_KEY", "HORIZON_ANTHROPIC_API_KEY"),
        description=("Anthropic API key for T4.6 ranking explanations (unset means fallbacks only) "
                     "and T5.3 SOW breakdowns (required only when an uncached SOW exists)."),
    )
    anthropic_model: str = Field(
        default="claude-sonnet-5-5",
        validation_alias=AliasChoices("HORIZON_ANTHROPIC_MODEL"),
        description="Model for T4.6 ranking explanations and T5.3 SOW breakdowns.",
    )
    git_clone_protocol: Literal["ssh", "https"] = Field(
        default="ssh",
        validation_alias=AliasChoices("HORIZON_GIT_CLONE_PROTOCOL"),
        description=("How blame clones repositories: ssh (the host's SSH key) or https (the Gitea "
                     "API token, passed through git's environment, never the URL)."),
    )
    llm_provider: Literal["anthropic", "gemini"] = Field(
        default="anthropic",
        validation_alias=AliasChoices("HORIZON_LLM_PROVIDER"),
        description=("Which LLM answers every model call (explanations, SOW breakdown, PR matching, "
                     "findings): anthropic (Claude) or gemini. See pipeline/llm.py."),
    )
    gemini_api_key: str | None = Field(
        default=None,
        repr=False,
        validation_alias=AliasChoices("GEMINI_API_KEY", "HORIZON_GEMINI_API_KEY", "GOOGLE_API_KEY"),
        description="Gemini API key, used when HORIZON_LLM_PROVIDER=gemini.",
    )
    gemini_model: str = Field(
        default="gemini-3.8-flash",
        validation_alias=AliasChoices("HORIZON_GEMINI_MODEL"),
        description="Gemini model, used when HORIZON_LLM_PROVIDER=gemini.",
    )
    gemini_fallback_models: str = Field(
        default="gemini-3.5-flash-lite",
        validation_alias=AliasChoices("HORIZON_GEMINI_FALLBACK_MODELS"),
        description=("Comma-separated Gemini models tried in order when the main model stays "
                     "overloaded or its quota is spent. Results record the model that answered."),
    )
    gemini_embedding_model: str = Field(
        default="gemini-embedding-2",
        validation_alias=AliasChoices("HORIZON_GEMINI_EMBEDDING_MODEL"),
        description=("Gemini model that embeds text for retrieval in SOW matching. Empty turns embeddings "
                     "off, and keywords rank alone."),
    )
    blame_line_retention_runs: int = Field(
        default=1,
        ge=1,
        validation_alias=AliasChoices("HORIZON_BLAME_LINE_RETENTION_RUNS"),
        description="Number of newest complete blame line runs retained per repository.",
    )

    authentik_min_interval_seconds: float = Field(1.0, validation_alias=AliasChoices("HORIZON_AUTHENTIK_MIN_INTERVAL_SECONDS"))
    gitea_min_interval_seconds: float = Field(0.5, validation_alias=AliasChoices("HORIZON_GITEA_MIN_INTERVAL_SECONDS"))
    authentik_max_requests: int = Field(300, validation_alias=AliasChoices("HORIZON_AUTHENTIK_MAX_REQUESTS"))
    gitea_max_requests: int = Field(20_000, validation_alias=AliasChoices("HORIZON_GITEA_MAX_REQUESTS"))
    http_abort_latency_seconds: float = Field(10.0, validation_alias=AliasChoices("HORIZON_HTTP_ABORT_LATENCY_SECONDS"))
    http_request_timeout_seconds: float = Field(30.0, validation_alias=AliasChoices("HORIZON_HTTP_REQUEST_TIMEOUT_SECONDS"))
    http_max_pages: int = Field(500, validation_alias=AliasChoices("HORIZON_HTTP_MAX_PAGES"))
    git_clone_min_interval_seconds: float = Field(5.0, validation_alias=AliasChoices("HORIZON_GIT_CLONE_MIN_INTERVAL_SECONDS"))

    include_archived: bool = Field(
        default=False,
        validation_alias=AliasChoices("HORIZON_INCLUDE_ARCHIVED"),
        description=("Past-season backfill only: treat the season's archived projects and archived "
                     "Gitea repositories as active. Leave unset for the weekly run."),
    )
    sow_dir: str | None = Field(
        default=None,
        validation_alias=AliasChoices("HORIZON_SOW_DIR"),
        description=("With HORIZON_ROSTER_SOURCE=authentik: a folder of finalized SOW files plus "
                     "sow_map.json (Gitea org -> file name), used until SOW upload (T5.2) is deployed."),
    )
    roster_source: str = Field(
        default="peopleportal",
        validation_alias=AliasChoices("HORIZON_ROSTER_SOURCE"),
        description=("Where project rosters come from: 'peopleportal' (the T3.1 service API) or "
                     "'authentik' (read the same groups from Authentik until T3.1 is deployed)."),
    )
    peopleportal_base_url: str | None = Field(
        default=None,
        validation_alias=AliasChoices("HORIZON_PEOPLEPORTAL_BASE_URL"),
        description="People Portal base URL for the Horizon service API (T3.1).",
    )
    peopleportal_service_token: str | None = Field(
        default=None,
        repr=False,
        validation_alias=AliasChoices(
            "HORIZON_PEOPLEPORTAL_SERVICE_TOKEN", "HORIZON_SERVICE_TOKEN"
        ),
        description="Shared secret matching People Portal's HORIZON_SERVICE_TOKEN.",
    )
    season_type: str | None = Field(
        default=None,
        validation_alias=AliasChoices("HORIZON_SEASON_TYPE"),
        description="Semester to ingest: FALL or SPRING.",
    )
    season_year: int | None = Field(
        default=2026,
        validation_alias=AliasChoices("HORIZON_SEASON_YEAR"),
        description="Semester year to ingest, e.g. 2026.",
    )
    peopleportal_sow_download_hosts: str | None = Field(default=None, repr=False,
        validation_alias=AliasChoices("HORIZON_SOW_DOWNLOAD_HOSTS"),
        description="Comma-separated exact hostnames or parent domains allowed for People Portal signed SOW downloads.")

    def require_gitea_url(self) -> str:
        return _required(self.gitea_url, "HORIZON_GITEA_URL")

    def require_gitea_api_token(self) -> str:
        return _required(self.gitea_api_token, "HORIZON_GITEA_API_TOKEN")

    def require_authentik_url(self) -> str:
        return _required(self.authentik_url, "HORIZON_AUTHENTIK_URL")

    def require_authentik_api_token(self) -> str:
        return _required(self.authentik_api_token, "HORIZON_AUTHENTIK_API_TOKEN")

    def require_database_url(self) -> str:
        return _required(self.database_url, "HORIZON_DATABASE_URL")


def _required(value: str | None, variable: str) -> str:
    resolved = (value or "").strip()
    if not resolved:
        raise PipelineConfigError(
            f"{variable} is not set. Export it, or add it to horizon/.env, "
            "before running the pipeline."
        )
    return resolved


@lru_cache(maxsize=1)
def get_pipeline_settings() -> PipelineSettings:
    """Return the process pipeline-settings singleton."""

    return PipelineSettings()
