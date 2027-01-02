"""Public T6.2 response contracts. Ranking documents share the pipeline model."""

from datetime import datetime
from typing import Generic, Literal, TypeVar

from pydantic import BaseModel, ConfigDict
from pydantic.alias_generators import to_camel

from pipeline.ranking.read_models import RankingDocument

T = TypeVar("T")


class Model(BaseModel):
    model_config = ConfigDict(
        alias_generator=to_camel,
        populate_by_name=True,
        extra="forbid",
        allow_inf_nan=False,
    )


class Envelope(Model, Generic[T]):
    data: T


class Semester(Model):
    season: str
    season_type: Literal["FALL", "SPRING"]
    season_year: int
    domains: list[str]


class RunOption(Model):
    run_id: str
    as_of: datetime
    is_final: bool
    is_current: bool


class RankingRow(Model):
    user_pk: str
    name: str
    project_pk: str
    project_name: str
    role: Literal["engineer", "tech_lead"]
    comparison_group: str
    comparison_group_label: str | None
    status: Literal["ranked", "insufficient_data", "group_too_small"]
    overall_score: float | None
    coverage: float
    rank_in_group: int | None
    ranked_in_group: int | None
    tenure_semesters: int
    bucket_scores: dict[str, float | None]
    status_reason: str | None = None


class Metadata(Model):
    run_id: str
    as_of: datetime
    published_at: datetime
    is_final: bool
    stale: bool


class Page(Model):
    limit: int
    offset: int
    total: int


class RankingResponse(Model):
    data: list[RankingRow]
    meta: Metadata
    page: Page


class MemberResponse(Model):
    data: list[RankingDocument]
    meta: Metadata


class ErrorDetail(Model):
    code: str
    message: str


class ApiError(Model):
    error: ErrorDetail
