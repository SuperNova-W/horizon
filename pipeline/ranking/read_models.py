"""Pure validation contracts for the ranking publisher and public API.

Importing this module does not load Dagster, source clients, or pipeline resources.
"""
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


class Contract(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True, allow_inf_nan=False)


class RankingMember(Contract):
    user_pk: str = Field(alias="userPk", min_length=1)
    name: str
    role: Literal["engineer", "tech_lead"]
    role_title: str | None = Field(alias="roleTitle")
    project_pk: str = Field(alias="projectPk", min_length=1)
    project_name: str = Field(alias="projectName")


class RankingOverall(Contract):
    status: Literal["ranked", "insufficient_data", "group_too_small"]
    score: float | None = Field(ge=0, le=100)
    coverage: float = Field(ge=0, le=1)
    rank_in_group: int | None = Field(alias="rankInGroup", ge=1)
    ranked_in_group: int = Field(alias="rankedInGroup", ge=0)
    comparison_group: str = Field(alias="comparisonGroup")
    comparison_group_label: str = Field(alias="comparisonGroupLabel")


class RankingMetric(Contract):
    key: str
    label: str
    unit: str
    direction: Literal["higher_is_better", "lower_is_better"]
    share: float = Field(ge=0, le=1)
    raw_value: float | None = Field(alias="rawValue")
    percentile: float | None = Field(ge=0, le=100)
    group_size: int | None = Field(alias="groupSize", ge=0)
    missing_reason: str | None = Field(alias="missingReason")
    evidence: dict[str, Any] = Field(default_factory=dict)


class RankingBucket(Contract):
    key: str
    label: str
    weight: float = Field(ge=0, le=1)
    score: float | None = Field(ge=0, le=100)
    metric_coverage: float = Field(alias="metricCoverage", ge=0, le=1)
    note: str | None
    metrics: list[RankingMetric]


class RankingExplanation(Contract):
    summary: str
    data_gaps: list[str] = Field(alias="dataGaps")
    model: str
    generated: bool


class RankingHistory(Contract):
    ranking_run_id: str = Field(alias="rankingRunId")
    as_of: str = Field(alias="asOf")
    status: Literal["ranked", "insufficient_data", "group_too_small"]
    overall_score: float | None = Field(alias="overallScore", ge=0, le=100)
    rank_in_group: int | None = Field(alias="rankInGroup", ge=1)


class RankingDocument(Contract):
    ranking_run_id: str = Field(alias="rankingRunId", min_length=1)
    as_of: str = Field(alias="asOf")
    rubric_version: str = Field(alias="rubricVersion", min_length=1)
    member: RankingMember
    overall: RankingOverall
    buckets: list[RankingBucket]
    explanation: RankingExplanation | None
    history: list[RankingHistory]
