"""Pure strict validation for T5.8 project publication read models.

This module intentionally has no Dagster, database, or scoring imports. The API
validates documents at its public boundary and returns the validated data as
published.
"""

from datetime import date
from typing import Any, Literal

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StrictInt,
    field_validator,
    model_validator,
)


class ProjectContract(BaseModel):
    model_config = ConfigDict(
        extra="forbid", populate_by_name=True, allow_inf_nan=False
    )


class SeverityCounts(ProjectContract):
    info: StrictInt = Field(ge=0)
    warning: StrictInt = Field(ge=0)
    critical: StrictInt = Field(ge=0)


class ProjectMetricSeries(ProjectContract):
    weeks: list[date]
    series: dict[str, list[float | None]]
    labels: dict[str, str]
    units: dict[str, str]

    @field_validator("series", mode="before")
    @classmethod
    def reject_boolean_series_values(cls, value):
        if isinstance(value, dict) and any(
            isinstance(item, list) and any(isinstance(number, bool) for number in item)
            for item in value.values()
        ):
            raise ValueError("boolean values are not project metric numbers")
        return value

    @model_validator(mode="after")
    def same_lengths(self):
        if any(len(values) != len(self.weeks) for values in self.series.values()):
            raise ValueError("project metric series lengths do not match weeks")
        if set(self.labels) != set(self.series) or set(self.units) != set(self.series):
            raise ValueError("project metric labels and units must match series")
        return self


class ProjectOwnership(ProjectContract):
    bus_factor_50: StrictInt | None = Field(alias="busFactor50", ge=0)
    top_owner_share: float | None = Field(alias="topOwnerShare", ge=0, le=1)
    active_contributors: int | None = Field(alias="activeContributors", ge=0, strict=True)
    team_size_engineering: int = Field(alias="teamSizeEngineering", ge=0, strict=True)
    unresolved_identity_share: float | None = Field(
        alias="unresolvedIdentityShare", ge=0, le=1
    )

    @field_validator("top_owner_share", "unresolved_identity_share", mode="before")
    @classmethod
    def reject_boolean_shares(cls, value):
        if isinstance(value, bool):
            raise ValueError("boolean values are not project shares")
        return value


class HealthMeasure(ProjectContract):
    key: str
    direction: Literal["higher", "lower", "context", "unavailable"]
    value: float | None
    band: Literal["on_track", "at_risk", "off_track"] | None
    score: float | None = Field(ge=0, le=100)
    skipped_reason: str | None = Field(alias="skippedReason")

    @field_validator("value", "score", mode="before")
    @classmethod
    def reject_boolean_measures(cls, value):
        if isinstance(value, bool):
            raise ValueError("boolean values are not health measure numbers")
        return value


class HealthDimension(ProjectContract):
    key: str
    weight: float = Field(ge=0, le=100)
    score: float | None = Field(ge=0, le=100)
    missing_reason: str | None = Field(alias="missingReason")
    measures: list[HealthMeasure]

    @field_validator("weight", "score", mode="before")
    @classmethod
    def reject_boolean_dimension_numbers(cls, value):
        if isinstance(value, bool):
            raise ValueError("boolean values are not health dimension numbers")
        return value


class ProjectHealth(ProjectContract):
    rubric_version: str = Field(alias="rubricVersion", min_length=1)
    reporting_week: date = Field(alias="reportingWeek")
    score: float | None = Field(ge=0, le=100)
    status: Literal["on_track", "at_risk", "off_track", "insufficient_data"]
    coverage: float = Field(ge=0, le=1)
    dimensions: list[HealthDimension]

    @field_validator("score", "coverage", mode="before")
    @classmethod
    def reject_boolean_health_numbers(cls, value):
        if isinstance(value, bool):
            raise ValueError("boolean values are not project health numbers")
        return value


class ProjectRiskFlag(ProjectContract):
    key: str
    severity: Literal["info", "warning", "critical"]
    message: str
    evidence: dict[str, Any]


class ProjectPrRef(ProjectContract):
    repository: str
    number: int = Field(ge=1, strict=True)


class ProjectFinding(ProjectContract):
    finding_id: str = Field(alias="findingId")
    type: Literal[
        "milestone_risk",
        "uncovered_scope",
        "unplanned_work",
        "evidence_gap",
        "other",
    ]
    severity: Literal["info", "warning", "critical"]
    summary: str
    task_keys: list[str] = Field(alias="taskKeys")
    pr_refs: list[ProjectPrRef] = Field(alias="prRefs")
    review_status: Literal["open", "accepted", "dismissed"] = Field(
        alias="reviewStatus"
    )


class ProjectActivity(ProjectContract):
    open_prs: StrictInt | None = Field(default=None, alias="openPrs", ge=0)
    oldest_pr_days: StrictInt | None = Field(default=None, alias="oldestPrDays", ge=0)
    branches_ahead: StrictInt | None = Field(default=None, alias="branchesAhead", ge=0)
    open_issues: StrictInt | None = Field(default=None, alias="openIssues", ge=0)
    source_as_of: AwareDatetime | None = Field(default=None, alias="sourceAsOf")


class ProjectDetailDocument(ProjectContract):
    run_id: str = Field(alias="runId", min_length=1)
    as_of: AwareDatetime = Field(alias="asOf")
    project_pk: str = Field(alias="projectPk", min_length=1)
    friendly_name: str = Field(alias="friendlyName")
    metrics: ProjectMetricSeries
    ownership: ProjectOwnership
    health: ProjectHealth
    risk_flags: list[ProjectRiskFlag] = Field(alias="riskFlags")
    findings: list[ProjectFinding]
    activity: ProjectActivity | None = None


class ProjectSow(ProjectContract):
    sow_id: str = Field(alias="sowId")
    file_name: str = Field(alias="fileName")
    uploaded_at: AwareDatetime = Field(alias="uploadedAt")


class ProjectProgress(ProjectContract):
    total: int = Field(ge=0, strict=True)
    done: int = Field(ge=0, strict=True)
    partial: int = Field(ge=0, strict=True)
    not_started: int = Field(alias="notStarted", ge=0, strict=True)
    overdue: int = Field(ge=0, strict=True)
    percent_complete: float = Field(alias="percentComplete", ge=0, le=1)

    @field_validator("percent_complete", mode="before")
    @classmethod
    def reject_boolean_progress(cls, value):
        if isinstance(value, bool):
            raise ValueError("boolean values are not project progress")
        return value


class ProjectOwner(ProjectContract):
    user_pk: str = Field(alias="userPk", min_length=1)
    name: str


class MatchedPr(ProjectContract):
    repository: str
    number: int = Field(ge=1, strict=True)
    title: str
    url: str
    merged: bool
    merged_at: AwareDatetime | None = Field(alias="mergedAt")
    confidence: Literal["high", "medium", "low"]
    reason: str


class AppliedOverride(ProjectContract):
    completion: Literal["done", "partial", "not_done"] | None
    reason: str | None
    set_by: str | None = Field(alias="setBy")
    set_at: AwareDatetime | None = Field(alias="setAt")


class ProjectTask(ProjectContract):
    task_id: str = Field(alias="taskId", min_length=1)
    task_key: str = Field(alias="taskKey")
    title: str
    description: str | None
    acceptance_criteria: str = Field(alias="acceptanceCriteria")
    milestone: str | None
    due_date: date | None = Field(alias="dueDate")
    # "recommended": the SOW states no date; dueDate is Horizon's recommended pace (UMD calendar).
    due_date_source: Literal["stated", "inferred", "recommended", "none"] = Field(alias="dueDateSource")
    source_ref: str | None = Field(alias="sourceRef")
    timeline_status: Literal["done", "in_progress", "not_started", "overdue"] = Field(alias="timelineStatus")
    completion: Literal["done", "partial", "not_done"] | None
    evidence_state: Literal["supported", "uncertain", "none"] = Field(alias="evidenceState")
    completed_at: AwareDatetime | None = Field(alias="completedAt")
    owners: list[ProjectOwner]
    matched_prs: list[MatchedPr] = Field(alias="matchedPrs")
    override: AppliedOverride | None


class ProjectTimelineDocument(ProjectContract):
    run_id: str = Field(alias="runId", min_length=1)
    as_of: AwareDatetime = Field(alias="asOf")
    project_pk: str = Field(alias="projectPk", min_length=1)
    sow: ProjectSow | None
    progress: ProjectProgress
    tasks: list[ProjectTask]

    @model_validator(mode="after")
    def unique_task_ids(self):
        ids = [task.task_id for task in self.tasks]
        if len(ids) != len(set(ids)):
            raise ValueError("project task identifiers must be unique")
        return self
