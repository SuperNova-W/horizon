"""Pure strict validation for T5.8 project publication read models.

This module intentionally has no Dagster, database, or scoring imports. The API
validates documents at its public boundary and returns the validated data as
published.
"""

from datetime import date, datetime
from typing import Any, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator


class ProjectContract(BaseModel):
    model_config = ConfigDict(
        extra="forbid", populate_by_name=True, allow_inf_nan=False
    )


class ProjectMetricSeries(ProjectContract):
    weeks: list[date | str]
    series: dict[str, list[float | None]]
    labels: dict[str, str]
    units: dict[str, str]

    @model_validator(mode="after")
    def same_lengths(self):
        if any(len(values) != len(self.weeks) for values in self.series.values()):
            raise ValueError("project metric series lengths do not match weeks")
        if set(self.labels) != set(self.series) or set(self.units) != set(self.series):
            raise ValueError("project metric labels and units must match series")
        return self


class ProjectOwnership(ProjectContract):
    bus_factor_50: int | None = Field(alias="busFactor50", ge=0)
    top_owner_share: float | None = Field(alias="topOwnerShare", ge=0, le=1)
    active_contributors: int = Field(alias="activeContributors", ge=0, strict=True)
    team_size_engineering: int = Field(alias="teamSizeEngineering", ge=0, strict=True)
    unresolved_identity_share: float = Field(
        alias="unresolvedIdentityShare", ge=0, le=1
    )


class HealthMeasure(ProjectContract):
    key: str
    direction: Literal["higher", "lower"]
    value: float | None
    band: str | None
    score: float | None = Field(ge=0, le=100)
    skipped_reason: str | None = Field(alias="skippedReason")


class HealthDimension(ProjectContract):
    key: str
    weight: float = Field(ge=0, le=100)
    score: float | None = Field(ge=0, le=100)
    missing_reason: str | None = Field(alias="missingReason")
    measures: list[HealthMeasure]


class ProjectHealth(ProjectContract):
    rubric_version: str = Field(alias="rubricVersion", min_length=1)
    reporting_week: date | str = Field(alias="reportingWeek")
    score: float | None = Field(ge=0, le=100)
    status: str
    coverage: float = Field(ge=0, le=1)
    dimensions: list[HealthDimension]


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
    type: str
    severity: Literal["low", "medium", "high", "critical"]
    summary: str
    task_keys: list[str] = Field(alias="taskKeys")
    pr_refs: list[ProjectPrRef] = Field(alias="prRefs")
    review_status: str = Field(alias="reviewStatus")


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
    completion: str | None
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
    due_date_source: str | None = Field(alias="dueDateSource")
    source_ref: str | None = Field(alias="sourceRef")
    timeline_status: str = Field(alias="timelineStatus")
    completion: str | None
    evidence_state: str = Field(alias="evidenceState")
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
