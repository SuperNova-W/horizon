"""Pure validation contracts for the ranking publisher and public API.

Importing this module does not load Dagster, source clients, or pipeline resources.
"""
import re
from typing import Annotated, Any, Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class Contract(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True, allow_inf_nan=False)


FILE_TYPE_EVIDENCE_SCHEMA_VERSION = "language-extensions-v1"
FILE_TYPE_EVIDENCE_CATEGORIES = {
    ".py", ".ts", ".tsx", ".js", ".mjs", ".cjs", ".jsx", ".java", ".sql", ".html", ".css",
    "unknown", "extensionless",
}


class FileTypeEvidence(Contract):
    schema_version: Literal["language-extensions-v1"] = Field(alias="schemaVersion")
    status: Literal["available", "unavailable"]
    missing_reason: str | None = Field(alias="missingReason")
    extension_counts: dict[str, Annotated[int, Field(ge=0, strict=True)]] = Field(alias="extensionCounts")
    total_eligible_source_lines: Annotated[int, Field(ge=0, strict=True)] | None = Field(alias="totalEligibleSourceLines")

    @field_validator("extension_counts")
    @classmethod
    def validate_extension_counts(cls, counts):
        if any(
            key not in FILE_TYPE_EVIDENCE_CATEGORIES or isinstance(value, bool)
            or not isinstance(value, int) or value < 0
            for key, value in counts.items()
        ):
            raise ValueError("Invalid file type evidence counts.")
        return counts

    @model_validator(mode="after")
    def validate_availability(self):
        total = self.total_eligible_source_lines
        if self.status == "available":
            if total is None or total < 0 or self.missing_reason is not None or sum(self.extension_counts.values()) != total:
                raise ValueError("Available file type evidence has inconsistent counts.")
        elif total is not None or not self.missing_reason:
            raise ValueError("Unavailable file type evidence must have a safe reason and null total.")
        return self


def validate_file_type_evidence(value: Any) -> dict[str, Any]:
    return FileTypeEvidence.model_validate(value).model_dump(mode="json", by_alias=True)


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
    ranked_in_group: int | None = Field(alias="rankedInGroup", ge=0)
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


_SAFE_TOKEN = re.compile(r"^[A-Za-z0-9_.:/-]{1,180}$")
_SAFE_REPOSITORY = re.compile(r"^[A-Za-z0-9_.-]{1,100}/[A-Za-z0-9_.-]{1,100}$")


def _is_canonical_pr_url(url: str, organization: str, repository: str, number: int) -> bool:
    """Accept only the exact public path represented by the adjacent PR fields."""
    if any(ord(char) <= 0x20 or ord(char) == 0x7F for char in url) or "?" in url or "#" in url:
        return False
    try:
        parsed = urlsplit(url)
        hostname = parsed.hostname
        port = parsed.port
    except ValueError:
        # urlsplit raises for malformed IPv6 authorities and invalid/out-of-range ports.
        return False
    return (
        parsed.scheme in {"http", "https"}
        and hostname is not None
        and parsed.username is None
        and parsed.password is None
        and (port is None or port > 0)
        and not parsed.query
        and not parsed.fragment
        and parsed.path == f"/{organization}/{repository}/pulls/{number}"
    )


_SAFE_EVIDENCE_FIELDS: dict[str, set[str]] = {
    "files_majority_owned": {"repositories", "run_ids", "contribution_rows", "majority_owned_files"},
    "non_boundary_lines": {"repositories", "run_ids", "contribution_rows", "non_boundary_lines", "log1p"},
    "surviving_commits": {"repositories", "run_ids", "eligible_commit_count", "distinct_commit_count"},
    "active_week_ratio": {"repositories", "run_ids", "active_weeks", "active_week_count", "weeks_in_window", "activity_rows_by_source"},
    "end_loading": {"repositories", "run_ids", "eligible_lines_added", "late_eligible_lines_added", "late_window_start", "commit_count"},
    "team_end_loading": {"repositories", "run_ids", "eligible_lines_added", "late_eligible_lines_added", "late_window_start", "commit_count", "team_member_count"},
    "tenure_semesters": {"source", "project_pk"},
    "prs_reviewed": {"pr_numbers", "pr_refs", "reviewed_pr_count"},
    "team_prs_reviewed": {"pr_numbers", "pr_refs", "reviewed_pr_count"},
    "review_turnaround_hours": {"request_count", "pr_numbers", "pr_refs"},
    "review_spread": {"engineer_count", "reviewed_engineer_count", "pr_numbers", "pr_refs"},
    "collaborative_prs": {"pr_numbers", "pr_refs", "collaborative_pr_count"},
    "eng_timeliness": {"round_ids", "respondent_count", "rounds_counted", "answer_count"},
    "eng_proactiveness": {"round_ids", "respondent_count", "rounds_counted", "answer_count"},
    "eng_design": {"round_ids", "respondent_count", "rounds_counted", "answer_count"},
    "eng_collaboration": {"round_ids", "respondent_count", "rounds_counted", "answer_count"},
    "lead_proactiveness": {"round_ids", "respondent_count", "rounds_counted", "answer_count"},
    "lead_design": {"round_ids", "respondent_count", "rounds_counted", "answer_count"},
    "lead_stakeholder": {"round_ids", "respondent_count", "rounds_counted", "answer_count"},
    "lead_guidance": {"round_ids", "respondent_count", "rounds_counted", "answer_count"},
    "verified_completion": {"task_keys", "task_count", "task_status_counts", "matched_pr_numbers"},
    "on_time_rate": {"task_keys", "task_count", "task_status_counts", "matched_pr_numbers"},
    "team_verified_completion": {"task_keys", "task_count", "task_status_counts", "matched_pr_numbers"},
    "team_on_time_rate": {"task_keys", "task_count", "task_status_counts", "matched_pr_numbers"},
}


def public_metric_evidence(metric_key: str, evidence: Any) -> dict[str, Any]:
    """Select a metric-specific public subset; never pass source JSON through."""
    if not isinstance(evidence, dict):
        return {}
    allowed = _SAFE_EVIDENCE_FIELDS.get(metric_key, set())
    public: dict[str, Any] = {}
    for key in allowed:
        value = evidence.get(key)
        if key in {"repositories", "round_ids", "task_keys", "active_weeks"}:
            if isinstance(value, list):
                accepted = [item for item in value if isinstance(item, str) and
                            (_SAFE_REPOSITORY.fullmatch(item) if key == "repositories" else _SAFE_TOKEN.fullmatch(item))]
                if accepted:
                    public[key] = accepted
        elif key in {"pr_numbers", "matched_pr_numbers"}:
            if isinstance(value, list):
                accepted = [item for item in value if isinstance(item, int) and not isinstance(item, bool) and item > 0]
                if accepted:
                    public[key] = accepted
        elif key == "pr_refs":
            if isinstance(value, list):
                accepted_refs = []
                for item in value:
                    if not isinstance(item, dict):
                        continue
                    organization, repository, number, url = (item.get("organization"), item.get("repository"),
                                                             item.get("number"), item.get("url"))
                    if not (isinstance(organization, str) and re.fullmatch(r"[A-Za-z0-9_.-]{1,100}", organization)
                            and isinstance(repository, str) and re.fullmatch(r"[A-Za-z0-9_.-]{1,100}", repository)
                            and isinstance(number, int) and not isinstance(number, bool) and number > 0
                            and isinstance(url, str)):
                        continue
                    if not _is_canonical_pr_url(url, organization, repository, number):
                        continue
                    accepted_refs.append({"organization": organization, "repository": repository,
                                          "number": number, "url": url})
                if accepted_refs:
                    public[key] = accepted_refs
        elif key == "run_ids":
            if isinstance(value, dict):
                accepted = {k: v for k, v in value.items() if isinstance(k, str) and _SAFE_TOKEN.fullmatch(k)
                            and isinstance(v, str) and _SAFE_TOKEN.fullmatch(v)}
                if accepted:
                    public[key] = accepted
        elif key == "activity_rows_by_source":
            if isinstance(value, dict):
                accepted = {k: v for k, v in value.items() if k in {"pr_branch", "default_branch"}
                            and isinstance(v, int) and not isinstance(v, bool) and v >= 0}
                if accepted:
                    public[key] = accepted
        elif key == "task_status_counts":
            if isinstance(value, dict):
                accepted = {k: v for k, v in value.items() if k in {"done", "partial", "not_done"}
                            and isinstance(v, int) and not isinstance(v, bool) and v >= 0}
                if accepted:
                    public[key] = accepted
        elif key == "source":
            if value == "project_members.tenure_semesters":
                public[key] = value
        elif key == "project_pk":
            if isinstance(value, str) and _SAFE_TOKEN.fullmatch(value):
                public[key] = value
        elif key == "late_window_start":
            if isinstance(value, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
                public[key] = value
        elif isinstance(value, int | float) and not isinstance(value, bool) and value >= 0:
            number = float(value)
            if number < float("inf"):
                public[key] = value
    return public


def public_explanation(value: Any) -> tuple[RankingExplanation | None, dict[str, str]]:
    """Return only T4.6's documented result fields, dropping provider extras."""
    if value is None:
        return None, {}
    if not isinstance(value, dict):
        raise ValueError("Stored explanation must be an object or null")
    summary = value.get("summary")
    gaps = value.get("data_gaps", value.get("dataGaps"))
    model = value.get("model")
    generated = value.get("generated")
    if not isinstance(summary, str) or not isinstance(gaps, list) or not all(isinstance(x, str) for x in gaps):
        raise ValueError("Stored explanation is missing documented summary/data gaps")
    if not isinstance(model, str) or not isinstance(generated, bool):
        raise ValueError("Stored explanation is missing documented model/generated fields")
    notes = value.get("bucket_notes", value.get("bucketNotes", {}))
    if not isinstance(notes, dict):
        notes = {}
    safe_notes = {key: note for key, note in notes.items()
                  if isinstance(key, str) and _SAFE_TOKEN.fullmatch(key) and isinstance(note, str)}
    return RankingExplanation(summary=summary, dataGaps=gaps, model=model, generated=generated), safe_notes
