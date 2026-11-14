"""Run monitoring contracts that are safe to exercise without live sources."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import re
from urllib.parse import urlsplit, urlunsplit

from dagster import Backoff, RetryPolicy


SOURCE_RETRY_POLICY = RetryPolicy(
    max_retries=3, delay=30, backoff=Backoff.EXPONENTIAL
)
FRESHNESS_WINDOW = timedelta(days=8)
_SAFE_ID = re.compile(r"^[A-Za-z0-9_.:/-]{1,120}$")
_SAFE_REPOSITORY = re.compile(r"^[A-Za-z0-9_.-]{1,100}/[A-Za-z0-9_.-]{1,100}$")
_ERROR_TYPE = re.compile(r"([A-Za-z][A-Za-z0-9_]{0,80})(?:Error|Exception)?")


def is_fresh(retrieved_at: datetime | None, as_of: datetime) -> bool:
    """Inclusive eight-day freshness, rejecting future timestamps and nulls."""
    if retrieved_at is None:
        return False
    if retrieved_at.tzinfo is None or as_of.tzinfo is None:
        return False
    return as_of - FRESHNESS_WINDOW <= retrieved_at <= as_of


@dataclass(frozen=True)
class ProjectRunDecision:
    status: str  # "failed" or neutral "allowed"; this is not project_runs.status.
    reason: str | None = None


def project_run_gate(
    *,
    project_source_at: datetime | None,
    pull_requests_source_at: datetime | None,
    survey_source_at: datetime | None,
    sow_source_at: datetime | None,
    repositories: set[tuple[str, str]],
    completed_pipeline_runs: dict[tuple[str, str], datetime],
    as_of: datetime,
    project_manifest_complete: bool = True,
    pull_request_manifest_complete: bool = True,
    survey_contract_available: bool = False,
    sow_contract_available: bool = False,
) -> ProjectRunDecision:
    """Fail closed over complete current source manifests; empty PR lists are valid."""
    if not is_fresh(project_source_at, as_of):
        return ProjectRunDecision("failed", "project source missing, stale, or future-dated")
    if not project_manifest_complete:
        return ProjectRunDecision("failed", "project source manifest incomplete")
    if not is_fresh(pull_requests_source_at, as_of):
        return ProjectRunDecision("failed", "pull request source missing, stale, or future-dated")
    if not pull_request_manifest_complete:
        return ProjectRunDecision("failed", "pull request source manifest incomplete")
    if not survey_contract_available:
        return ProjectRunDecision("failed", "survey source contract unavailable")
    if not sow_contract_available:
        return ProjectRunDecision("failed", "SOW source contract unavailable")
    if not is_fresh(survey_source_at, as_of):
        return ProjectRunDecision("failed", "survey source missing, stale, or future-dated")
    if not is_fresh(sow_source_at, as_of):
        return ProjectRunDecision("failed", "SOW source missing, stale, or future-dated")
    if not repositories:
        return ProjectRunDecision("failed", "project repository manifest is empty")
    missing = sorted(repositories - completed_pipeline_runs.keys())
    if missing:
        return ProjectRunDecision("failed", f"complete pipeline run missing for {missing[0][0]}/{missing[0][1]}")
    stale = sorted(repo for repo in repositories if not is_fresh(completed_pipeline_runs[repo], as_of))
    if stale:
        return ProjectRunDecision("failed", f"complete pipeline run stale or future-dated for {stale[0][0]}/{stale[0][1]}")
    return ProjectRunDecision("allowed")


def survey_source_timestamp(
    survey_rounds: list[dict], survey_answers: list[dict], *,
    season_type: str, season_year: int,
) -> datetime | None:
    """Use T3.4's round season and round_id join; answers have no season column."""
    round_by_id = {
        row["round_id"]: row for row in survey_rounds
        if row.get("season_type") == season_type and row.get("season_year") == season_year
    }
    timestamps = [row.get("retrieved_at") for row in round_by_id.values()]
    timestamps.extend(
        answer.get("retrieved_at") for answer in survey_answers
        if answer.get("round_id") in round_by_id
    )
    valid = [stamp for stamp in timestamps if isinstance(stamp, datetime)]
    return max(valid) if valid else None


def sow_source_timestamp(
    sow_documents: list[dict], *, project_pk: str,
    season_type: str, season_year: int,
) -> datetime | None:
    """Read T5.3 sow_documents.retrieved_at for the matching project and season."""
    timestamps = [
        row.get("retrieved_at") for row in sow_documents
        if row.get("project_pk") == project_pk
        and row.get("season_type") == season_type
        and row.get("season_year") == season_year
        and isinstance(row.get("retrieved_at"), datetime)
    ]
    return max(timestamps) if timestamps else None


def complete_pipeline_run_manifest(
    repositories: set[tuple[str, str]], pipeline_runs: list[dict], as_of: datetime,
) -> dict[tuple[str, str], datetime]:
    """Select latest qualifying T2 pipeline_runs row per expected repo."""
    selected: dict[tuple[str, str], datetime] = {}
    for row in pipeline_runs:
        key = (row.get("organization"), row.get("repository"))
        completed = row.get("completed_at")
        if (key in repositories and row.get("status") == "complete"
                and isinstance(completed, datetime) and completed <= as_of
                and (key not in selected or completed > selected[key])):
            selected[key] = completed
    return selected


def apply_project_run_gate(
    decision: ProjectRunDecision,
    write_failed_status,
    alert_failure=None,
) -> ProjectRunDecision:
    """Write only a failed project-run state; the success publisher is out of scope."""
    if decision.status == "failed":
        write_failed_status("failed", decision.reason or "project publication gate failed")
        if alert_failure is not None:
            alert_failure(decision.reason or "project publication gate failed")
    return decision


def _safe_error_line(error: str, limit: int = 240) -> str:
    """Retain the exception category while dropping untrusted details and PII."""
    line = error.splitlines()[0] if error.splitlines() else "UnknownError"
    match = _ERROR_TYPE.match(line.strip())
    error_type = match.group(1) if match else "PipelineError"
    return f"{error_type}: details redacted"[:limit]


def _safe_identifier(value: str, *, repository: bool = False) -> str:
    pattern = _SAFE_REPOSITORY if repository else _SAFE_ID
    if pattern.fullmatch(value):
        return value
    if not repository:
        normalized = re.sub(r"[^A-Za-z0-9_.:/-]+", "_", value).strip("_")[:120]
        return normalized if normalized else "[redacted]"
    return "[redacted]"


def _safe_run_url(value: str) -> str:
    try:
        parsed = urlsplit(value)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.username or parsed.password:
            return "[run URL unavailable]"
        host = parsed.hostname
        if not re.fullmatch(r"[A-Za-z0-9.-]+", host):
            return "[run URL unavailable]"
        netloc = host + (f":{parsed.port}" if parsed.port else "")
        path = parsed.path if re.fullmatch(r"/[A-Za-z0-9_./-]*", parsed.path) else ""
        return urlunsplit((parsed.scheme, netloc, path, "", ""))
    except ValueError:
        return "[run URL unavailable]"


def format_failure_message(*, job: str, step: str, error: str, run_url: str,
                           repository: str | None = None) -> str:
    lines = ["Horizon pipeline run failed", f"Job: {_safe_identifier(job)}", f"Failed step: {_safe_identifier(step)}"]
    if repository:
        lines.append(f"Repository: {_safe_identifier(repository, repository=True)}")
    lines.extend([f"Error: {_safe_error_line(error)}", f"Run: {_safe_run_url(run_url)}"])
    return "\n".join(lines)


def format_logical_failure(*, kind: str, name: str, reason: str, run_url: str,
                           repository: str | None = None) -> str:
    safe_kind = kind if kind in {"project", "ranking"} else "pipeline"
    allowed_reasons = {
        "project source missing, stale, or future-dated",
        "project source manifest incomplete",
        "pull request source missing, stale, or future-dated",
        "pull request source manifest incomplete",
        "survey source contract unavailable",
        "SOW source contract unavailable",
        "survey source missing, stale, or future-dated",
        "SOW source missing, stale, or future-dated",
        "project repository manifest is empty",
        "project run failed",
    }
    safe_reason = reason if reason in allowed_reasons else "project publication gate failed"
    for prefix in (
        "complete pipeline run missing for ",
        "complete pipeline run stale or future-dated for ",
    ):
        if reason.startswith(prefix):
            repo = reason[len(prefix):]
            safe_reason = f"{prefix}{_safe_identifier(repo, repository=True)}"
            break
    lines = [
        "Horizon logical run failed",
        f"Job: {_safe_identifier(f'{safe_kind}_failed_{name}')}",
        "Failed step: publication_gate",
    ]
    if repository:
        lines.append(f"Repository: {_safe_identifier(repository, repository=True)}")
    lines.extend([f"Error: {safe_reason}", f"Run: {_safe_run_url(run_url)}"])
    return "\n".join(lines)
