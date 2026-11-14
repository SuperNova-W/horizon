"""Run monitoring contracts that are safe to exercise without live sources."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import re
from urllib.parse import urlsplit, urlunsplit

from dagster import Backoff, RetryPolicy
from psycopg import sql


SOURCE_RETRY_POLICY = RetryPolicy(
    max_retries=3, delay=30, backoff=Backoff.EXPONENTIAL
)
FRESHNESS_WINDOW = timedelta(days=8)
_SAFE_ID = re.compile(r"^[A-Za-z0-9_.-]{1,120}$")
_SAFE_REPOSITORY = re.compile(r"^[A-Za-z0-9_.-]{1,100}/[A-Za-z0-9_.-]{1,100}$")
_RUN_ID = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$")
_JOB_CONTEXTS = {
    "ingest_project_sources", "blame_ownership", "backfill_blame_commit_summary",
    "weekly_sources", "weekly_projects", "weekly_ranking",
    "_failed_fixture_job",
}
_STEP_CONTEXTS = {
    "gitea_repository", "authentik_users", "peopleportal_projects", "project_repositories",
    "gitea_pull_requests", "gitea_pull_request_reviews", "gitea_pull_request_commits",
    "blame_capture", "blame_records", "file_ownership", "member_repository_ownership",
    "member_ownership", "identity_clusters", "eligible_file_ownership",
    "engineering_contribution", "member_pr_review_counts", "pr_linked_commit_messages",
    "feature_store_schema", "pipeline_run_started", "pipeline_run_completed",
    "persist_blame_records", "persist_blame_commit_summary", "persist_authentik_roster_snapshot",
    "persist_git_identity_mapping", "persist_file_ownership", "persist_member_repository_ownership",
    "persist_member_ownership", "persist_eligible_file_ownership", "persist_engineering_contribution",
    "persist_member_pr_review_counts", "persist_pr_linked_commit_messages", "persist_project_sources",
    "git_commit_history", "persist_git_commit_history",
    "_failed_fixture_step",
}
_SENSITIVE_IDENTIFIER = re.compile(r"(?i)(token|secret|password|api[_-]?key|bearer|@)")
_ERROR_TYPE = re.compile(r"^([A-Za-z][A-Za-z0-9_]{0,80}(?:Error|Exception)):")
_SAFE_ERROR_TYPES = {
    "ValueError": "ValueError: invalid source data",
    "ValidationError": "ValidationError: source validation failed",
    "TimeoutError": "TimeoutError: source request timed out",
    "TimeoutException": "TimeoutException: source request timed out",
    "ConnectError": "ConnectError: source connection failed",
    "HTTPStatusError": "HTTPStatusError: upstream request failed",
    "OperationalError": "OperationalError: database operation failed",
    "IntegrityError": "IntegrityError: database constraint failed",
    "RuntimeError": "RuntimeError: pipeline step failed",
    "DagsterExecutionStepExecutionError": "DagsterExecutionStepExecutionError: pipeline step failed",
}


def is_fresh(retrieved_at: datetime | None, as_of: datetime) -> bool:
    """Inclusive eight-day freshness, rejecting future timestamps and nulls."""
    if retrieved_at is None:
        return False
    if retrieved_at.tzinfo is None or as_of.tzinfo is None:
        return False
    return as_of - FRESHNESS_WINDOW <= retrieved_at <= as_of


def project_dispatch_ready(
    expected_repositories: set[str], terminal_repositories: set[str],
    active_repositories: set[str], fresh_completed_at: dict[str, datetime],
    as_of: datetime,
) -> tuple[bool, str | None]:
    """T7.3 gate: wait for active work; terminal failures count as terminal,
    while repositories without run evidence may use independent 8-day freshness.
    """
    if not expected_repositories:
        return False, "expected repository manifest is empty"
    active = expected_repositories & active_repositories
    if active:
        return False, f"repository runs still active: {', '.join(sorted(active))}"
    missing = expected_repositories - terminal_repositories
    stale = sorted(repo for repo in missing if not is_fresh(fresh_completed_at.get(repo), as_of))
    if stale:
        return False, f"repository run missing or stale: {stale[0]}"
    return True, None


def weekly_ranking_should_launch(project_status: str) -> bool:
    """A logical project success or failure both trigger ranking fallback."""
    return project_status.upper() in {"SUCCESS", "FAILURE"}


def pr_manifest_is_complete(
    expected_repositories: set[tuple[str, str]],
    reported_totals: dict[str, tuple[int, int]],
) -> bool:
    """Require every expected repo to have a matching fetch total; 0/0 is valid."""
    expected = {f"{org}/{repo}" for org, repo in expected_repositories}
    return bool(expected) and set(reported_totals) == expected and all(
        reported == fetched for reported, fetched in reported_totals.values()
    )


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
    project_count: int,
    project_manifest_complete: bool,
    pull_request_manifest_complete: bool = True,
    pull_request_manifest_repositories: set[tuple[str, str]] | None = None,
    survey_contract_available: bool = False,
    sow_contract_available: bool = False,
) -> ProjectRunDecision:
    """Fail closed over complete current source manifests; empty PR lists are valid."""
    if project_count <= 0:
        return ProjectRunDecision("failed", "project source manifest is empty")
    if not project_manifest_complete:
        return ProjectRunDecision("failed", "project source manifest incomplete")
    if not is_fresh(project_source_at, as_of):
        return ProjectRunDecision("failed", "project source missing, stale, or future-dated")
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
    if pull_request_manifest_repositories != repositories:
        return ProjectRunDecision("failed", "pull request repository manifest incomplete")
    missing = sorted(repositories - completed_pipeline_runs.keys())
    if missing:
        return ProjectRunDecision("failed", f"complete pipeline run missing for {missing[0][0]}/{missing[0][1]}")
    stale = sorted(repo for repo in repositories if not is_fresh(completed_pipeline_runs[repo], as_of))
    if stale:
        return ProjectRunDecision("failed", f"complete pipeline run stale or future-dated for {stale[0][0]}/{stale[0][1]}")
    return ProjectRunDecision("allowed")


def survey_source_timestamp(
    survey_rounds: list[dict], survey_answers: list[dict], *,
    season_type: str, season_year: int, as_of: datetime,
) -> datetime | None:
    """Return conservative T3.4 freshness; season is joined through round_id."""
    rounds = [row for row in survey_rounds
              if row.get("season_type") == season_type and row.get("season_year") == season_year]
    if not rounds or len({row.get("round_id") for row in rounds}) != len(rounds):
        return None
    round_ids = {row.get("round_id") for row in rounds}
    answers = [row for row in survey_answers if row.get("round_id") in round_ids]
    timestamps = [row.get("retrieved_at") for row in [*rounds, *answers]]
    # T3.4 survey_rounds is the fetch evidence, so a fresh round remains valid
    # when its answer export is empty.
    if any(not isinstance(stamp, datetime) or stamp.tzinfo is None for stamp in timestamps):
        return None
    if any(stamp > as_of for stamp in timestamps):
        return max(stamp for stamp in timestamps if stamp > as_of)
    return min(timestamps)


def sow_source_timestamp(
    sow_documents: list[dict], *, project_pk: str | None = None,
    season_type: str, season_year: int, as_of: datetime,
) -> datetime | None:
    """Read T5.3 sow_documents.retrieved_at for the matching project and season."""
    documents = [
        row for row in sow_documents
        if (project_pk is None or row.get("project_pk") == project_pk)
        and row.get("season_type") == season_type
        and row.get("season_year") == season_year
    ]
    if not documents:
        return None
    timestamps = [row.get("retrieved_at") for row in documents]
    if any(not isinstance(stamp, datetime) or stamp.tzinfo is None for stamp in timestamps):
        return None
    future = [stamp for stamp in timestamps if stamp > as_of]
    return max(future) if future else min(timestamps)


def complete_pipeline_run_manifest(
    repositories: set[tuple[str, str]], pipeline_runs: list[dict], as_of: datetime,
) -> dict[tuple[str, str], datetime]:
    """Select latest qualifying T2 pipeline_runs row per expected repo."""
    selected: dict[tuple[str, str], datetime] = {}
    for row in pipeline_runs:
        key = (row.get("organization"), row.get("repository"))
        completed = row.get("completed_at")
        if (key in repositories and row.get("status") == "complete"
                and isinstance(completed, datetime) and completed.tzinfo is not None
                and as_of.tzinfo is not None
                and (key not in selected or completed > selected[key])):
            selected[key] = completed
    return selected


@dataclass(frozen=True)
class ProjectGateTables:
    """Exact production contracts; tests may supply explicitly named local fixtures."""

    project_runs: str = "horizon_projects.project_runs"
    source_runs: str = "horizon_gt_features.project_source_runs"
    projects: str = "horizon_gt_features.projects"
    repositories: str = "horizon_gt_features.project_repositories"
    pull_requests: str = "horizon_gt_features.gitea_pull_requests"
    pipeline_runs: str = "horizon_gt_features.pipeline_runs"
    survey_rounds: str = "horizon_gt_features.survey_rounds"
    survey_answers: str = "horizon_gt_features.survey_answers"
    sow_documents: str = "horizon_projects.sow_documents"


def _table_exists(connection, name: str) -> bool:
    return connection.execute("SELECT to_regclass(%s) IS NOT NULL", (name,)).fetchone()[0]


def _identifier(name: str):
    parts = name.split(".")
    if len(parts) != 2 or not all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", p) for p in parts):
        raise ValueError("Gate contract names must be schema-qualified SQL identifiers.")
    return sql.Identifier(*parts)


def apply_project_run_gate_from_database(
    postgres,
    *,
    run_id: str,
    season_type: str,
    season_year: int,
    as_of: datetime,
    tables: ProjectGateTables = ProjectGateTables(),
) -> ProjectRunDecision:
    """Read exact source contracts and atomically mark an existing run failed.

    This adapter only updates the run's failure state. It never writes a success
    state or touches the publication pointer. Missing feature contracts fail closed.
    """
    refs = {field: _identifier(value) for field, value in tables.__dict__.items()}
    with postgres.connect() as connection:
        project_run_ref = refs["project_runs"]
        if not _table_exists(connection, tables.project_runs):
            decision = ProjectRunDecision("failed", "project run contract unavailable")
        else:
            run_row = connection.execute(
                sql.SQL("SELECT status, failure_reason FROM {} WHERE run_id = %s").format(project_run_ref),
                (run_id,),
            ).fetchone()
            if run_row is None:
                decision = ProjectRunDecision("failed", "project run row unavailable")
            elif run_row[0] == "published":
                decision = ProjectRunDecision("failed", "project run already published")
            elif run_row[0] == "failed":
                decision = ProjectRunDecision("failed", run_row[1] or "project run failed")
            elif run_row[0] not in {"running", "computed"}:
                decision = ProjectRunDecision("failed", "project run state unavailable")
            else:
                decision = _evaluate_project_gate_from_connection(
                    connection, refs, tables, season_type, season_year, as_of
                )
                if decision.status == "failed":
                    updated = connection.execute(
                        sql.SQL("UPDATE {} SET status='failed', failure_reason=%s "
                                "WHERE run_id=%s AND status IN ('running','computed')").format(project_run_ref),
                        (decision.reason, run_id),
                    )
                    if updated.rowcount != 1:
                        decision = ProjectRunDecision("failed", "project run state changed during gate")
    return decision


def _evaluate_project_gate_from_connection(connection, refs, tables, season_type, season_year, as_of):
    required = (
        "source_runs", "projects", "repositories", "pull_requests", "pipeline_runs",
        "survey_rounds", "survey_answers", "sow_documents",
    )
    missing = [name for name in required if not _table_exists(connection, getattr(tables, name))]
    if missing:
        if "survey_rounds" in missing or "survey_answers" in missing:
            reason = "survey source contract unavailable"
        elif "sow_documents" in missing:
            reason = "SOW source contract unavailable"
        elif "pipeline_runs" in missing:
            reason = "repository pipeline run contract unavailable"
        else:
            reason = "project source contract unavailable"
        return ProjectRunDecision("failed", reason)
    if as_of.tzinfo is None:
        return ProjectRunDecision("failed", "reporting as_of is timezone-naive")

    project_rows = connection.execute(
        sql.SQL("SELECT project_pk, archived, retrieved_at FROM {} "
                "WHERE season_type=%s AND season_year=%s").format(refs["projects"]),
        (season_type, season_year),
    ).fetchall()
    if not project_rows:
        return ProjectRunDecision("failed", "project source manifest is empty")
    project_count = len(project_rows)
    project_pks = {row[0] for row in project_rows}
    active_pks = {row[0] for row in project_rows if not row[1]}

    all_repo_rows = connection.execute(
        sql.SQL("SELECT project_pk, organization, repository, retrieved_at FROM {} "
                "WHERE project_pk = ANY(%s)").format(refs["repositories"]),
        (list(project_pks),),
    ).fetchall()
    repo_rows = [row for row in all_repo_rows if row[0] in active_pks]
    repositories = {(row[1], row[2]) for row in repo_rows}
    repo_counts: dict[str, int] = {}
    for project_pk, _, _, _ in repo_rows:
        repo_counts[project_pk] = repo_counts.get(project_pk, 0) + 1
    if any(repo_counts.get(pk, 0) == 0 for pk in active_pks):
        return ProjectRunDecision("failed", "project repository manifest incomplete")

    manifest = connection.execute(
        sql.SQL("SELECT completed_at, persisted_counts FROM {} "
                "WHERE season_type=%s AND season_year=%s AND status='complete' "
                "ORDER BY completed_at DESC LIMIT 1").format(refs["source_runs"]),
        (season_type, season_year),
    ).fetchone()
    if manifest is None:
        return ProjectRunDecision("failed", "project source manifest incomplete")
    counts = manifest[1] or {}
    try:
        manifest_complete = (
            int(counts.get("projects", -1)) == project_count
            and int(counts.get("project_repositories", -1)) == len(all_repo_rows)
        )
    except (TypeError, ValueError):
        manifest_complete = False
    project_timestamps = [row[2] for row in project_rows] + [row[3] for row in repo_rows]
    if manifest[0] is not None:
        project_timestamps.append(manifest[0])
    project_at = None
    if project_timestamps and all(isinstance(stamp, datetime) and stamp.tzinfo is not None
                                  for stamp in project_timestamps):
        if any(not is_fresh(stamp, as_of) for stamp in project_timestamps):
            return ProjectRunDecision("failed", "project source missing, stale, or future-dated")
        project_at = min(project_timestamps)

    pr_timestamps = connection.execute(
        sql.SQL("SELECT retrieved_at FROM {} WHERE (organization,repository) IN "
                "(SELECT * FROM unnest(%s::text[], %s::text[]))").format(refs["pull_requests"]),
        ([key[0] for key in repositories], [key[1] for key in repositories]),
    ).fetchall()
    try:
        reported_pr_count = int(counts.get("gitea_pull_requests", -1))
        pull_request_manifest_complete = reported_pr_count == len(pr_timestamps)
    except (TypeError, ValueError):
        pull_request_manifest_complete = False
    if not pull_request_manifest_complete:
        return ProjectRunDecision("failed", "pull request source manifest incomplete")
    # A verified empty PR fetch has no row-level timestamp; its complete source
    # manifest timestamp is the authoritative retrieval evidence.
    pull_values = [row[0] for row in pr_timestamps] or [manifest[0]]
    if any(not isinstance(stamp, datetime) or stamp.tzinfo is None
           or not is_fresh(stamp, as_of) for stamp in pull_values):
        return ProjectRunDecision("failed", "pull request source missing, stale, or future-dated")
    pull_at = min(pull_values)
    survey_round_rows = connection.execute(
        sql.SQL("SELECT round_id, retrieved_at FROM {} WHERE season_type=%s AND season_year=%s")
        .format(refs["survey_rounds"]), (season_type, season_year),
    ).fetchall()
    survey_answer_rows = connection.execute(
        sql.SQL("SELECT a.round_id, a.retrieved_at FROM {} a JOIN {} r USING(round_id) "
                "WHERE r.season_type=%s AND r.season_year=%s")
        .format(refs["survey_answers"], refs["survey_rounds"]), (season_type, season_year),
    ).fetchall()
    survey_at = survey_source_timestamp(
        [{"round_id": row[0], "season_type": season_type, "season_year": season_year,
          "retrieved_at": row[1]} for row in survey_round_rows],
        [{"round_id": row[0], "retrieved_at": row[1]} for row in survey_answer_rows],
        season_type=season_type, season_year=season_year, as_of=as_of,
    )
    sow_rows = connection.execute(
        sql.SQL("SELECT project_pk, season_type, season_year, retrieved_at FROM {} "
                "WHERE season_type=%s AND season_year=%s")
        .format(refs["sow_documents"]), (season_type, season_year),
    ).fetchall()
    sow_at = sow_source_timestamp(
        [{"project_pk": row[0], "season_type": row[1], "season_year": row[2], "retrieved_at": row[3]}
         for row in sow_rows],
        season_type=season_type, season_year=season_year, as_of=as_of,
    )

    pipeline_rows = connection.execute(
        sql.SQL("SELECT organization, repository, status, completed_at FROM {}").format(refs["pipeline_runs"])
    ).fetchall()
    completed = complete_pipeline_run_manifest(
        repositories,
        [{"organization": row[0], "repository": row[1], "status": row[2], "completed_at": row[3]}
         for row in pipeline_rows],
        as_of,
    )
    return project_run_gate(
        project_source_at=project_at,
        pull_requests_source_at=pull_at,
        survey_source_at=survey_at,
        sow_source_at=sow_at,
        repositories=repositories,
        completed_pipeline_runs=completed,
        as_of=as_of,
        project_count=project_count,
        project_manifest_complete=manifest_complete,
        pull_request_manifest_complete=pull_request_manifest_complete,
        pull_request_manifest_repositories=repositories,
        survey_contract_available=True,
        sow_contract_available=True,
    )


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
    """Allow known exception categories only; discard all exception messages."""
    line = error.splitlines()[0] if error.splitlines() else "UnknownError"
    match = _ERROR_TYPE.match(line.strip())
    return _SAFE_ERROR_TYPES.get(match.group(1), "PipelineError: details redacted")[:limit] if match else "PipelineError: details redacted"


def _safe_identifier(value: str, *, repository: bool = False) -> str:
    pattern = _SAFE_REPOSITORY if repository else _SAFE_ID
    if _SENSITIVE_IDENTIFIER.search(value):
        return "[redacted]"
    if repository:
        return value if pattern.fullmatch(value) else "[redacted]"
    if value in _JOB_CONTEXTS or value in _STEP_CONTEXTS or _RUN_ID.fullmatch(value):
        return value
    dagster_asset_prefix = "horizon_gt_features__"
    if value.startswith(dagster_asset_prefix) and value[len(dagster_asset_prefix):] in _STEP_CONTEXTS:
        return value
    if re.fullmatch(r"(?:project|ranking)_failed_[0-9a-fA-F-]{36}", value):
        return value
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
        path_match = re.fullmatch(r"/runs/([^/]{1,120})", parsed.path)
        if not path_match or not _RUN_ID.fullmatch(path_match.group(1)):
            return "[run URL unavailable]"
        path = parsed.path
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
        "project source manifest is empty",
        "project source manifest incomplete",
        "project source contract unavailable",
        "pull request source missing, stale, or future-dated",
        "pull request source manifest incomplete",
        "pull request repository manifest incomplete",
        "project repository manifest is empty",
        "project repository manifest incomplete",
        "survey source contract unavailable",
        "SOW source contract unavailable",
        "survey source missing, stale, or future-dated",
        "SOW source missing, stale, or future-dated",
        "repository pipeline run contract unavailable",
        "project run contract unavailable",
        "project run row unavailable",
        "project run already published",
        "project run state unavailable",
        "project run state changed during gate",
        "project run failed",
    }
    safe_reason = reason if reason in allowed_reasons else "project publication gate failed"
    safe_name = name if _RUN_ID.fullmatch(name) else "unknown"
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
        f"Job: {_safe_identifier(f'{safe_kind}_failed_{safe_name}')}",
        "Failed step: publication_gate",
    ]
    if repository:
        lines.append(f"Repository: {_safe_identifier(repository, repository=True)}")
    lines.extend([f"Error: {safe_reason}", f"Run: {_safe_run_url(run_url)}"])
    return "\n".join(lines)
