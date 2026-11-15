"""Failure notifications. Webhook delivery is entirely disabled without a URL."""

from __future__ import annotations

import os
import json
from datetime import datetime, timezone

import httpx
from dagster import RunFailureSensorContext, SensorEvaluationContext, SensorResult, SkipReason, RunRequest, run_failure_sensor, sensor, DagsterRunStatus, RunsFilter
from psycopg import sql

from .monitoring import (format_failure_message, format_logical_failure,
                         project_dispatch_ready, weekly_ranking_should_launch)
from .config import get_pipeline_settings
from .assets.project_sources import blame_run_requests


def project_execution_lineage_ids(instance, dagster_run) -> list[str]:
    """Return this execution and its actual retry ancestry, newest first."""
    ordered: list[str] = []
    pending = [dagster_run.run_id, dagster_run.parent_run_id, dagster_run.root_run_id]
    while pending:
        run_id = pending.pop(0)
        if not run_id or run_id in ordered:
            continue
        ordered.append(run_id)
        ancestor = instance.get_run_by_id(run_id)
        if ancestor is not None:
            pending.extend([ancestor.parent_run_id, ancestor.root_run_id])
    return ordered


def repository_fanout_batch(repositories, active_repositories, launched_repositories, limit=4):
    """Select a deterministic batch while reserving all queued/running slots."""
    capacity = max(0, limit - len(active_repositories))
    launched = set(launched_repositories)
    def slug(repo):
        return f"{repo[0]}/{repo[1]}" if isinstance(repo, tuple) else repo
    pending = [repo for repo in sorted(set(repositories)) if slug(repo) not in launched]
    return pending[:capacity]


def post_slack_message(message: str, *, webhook_url: str | None = None) -> bool:
    """Post one sanitized message; no webhook means a safe local no-op."""
    url = webhook_url if webhook_url is not None else os.getenv("HORIZON_SLACK_WEBHOOK_URL")
    if not url:
        return False
    response = httpx.post(url, json={"text": message}, timeout=10.0)
    response.raise_for_status()
    return True


def notify_logical_failure(*, kind: str, name: str, reason: str, run_url: str,
                           repository: str | None = None,
                           webhook_url: str | None = None) -> bool:
    """Call from a run-gate adapter when status fails without a Dagster step error."""
    return post_slack_message(
        format_logical_failure(kind=kind, name=name, reason=reason,
                               run_url=run_url, repository=repository),
        webhook_url=webhook_url,
    )


def failure_message_for_context(context: RunFailureSensorContext) -> str:
    url_base = os.getenv("DAGSTER_WEBSERVER_URL", "http://localhost:3000").rstrip("/")
    run = context.dagster_run
    step_events = context.get_step_failure_events()
    if step_events:
        event = step_events[-1]
        event_data = event.event_specific_data
        error_info = event_data.error
        cause = getattr(error_info, "cause", None)
        error = getattr(cause, "message", None) or getattr(error_info, "message", None)
        step = event.step_key or "run"
    else:
        event = context.failure_event
        event_data = getattr(event, "event_specific_data", None)
        error_info = getattr(event_data, "error", None)
        error = getattr(error_info, "message", None) or getattr(event, "message", None) or "UnknownError"
        step = getattr(event, "step_key", None) or getattr(event_data, "step_key", None) or "run"
    return format_failure_message(
        job=run.job_name,
        step=step,
        error=error,
        run_url=f"{url_base}/runs/{run.run_id}",
        repository=run.tags.get("horizon/repository"),
    )


@run_failure_sensor(name="horizon_run_failure_sensor", minimum_interval_seconds=1)
def horizon_run_failure_sensor(context: RunFailureSensorContext):
    """Alert on failed Dagster runs; message contains no config or event payload."""
    message = failure_message_for_context(context)
    if not post_slack_message(message):
        return SkipReason("HORIZON_SLACK_WEBHOOK_URL is not configured")
    return None


@sensor(
    name="horizon_logical_failure_sensor",
    minimum_interval_seconds=60,
    required_resource_keys={"postgres"},
    description=(
        "Polls exact Track 5 project_runs and Track 4 ranking_runs failure states; "
        "missing contracts are surfaced as SkipReason."
    ),
)
def horizon_logical_failure_sensor(context: SensorEvaluationContext):
    """Alert once for each failed logical run, even when its Dagster run succeeded."""
    try:
        cursor = json.loads(context.cursor) if context.cursor else {"sent": []}
        sent = set(cursor.get("sent", []))
        if not isinstance(cursor, dict) or not isinstance(cursor.get("sent", []), list):
            return SkipReason("Logical failure sensor cursor is invalid; reset the sensor cursor.")
    except (json.JSONDecodeError, AttributeError, TypeError):
        return SkipReason("Logical failure sensor cursor is invalid; reset the sensor cursor.")

    table_specs = (
        ("project", "horizon_projects.project_runs", "run_id"),
        ("ranking", "horizon_ranking.ranking_runs", "dagster_run_id"),
    )
    missing = []
    events = []
    postgres = context.resources.postgres
    with postgres.connect() as connection:
        for kind, table_name, run_id_column in table_specs:
            if not connection.execute("SELECT to_regclass(%s) IS NOT NULL", (table_name,)).fetchone()[0]:
                missing.append(table_name)
                continue
            schema_name, relation_name = table_name.split(".")
            relation = sql.Identifier(schema_name, relation_name)
            if kind == "project":
                rows = connection.execute(
                    sql.SQL("SELECT {}, failure_reason, created_at FROM {} WHERE status='failed'")
                    .format(sql.Identifier(run_id_column), relation)
                ).fetchall()
            else:
                rows = connection.execute(
                    sql.SQL("SELECT {}, failure_reason, created_at FROM {} WHERE status='failed'")
                    .format(sql.Identifier(run_id_column), relation)
                ).fetchall()
            for run_id, reason, created_at in rows:
                key = f"{kind}:{run_id}"
                if key not in sent:
                    events.append((created_at, run_id, kind, reason, key))
    if not events:
        if missing:
            return SkipReason("Logical failure monitoring contract unavailable: " + ", ".join(missing))
        return SkipReason("No unalerted failed project or ranking runs.")

    events.sort(key=lambda row: (row[0] is None, row[0], str(row[1]), row[2]))
    created_at, run_id, kind, reason, key = events[0]
    if created_at is None or created_at.tzinfo is None:
        return SkipReason("Logical failure row has an invalid created_at; cursor was not advanced.")
    url_base = os.getenv("DAGSTER_WEBSERVER_URL", "http://localhost:3000").rstrip("/")
    message = format_logical_failure(
        kind=kind,
        name=str(run_id),
        reason=reason or f"{kind} run failed",
        run_url=f"{url_base}/runs/{run_id}",
    )
    if not post_slack_message(message):
        return SkipReason("HORIZON_SLACK_WEBHOOK_URL is not configured; cursor was not advanced.")
    sent.add(key)
    next_cursor = json.dumps({"sent": sorted(sent)}, separators=(",", ":"))
    partial = f" Missing contract(s): {', '.join(missing)}." if missing else ""
    return SensorResult(
        cursor=next_cursor,
        skip_reason=SkipReason(f"Alerted one logical failure.{partial}") if missing else None,
    )


@sensor(name="weekly_repository_fanout_sensor", job_name="blame_ownership", minimum_interval_seconds=30,
        required_resource_keys={"postgres"}, description="Launches current-week repository runs, capped at four active runs.")
def weekly_repository_fanout_sensor(context: SensorEvaluationContext):
    """Fan out from a successful weekly source run, reserving slots across ticks."""
    settings = get_pipeline_settings()
    season_type = (settings.season_type or "FALL").upper()
    season_year = int(settings.season_year or 2026)
    successful_sources = context.instance.get_run_records(
        filters=RunsFilter(job_name="weekly_sources", statuses=[DagsterRunStatus.SUCCESS])
    )
    successful_sources = [record for record in successful_sources
                          if record.dagster_run.tags.get("horizon/season") == f"{season_type}-{season_year}"
                          and record.dagster_run.tags.get("horizon/week")]
    if not successful_sources:
        return SkipReason("Waiting for a successful tagged weekly_sources run.")
    source_run = successful_sources[0].dagster_run
    iso_week = source_run.tags["horizon/week"]
    season = source_run.tags["horizon/season"]
    try:
        cursor = json.loads(context.cursor) if context.cursor else {"pending": {}}
        pending_by_source = cursor.get("pending") if isinstance(cursor, dict) else None
        if not isinstance(pending_by_source, dict) or any(
            not isinstance(source_id, str) or not isinstance(slugs, list)
            or any(not isinstance(slug, str) for slug in slugs)
            for source_id, slugs in pending_by_source.items()
        ):
            return SkipReason("Fanout cursor is invalid; reset it explicitly before continuing.")
    except (json.JSONDecodeError, TypeError):
        return SkipReason("Fanout cursor is invalid; reset it explicitly before continuing.")
    repos = context.resources.postgres.read_project_repositories(season_type, season_year)
    if not repos:
        return SkipReason("No selected project repositories are available from the current source manifest.")
    all_runs = context.instance.get_runs(filters=RunsFilter(job_name="blame_ownership"))
    active_statuses = {DagsterRunStatus.NOT_STARTED, DagsterRunStatus.QUEUED,
                       DagsterRunStatus.STARTING, DagsterRunStatus.STARTED,
                       DagsterRunStatus.CANCELING}
    active = [run.run_id for run in all_runs
              if run.status in active_statuses and run.tags.get("horizon/repository")]
    active_repository_slugs = {run.tags.get("horizon/repository") for run in all_runs
                               if run.status in active_statuses
                               and run.tags.get("horizon/repository")}
    launched = {run.tags.get("horizon/repository") for run in all_runs
                if run.tags.get("horizon/source_run_id") == source_run.run_id}
    actual_pairs = {(run.tags.get("horizon/source_run_id"), run.tags.get("horizon/repository"))
                    for run in all_runs if run.tags.get("horizon/source_run_id")}
    reserved_by_source = {
        source_id: set(slugs) - {repo for run_source, repo in actual_pairs if run_source == source_id}
        for source_id, slugs in pending_by_source.items()
    }
    reserved_by_source = {key: sorted(value) for key, value in reserved_by_source.items() if value}
    reserved_count = sum(len(slugs) for slugs in reserved_by_source.values())
    reserved_slugs = {slug for slugs in reserved_by_source.values() for slug in slugs}
    pending = repository_fanout_batch(
        repos, active + ["pending-reservation"] * reserved_count,
        {pair for pair in launched if pair} | reserved_slugs | active_repository_slugs, limit=4
    )
    requests = []
    for req in blame_run_requests(pending):
        repo = req.tags["horizon/repository"]
        requests.append(RunRequest(run_key=f"{iso_week}:{season}:{repo}:{source_run.run_id}", job_name=req.job_name,
            run_config=req.run_config,
            tags={**req.tags, "horizon/week": iso_week, "horizon/season": season,
                  "horizon/phase": "repository", "horizon/source_run_id": source_run.run_id}))
    current_reservations = set(reserved_by_source.get(source_run.run_id, []))
    current_reservations.update(req.tags["horizon/repository"] for req in requests)
    if current_reservations:
        reserved_by_source[source_run.run_id] = sorted(current_reservations)
    else:
        reserved_by_source.pop(source_run.run_id, None)
    pending_by_source = reserved_by_source
    next_cursor = json.dumps({"pending": pending_by_source}, separators=(",", ":"))
    return SensorResult(run_requests=requests, cursor=next_cursor,
                        skip_reason=SkipReason("No repository fanout capacity is available this tick.") if not requests else None)


def make_weekly_projects_sensor(target_job=None):
    """Build the repository gate sensor; production passes no target until T5 exists."""
    @sensor(name="weekly_projects_sensor", job=target_job, minimum_interval_seconds=60,
            required_resource_keys={"postgres"}, description="Waits for expected repository completion or independently fresh pipeline manifests.")
    def evaluate(context: SensorEvaluationContext):
        from .config import get_pipeline_settings
        settings = get_pipeline_settings()
        season_type = (settings.season_type or "FALL").upper()
        season_year = int(settings.season_year or 2026)
        season = f"{season_type}-{season_year}"
        repositories = context.resources.postgres.read_project_repositories(season_type, season_year)
        expected = {f"{org}/{repo}" for org, repo in repositories}
        if not expected:
            return SkipReason("Waiting for a non-empty selected repository source manifest.")
        source_records = context.instance.get_run_records(
            filters=RunsFilter(job_name="weekly_sources", statuses=[DagsterRunStatus.SUCCESS])
        )
        source_records = [row for row in source_records if
                          row.dagster_run.tags.get("horizon/season") == season
                          and row.dagster_run.tags.get("horizon/week")]
        if not source_records:
            return SkipReason("Waiting for a successful tagged weekly_sources run.")
        source_id = source_records[0].dagster_run.run_id
        week = source_records[0].dagster_run.tags["horizon/week"]
        records = context.instance.get_run_records(filters=RunsFilter(job_name="blame_ownership"))
        terminal_statuses = {DagsterRunStatus.SUCCESS, DagsterRunStatus.FAILURE,
                             DagsterRunStatus.CANCELED}
        active_statuses = {DagsterRunStatus.NOT_STARTED, DagsterRunStatus.QUEUED,
                           DagsterRunStatus.STARTING, DagsterRunStatus.STARTED,
                           DagsterRunStatus.CANCELING}
        terminal, active = set(), set()
        for record in records:
            run = record.dagster_run
            repo = run.tags.get("horizon/repository")
            if repo not in expected:
                continue
            if run.status in active_statuses:
                active.add(repo)
            if run.tags.get("horizon/source_run_id") == source_id and run.status in terminal_statuses:
                terminal.add(repo)
        fresh = context.resources.postgres.read_latest_completed_pipeline_times(repositories)
        ready, reason = project_dispatch_ready(expected, terminal, active, fresh, datetime.now(timezone.utc))
        if not ready:
            return SkipReason(f"Waiting for repository gate: {reason}.")
        if target_job is None:
            return SkipReason("Repository gate is satisfied, but weekly_projects cannot launch until T5 project assets are registered.")
        return RunRequest(run_key=f"{week}:{season}:projects:{source_id}", job_name="weekly_projects",
                          tags={"horizon/week": week, "horizon/season": season,
                                "horizon/phase": "projects", "horizon/source_run_id": source_id})
    return evaluate


def make_weekly_ranking_sensor(target_job=None):
    """Build ranking launcher; it can target contract fixtures without registering fake production jobs."""
    @sensor(name="weekly_ranking_sensor", job=target_job, minimum_interval_seconds=60,
            required_resource_keys={"postgres"}, description="Starts ranking after weekly_projects success or failure using the last good project publication.")
    def evaluate(context: SensorEvaluationContext):
        from .config import get_pipeline_settings
        settings = get_pipeline_settings()
        season_type = (settings.season_type or "FALL").upper()
        season_year = int(settings.season_year or 2026)
        season = f"{season_type}-{season_year}"
        source_records = context.instance.get_run_records(
            filters=RunsFilter(job_name="weekly_sources", statuses=[DagsterRunStatus.SUCCESS])
        )
        sources = [row.dagster_run for row in source_records
                   if row.dagster_run.tags.get("horizon/season") == season
                   and row.dagster_run.tags.get("horizon/week")]
        if not sources:
            return SkipReason("Waiting for a successful tagged weekly_sources run in the configured season.")
        source_run = sources[0]
        source_id = source_run.run_id
        week = source_run.tags["horizon/week"]
        records = context.instance.get_run_records(filters=RunsFilter(job_name="weekly_projects"))
        terminal = [row.dagster_run for row in records
                    if row.dagster_run.status in {DagsterRunStatus.SUCCESS, DagsterRunStatus.FAILURE}
                    and row.dagster_run.tags.get("horizon/week") == week
                    and row.dagster_run.tags.get("horizon/season") == season
                    and row.dagster_run.tags.get("horizon/source_run_id") == source_id]
        if not terminal:
            return SkipReason(f"Waiting for weekly_projects success or failure for {week} {season}.")
        project_run = terminal[0]
        status = project_run.status.value
        logical_failed = False
        postgres = context.resources.postgres
        project_publication_id = None
        project_business_run_id = None
        if status == "SUCCESS":
            contract_available, project_business_run_id, logical_status = postgres.read_project_run_for_executions(
                project_execution_lineage_ids(context.instance, project_run), season_type, season_year
            )
            if not contract_available or project_business_run_id is None or logical_status is None:
                return SkipReason("weekly_projects run manifest is unavailable; ranking trigger state is unknown.")
            logical_failed = logical_status == "failed"
            if logical_status == "published":
                publication_available, project_publication_id = postgres.read_project_publication_for_run(
                    project_business_run_id, season_type, season_year
                )
                if not publication_available or project_publication_id != project_business_run_id:
                    return SkipReason("The successful weekly_projects business run has no matching immutable project publication.")
            elif not logical_failed:
                return SkipReason(f"weekly_projects logical state {logical_status!r} is not terminal for ranking.")
        else:
            # Failed jobs can fail before project_run is materialized; when the
            # manifest exists, preserve its business ID alongside the execution ID.
            contract_available, project_business_run_id, _ = postgres.read_project_run_for_executions(
                project_execution_lineage_ids(context.instance, project_run), season_type, season_year
            )
            if not contract_available:
                project_business_run_id = None
        failed = status == "FAILURE" or logical_failed
        if target_job is None:
            outcome = "logical failure" if logical_failed else status.lower()
            return SkipReason(f"weekly_projects {outcome} observed; weekly_ranking cannot launch until T4 ranking assets are registered.")
        if failed:
            publication_available, previous_projects_run_id = postgres.read_project_publication(season_type, season_year)
            if not publication_available:
                return SkipReason("horizon_api.publications contract is unavailable; prior-project fallback cannot be resolved.")
            if previous_projects_run_id:
                ledger_available, validated_id = postgres.read_project_publication_for_run(
                    previous_projects_run_id, season_type, season_year
                )
                if not ledger_available or validated_id != previous_projects_run_id:
                    return SkipReason("The prior project publication pointer has no valid immutable season ledger.")
            project_publication_id = previous_projects_run_id
        return RunRequest(run_key=f"{week}:{season}:ranking:{project_run.run_id}", job_name="weekly_ranking",
                          tags={"horizon/week": week, "horizon/season": season,
                                "horizon/phase": "ranking",
                                "horizon/project_publication_id": project_publication_id or "none",
                                "horizon/project_business_run_id": project_business_run_id or "none",
                                "horizon/project_trigger_execution_id": project_run.run_id,
                                "horizon/source_run_id": source_id,
                                "horizon/project_fallback": "true" if failed else "false"},
                          run_config={"ops": {"horizon_ranking__ranking_run": {"config": {
                              "season_type": season_type, "season_year": season_year,
                              "pin_project_publication": True,
                              "project_publication_id": project_publication_id,
                          }}}})
    return evaluate


weekly_projects_sensor = make_weekly_projects_sensor()
weekly_ranking_sensor = make_weekly_ranking_sensor()
