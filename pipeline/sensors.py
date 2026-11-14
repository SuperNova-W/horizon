"""Failure notifications. Webhook delivery is entirely disabled without a URL."""

from __future__ import annotations

import os
import json

import httpx
from dagster import RunFailureSensorContext, SensorEvaluationContext, SensorResult, SkipReason, run_failure_sensor, sensor
from psycopg import sql

from .monitoring import format_failure_message, format_logical_failure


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
