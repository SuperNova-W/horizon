"""Failure notifications. Webhook delivery is entirely disabled without a URL."""

from __future__ import annotations

import os

import httpx
from dagster import RunFailureSensorContext, SkipReason, run_failure_sensor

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
