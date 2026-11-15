"""Pure T4.4 delivery-against-SOW metric calculations."""
from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

from .metrics_code import MetricValue

CLUB_TZ = ZoneInfo("America/New_York")
ENGINEER_KEYS = ("verified_completion", "on_time_rate")
LEAD_KEYS = ("team_verified_completion", "team_on_time_rate")


def _aware(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamps must be timezone-aware")
    # Normalize before ordering: datetimes with the same ZoneInfo instance can
    # compare by wall time across a repeated DST fold.
    return value.astimezone(timezone.utc)


def _local_day(value: datetime | date) -> date:
    return _aware(value).astimezone(CLUB_TZ).date() if isinstance(value, datetime) else value


def _metric(key: str, value: float | None, reason: str | None, evidence: dict) -> MetricValue:
    return MetricValue(key, value, reason, evidence)


def apply_overrides(tasks: Iterable[dict], statuses: dict[str, dict], overrides: Iterable[dict], as_of: datetime) -> dict[str, dict]:
    """Apply latest eligible override; NULL fields inherit, empty owners replace."""
    cutoff = _aware(as_of)
    latest: dict[str, dict] = {}
    for override in overrides:
        set_at = _aware(override["set_at"])
        if set_at > cutoff:
            continue
        task_id = str(override["task_id"])
        prior = latest.get(task_id)
        if prior is None or (set_at, str(override["override_id"])) > (
            _aware(prior["set_at"]), str(prior["override_id"])
        ):
            latest[task_id] = override
    result: dict[str, dict] = {}
    for task in tasks:
        task_id = str(task["task_id"])
        if task_id not in statuses:
            raise ValueError("selected SOW task has no status in the frozen project run")
        status = dict(statuses[task_id])
        override = latest.get(task_id)
        if override is not None:
            completion = override.get("completion")
            if completion is not None:
                status["completion"] = completion
                status["completion_value"] = {"done": 1.0, "partial": 0.5, "not_done": 0.0}[completion]
                status["completed_at"] = (
                    override["set_at"] if completion == "done" and status.get("completed_at") is None
                    else status.get("completed_at") if completion == "done" else None
                )
            if override.get("owner_pks") is not None:
                status["owner_pks"] = list(override["owner_pks"])
        result[task_id] = status
    return result


def due_tasks(tasks: Iterable[dict], *, as_of: datetime, window_end: date) -> list[dict]:
    today = _local_day(as_of)
    if not isinstance(window_end, date) or isinstance(window_end, datetime):
        raise ValueError("window_end must be a calendar date")
    return [task for task in tasks if (task.get("due_date") is not None and task["due_date"] <= today)
            or (task.get("due_date") is None and today >= window_end)]


def compute_delivery_metrics(*, member: dict, tasks: list[dict], statuses: dict[str, dict],
                             overrides: list[dict], as_of: datetime, window_end: date,
                             has_sow: bool = True) -> list[MetricValue]:
    """Return exact role-specific T4.4 metrics using selected private task rows."""
    _aware(as_of)
    if member["role"] not in {"engineer", "tech_lead"}:
        raise ValueError(f"unsupported ranked role: {member['role']}")
    if not has_sow:
        keys = ENGINEER_KEYS if member["role"] == "engineer" else LEAD_KEYS
        return [_metric(key, None, "no_sow", _empty_evidence()) for key in keys]
    effective = apply_overrides(tasks, statuses, overrides, as_of)
    due = due_tasks(tasks, as_of=as_of, window_end=window_end)
    member_pk = str(member["authentik_user_pk"])
    owned = due if member["role"] == "tech_lead" else [
        task for task in due if member_pk in {str(pk) for pk in effective[str(task["task_id"])].get("owner_pks", ())}
    ]
    key_completion, key_ontime = LEAD_KEYS if member["role"] == "tech_lead" else ENGINEER_KEYS
    if member["role"] == "engineer" and not owned:
        reason = "no_owned_tasks"
        return [_metric(key_completion, None, reason, _empty_evidence()),
                _metric(key_ontime, None, reason, _empty_evidence())]
    if member["role"] == "tech_lead" and not owned:
        completion = _metric(key_completion, None, "no_due_tasks", _empty_evidence())
    else:
        completion = _metric(key_completion, sum(float(effective[str(t["task_id"])]["completion_value"]) for t in owned) / len(owned), None,
            _evidence(owned, effective))
    done = [t for t in owned if effective[str(t["task_id"])]["completion_value"] == 1 and t.get("due_date") is not None]
    if not done:
        ontime = _metric(key_ontime, None, "no_done_tasks", _evidence(owned, effective))
    else:
        on_time_count = sum(1 for t in done if effective[str(t["task_id"])].get("completed_at") is not None
                            and _local_day(effective[str(t["task_id"])]["completed_at"]) <= t["due_date"])
        ontime = _metric(key_ontime, on_time_count / len(done), None, _evidence(owned, effective))
    return [completion, ontime]


def _evidence(tasks: list[dict], statuses: dict[str, dict]) -> dict:
    ordered = sorted(tasks, key=lambda task: str(task.get("task_key", task["task_id"])))
    task_keys = [t.get("task_key", str(t["task_id"])) for t in ordered]
    task_statuses = [statuses[str(t["task_id"])]["completion"] for t in ordered]
    return {"task_keys": task_keys, "task_count": len(ordered), "statuses": task_statuses,
            "task_status_counts": dict(Counter(task_statuses)),
            "matched_pr_numbers": sorted({int(number) for t in ordered
                                           for number in statuses[str(t["task_id"])].get("pr_numbers", ())})}


def _empty_evidence() -> dict:
    return {"task_keys": [], "task_count": 0, "statuses": [], "task_status_counts": {}, "matched_pr_numbers": []}
