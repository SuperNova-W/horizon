"""Week-over-week project changes: pure comparison logic (no database access).

Each project run is compared with two earlier states:

* the last published project run from an earlier calendar week (the baseline) for health,
  SOW task progress and risk flags; and
* the week before the latest complete week, inside the same run's weekly metrics, for PR
  activity.

Every comparison that can be made is returned as a row, including zero and unchanged values,
so the stored table supports analytics. ``notable`` marks the rows the dashboard's "What
Changed This Week" card shows. Messages describe the project, never a person.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, timedelta
from math import isfinite
from typing import Any, Iterable

STATUS_LABEL = {"on_track": "On track", "at_risk": "At risk", "off_track": "Off track",
                "insufficient_data": "Insufficient data"}
STATUS_RANK = {"off_track": 0, "at_risk": 1, "on_track": 2}
SEVERITY_RANK = {"info": 0, "warning": 1, "critical": 2}
RISK_LABEL = {
    "overdue_tasks": "SOW tasks to confirm",
    "no_sow": "no statement of work uploaded",
    "no_recent_merges": "no recent merged PRs",
    "review_bottleneck": "slow first reviews",
    "single_owner": "code ownership concentrated in one person",
    "unresolved_identities": "unresolved contributor identities",
}
# metric_key: (label, kind, better) where better is "higher", "lower" or None (no direction).
ACTIVITY_METRICS = {
    "prs_merged": ("PRs merged", "count", "higher"),
    "prs_opened": ("PRs opened", "count", "higher"),
    "open_prs_end_of_week": ("Open PRs at week end", "count", None),
    "median_time_to_first_review_hours": ("Median time to first review", "hours", "lower"),
    "median_time_to_merge_hours": ("Median time to merge", "hours", "lower"),
}
HEALTH_SCORE_NOTABLE_POINTS = 5.0
COUNT_NOTABLE_MIN = 2.0
HOURS_NOTABLE_MIN = 12.0
RELATIVE_NOTABLE = 0.5
TITLES_IN_MESSAGE = 3

# Display order on the dashboard: lower first.
PRIORITY = {
    ("health_status", "worsened"): 10, ("risk_raised", "critical"): 15, ("risk_raised", "warning"): 20,
    ("risk_severity", "worsened"): 20, ("tasks_newly_overdue", "worsened"): 25,
    ("health_status", "improved"): 30, ("health_status", "neutral"): 32, ("tasks_completed", "improved"): 35,
    ("risk_cleared", "improved"): 40, ("risk_severity", "improved"): 40, ("health_score", "worsened"): 45,
    ("health_score", "improved"): 46, ("sow_breakdown", "neutral"): 50, ("sow_added", "improved"): 50,
    ("sow_removed", "worsened"): 50, ("tasks_reopened", "worsened"): 55, ("activity", "worsened"): 60,
    ("activity", "improved"): 61,
}
DEFAULT_PRIORITY = 90


@dataclass(frozen=True)
class HealthState:
    rubric_version: str
    score: float | None
    status: str


@dataclass(frozen=True)
class TaskState:
    task_id: str
    breakdown_id: str
    title: str
    completion: str  # done | partial | not_done
    timeline_status: str  # done | in_progress | not_started | overdue


@dataclass(frozen=True)
class FlagState:
    severity: str
    message: str


@dataclass(frozen=True)
class ProjectState:
    """One project as one run saw it."""
    health: HealthState | None
    tasks: tuple[TaskState, ...] = ()
    flags: dict[str, FlagState] = field(default_factory=dict)


@dataclass(frozen=True)
class Baseline:
    run_id: str
    week_start: date
    projects: dict[str, ProjectState]


def week_monday(day: date) -> date:
    return day - timedelta(days=day.weekday())


def _clean(value: Any) -> float | None:
    if value is None:
        return None
    number = float(value)
    return number if isfinite(number) else None


def _delta(previous: float | None, current: float | None) -> float | None:
    return None if previous is None or current is None else round(current - previous, 6)


def _plural(count: int, word: str) -> str:
    return f"{count} {word}" if count == 1 else f"{count} {word}s"


def _titles(tasks: list[TaskState]) -> str:
    names = [t.title for t in tasks[:TITLES_IN_MESSAGE]]
    extra = len(tasks) - len(names)
    return ", ".join(names) + (f" and {extra} more" if extra > 0 else "")


def format_hours(hours: float) -> str:
    if hours < 1:
        return "under an hour"
    if hours < 48:
        return _plural(round(hours), "hour")
    return f"{hours / 24:.1f} days"


def _row(key: str, category: str, direction: str, week_start: date, *, previous=None, current=None,
         notable: bool, message: str, evidence: dict | None = None, priority_kind: str | None = None,
         priority_detail: str | None = None) -> dict:
    previous, current = _clean(previous), _clean(current)
    kind = priority_kind or key
    priority = PRIORITY.get((kind, priority_detail or direction), DEFAULT_PRIORITY)
    return {"change_key": key, "category": category, "direction": direction, "week_start": week_start,
            "previous_value": previous, "current_value": current, "delta": _delta(previous, current),
            "notable": notable, "priority": priority, "message": message, "evidence": evidence or {}}


def _health_changes(previous: HealthState, current: HealthState, week: date) -> list[dict]:
    rows = []
    rubric_changed = previous.rubric_version != current.rubric_version
    evidence = {"previous_rubric": previous.rubric_version, "current_rubric": current.rubric_version}
    if rubric_changed:
        rows.append(_row("health_rubric_changed", "health", "neutral", week, notable=False, evidence=evidence,
                         message=(f"Health is now scored with {current.rubric_version} "
                                  f"(was {previous.rubric_version}), so scores are not compared.")))
    status_changed = previous.status != current.status
    if status_changed:
        before, after = STATUS_RANK.get(previous.status), STATUS_RANK.get(current.status)
        direction = ("neutral" if before is None or after is None
                     else "improved" if after > before else "worsened")
        score_note = ""
        if not rubric_changed and previous.score is not None and current.score is not None:
            score_note = f" (score {previous.score:.0f} to {current.score:.0f})"
        elif rubric_changed:
            score_note = f" after the switch to {current.rubric_version}"
        rows.append(_row("health_status", "health", direction, week, previous=before, current=after,
                         notable=True, evidence={**evidence, "previous_status": previous.status,
                                                 "current_status": current.status},
                         message=(f"Health moved from {STATUS_LABEL.get(previous.status, previous.status)} "
                                  f"to {STATUS_LABEL.get(current.status, current.status)}{score_note}.")))
    if not rubric_changed and previous.score is not None and current.score is not None:
        change = current.score - previous.score
        direction = "improved" if change > 0 else "worsened" if change < 0 else "neutral"
        verb = {"improved": "rose", "worsened": "fell", "neutral": "held"}[direction]
        message = (f"Health score held at {current.score:.0f}." if direction == "neutral"
                   else f"Health score {verb} from {previous.score:.0f} to {current.score:.0f}.")
        rows.append(_row("health_score", "health", direction, week, previous=previous.score,
                         current=current.score, message=message, evidence=evidence,
                         notable=abs(change) >= HEALTH_SCORE_NOTABLE_POINTS and not status_changed))
    return rows


def _completion_share(tasks: Iterable[TaskState]) -> float | None:
    tasks = list(tasks)
    if not tasks:
        return None
    return sum(1 if t.completion == "done" else .5 if t.completion == "partial" else 0 for t in tasks) / len(tasks)


def _task_changes(previous: tuple[TaskState, ...], current: tuple[TaskState, ...], week: date) -> list[dict]:
    if not previous and not current:
        return []
    if not previous:
        return [_row("sow_added", "delivery", "improved", week, previous=0, current=len(current), notable=True,
                     message=f"The SOW is now tracked as {_plural(len(current), 'task')}.")]
    if not current:
        return [_row("sow_removed", "delivery", "worsened", week, previous=len(previous), current=0, notable=True,
                     message=f"SOW tasks are no longer tracked (was {_plural(len(previous), 'task')}).")]
    before_breakdowns = sorted({t.breakdown_id for t in previous})
    after_breakdowns = sorted({t.breakdown_id for t in current})
    if before_breakdowns != after_breakdowns:
        return [_row("sow_breakdown", "delivery", "neutral", week, previous=len(previous), current=len(current),
                     notable=True, evidence={"previous_breakdowns": before_breakdowns,
                                             "current_breakdowns": after_breakdowns},
                     message=(f"The SOW was broken down again into {_plural(len(current), 'task')} "
                              f"(was {len(previous)}); task-level changes resume next week."))]
    before = {t.task_id: t for t in previous}
    completed = [t for t in current if t.completion == "done" and
                 (t.task_id not in before or before[t.task_id].completion != "done")]
    reopened = [t for t in current if t.completion != "done" and
                t.task_id in before and before[t.task_id].completion == "done"]
    overdue = [t for t in current if t.timeline_status == "overdue" and
               (t.task_id not in before or before[t.task_id].timeline_status != "overdue")]

    def ids(tasks):
        return {"task_ids": [t.task_id for t in tasks], "titles": [t.title for t in tasks]}

    share_before, share_after = _completion_share(previous), _completion_share(current)
    share_direction = ("improved" if share_after > share_before else "worsened" if share_after < share_before
                       else "neutral")
    return [
        _row("tasks_completed", "delivery", "improved" if completed else "neutral", week, current=len(completed),
             notable=bool(completed), evidence=ids(completed),
             message=(f"Finished {_plural(len(completed), 'SOW task')}: {_titles(completed)}." if completed
                      else "No SOW tasks were finished.")),
        _row("tasks_newly_overdue", "delivery", "worsened" if overdue else "neutral", week, current=len(overdue),
             notable=bool(overdue), evidence=ids(overdue),
             message=(f"No finished work found by the planned date for {_plural(len(overdue), 'SOW task')}: "
                      f"{_titles(overdue)}." if overdue else "No SOW tasks passed their planned date unconfirmed.")),
        _row("tasks_reopened", "delivery", "worsened" if reopened else "neutral", week, current=len(reopened),
             notable=bool(reopened), evidence=ids(reopened),
             message=(f"{_plural(len(reopened), 'SOW task')} no longer counted as done: {_titles(reopened)}."
                      if reopened else "No finished SOW tasks were reopened.")),
        _row("sow_completion", "delivery", share_direction, week, previous=share_before, current=share_after,
             notable=False,
             message=f"SOW completion went from {share_before:.0%} to {share_after:.0%}."),
    ]


def _risk_changes(previous: dict[str, FlagState], current: dict[str, FlagState], week: date) -> list[dict]:
    rows = []
    for key in sorted(set(previous) | set(current)):
        label = RISK_LABEL.get(key, key.replace("_", " "))
        before, after = previous.get(key), current.get(key)
        if before is None and after is not None:
            rows.append(_row(f"risk_raised:{key}", "risk", "worsened", week,
                             current=SEVERITY_RANK[after.severity], notable=after.severity != "info",
                             priority_kind="risk_raised", priority_detail=after.severity,
                             evidence={"flag_key": key, "severity": after.severity, "flag_message": after.message},
                             message=f"New {after.severity} risk: {label}."))
        elif after is None and before is not None:
            rows.append(_row(f"risk_cleared:{key}", "risk", "improved", week,
                             previous=SEVERITY_RANK[before.severity], notable=before.severity != "info",
                             priority_kind="risk_cleared",
                             evidence={"flag_key": key, "severity": before.severity},
                             message=f"Risk cleared: {label}."))
        elif before is not None and after is not None and before.severity != after.severity:
            up = SEVERITY_RANK[after.severity] > SEVERITY_RANK[before.severity]
            rows.append(_row(f"risk_severity:{key}", "risk", "worsened" if up else "improved", week,
                             previous=SEVERITY_RANK[before.severity], current=SEVERITY_RANK[after.severity],
                             notable=True, priority_kind="risk_severity",
                             evidence={"flag_key": key, "previous_severity": before.severity,
                                       "current_severity": after.severity},
                             message=(f"Risk for {label} went from {before.severity} to {after.severity}.")))
    count = lambda flags: sum(f.severity in {"warning", "critical"} for f in flags.values())  # noqa: E731
    b, a = count(previous), count(current)
    rows.append(_row("open_risks", "risk", "worsened" if a > b else "improved" if a < b else "neutral", week,
                     previous=b, current=a, notable=False,
                     message=f"Warning or critical risks went from {b} to {a}."))
    return rows


def _activity_changes(metrics: dict[tuple[date, str], float | None], latest_week: date) -> list[dict]:
    rows = []
    prior_week = latest_week - timedelta(days=7)
    when = f"week of {latest_week:%b} {latest_week.day}"
    for key, (label, kind, better) in ACTIVITY_METRICS.items():
        previous, current = _clean(metrics.get((prior_week, key))), _clean(metrics.get((latest_week, key)))
        if previous is None or current is None:
            continue
        change = current - previous
        if change == 0 or better is None:
            direction = "neutral"
        else:
            direction = "improved" if (change > 0) == (better == "higher") else "worsened"
        floor = COUNT_NOTABLE_MIN if kind == "count" else HOURS_NOTABLE_MIN
        notable = better is not None and abs(change) >= max(floor, RELATIVE_NOTABLE * abs(previous))
        show = (lambda v: f"{v:.0f}") if kind == "count" else format_hours
        if change == 0:
            message = f"{label} held at {show(current)} ({when})."
        else:
            message = f"{label} {'rose' if change > 0 else 'fell'} from {show(previous)} to {show(current)} ({when})."
        rows.append(_row(f"activity:{key}", "activity", direction, latest_week, previous=previous, current=current,
                         notable=notable, priority_kind="activity", message=message,
                         evidence={"metric_key": key, "previous_week": prior_week.isoformat(),
                                   "current_week": latest_week.isoformat()}))
    return rows


def compute_project_changes(*, current: ProjectState, baseline: Baseline | None, baseline_state: ProjectState | None,
                            run_week: date, latest_complete_week: date,
                            metrics: dict[tuple[date, str], float | None],
                            semester_over: bool = False) -> list[dict]:
    """All week-over-week comparisons for one project, ordered by display priority.

    After the semester no risk flags are raised, so a missing flag says nothing: risks are not compared.

    ``baseline_state`` is this project's state in ``baseline``; None when the project is new
    or there is no baseline. Every returned row carries its ``baseline_run_id``.
    """
    rows: list[dict] = []
    if baseline is None or baseline_state is None:
        reason = "no_baseline_run" if baseline is None else "new_project"
        rows.append(_row("baseline", "baseline", "neutral", run_week, notable=False, evidence={"reason": reason},
                         message=("No published snapshot from an earlier week to compare with." if baseline is None
                                  else "New this week; there is no earlier snapshot of this project.")))
    else:
        rows.append(_row("baseline", "baseline", "neutral", run_week, notable=False,
                         evidence={"baseline_week": baseline.week_start.isoformat()},
                         message=f"Compared with the snapshot published in the week of {baseline.week_start:%b} "
                                 f"{baseline.week_start.day}."))
        if baseline_state.health is not None and current.health is not None:
            rows += _health_changes(baseline_state.health, current.health, run_week)
        rows += _task_changes(baseline_state.tasks, current.tasks, run_week)
        if not semester_over:
            rows += _risk_changes(baseline_state.flags, current.flags, run_week)
    rows += _activity_changes(metrics, latest_complete_week)
    baseline_run_id = baseline.run_id if baseline is not None and baseline_state is not None else None
    for row in rows:
        row["baseline_run_id"] = baseline_run_id
    return sorted(rows, key=lambda r: (r["priority"], r["change_key"]))


__all__ = ["ACTIVITY_METRICS", "Baseline", "FlagState", "HealthState", "ProjectState", "TaskState",
           "compute_project_changes", "format_hours", "week_monday"]
