"""GET /api/v1/portfolio: the dashboard's project overview, built from published project read models.

Everything comes from the current (or requested) projects publication: the T5.8
health status, risk flags and the latest weekly flow metrics in each project's
detail document, including source activity frozen by the pipeline.
"""
from __future__ import annotations

import logging
from datetime import timezone
from zoneinfo import ZoneInfo
from typing import Any

from fastapi import APIRouter, Request

from . import demo_fill
from .projects import (RESPONSE_OPTIONS, Cache, Database, RunQuery, SeasonOptional, Selection, _base,
                       _json, _respond)

router = APIRouter(prefix="/api/v1/portfolio")
log = logging.getLogger(__name__)
MAX_CHANGES = 12

STATUS = {"on_track": "clear", "at_risk": "watch", "off_track": "risk", "insufficient_data": "insufficient"}
SEVERITY_ORDER = {"critical": 0, "warning": 1, "info": 2}


def _latest(series: dict[str, list], key: str) -> float | None:
    """Most recent non-null weekly value of one metric series."""
    for value in reversed(series.get(key) or []):
        if value is not None:
            return float(value)
    return None


def portfolio_project(row: dict[str, Any], semester: str) -> dict[str, Any]:
    detail = row["detail"] or {}
    health = detail.get("health") or {}
    series = (detail.get("metrics") or {}).get("series") or {}
    flags = sorted(detail.get("riskFlags") or [], key=lambda f: SEVERITY_ORDER.get(f.get("severity"), 9))
    status = STATUS.get(health.get("status"), "insufficient")
    coverage = health.get("coverage")
    score = health.get("score")
    # Rubric v2 marks code dimensions "no_repository" when the project has no Gitea repository.
    reasons = {d.get("missingReason") for d in health.get("dimensions") or []}
    if "no_repository" in reasons and score is None:
        status = "no_code"
        parts = ["No Gitea repository is linked to Horizon"]
    elif "no_sow" in reasons and score is None:
        status = "no_sow"
        parts = ["No SOW yet: upload one to score delivery"]
    else:
        parts = [f"Health score {score:.0f}" if isinstance(score, (int, float)) else "No combined health score yet"]
        if isinstance(coverage, (int, float)):
            parts.append(f"{coverage * 100:.0f}% of the rubric has data")
    if "no_progress_list" in reasons:
        if status == "insufficient":
            status = "no_progress_list"
            parts = ["Not tracked against a SOW"]
    elif status != "no_sow":
        parts.append("SOW tracked" if row["has_sow"] else "No SOW yet")
    review_hours = _latest(series, "median_time_to_first_review_hours")
    open_prs = _latest(series, "open_prs_end_of_week")
    activity = detail.get("activity")
    return {
        "id": row["project_pk"], "companyId": row["project_pk"], "company": row["friendly_name"],
        "name": row["friendly_name"], "semester": semester, "status": status,
        "summary": " · ".join(parts),
        "concerns": [f["message"] for f in flags if f.get("severity") in ("critical", "warning")][:3],
        "activityDays": None,
        "openPrs": activity.get("openPrs") if activity is not None else (int(open_prs) if open_prs is not None else None),
        "reviewLatencyDays": round(review_hours / 24, 1) if review_hours is not None else None,
        "oldestPrDays": (activity or {}).get("oldestPrDays"),
        "branchesAhead": (activity or {}).get("branchesAhead"),
        "openIssues": (activity or {}).get("openIssues"),
    }


def _validate(rows, run_id, as_of):
    return [dict(row) for row in rows]


def weekly_change_lines(rows: list[dict[str, Any]]) -> tuple[list[str], str]:
    """Dashboard lines and state from published change rows (notable rows plus one baseline row per project).

    State is "unavailable" when the publication has no change rows (published before the stage
    existed), "no_baseline" when no project had an earlier week to compare with, else "computed".
    """
    if not rows:
        return [], "unavailable"
    baselines = [row for row in rows if row["change_key"] == "baseline"]
    notable = sorted((row for row in rows if row["notable"]),
                     key=lambda row: (row["priority"], row["friendly_name"], row["project_pk"], row["change_key"]))
    lines = [f"{row['friendly_name']}: {row['message']}" for row in notable[:MAX_CHANGES]]
    if len(notable) > MAX_CHANGES:
        lines.append(f"…and {len(notable) - MAX_CHANGES} more changes on the project pages.")
    state = "no_baseline" if baselines and all(row["baseline_run_id"] is None for row in baselines) else "computed"
    return lines, state


def project_changes(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Every stored comparison grouped by project, for the dashboard's one-row-per-project view."""
    projects: dict[str, dict[str, Any]] = {}
    for row in rows:
        evidence = row["evidence"] or {}
        project = projects.setdefault(row["project_pk"], {
            "projectId": row["project_pk"], "project": row["friendly_name"], "baselineWeek": None, "items": []})
        if row["change_key"] == "baseline":
            project["baselineWeek"] = evidence.get("baseline_week")
            continue
        project["items"].append({
            "key": row["change_key"], "category": row["category"], "direction": row["direction"],
            "notable": row["notable"], "message": row["message"],
            "previous": row["previous_value"], "current": row["current_value"],
            "previousStatus": STATUS.get(evidence.get("previous_status")),
            "currentStatus": STATUS.get(evidence.get("current_status")),
            "titles": evidence.get("titles") or []})
    return list(projects.values())


CLUB_TIME = ZoneInfo("America/New_York")  # the club runs on UMD's calendar


def snapshot_options(rows: list[dict[str, Any]], run_id: str, published_at) -> list[dict[str, str]]:
    """Picker entries for every published run of the season, newest first; always includes run_id."""
    runs = [(str(row["run_id"]), row["published_at"]) for row in rows]
    if run_id not in {rid for rid, _ in runs}:
        runs.insert(0, (run_id, published_at))
    days = [f"{when.astimezone(CLUB_TIME):%b %d, %Y}" for _, when in runs]
    options = []
    for index, (rid, when) in enumerate(runs):
        label = days[index]
        if days.count(label) > 1:  # two publications on one day: add the time
            label += f" {when.astimezone(CLUB_TIME):%-I:%M %p} ET"
        options.append({"id": rid, "label": f"{'Latest' if index == 0 else 'Published'} {label}"})
    return options


async def _snapshots(database, meta) -> list[dict[str, str]]:
    """Never fails the portfolio: on any read error only the shown run is listed."""
    try:
        async with database.snapshot() as conn:
            rows = await database.fetch(conn, "project_snapshots", (meta.run_id,))
    except Exception:  # noqa: BLE001 - the picker is optional; the snapshot must still load
        log.warning("snapshot list unavailable for run %s", meta.run_id, exc_info=True)
        rows = []
    return snapshot_options([dict(row) for row in rows], meta.run_id, meta.published_at)


async def _weekly_changes(request, database, cache, selection, run_id: str) -> tuple[list[str], str, list[dict]]:
    """Never fails the portfolio: a missing table or a newer publication gives "unavailable"."""
    try:
        meta, rows = await _base(request, database, selection, cache, "project_weekly_changes",
                                 lambda m: (m.run_id,), ("portfolio-changes",), _validate)
    except Exception:  # noqa: BLE001 - the card is optional; the snapshot must still load
        log.warning("weekly changes unavailable for run %s", run_id, exc_info=True)
        return [], "unavailable", []
    if meta.run_id != run_id:
        return [], "unavailable", []
    return *weekly_change_lines(rows), project_changes(rows)


@router.get("", responses=RESPONSE_OPTIONS)
async def portfolio(request: Request, database: Database, cache: Cache,
                    season: SeasonOptional = None, run: RunQuery = "current"):
    selection = Selection(season, run)
    meta, rows = await _base(request, database, selection, cache, "project_portfolio",
                             lambda m: (m.run_id,), ("portfolio",), _validate)
    semester = (season or "").replace("-", " ").title() or None
    if not semester and rows:
        semester = None
    projects = [portfolio_project(demo_fill.fill_portfolio_row(row), semester or "") for row in rows]
    meta_json = _json(meta)
    changes, changes_state, by_project = await _weekly_changes(request, database, cache, selection, meta.run_id)
    payload = {
        "snapshotId": meta.run_id,
        "snapshots": await _snapshots(database, meta),
        "projects": projects,
        "changes": changes,
        "changesState": changes_state,
        "projectChanges": by_project,
        "publication": {"state": "stale" if meta.stale else "current", "publishedAt": meta_json["publishedAt"],
                        "sourceAsOf": meta_json["asOf"], "publicationId": meta.run_id, "runId": meta.run_id},
    }
    payload = demo_fill.fill_portfolio(payload, {row["project_pk"]: row["tasks_total"] for row in rows})
    return _respond(request, meta, ("portfolio",), payload)
