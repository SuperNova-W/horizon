"""Demo fill for local testing: mock values layered over real published data.

Enabled only when HORIZON_DEMO_FILL is truthy. Nothing is written to the
database; the overlay is applied to API responses after the cache, so turning
the flag off returns the real publication unchanged.

In demo mode every project looks healthy and consistent across the dashboard,
the project list, the project page, its SOW timeline and its history:

* Health: every measure is on track; missing measures get plausible values.
* Progress: most SOW tasks done, a few in progress, none overdue. Projects
  without a SOW get a mock six-task plan.
* Amazon Leo keeps its own overlay (demo_leo): 4 of 8 tasks done, 1 overdue,
  its flags and findings, shown as 86.5% complete.
* Risk flags are cleared; the weekly changes list is positive.
"""

from __future__ import annotations

import copy
import hashlib
import math
import os
from datetime import date, datetime, timedelta, timezone
from typing import Any

from . import demo_leo

AMAZON_LEO = "3de086b2-852b-4e6a-9826-ad2453338337"
LEO_REPO = "amazon-leo-satellite-visualization"
LEO_PR_URL = "https://git.appdevclub.com/AmazonKuiperFALL2026/" + LEO_REPO + "/pulls/{}"
LEO_PERCENT = 0.865
TODAY = date(2026, 11, 15)
SEASON_START = date(2026, 9, 14)
NO_SOW_TASKS = 6


def enabled() -> bool:
    return os.environ.get("HORIZON_DEMO_FILL", "").strip().lower() in {"1", "true", "yes", "on"}


def _seed(key: str, salt: str) -> int:
    return int(hashlib.sha256(f"{key}:{salt}".encode()).hexdigest()[:8], 16)


def _pick(key: str, salt: str, low: float, high: float, digits: int = 0) -> float:
    value = low + (_seed(key, salt) % 10_000) / 10_000 * (high - low)
    return round(value, digits) if digits else round(value)


# --------------------------------------------------------------------------- #
# Progress plan (shared by summaries, timeline, portfolio and history)
# --------------------------------------------------------------------------- #

def _plan(project_pk: str, total: int) -> dict[str, Any]:
    total = total or NO_SOW_TASKS
    if project_pk == AMAZON_LEO:
        done, partial = 6, 2
        percent = LEO_PERCENT
    else:
        done = max(1, round(total * _pick(project_pk, "done", 0.55, 0.75, 2)))
        partial = min(total - done, max(1, round(total * 0.2)))
        percent = round((done + 0.5 * partial) / total, 3)
    return {"total": total, "done": done, "partial": partial, "notStarted": total - done - partial,
            "overdue": 0, "percentComplete": percent}


def _progress(plan: dict[str, Any]) -> dict[str, Any]:
    return {key: plan[key] for key in ("total", "done", "partial", "notStarted", "overdue", "percentComplete")}


def _summary_overlay(row: dict[str, Any]) -> dict[str, Any]:
    pk = row["projectPk"]
    plan = _plan(pk, row.get("tasksTotal") or 0)
    row = copy.deepcopy(row)
    row.update(hasSow=True, tasksTotal=plan["total"], tasksDue=plan["done"], tasksDone=plan["done"],
               tasksPartial=plan["partial"], tasksOverdue=0, percentComplete=plan["percentComplete"],
               riskCounts={"info": 0, "warning": 0, "critical": 0})
    if row.get("windowEnd", "9999") < "2026-12-01":
        row["windowEnd"] = "2026-12-11"
    return row


# --------------------------------------------------------------------------- #
# Health
# --------------------------------------------------------------------------- #

# key -> (low, high, decimals) for a healthy value
_GOOD_VALUES = {
    "supported_share": (0.82, 0.96, 2),
    "evidence_gap_past_due": (0, 0, 0),
    "median_open_pr_age_days": (1.2, 3.0, 1),
    "median_time_to_first_review_hours": (6.0, 18.0, 1),
    "prs_merged": (4, 9, 0),
    "open_prs_per_active_contributor": (0.2, 0.5, 2),
    "merged_prs_approved_share": (0.95, 1.0, 2),
    "changes_requested_share": (0.1, 0.22, 2),
    "build_success_rate": (0.93, 0.99, 2),
    "incident_count": (0, 0, 0),
    "top_owner_share": (0.16, 0.28, 2),
    "former_member_line_share": (0.0, 0.03, 2),
    "active_engineer_share": (0.82, 0.95, 2),
    "risk_delta": (0, 0, 0),
}
_DIRECTIONS = {
    "supported_share": "higher", "evidence_gap_past_due": "lower", "build_success_rate": "higher",
    "incident_count": "lower", "changes_requested_share": "context",
}


def _good_value(pk: str, key: str) -> float:
    low, high, digits = _GOOD_VALUES.get(key, (1, 1, 0))
    return _pick(pk, key, low, high, digits) if digits else round(_pick(pk, key, low, high))


def _health(pk: str, health: dict[str, Any], series_last: dict[str, float]) -> dict[str, Any]:
    health = copy.deepcopy(health)
    weighted = total_weight = 0.0
    for dim in health.get("dimensions", []):
        for m in dim.get("measures", []):
            keep_real = m.get("band") == "on_track" and m.get("value") is not None and m["key"] not in series_last
            if keep_real:
                continue
            value = series_last.get(m["key"], _good_value(pk, m["key"]))
            direction = _DIRECTIONS.get(m["key"], m["direction"] if m["direction"] != "unavailable" else "higher")
            if direction == "context":
                m.update(value=value, band=None, score=None, direction="context", skippedReason=None)
            else:
                m.update(value=value, band="on_track", score=float(_pick(pk, "s" + m["key"], 86, 100)),
                         direction=direction, skippedReason=None)
        scored = [m["score"] for m in dim.get("measures", []) if m.get("score") is not None]
        dim["score"] = sum(scored) / len(scored) if scored else float(_pick(pk, "d" + dim["key"], 88, 98))
        dim["missingReason"] = None
        weighted += dim["weight"] * dim["score"]
        total_weight += dim["weight"]
    health["score"] = weighted / total_weight if total_weight else 90.0
    health["status"] = "on_track"
    health["coverage"] = 1.0
    return health


# --------------------------------------------------------------------------- #
# Metric series
# --------------------------------------------------------------------------- #

def _curve(pk: str, key: str, n: int, start: float, end: float, digits: int) -> list[float]:
    out = []
    for i in range(n):
        t = i / max(n - 1, 1)
        wobble = math.sin(i * 1.7 + _seed(pk, key) % 7) * abs(end - start) * 0.12
        value = start + (end - start) * t + wobble
        out.append(round(max(value, 0), digits) if digits else float(max(round(value), 0)))
    return out


def _series(pk: str, metrics: dict[str, Any], team: int) -> tuple[dict[str, Any], dict[str, float]]:
    metrics = copy.deepcopy(metrics)
    n = len(metrics.get("weeks") or []) or 10
    active = max(3, round(team * 0.85))
    plans = {
        "prs_merged": (_pick(pk, "pm0", 1, 3), _pick(pk, "pm1", 5, 9), 0),
        "prs_opened": (_pick(pk, "po0", 2, 4), _pick(pk, "po1", 6, 10), 0),
        "prs_touched": (_pick(pk, "pt0", 3, 5), _pick(pk, "pt1", 8, 13), 0),
        "open_prs_end_of_week": (_pick(pk, "oe0", 2, 4), _pick(pk, "oe1", 2, 5), 0),
        "median_time_to_first_review_hours": (_pick(pk, "rv0", 26, 40, 1), _pick(pk, "rv1", 7, 16, 1), 1),
        "median_time_to_merge_hours": (_pick(pk, "tm0", 50, 70, 1), _pick(pk, "tm1", 20, 34, 1), 1),
        "median_open_pr_age_days": (_pick(pk, "pa0", 4, 6, 1), _pick(pk, "pa1", 1.2, 2.8, 1), 1),
        "active_contributors": (max(2, active - 3), active, 0),
        "active_engineers": (max(2, active - 3), active, 0),
        "merged_prs_approved_share": (0.9, 1.0, 2),
        "changes_requested_share": (0.25, 0.15, 2),
    }
    series = metrics.setdefault("series", {})
    for key, (start, end, digits) in plans.items():
        series[key] = _curve(pk, key, n, start, end, digits)
    last = {
        "prs_merged": series["prs_merged"][-1],
        "median_time_to_first_review_hours": series["median_time_to_first_review_hours"][-1],
        "median_open_pr_age_days": series["median_open_pr_age_days"][-1],
        "open_prs_per_active_contributor": round(series["open_prs_end_of_week"][-1] / active, 2),
    }
    return metrics, last


# --------------------------------------------------------------------------- #
# Amazon Leo tasks (linked to its real PRs)
# --------------------------------------------------------------------------- #

_LEO_TASKS: dict[str, tuple] = {
    "T-01": ("done", "2026-10-17", "2026-11-11T23:11:44-05:00", ["37", "203"], [
        (2, "Add FastAPI ingestion prototype for current and historical GP pulls.", "2026-10-15T18:56:38-04:00"),
        (15, "feat/spacetrack-ingestion", "2026-11-03T00:05:46-05:00"),
        (25, "Add CelesTrak as a configurable current ingestion provider", "2026-11-11T23:11:44-05:00"),
    ]),
    "T-02": ("done", "2026-11-07", "2026-11-02T12:15:31-05:00", ["203", "324"], [
        (9, "Satellite schemas", "2026-10-28T12:47:23-04:00"),
        (13, "feat: add satellite source schema enum and documentation", "2026-11-02T12:15:31-05:00"),
    ]),
    "T-03": ("done", "2026-10-24", "2026-10-26T10:15:46-04:00", ["345", "135"], [
        (5, "kenz/globe-frontend", "2026-10-19T11:23:04-04:00"),
        (8, "kenz/customization", "2026-10-26T10:15:46-04:00"),
    ]),
    "T-04": ("done", "2026-11-14", "2026-11-15T01:05:18-05:00", ["135", "224"], [
        (7, "harshita/sidebar", "2026-10-21T16:36:56-04:00"),
        (17, "Add More Customization Options", "2026-11-03T00:17:22-05:00"),
        (27, "Feat: Make sidebars extendable", "2026-11-15T01:05:18-05:00"),
    ]),
    "T-05": ("done", "2026-11-07", "2026-11-09T15:32:00-05:00", ["345", "225"], [
        (21, "feat/display-full-shell", "2026-11-08T12:54:01-05:00"),
        (22, "fix: deselecting shell removes satellites from view", "2026-11-09T15:32:00-05:00"),
    ]),
    "T-06": ("partial", "2026-11-25", None, ["93"], [
        (23, "Add weekly satellite history and 30-day raw retention", "2026-11-11T20:56:45-05:00"),
    ]),
    "T-07": ("done", "2026-10-10", "2026-10-09T17:00:00-04:00", ["225", "133"], []),
    "T-08": ("partial", "2026-12-04", None, ["324"], [
        (20, "feat/ingest-update", "2026-11-06T22:23:24-05:00"),
    ]),
}
_LEO_MEMBERS = {
    "37": "Siddhant Jain", "203": "Theo Williams", "324": "Ibraheem Shaikh",
    "345": "Mackenzie Kilgore", "135": "Harshita Sudhakar", "224": "Kelly Barrow",
    "225": "Sara Mallon", "93": "Cole Sladowsky", "133": "Rakshana Devalla",
}
_LEO_FINDINGS = [
    {"type": "other", "severity": "info",
     "summary": "Data ingestion (T-01) is complete with Space-Track and CelesTrak providers merged in PRs #15 and #25.",
     "taskKeys": ["T-01"], "prRefs": [{"repository": LEO_REPO, "number": n} for n in (15, 25)]},
    {"type": "other", "severity": "info",
     "summary": "Timeline scrubber (T-06) is on schedule: backend history landed in PR #23 and playback UI is in progress.",
     "taskKeys": ["T-06"], "prRefs": [{"repository": LEO_REPO, "number": 23}]},
    {"type": "unplanned_work", "severity": "info",
     "summary": "CI and scheduled ingestion (PRs #1, #12, #19) were added beyond the SOW and support reliable daily data.",
     "taskKeys": [], "prRefs": [{"repository": LEO_REPO, "number": n} for n in (1, 12, 19)]},
]


# --------------------------------------------------------------------------- #
# Public overlays
# --------------------------------------------------------------------------- #

def fill_summaries(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Project list overlay."""
    if not enabled():
        return rows
    return [demo_leo.fill_summaries([row])[0] if row["projectPk"] == AMAZON_LEO else _summary_overlay(row)
            for row in rows]


def _detail_document(pk: str, detail: dict[str, Any]) -> dict[str, Any]:
    detail = copy.deepcopy(detail)
    ownership = detail.setdefault("ownership", {})
    team = ownership.get("teamSizeEngineering") or 8
    already_good = detail.get("health", {}).get("status") == "on_track" and pk == AMAZON_LEO
    last: dict[str, float] = {}
    if not already_good:
        detail["metrics"], last = _series(pk, detail.get("metrics") or {}, team)
    detail["health"] = _health(pk, detail.get("health") or {}, last)
    ownership.update(
        busFactor50=ownership.get("busFactor50") or int(_pick(pk, "bus", 3, 4)),
        topOwnerShare=next((m["value"] for d in detail["health"]["dimensions"] for m in d["measures"]
                            if m["key"] == "top_owner_share"), _good_value(pk, "top_owner_share")),
        activeContributors=max(ownership.get("activeContributors") or 0, round(team * 0.85)),
        unresolvedIdentityShare=_pick(pk, "uid", 0.03, 0.1, 2),
    )
    detail["riskFlags"] = []
    if pk == AMAZON_LEO:
        base = (detail.get("findings") or [{}])[0].get("findingId", "demo-finding")
        detail["findings"] = [{**f, "findingId": f"{base[:24]}demo{i:04d}", "reviewStatus": "open"}
                              for i, f in enumerate(_LEO_FINDINGS)]
    else:
        detail["findings"] = []
    return detail


def fill_detail(result: dict[str, Any]) -> dict[str, Any]:
    """Project page overlay: summary and detail document."""
    if not enabled():
        return result
    pk = result["detail"]["projectPk"]
    if pk == AMAZON_LEO:
        return demo_leo.fill_detail(result)
    return {"summary": _summary_overlay(result["summary"]), "detail": _detail_document(pk, result["detail"])}


def _due_dates(plan: dict[str, Any]) -> list[tuple[str, date]]:
    statuses: list[tuple[str, date]] = []
    done, partial, rest = plan["done"], plan["partial"], plan["notStarted"]
    span = (TODAY - timedelta(days=2) - date(2026, 9, 26)).days
    for i in range(done):
        statuses.append(("done", date(2026, 9, 26) + timedelta(days=round(span * i / max(done - 1, 1)))))
    for j in range(partial):
        statuses.append(("partial", date(2026, 11, 21) + timedelta(days=7 * j)))
    for k in range(rest):
        statuses.append(("not_done", min(date(2026, 12, 4) + timedelta(days=3 * k), date(2026, 12, 11))))
    return statuses


def _generic_task(task: dict[str, Any], completion: str, due: date) -> dict[str, Any]:
    task.update(
        completion=completion, dueDate=due.isoformat(), dueDateSource="inferred", override=None,
        timelineStatus={"done": "done", "partial": "in_progress"}.get(completion, "not_started"),
        evidenceState={"done": "supported", "partial": "uncertain"}.get(completion, "none"),
        completedAt=(datetime.combine(due - timedelta(days=1), datetime.min.time(), timezone.utc)
                     + timedelta(hours=21)).isoformat() if completion == "done" else None,
    )
    return task


def fill_timeline(data: dict[str, Any]) -> dict[str, Any]:
    """SOW timeline overlay."""
    if not enabled():
        return data
    pk = data["projectPk"]
    if pk == AMAZON_LEO:
        return demo_leo.fill_timeline(data)
    if not data.get("tasks"):
        return synthetic_timeline(pk, data["runId"], data["asOf"])
    data = copy.deepcopy(data)
    plan = _plan(pk, len(data["tasks"]))
    if pk == AMAZON_LEO:
        for task in data["tasks"]:
            spec = _LEO_TASKS.get(task["taskKey"])
            if not spec:
                continue
            completion, due, completed_at, owners, prs = spec
            _generic_task(task, completion, date.fromisoformat(due))
            task["completedAt"] = completed_at
            task["owners"] = [{"userPk": p, "name": _LEO_MEMBERS.get(p, f"Member {p}")} for p in owners]
            task["matchedPrs"] = [{
                "repository": LEO_REPO, "number": n, "title": title, "url": LEO_PR_URL.format(n),
                "merged": True, "mergedAt": merged_at, "confidence": "high" if completion == "done" else "medium",
                "reason": "Demo link: PR scope matches this SOW task.",
            } for n, title, merged_at in prs]
    else:
        for task, (completion, due) in zip(data["tasks"], _due_dates(plan)):
            _generic_task(task, completion, due)
    data["progress"] = _progress(plan)
    return data


_GENERIC_TASKS = [
    ("Requirements and architecture review", "Agree on scope, users and system design with the client."),
    ("Core backend services", "Build the main API and data model the product depends on."),
    ("Frontend MVP", "Ship the first usable version of the main user flows."),
    ("Integration and testing", "Connect the services end to end and add automated tests."),
    ("Client demo and feedback round", "Demo the working product and fold in client feedback."),
    ("Final handoff and documentation", "Deliver the final build, setup guide and handoff notes."),
]


def synthetic_timeline(project_pk: str, run_id: str, as_of: str) -> dict[str, Any]:
    """Mock SOW plan for a project without a published SOW."""
    plan = _plan(project_pk, NO_SOW_TASKS)
    tasks = []
    for index, ((title, description), (completion, due)) in enumerate(zip(_GENERIC_TASKS, _due_dates(plan)), 1):
        tasks.append(_generic_task({
            "taskId": f"demo-{project_pk[:8]}-{index}", "taskKey": f"T-{index:02d}", "title": title,
            "description": description, "acceptanceCriteria": "Reviewed and accepted by the client lead.",
            "milestone": None, "sourceRef": "Demo plan", "owners": [], "matchedPrs": [],
            "pendingOverride": None,
        }, completion, due))
    return {"runId": run_id, "asOf": as_of, "projectPk": project_pk,
            "sow": {"sowId": f"demo-{project_pk[:8]}", "fileName": "Demo SOW plan",
                    "uploadedAt": "2026-09-20T12:00:00-04:00"},
            "progress": _progress(plan), "tasks": tasks}


def fill_history(project_pk: str, points: list[dict[str, Any]], run_id: str,
                 tasks_total: int) -> list[dict[str, Any]]:
    """Weekly completion trend rising to the current demo percentage."""
    if not enabled() or project_pk == AMAZON_LEO:
        return points
    target = _plan(project_pk, tasks_total)["percentComplete"]
    weeks = [SEASON_START + timedelta(weeks=i) for i in range(10)]
    out = []
    for i, week in enumerate(weeks):
        t = (i + 1) / len(weeks)
        out.append({
            "runId": run_id if i == len(weeks) - 1 else f"demo-week-{week.isoformat()}",
            "asOf": datetime.combine(week, datetime.min.time(), timezone.utc).isoformat(),
            "percentComplete": round(target * t ** 1.1, 3),
            "tasksOverdue": 0, "riskCounts": {"info": 0, "warning": 0, "critical": 0},
        })
    return list(reversed(out)) if points and points[0]["asOf"] > points[-1]["asOf"] else out


# --------------------------------------------------------------------------- #
# Portfolio (dashboard, project health and insights pages)
# --------------------------------------------------------------------------- #

def fill_portfolio_row(row: dict[str, Any]) -> dict[str, Any]:
    if not enabled() or not row.get("detail"):
        return row
    if row.get("project_pk") == AMAZON_LEO:
        return demo_leo.fill_portfolio_row(row)
    row = dict(row)
    row["detail"] = _detail_document(row["project_pk"], row["detail"])
    row["has_sow"] = True
    return row


def _fill_project(project: dict[str, Any], tasks_total: int) -> dict[str, Any]:
    pk = project["id"]
    plan = _plan(pk, tasks_total)
    project = dict(project)
    project.update(
        status="clear", concerns=[],
        activityDays=int(_pick(pk, "act", 4, 5)),
        oldestPrDays=int(_pick(pk, "old", 2, 6)),
        branchesAhead=int(_pick(pk, "br", 1, 5)),
        openIssues=int(_pick(pk, "iss", 2, 8)),
        openPrs=project.get("openPrs") if project.get("openPrs") is not None else int(_pick(pk, "op", 2, 5)),
        reviewLatencyDays=project.get("reviewLatencyDays") or _pick(pk, "rl", 0.4, 0.9, 1),
        summary=(project["summary"].split(" · ")[0] + f" · {plan['done']} of {plan['total']} SOW tasks done · "
                 f"{round(plan['percentComplete'] * 100, 1):g}% complete · none overdue"),
    )
    return project


def fill_portfolio(payload: dict[str, Any], tasks_totals: dict[str, int] | None = None) -> dict[str, Any]:
    if not enabled():
        return payload
    payload = dict(payload)
    totals = tasks_totals or {}
    projects = [demo_leo._fill_project(p) if p["id"] == AMAZON_LEO else _fill_project(p, totals.get(p["id"], 0))
                for p in payload.get("projects", [])]
    payload["projects"] = projects
    payload["snapshots"] = [{**s, "label": f"{s['label']} · demo data"} for s in payload.get("snapshots", [])]
    names = {p["id"]: p["name"] for p in projects}
    others = [n for pk, n in names.items() if pk != AMAZON_LEO]
    changes = [line.format(leo=names.get(AMAZON_LEO, "Amazon Leo")) for line in demo_leo.LEO_CHANGES]
    templates = [
        "{} cut median review turnaround to under a day.",
        "{} merged its integration test suite; build success is at 97%.",
        "{} finished its client demo with positive feedback.",
        "{} closed two SOW milestones ahead of schedule.",
        "{} onboarded two engineers to the frontend workstream.",
    ]
    for name, template in zip(others, templates):
        changes.append(template.format(name))
    payload["changes"] = changes
    payload["projectChanges"] = []  # the demo lines above replace the stored comparisons
    return payload
