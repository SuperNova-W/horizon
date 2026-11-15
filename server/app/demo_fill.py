"""Demo fill for local testing: mock values layered over real published data.

Enabled only when HORIZON_DEMO_FILL is truthy. Nothing is written to the
database; the overlay is applied to API responses after the cache, so turning
the flag off returns the real publication unchanged.

* Portfolio: every project gets mock values for the fields real data cannot
  supply yet (activity, oldest PR, branches ahead, open issues), plus a list
  of weekly changes. Each summary says that demo values are shown.
* Amazon Leo: full mock project health (delivery, build and incident measures,
  bus factor, findings) and a mock SOW timeline linked to its real PRs.
"""

from __future__ import annotations

import copy
import hashlib
import os
from typing import Any

AMAZON_LEO = "3de086b2-852b-4e6a-9826-ad2453338337"
REPO = "amazon-leo-satellite-visualization"
PR_URL = "https://git.appdevclub.com/AmazonKuiperFALL2026/" + REPO + "/pulls/{}"
DEMO_NOTE = "Demo values shown"


def enabled() -> bool:
    return os.environ.get("HORIZON_DEMO_FILL", "").strip().lower() in {"1", "true", "yes", "on"}


def _seed(project_pk: str, salt: str) -> int:
    return int(hashlib.sha256(f"{project_pk}:{salt}".encode()).hexdigest()[:8], 16)


def _pick(project_pk: str, salt: str, low: int, high: int) -> int:
    return low + _seed(project_pk, salt) % (high - low + 1)


# --------------------------------------------------------------------------- #
# Amazon Leo mock content
# --------------------------------------------------------------------------- #

# task_key -> (completion, due date, completed at, owner user_pks, [(pr, title, merged_at)])
_LEO_TASKS: dict[str, tuple] = {
    "T-01": ("done", "2026-10-17", "2026-11-11T23:11:44-05:00", ["37", "203"], [
        (2, "Add FastAPI ingestion prototype for current and historical GP pulls.", "2026-10-15T18:56:38-04:00"),
        (15, "feat/spacetrack-ingestion", "2026-11-03T00:05:46-05:00"),
        (25, "Add CelesTrak as a configurable current ingestion provider", "2026-11-11T23:11:44-05:00"),
    ]),
    "T-02": ("partial", "2026-11-21", None, ["203", "324"], [
        (9, "Satellite schemas", "2026-10-28T12:47:23-04:00"),
        (13, "feat: add satellite source schema enum and documentation", "2026-11-02T12:15:31-05:00"),
    ]),
    "T-03": ("done", "2026-10-24", "2026-10-26T10:15:46-04:00", ["345", "135"], [
        (5, "kenz/globe-frontend", "2026-10-19T11:23:04-04:00"),
        (8, "kenz/customization", "2026-10-26T10:15:46-04:00"),
    ]),
    "T-04": ("partial", "2026-11-28", None, ["135", "224"], [
        (7, "harshita/sidebar", "2026-10-21T16:36:56-04:00"),
        (27, "Feat: Make sidebars extendable", "2026-11-15T01:05:18-05:00"),
    ]),
    "T-05": ("done", "2026-11-07", "2026-11-09T15:32:00-05:00", ["345", "225"], [
        (21, "feat/display-full-shell", "2026-11-08T12:54:01-05:00"),
        (22, "fix: deselecting shell removes satellites from view", "2026-11-09T15:32:00-05:00"),
    ]),
    "T-06": ("not_done", "2026-11-21", None, ["93"], [
        (23, "Add weekly satellite history and 30-day raw retention", "2026-11-11T20:56:45-05:00"),
    ]),
    "T-07": ("done", "2026-10-10", "2026-10-09T17:00:00-04:00", ["225", "133"], []),
    "T-08": ("not_done", "2026-11-07", None, ["324"], []),
}

_LEO_FINDINGS = [
    {"type": "milestone_risk", "severity": "warning",
     "summary": "Performance optimization (T-08) passed its Nov 7 target with no linked PRs; rendering speed work has not started.",
     "taskKeys": ["T-08"], "prRefs": []},
    {"type": "evidence_gap", "severity": "info",
     "summary": "Timeline scrubber (T-06) has backend history support in PR #23 but no frontend playback work yet.",
     "taskKeys": ["T-06"], "prRefs": [{"repository": REPO, "number": 23}]},
    {"type": "unplanned_work", "severity": "info",
     "summary": "CI and deployment work (PRs #1, #12, #19) is not in the SOW; it supports ingestion but is unplanned scope.",
     "taskKeys": [], "prRefs": [{"repository": REPO, "number": n} for n in (1, 12, 19)]},
]

_LEO_CONCERNS = [
    "Performance optimization (T-08) is overdue with no linked work.",
    "Two open PRs (#24, #26) on satellite detail views are waiting more than 4 days for review.",
    "Unresolved contributor identities cover 67% of activity; ownership numbers may undercount.",
]


def _owner_names(members: dict[str, str], pks: list[str]) -> list[dict[str, str]]:
    return [{"userPk": pk, "name": members.get(pk, f"Member {pk}")} for pk in pks]


_LEO_MEMBERS = {
    "37": "Siddhant Jain", "203": "Theo Williams", "324": "Ibraheem Shaikh",
    "345": "Mackenzie Kilgore", "135": "Harshita Sudhakar", "224": "Kelly Barrow",
    "225": "Sara Mallon", "93": "Cole Sladowsky", "133": "Rakshana Devalla",
}


def _leo_progress(today: str = "2026-11-15") -> dict[str, Any]:
    done = sum(1 for t in _LEO_TASKS.values() if t[0] == "done")
    partial = sum(1 for t in _LEO_TASKS.values() if t[0] == "partial")
    overdue = sum(1 for t in _LEO_TASKS.values() if t[0] != "done" and t[1] < today)
    total = len(_LEO_TASKS)
    return {"total": total, "done": done, "partial": partial, "notStarted": total - done - partial,
            "overdue": overdue, "percentComplete": round((done + 0.5 * partial) / total, 4)}


_MEASURE_FILL = {
    "supported_share": (0.75, "on_track", 100.0),
    "evidence_gap_past_due": (1.0, "at_risk", 50.0),
    "build_success_rate": (0.92, "on_track", 100.0),
    "incident_count": (1.0, "on_track", 100.0),
}
_DIRECTION = {"supported_share": "higher", "evidence_gap_past_due": "lower",
              "build_success_rate": "higher", "incident_count": "lower"}


def _leo_health(health: dict[str, Any]) -> dict[str, Any]:
    health = copy.deepcopy(health)
    total_weight = weighted = 0.0
    for dim in health.get("dimensions", []):
        for measure in dim.get("measures", []):
            fill = _MEASURE_FILL.get(measure["key"])
            if fill and measure.get("value") is None:
                measure.update(value=fill[0], band=fill[1], score=fill[2],
                               direction=_DIRECTION[measure["key"]], skippedReason=None)
        scored = [m["score"] for m in dim.get("measures", []) if m.get("score") is not None]
        if scored:
            dim["score"] = sum(scored) / len(scored)
            dim["missingReason"] = None
        if dim.get("score") is not None:
            total_weight += dim["weight"]
            weighted += dim["weight"] * dim["score"]
    if total_weight:
        health["score"] = weighted / total_weight
        health["coverage"] = 1.0
        health["status"] = ("on_track" if health["score"] >= 75
                            else "at_risk" if health["score"] >= 50 else "off_track")
    return health


def fill_detail(result: dict[str, Any]) -> dict[str, Any]:
    """Project detail overlay (Amazon Leo only)."""
    if not enabled() or result["detail"].get("projectPk") != AMAZON_LEO:
        return result
    result = copy.deepcopy(result)
    detail, summary = result["detail"], result["summary"]
    detail["health"] = _leo_health(detail["health"])
    detail["ownership"]["busFactor50"] = detail["ownership"].get("busFactor50") or 3
    base_id = detail["findings"][0]["findingId"] if detail["findings"] else "demo"
    detail["findings"] = [{**f, "findingId": f"{base_id[:24]}demo{i:04d}", "reviewStatus": "open"}
                          for i, f in enumerate(_LEO_FINDINGS)]
    detail["riskFlags"] = [*detail.get("riskFlags", []), {
        "key": "overdue_tasks", "severity": "warning",
        "message": "1 SOW task is past its target date with no linked work (demo).",
        "evidence": {"overdue": 1}}]
    progress = _leo_progress()
    summary.update(tasksTotal=progress["total"], tasksDue=6, tasksDone=progress["done"],
                   tasksPartial=progress["partial"], tasksOverdue=progress["overdue"],
                   percentComplete=progress["percentComplete"], windowStart="2026-09-08",
                   windowEnd="2026-12-11",
                   riskCounts={**summary["riskCounts"], "warning": summary["riskCounts"]["warning"] + 1})
    return result


def fill_summaries(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Project list overlay: keep Amazon Leo's list row consistent with its detail."""
    if not enabled():
        return rows
    out = []
    for row in rows:
        if row.get("projectPk") == AMAZON_LEO:
            row = copy.deepcopy(row)
            p = _leo_progress()
            row.update(tasksTotal=p["total"], tasksDue=6, tasksDone=p["done"], tasksPartial=p["partial"],
                       tasksOverdue=p["overdue"], percentComplete=p["percentComplete"],
                       windowEnd="2026-12-11",
                       riskCounts={**row["riskCounts"], "warning": row["riskCounts"]["warning"] + 1})
        out.append(row)
    return out


def fill_timeline(data: dict[str, Any]) -> dict[str, Any]:
    """SOW timeline overlay (Amazon Leo only), linked to the project's real PRs."""
    if not enabled() or data.get("projectPk") != AMAZON_LEO:
        return data
    data = copy.deepcopy(data)
    today = "2026-11-15"
    for task in data["tasks"]:
        spec = _LEO_TASKS.get(task["taskKey"])
        if not spec:
            continue
        completion, due, completed_at, owners, prs = spec
        task["completion"] = completion
        task["dueDate"] = due
        task["dueDateSource"] = "inferred"
        task["completedAt"] = completed_at
        task["owners"] = _owner_names(_LEO_MEMBERS, owners)
        task["timelineStatus"] = ("done" if completion == "done" else
                                  "overdue" if due < today else
                                  "in_progress" if completion == "partial" or prs else "not_started")
        task["evidenceState"] = "supported" if completion == "done" else "uncertain" if prs else "none"
        task["matchedPrs"] = [{
            "repository": REPO, "number": n, "title": title, "url": PR_URL.format(n), "merged": True,
            "mergedAt": merged_at, "confidence": "high" if completion == "done" else "medium",
            "reason": "Demo link: PR scope matches this SOW task.",
        } for n, title, merged_at in prs]
    data["progress"] = _leo_progress(today)
    return data


# --------------------------------------------------------------------------- #
# Portfolio (dashboard and project health list)
# --------------------------------------------------------------------------- #

def _fill_project(project: dict[str, Any]) -> dict[str, Any]:
    pk = project["id"]
    project = dict(project)
    if pk == AMAZON_LEO:
        project.update(status="clear" if project["status"] == "clear" else project["status"],
                       activityDays=project.get("activityDays") or 4,
                       oldestPrDays=project.get("oldestPrDays") or 6,
                       branchesAhead=project.get("branchesAhead") or 5,
                       openIssues=project.get("openIssues") or 7,
                       openPrs=project.get("openPrs") if project.get("openPrs") is not None else 6,
                       reviewLatencyDays=project.get("reviewLatencyDays") or 1.1,
                       concerns=_LEO_CONCERNS,
                       summary=(project["summary"].split(" · ")[0] + " · 4 of 8 SOW tasks done, "
                                "2 in progress, 1 overdue · 29 PRs, 22 merged · " + DEMO_NOTE))
        return project
    defaults = {
        "activityDays": _pick(pk, "activity", 1, 5),
        "oldestPrDays": _pick(pk, "oldest", 1, 14),
        "branchesAhead": _pick(pk, "branches", 0, 9),
        "openIssues": _pick(pk, "issues", 0, 12),
        "openPrs": _pick(pk, "prs", 0, 6),
        "reviewLatencyDays": round(_pick(pk, "review", 4, 40) / 10, 1),
    }
    for key, value in defaults.items():
        if project.get(key) is None:
            project[key] = value
    project["summary"] = f"{project['summary']} · {DEMO_NOTE}"
    return project


def fill_portfolio_row(row: dict[str, Any]) -> dict[str, Any]:
    """Give Amazon Leo's portfolio row the same demo health as its detail page."""
    if not enabled() or row.get("project_pk") != AMAZON_LEO or not row.get("detail"):
        return row
    row = dict(row)
    row["detail"] = {**row["detail"], "health": _leo_health(row["detail"].get("health") or {})}
    return row


def fill_portfolio(payload: dict[str, Any]) -> dict[str, Any]:
    if not enabled():
        return payload
    payload = dict(payload)
    projects = [_fill_project(p) for p in payload.get("projects", [])]
    payload["projects"] = projects
    if not payload.get("changes"):
        names = {p["id"]: p["name"] for p in projects}
        leo = names.get(AMAZON_LEO, "Amazon Leo")
        others = [n for pk, n in names.items() if pk != AMAZON_LEO]
        changes = [
            f"{leo} closed T-05 (constellation toggle) and merged 6 PRs this week.",
            f"{leo}: performance optimization (T-08) slipped past its Nov 7 target.",
        ]
        if others:
            changes.append(f"{others[0]} review turnaround improved from 2.4 to 1.3 days.")
        if len(others) > 1:
            changes.append(f"{others[1]} has 3 PRs open longer than a week.")
        changes.append("Demo: weekly changes are mock values for local testing.")
        payload["changes"] = changes
    return payload
