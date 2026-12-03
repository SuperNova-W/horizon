"""GET /api/v1/portfolio: the dashboard's project overview, built from published project read models.

Everything comes from the current (or requested) projects publication: the T5.8
health status, risk flags and the latest weekly flow metrics in each project's
detail document. Fields the published data does not carry (oldest open PR,
branches ahead, open issues) are null, never estimated.
"""
from __future__ import annotations

from datetime import timezone
from typing import Any

from fastapi import APIRouter, Request

from . import demo_fill
from .projects import (RESPONSE_OPTIONS, Cache, Database, RunQuery, SeasonOptional, Selection, _base,
                       _json, _respond)

router = APIRouter(prefix="/api/v1/portfolio")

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
        parts = ["No code yet: no repository in Gitea"]
    elif "no_sow" in reasons and score is None:
        status = "no_sow"
        parts = ["No SOW yet: upload one to score delivery"]
    else:
        parts = [f"Health score {score:.0f}" if isinstance(score, (int, float)) else "No combined health score yet"]
        if isinstance(coverage, (int, float)):
            parts.append(f"{coverage * 100:.0f}% of the rubric has data")
    if status != "no_sow":
        parts.append("SOW tracked" if row["has_sow"] else "No SOW yet")
    review_hours = _latest(series, "median_time_to_first_review_hours")
    open_prs = _latest(series, "open_prs_end_of_week")
    return {
        "id": row["project_pk"], "companyId": row["project_pk"], "company": row["friendly_name"],
        "name": row["friendly_name"], "semester": semester, "status": status,
        "summary": " · ".join(parts),
        "concerns": [f["message"] for f in flags if f.get("severity") in ("critical", "warning")][:3],
        "activityDays": None,
        "openPrs": int(open_prs) if open_prs is not None else None,
        "reviewLatencyDays": round(review_hours / 24, 1) if review_hours is not None else None,
        "oldestPrDays": None,
        "branchesAhead": None,
        "openIssues": None,
    }


def _validate(rows, run_id, as_of):
    return [dict(row) for row in rows]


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
    payload = {
        "snapshotId": meta.run_id,
        "snapshots": [{"id": meta.run_id, "label": f"Published {meta.published_at.astimezone(timezone.utc):%b %d, %Y}"}],
        "projects": projects,
        "changes": [],
        "publication": {"state": "stale" if meta.stale else "current", "publishedAt": meta_json["publishedAt"],
                        "sourceAsOf": meta_json["asOf"], "publicationId": meta.run_id, "runId": meta.run_id},
    }
    payload = demo_fill.fill_portfolio(payload, {row["project_pk"]: row["tasks_total"] for row in rows})
    return _respond(request, meta, ("portfolio",), payload)
