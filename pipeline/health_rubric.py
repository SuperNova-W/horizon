"""Pure deterministic project-health-v1 calculations."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from math import isfinite
from typing import Any

RUBRIC_VERSION = "project-health-v2"
# v1 (2026-11-14): Flow and Quality read the last complete week.
# v2 (2026-12-03): they read the trailing 4 complete weeks, so one quiet week (a break) does not
# empty them; projects without repositories say so ("no_repository") instead of looking unmeasured.
RUBRIC_VERSIONS = ("project-health-v1", "project-health-v2")
TRAILING_WEEKS = 4
WEIGHTS = {"delivery": 30, "flow": 20, "quality": 15, "ownership": 20, "risk": 15}
MIN_COVERAGE = 0.60
ON_TRACK_SCORE = 75
AT_RISK_SCORE = 50
SUPPORTED_SHARE_BANDS = (0.80, 0.50)
EVIDENCE_GAP_ON_TRACK_MAX = 0.10
EVIDENCE_GAP_AT_RISK_MAX = 0.25
EVIDENCE_GAP_AT_RISK_MAX_COUNT = 3
OPEN_PR_AGE_BANDS_DAYS = (4, 7)
FIRST_REVIEW_BANDS_HOURS = (48, 72)
MERGED_PR_BANDS = (2, 1)
OPEN_PRS_PER_CONTRIBUTOR_BANDS = (2, 4)
APPROVED_SHARE_BANDS = (0.90, 0.70)
TOP_OWNER_SHARE_BANDS = (0.50, 0.70)
FORMER_MEMBER_SHARE_BANDS = (0.20, 0.40)
ACTIVE_ENGINEER_SHARE_BANDS = (0.60, 0.40)
RISK_DELTA_BANDS = (0, 1)


def latest_complete_week_anchor(today: date) -> date:
    """Monday for the most recent calendar week whose Sunday is not future."""
    latest_sunday = today - timedelta(days=(today.weekday() + 1) % 7)
    return latest_sunday - timedelta(days=6)


@dataclass(frozen=True)
class Measure:
    key: str
    direction: str
    value: float | None
    band: str | None = None
    score: float | None = None
    skipped_reason: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {"key": self.key, "direction": self.direction, "value": self.value,
                "band": self.band, "score": self.score, "skippedReason": self.skipped_reason}


def band_score(value: float | None, direction: str, thresholds: tuple[float, float],
               *, equality: tuple[bool, bool] = (True, True)) -> tuple[str | None, int | None]:
    """Map a finite number to a band; thresholds are on-track then at-risk cutoffs."""
    if value is None:
        return None, None
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not isfinite(value):
        raise ValueError("health measures must be finite numeric values or NULL")
    first, second = thresholds
    if direction == "higher":
        on = value >= first if equality[0] else value > first
        middle = value >= second if equality[1] else value > second
    elif direction == "lower":
        on = value <= first if equality[0] else value < first
        middle = value <= second if equality[1] else value < second
    else:
        raise ValueError("scored measure direction must be higher or lower")
    return ("on_track", 100) if on else (("at_risk", 50) if middle else ("off_track", 0))


def _measure(key: str, direction: str, value: float | None, thresholds: tuple[float, float],
             *, reason: str | None = None, equality: tuple[bool, bool] = (True, True)) -> Measure:
    band, score = band_score(value, direction, thresholds, equality=equality)
    return Measure(key, direction, value, band, score, reason)


def trailing_window_inputs(weeks: list[Any], metric: Any) -> dict[str, float | None]:
    """Flow and Quality inputs over the trailing weeks (newest first), from weekly rows.

    ``metric(week, key)`` returns ``(value, evidence)`` or ``None``. Counts are summed;
    PRs merged is the weekly average so the per-week bands still apply; shares are ratios of
    the summed counts; time to first review is the weekly medians weighted by PRs reviewed;
    open PRs and their age are point-in-time at the end of the newest week.
    """
    def value(week: Any, key: str) -> float | None:
        row = metric(week, key)
        return None if row is None or row[0] is None else float(row[0])

    def count(week: Any, key: str, *names: str) -> float:
        row = metric(week, key)
        evidence = (row[1] if row else None) or {}
        for name in names:
            if isinstance(evidence.get(name), (int, float)) and not isinstance(evidence.get(name), bool):
                return float(evidence[name])
        return 0.0

    if not weeks:
        return {k: None for k in ("prs_touched", "prs_merged", "merged_total", "median_open_pr_age_days",
                                  "open_prs_end_of_week", "median_time_to_first_review_hours",
                                  "merged_prs_approved_share", "changes_requested_share")}
    newest = weeks[0]
    touched = [value(w, "prs_touched") for w in weeks]
    merged = [value(w, "prs_merged") for w in weeks]
    merged_total = sum(m for m in merged if m is not None) if any(m is not None for m in merged) else None
    review_pairs = [(value(w, "median_time_to_first_review_hours"),
                     count(w, "median_time_to_first_review_hours", "reviewed_prs", "reviewed")) for w in weeks]
    review_pairs = [(m, n) for m, n in review_pairs if m is not None and n > 0]
    merged_n = sum(count(w, "merged_prs_approved_share", "merged_prs", "merged") for w in weeks)
    approved_n = sum(count(w, "merged_prs_approved_share", "merged_prs_with_premerge_approval", "approved") for w in weeks)
    reviewed_n = sum(count(w, "changes_requested_share", "reviewed_prs") for w in weeks)
    changes_n = sum(count(w, "changes_requested_share", "reviewed_prs_with_changes_requested", "changes_requested_prs") for w in weeks)
    return {
        "prs_touched": sum(x for x in touched if x is not None) if any(x is not None for x in touched) else None,
        "prs_merged": merged_total / len(weeks) if merged_total is not None else None,
        "merged_total": merged_total,
        "median_open_pr_age_days": value(newest, "median_open_pr_age_days"),
        "open_prs_end_of_week": value(newest, "open_prs_end_of_week"),
        "median_time_to_first_review_hours": (sum(m * n for m, n in review_pairs) / sum(n for _, n in review_pairs)
                                              if review_pairs else None),
        "merged_prs_approved_share": approved_n / merged_n if merged_n else None,
        "changes_requested_share": changes_n / reviewed_n if reviewed_n else None,
    }


def compute_delivery(*, tasks: list[dict[str, Any]], has_sow: bool) -> dict[str, Any]:
    due = [t for t in tasks if t.get("due_date") is not None and t["due_date"] <= t["today"]]
    past = [t for t in tasks if t.get("due_date") is not None and t["due_date"] < t["today"]]
    if not has_sow or not due:
        reason = "no_sow" if not has_sow else "no_tasks_due"
        measures = [Measure("supported_share", "higher", None, skipped_reason=reason),
                    Measure("evidence_gap_past_due", "lower", None, skipped_reason=reason)]
        return _dimension("delivery", measures, reason)
    supported = sum(t.get("evidence_state") == "supported" or t.get("override_done") is True for t in due)
    gaps = sum(t.get("completion") != "done" and t.get("evidence_state") in {"uncertain", "none"}
               for t in past)
    share = supported / len(due)
    gap = gaps / len(due)
    supported_measure = _measure("supported_share", "higher", share, SUPPORTED_SHARE_BANDS)
    if gap <= EVIDENCE_GAP_ON_TRACK_MAX:
        gap_measure = Measure("evidence_gap_past_due", "lower", gap, "on_track", 100)
    elif gap <= EVIDENCE_GAP_AT_RISK_MAX and gaps < EVIDENCE_GAP_AT_RISK_MAX_COUNT:
        gap_measure = Measure("evidence_gap_past_due", "lower", gap, "at_risk", 50)
    else:
        gap_measure = Measure("evidence_gap_past_due", "lower", gap, "off_track", 0)
    return _dimension("delivery", [supported_measure, gap_measure])


def compute_flow(*, values: dict[str, float | None], prs_touched: float | None,
                 active_contributors: float | None, missing_reason: str | None = None) -> dict[str, Any]:
    metrics = [
        _measure("median_open_pr_age_days", "lower", values.get("median_open_pr_age_days"), OPEN_PR_AGE_BANDS_DAYS, equality=(False, True)),
        _measure("median_time_to_first_review_hours", "lower", values.get("median_time_to_first_review_hours"), FIRST_REVIEW_BANDS_HOURS),
        _measure("prs_merged", "higher", values.get("prs_merged"), MERGED_PR_BANDS),
    ]
    opened = values.get("open_prs_end_of_week")
    if active_contributors is None:
        metrics.append(Measure("open_prs_per_active_contributor", "lower", None, skipped_reason="source_unavailable"))
    elif active_contributors == 0:
        metrics.append(Measure("open_prs_per_active_contributor", "lower", None, skipped_reason="no_active_contributors"))
    elif opened is None:
        metrics.append(Measure("open_prs_per_active_contributor", "lower", None, skipped_reason="source_unavailable"))
    else:
        metrics.append(_measure("open_prs_per_active_contributor", "lower", opened / active_contributors, OPEN_PRS_PER_CONTRIBUTOR_BANDS))
    return _dimension("flow", metrics, missing_reason or ("insufficient_pr_activity" if prs_touched is None or prs_touched < 3 else None))


def compute_quality(*, merged: float | None, approved_share: float | None,
                    changes_requested_share: float | None, missing_reason: str | None = None) -> dict[str, Any]:
    measures = [_measure("merged_prs_approved_share", "higher", approved_share, APPROVED_SHARE_BANDS),
                Measure("changes_requested_share", "context", changes_requested_share),
                Measure("build_success_rate", "unavailable", None, skipped_reason="unavailable"),
                Measure("incident_count", "unavailable", None, skipped_reason="unavailable")]
    return _dimension("quality", measures, missing_reason or ("no_merged_prs" if merged is None or merged == 0 else None))


def compute_ownership(*, top_owner_share: float | None, former_member_line_share: float | None,
                      active_engineers: float | None, team_size_engineering: float | None,
                      complete_source: bool, has_members: bool, missing_reason: str | None = None) -> dict[str, Any]:
    small = team_size_engineering is not None and team_size_engineering < 3
    top = Measure("top_owner_share", "lower", None, skipped_reason="small_team") if small else _measure(
        "top_owner_share", "lower", top_owner_share, TOP_OWNER_SHARE_BANDS)
    if team_size_engineering is None:
        active = Measure("active_engineer_share", "higher", None, skipped_reason="source_unavailable")
    elif team_size_engineering == 0:
        active = Measure("active_engineer_share", "higher", None, skipped_reason="no_engineers")
    elif active_engineers is None:
        active = Measure("active_engineer_share", "higher", None, skipped_reason="source_unavailable")
    else:
        active = _measure("active_engineer_share", "higher", active_engineers / team_size_engineering, ACTIVE_ENGINEER_SHARE_BANDS)
    reason = missing_reason or ("no_complete_ownership_source" if not complete_source else ("no_project_members" if not has_members else None))
    return _dimension("ownership", [top, _measure("former_member_line_share", "lower", former_member_line_share, FORMER_MEMBER_SHARE_BANDS), active], reason)


def compute_risk(*, delta: int | None, current_finding_rows_exist: bool,
                 previous_published_count_exists: bool, current_finding_state: str = "complete") -> dict[str, Any]:
    reason = None
    if not current_finding_rows_exist:
        reason = "no_sow" if current_finding_state == "no_sow" else "no_current_findings"
    elif not previous_published_count_exists:
        reason = "no_previous_published_run"
    measure = (Measure("risk_delta", "lower", None, skipped_reason=reason or "source_unavailable")
               if delta is None or reason else _measure("risk_delta", "lower", delta, RISK_DELTA_BANDS))
    return _dimension("risk", [measure], reason)


def _dimension(key: str, measures: list[Measure], missing_reason: str | None = None) -> dict[str, Any]:
    scored = [m.score for m in measures if m.score is not None]
    score = min(scored) if scored else None
    if missing_reason is not None:
        score = None
    return {"key": key, "weight": WEIGHTS[key], "score": score,
            "missingReason": missing_reason if score is None else None,
            "measures": [m.as_dict() for m in measures]}


def combine_dimensions(dimensions: list[dict[str, Any]]) -> dict[str, Any]:
    if {d["key"] for d in dimensions} != set(WEIGHTS):
        raise ValueError("health needs exactly the five approved dimensions")
    present = [d for d in dimensions if d["score"] is not None]
    coverage = sum(d["weight"] for d in present) / 100
    score = (sum(d["weight"] * d["score"] for d in present) /
             sum(d["weight"] for d in present)) if coverage >= MIN_COVERAGE else None
    status = ("insufficient_data" if score is None else "on_track" if score >= ON_TRACK_SCORE
              else "at_risk" if score >= AT_RISK_SCORE else "off_track")
    return {"rubricVersion": RUBRIC_VERSION, "score": score, "status": status,
            "coverage": coverage, "dimensions": dimensions}
