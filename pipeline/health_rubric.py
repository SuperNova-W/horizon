"""Pure deterministic project-health calculations (current rubric: project-health-v4)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from math import isfinite
from typing import Any, Iterable

RUBRIC_VERSION = "project-health-v4"
# v1 (2026-11-14): Flow and Quality read the last complete week.
# v2 (2026-12-03): they read the trailing 4 complete weeks, so one quiet week (a break) does not
# empty them; projects without repositories say so ("no_repository") instead of looking unmeasured.
# v3 (2026-12-24): proportionate and calmer. Measures score continuously inside their bands instead
# of jumping 100/50/0; a dimension is the mean of its scored measures instead of the worst one;
# small samples are skipped instead of scored; PRs merged is per teaching week; activity measures
# are skipped when their window falls mostly outside teaching days (breaks, finals, after classes).
# v4 (2026-12-31): a suggested date is a pace, not a deadline, so only tasks with a date the SOW
# states can be a past-due gap. Unproven work still lowers the supported share.
RUBRIC_VERSIONS = ("project-health-v1", "project-health-v2", "project-health-v3", "project-health-v4")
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
# v3 minimum samples: below these, a measure says why it is skipped instead of raising an alarm.
MIN_REVIEWED_PRS = 3
MIN_MERGED_PRS_FOR_APPROVAL = 3
MIN_OPEN_PRS_FOR_AGE = 2
MIN_ENGINEERS_FOR_ACTIVITY = 2
# v3 calendar damping: an activity window needs at least this share of teaching weekdays.
MIN_TEACHING_SHARE = 0.5
QUIET_PERIOD_REASON = "outside_teaching_weeks"
NO_STATED_DEADLINES_REASON = "no_stated_deadlines"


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
               *, equality: tuple[bool, bool] = (True, True)) -> tuple[str | None, float | None]:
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
    # v3 keeps the bands as the explanation but scores continuously: 100 when on track,
    # 50-100 across the at-risk band, and below 50 easing toward 0 past it, so a small change
    # in a metric moves the score a little instead of 50 points.
    if on:
        return "on_track", 100
    if direction == "higher":
        if middle:
            return "at_risk", round(min(99.9, 50 + 50 * _clamp((value - second) / (first - second))), 1)
        return "off_track", round(min(49.9, 50 * _clamp(value / second)), 1) if second > 0 else 0
    if middle:
        return "at_risk", round(min(99.9, 50 + 50 * _clamp((second - value) / (second - first))), 1)
    return "off_track", round(min(49.9, 50 * _clamp(second / value)), 1) if value > 0 else 0


def _clamp(value: float) -> float:
    return max(0.0, min(1.0, value))


def teaching_days_between(term: Any, start: date, end: date) -> tuple[int, int]:
    """(teaching weekdays, all weekdays) in [start, end]; ``term`` is an academic Semester."""
    days = [start + timedelta(days=i) for i in range((end - start).days + 1)]
    weekdays = [d for d in days if d.weekday() < 5]
    return sum(term.is_teaching_day(d) for d in weekdays), len(weekdays)


def quiet_period_reason(term: Any, start: date, end: date) -> str | None:
    """Skip activity measures when their window is mostly outside teaching days.

    Breaks, finals and the weeks after classes are when activity is expected to drop, so
    scoring it then raises alarms nobody can act on. Without a known calendar nothing is skipped.
    """
    if term is None:
        return None
    teaching, weekdays = teaching_days_between(term, start, end)
    return QUIET_PERIOD_REASON if weekdays and teaching / weekdays < MIN_TEACHING_SHARE else None


def _measure(key: str, direction: str, value: float | None, thresholds: tuple[float, float],
             *, reason: str | None = None, equality: tuple[bool, bool] = (True, True)) -> Measure:
    band, score = band_score(value, direction, thresholds, equality=equality)
    return Measure(key, direction, value, band, score, reason)


def trailing_window_inputs(weeks: list[Any], metric: Any, *,
                           teaching_days: int | None = None) -> dict[str, float | None]:
    """Flow and Quality inputs over the trailing weeks (newest first), from weekly rows.

    ``metric(week, key)`` returns ``(value, evidence)`` or ``None``. Counts are summed;
    PRs merged is the weekly average so the per-week bands still apply; shares are ratios of
    the summed counts; time to first review is the weekly medians weighted by PRs reviewed;
    open PRs and their age are point-in-time at the end of the newest week. With
    ``teaching_days`` (v3), PRs merged is per teaching week (5 teaching days) instead of per
    calendar week, so a window that includes a break is not held to a full-term pace.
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
                                  "reviewed_total", "merged_prs_approved_share", "changes_requested_share")}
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
    pace_weeks = teaching_days / 5 if teaching_days else len(weeks)
    return {
        "prs_touched": sum(x for x in touched if x is not None) if any(x is not None for x in touched) else None,
        "prs_merged": merged_total / pace_weeks if merged_total is not None else None,
        "merged_total": merged_total,
        "median_open_pr_age_days": value(newest, "median_open_pr_age_days"),
        "open_prs_end_of_week": value(newest, "open_prs_end_of_week"),
        "median_time_to_first_review_hours": (sum(m * n for m, n in review_pairs) / sum(n for _, n in review_pairs)
                                              if review_pairs else None),
        "reviewed_total": sum(n for _, n in review_pairs),
        "merged_prs_approved_share": approved_n / merged_n if merged_n else None,
        "changes_requested_share": changes_n / reviewed_n if reviewed_n else None,
    }


def compute_delivery(*, tasks: list[dict[str, Any]], has_sow: bool,
                     no_sow_reason: str = "no_sow") -> dict[str, Any]:
    due = [t for t in tasks if t.get("due_date") is not None and t["due_date"] <= t["today"]]
    past = [t for t in tasks if t.get("due_date") is not None and t["due_date"] < t["today"]]
    if not has_sow or not due:
        reason = no_sow_reason if not has_sow else "no_tasks_due"
        measures = [Measure("supported_share", "higher", None, skipped_reason=reason),
                    Measure("evidence_gap_past_due", "lower", None, skipped_reason=reason)]
        return _dimension("delivery", measures, reason)
    supported = sum(t.get("evidence_state") == "supported" or t.get("override_done") is True for t in due)
    stated = [t for t in due if t.get("due_date_source") != "none"]
    gaps = sum(t.get("completion") != "done" and t.get("evidence_state") in {"uncertain", "none"}
               for t in past if t.get("due_date_source") != "none")
    share = supported / len(due)
    supported_measure = _measure("supported_share", "higher", share, SUPPORTED_SHARE_BANDS)
    if not stated:
        return _dimension("delivery", [supported_measure,
            Measure("evidence_gap_past_due", "lower", None, skipped_reason=NO_STATED_DEADLINES_REASON)])
    gap = gaps / len(stated)
    # Same bands as v2 (including "3 or more gaps is off track"), scored continuously like the others.
    band, score = band_score(gap, "lower", (EVIDENCE_GAP_ON_TRACK_MAX, EVIDENCE_GAP_AT_RISK_MAX))
    if band == "at_risk" and gaps >= EVIDENCE_GAP_AT_RISK_MAX_COUNT:
        band, score = "off_track", 49.9
    gap_measure = Measure("evidence_gap_past_due", "lower", gap, band, score)
    return _dimension("delivery", [supported_measure, gap_measure])


def _skipped(key: str, direction: str, value: float | None, reason: str) -> Measure:
    """A measure shown with its value but not scored, and why (v3)."""
    return Measure(key, direction, value, skipped_reason=reason)


def compute_flow(*, values: dict[str, float | None], prs_touched: float | None,
                 active_contributors: float | None, missing_reason: str | None = None,
                 quiet_reason: str | None = None) -> dict[str, Any]:
    age = values.get("median_open_pr_age_days")
    review = values.get("median_time_to_first_review_hours")
    merged = values.get("prs_merged")
    open_prs = values.get("open_prs_end_of_week")
    reviewed = values.get("reviewed_total")
    if quiet_reason:
        age_measure = _skipped("median_open_pr_age_days", "lower", age, quiet_reason)
    elif age is not None and open_prs is not None and open_prs < MIN_OPEN_PRS_FOR_AGE:
        age_measure = _skipped("median_open_pr_age_days", "lower", age, "too_few_open_prs")
    else:
        age_measure = _measure("median_open_pr_age_days", "lower", age, OPEN_PR_AGE_BANDS_DAYS, equality=(False, True))
    if quiet_reason:
        review_measure = _skipped("median_time_to_first_review_hours", "lower", review, quiet_reason)
    elif review is not None and reviewed is not None and reviewed < MIN_REVIEWED_PRS:
        review_measure = _skipped("median_time_to_first_review_hours", "lower", review, "too_few_reviews")
    else:
        review_measure = _measure("median_time_to_first_review_hours", "lower", review, FIRST_REVIEW_BANDS_HOURS)
    merged_measure = (_skipped("prs_merged", "higher", merged, quiet_reason) if quiet_reason
                      else _measure("prs_merged", "higher", merged, MERGED_PR_BANDS))
    metrics = [age_measure, review_measure, merged_measure]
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
    few = merged is not None and 0 < merged < MIN_MERGED_PRS_FOR_APPROVAL
    approved = (_skipped("merged_prs_approved_share", "higher", approved_share, "too_few_merged_prs") if few
                else _measure("merged_prs_approved_share", "higher", approved_share, APPROVED_SHARE_BANDS))
    measures = [approved,
                Measure("changes_requested_share", "context", changes_requested_share),
                Measure("build_success_rate", "unavailable", None, skipped_reason="unavailable"),
                Measure("incident_count", "unavailable", None, skipped_reason="unavailable")]
    return _dimension("quality", measures, missing_reason or (
        "no_merged_prs" if merged is None or merged == 0 else ("too_few_merged_prs" if few else None)))


def compute_ownership(*, top_owner_share: float | None, former_member_line_share: float | None,
                      active_engineers: float | None, team_size_engineering: float | None,
                      complete_source: bool, has_members: bool, missing_reason: str | None = None,
                      quiet_reason: str | None = None) -> dict[str, Any]:
    small = team_size_engineering is not None and team_size_engineering < 3
    top = Measure("top_owner_share", "lower", None, skipped_reason="small_team") if small else _measure(
        "top_owner_share", "lower", top_owner_share, TOP_OWNER_SHARE_BANDS)
    if team_size_engineering is None:
        active = Measure("active_engineer_share", "higher", None, skipped_reason="source_unavailable")
    elif team_size_engineering == 0:
        active = Measure("active_engineer_share", "higher", None, skipped_reason="no_engineers")
    elif active_engineers is None:
        active = Measure("active_engineer_share", "higher", None, skipped_reason="source_unavailable")
    elif quiet_reason:
        active = _skipped("active_engineer_share", "higher", active_engineers / team_size_engineering, quiet_reason)
    elif team_size_engineering < MIN_ENGINEERS_FOR_ACTIVITY:
        active = _skipped("active_engineer_share", "higher", active_engineers / team_size_engineering, "small_team")
    else:
        active = _measure("active_engineer_share", "higher", active_engineers / team_size_engineering, ACTIVE_ENGINEER_SHARE_BANDS)
    reason = missing_reason or ("no_complete_ownership_source" if not complete_source else ("no_project_members" if not has_members else None))
    return _dimension("ownership", [top, _measure("former_member_line_share", "lower", former_member_line_share, FORMER_MEMBER_SHARE_BANDS), active], reason)


def risk_count(severities: Iterable[str]) -> int:
    """v4: rule-based flags only. The model may word the same gaps as two findings or three, and counting
    its findings moved a project from 82 to 71 on identical work (2026-12-31)."""
    return sum(severity in {"warning", "critical"} for severity in severities)


def compute_risk(*, delta: int | None, current_finding_rows_exist: bool,
                 previous_published_count_exists: bool, current_finding_state: str = "complete",
                 no_sow_reason: str = "no_sow") -> dict[str, Any]:
    reason = None
    if not current_finding_rows_exist:
        reason = no_sow_reason if current_finding_state == "no_sow" else "no_current_findings"
    elif not previous_published_count_exists:
        reason = "no_previous_published_run"
    measure = (Measure("risk_delta", "lower", None, skipped_reason=reason or "source_unavailable")
               if delta is None or reason else _measure("risk_delta", "lower", delta, RISK_DELTA_BANDS))
    return _dimension("risk", [measure], reason)


def _dimension(key: str, measures: list[Measure], missing_reason: str | None = None) -> dict[str, Any]:
    # v3: the mean of the scored measures, so one weak measure lowers a dimension instead of
    # zeroing it. Every measure still carries its own band, so the weak one stays visible.
    scored = [m.score for m in measures if m.score is not None]
    score = round(sum(scored) / len(scored), 1) if scored else None
    if missing_reason is not None:
        score = None
    if score is None and missing_reason is None:
        missing_reason = next((m.skipped_reason for m in measures if m.skipped_reason), None)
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
