"""T5.8 deterministic risk flag rules. Inputs must already be run-scoped."""
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo
from pathlib import Path
import yaml

from .analysis_contracts import risk_rows_digest

RISK_RULES = yaml.safe_load((Path(__file__).parent / "risk_rules.yaml").read_text())
NEW_YORK = ZoneInfo(RISK_RULES["timezone"])
RULES_VERSION = RISK_RULES["rules_version"]
if RULES_VERSION != "risk-v2":
    raise RuntimeError("unexpected T5.8 risk rules version")


def local_today(as_of: datetime) -> date:
    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError("as_of must be timezone-aware")
    return as_of.astimezone(NEW_YORK).date()


def latest_complete_review_medians(metric_rows, today: date) -> list[float | None] | None:
    """Return the latest required review medians after whole weeks have ended."""
    weeks = sorted({week for week, _value in metric_rows if week + timedelta(days=7) <= today})
    required = RISK_RULES["review_bottleneck"]["consecutive_complete_weeks"]
    if len(weeks) < required:
        return None
    values = dict(metric_rows)
    return [values[week] for week in weeks[-required:]]


def make_flag(key: str, severity: str, message: str, evidence: dict) -> dict:
    if severity not in {"info", "warning", "critical"} or not message.endswith("."):
        raise ValueError("risk flags require a valid severity and one complete sentence")
    return {"flag_key": key, "severity": severity, "message": message, "evidence": evidence}


def overdue_flag(*, due_count: int, overdue_count: int, deadline_overdue_count: int | None = None) -> dict | None:
    """``deadline_overdue_count`` is how many overdue tasks have a date the SOW itself gives.

    Other dates are the breakdown's recommended pace. Passing one is worth a look, not an alarm, so
    without a missed deadline the flag is at most a warning. ``None`` treats every date as a deadline.
    """
    if min(due_count, overdue_count) < 0 or overdue_count > due_count:
        raise ValueError("overdue counts are inconsistent")
    overdue_rules=RISK_RULES["overdue"]
    if overdue_count >= overdue_rules["critical_count"] or (due_count and overdue_count / due_count > overdue_rules["critical_share_strictly_above"]):
        severity = "critical"
    elif overdue_count >= overdue_rules["warning_count"]:
        severity = "warning"
    else:
        return None
    if deadline_overdue_count == 0:
        return make_flag("overdue_tasks", "warning" if severity == "critical" else "info",
            f"Confirm {overdue_count} of {due_count} planned tasks because no finished work was found for them by their suggested dates.",
            {"overdue_count": overdue_count, "due_count": due_count})
    return make_flag("overdue_tasks", severity,
        f"Review {overdue_count} overdue tasks among {due_count} tasks due before today.",
        {"overdue_count": overdue_count, "due_count": due_count})


def calculate_flags(*, as_of: datetime, window_start: date, has_sow: bool | None,
                    due_count: int, overdue_count: int, merged_at: list[datetime] | None,
                    last_two_complete_review_medians: list[float | None] | None,
                    bus_factor_50: float | None, team_size_engineering: int,
                    unresolved_identity_share: float | None,
                    deadline_overdue_count: int | None = None, quiet_period: bool = False,
                    semester_over: bool = False) -> list[dict]:
    if semester_over:
        return []  # a flag asks somebody to act, and the project has ended
    today = local_today(as_of)
    flags = []
    overdue = overdue_flag(due_count=due_count, overdue_count=overdue_count,
                           deadline_overdue_count=deadline_overdue_count)
    if overdue:
        flags.append(overdue)
    if has_sow is False and today >= window_start + timedelta(days=RISK_RULES["no_sow_days"]):
        flags.append(make_flag("no_sow", "warning",
            f"Upload a statement of work for this project, which has been active for {max(0, (today-window_start).days)} days.",
            {"window_start": window_start.isoformat(), "days_since_window_start": (today-window_start).days}))
    # Nobody is expected to merge during a break, finals, or after classes end.
    if not quiet_period and merged_at is not None and today >= window_start + timedelta(days=RISK_RULES["no_recent_merges_days"]):
        lower = as_of - timedelta(days=RISK_RULES["no_recent_merges_days"])
        eligible = [t for t in merged_at if t.tzinfo and lower < t.astimezone(as_of.tzinfo) <= as_of]
        if not eligible:
            flags.append(make_flag("no_recent_merges", "warning",
                f"Review repository activity because no pinned repository PR merged in the last {RISK_RULES['no_recent_merges_days']} days.",
                {"lookback_days": RISK_RULES["no_recent_merges_days"], "eligible_merge_count": 0}))
    review_rules=RISK_RULES["review_bottleneck"]
    complete_week_count=review_rules["consecutive_complete_weeks"]
    if (last_two_complete_review_medians is not None and len(last_two_complete_review_medians) == complete_week_count
        and all(value is not None and value > review_rules["median_first_review_hours_strictly_above"]
                for value in last_two_complete_review_medians)):
        values=" and ".join(f"{value:g}" for value in last_two_complete_review_medians)
        flags.append(make_flag("review_bottleneck", "warning",
            f"Review the first-response queue because the latest complete weeks measured {values} hours median against a {review_rules['median_first_review_hours_strictly_above']}-hour threshold.",
            {"complete_week_medians_hours": last_two_complete_review_medians, "threshold_hours": review_rules["median_first_review_hours_strictly_above"]}))
    owner_rules=RISK_RULES["single_owner"]
    if bus_factor_50 == owner_rules["bus_factor_50"] and team_size_engineering >= owner_rules["minimum_engineering_team_size"]:
        flags.append(make_flag("single_owner", "warning",
            f"Review ownership coverage because one contributor accounts for half of work across {team_size_engineering} engineers.",
            {"bus_factor_50": 1, "team_size_engineering": team_size_engineering}))
    if unresolved_identity_share is not None and unresolved_identity_share > RISK_RULES["unresolved_identities_share_strictly_above"]:
        flags.append(make_flag("unresolved_identities", "info",
            f"Review unresolved contributor identities because {unresolved_identity_share:.0%} of eligible activity is unresolved.",
            {"unresolved_identity_share": unresolved_identity_share, "threshold": RISK_RULES["unresolved_identities_share_strictly_above"]}))
    return flags


__all__ = ["RULES_VERSION", "calculate_flags", "latest_complete_review_medians", "local_today", "risk_rows_digest"]
