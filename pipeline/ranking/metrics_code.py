"""Pure T4.2 code, consistency and tenure metric calculations."""
from __future__ import annotations

import math
from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime
from zoneinfo import ZoneInfo

CLUB_TZ = ZoneInfo("America/New_York")
CODE_TENURE_METRIC_KEYS = ("files_majority_owned", "non_boundary_lines", "surviving_commits", "active_week_ratio", "end_loading", "team_end_loading", "tenure_semesters")


@dataclass(frozen=True)
class MetricValue:
    metric_key: str
    raw_value: float | None
    missing_reason: str | None
    evidence: dict


def _day(value: date | datetime) -> date:
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamps must be timezone-aware")
        return value.astimezone(CLUB_TZ).date()
    return value


def _timestamp(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamps must be timezone-aware")
    return value


def _value(key: str, value: float | int | None, reason: str | None, evidence: dict) -> MetricValue:
    return MetricValue(key, float(value) if value is not None else None, reason, evidence)


def compute_code_and_tenure_metrics(*, member: dict, team_member_pks: set[str], repositories: list[dict], source_runs: dict[str, str], contributions: list[dict], blame_summaries: list[dict], activities: list[dict], commits: list[dict], as_of: datetime) -> list[MetricValue]:
    """Calculate T4.2 rows from plain mappings; repos carry org/name/run_id."""
    as_of = _timestamp(as_of)
    member_pk = str(member["authentik_user_pk"])
    role = member["role"]
    window_start, window_end = member["window_start"], member["window_end"]
    end = _day(as_of)
    repo_pairs = {(r["organization"], r["repository"]) for r in repositories}
    slugs = sorted(f"{org}/{repo}" for org, repo in repo_pairs)
    used_runs = {slug: source_runs[slug] for slug in slugs if slug in source_runs}
    common = {"repositories": slugs, "run_ids": used_runs}
    # Identity presence is independent of eligible-code/week filters.
    resolved = any(s.get("eligible") and s.get("authentik_user_pk") == member_pk and (s["organization"], s["repository"]) in repo_pairs and s.get("run_id") == source_runs.get(f"{s['organization']}/{s['repository']}") for s in blame_summaries) or any(a.get("authentik_user_pk") == member_pk and (a["organization"], a["repository"]) in repo_pairs and a["activity_at"] <= as_of for a in activities)
    member_contrib = [c for c in contributions if c.get("authentik_user_pk") == member_pk and (c["organization"], c["repository"]) in repo_pairs and c.get("run_id") == source_runs.get(f"{c['organization']}/{c['repository']}")]
    files = sum(c["majority_owned_files"] for c in member_contrib)
    lines = sum(c["non_boundary_surviving_lines"] for c in member_contrib)
    survived = {(s["organization"], s["repository"], s["commit_sha"]) for s in blame_summaries if s.get("eligible") and s.get("authentik_user_pk") == member_pk and (s["organization"], s["repository"]) in repo_pairs and s.get("run_id") == source_runs.get(f"{s['organization']}/{s['repository']}")}
    code_reason = None if resolved else "no_resolved_git_identity"
    result = [
        _value("files_majority_owned", files if resolved else None, code_reason, {**common, "contribution_rows": len(member_contrib), "majority_owned_files": files}),
        _value("non_boundary_lines", lines if resolved else None, code_reason, {**common, "contribution_rows": len(member_contrib), "non_boundary_lines": lines, "log1p": math.log1p(lines)}),
    ]
    if role == "engineer":
        result.append(_value("surviving_commits", len(survived) if resolved else None, code_reason, {**common, "eligible_commit_count": len(survived), "distinct_commit_count": len(survived)}))
    effective_end = min(end, window_end)
    touched_weeks: set[tuple[int, int]] = set()
    cursor = window_start
    while cursor <= effective_end:
        iso = cursor.isocalendar(); touched_weeks.add((iso.year, iso.week)); cursor = date.fromordinal(cursor.toordinal() + 1)
    active: set[tuple[int, int]] = set()
    source_counts: Counter[str] = Counter()
    for activity in activities:
        if activity.get("authentik_user_pk") != member_pk or (activity["organization"], activity["repository"]) not in repo_pairs:
            continue
        activity_at = _timestamp(activity["activity_at"])
        if activity_at > as_of:
            continue
        day = _day(activity_at)
        if window_start <= day <= effective_end and (activity["source"] == "pr_branch" or (activity["source"] == "default_branch" and (activity.get("eligible_lines_changed") or 0) > 0)):
            iso = day.isocalendar(); active.add((iso.year, iso.week)); source_counts[activity["source"]] += 1
    if role == "engineer":
        ratio = len(active) / len(touched_weeks) if touched_weeks else None
        result.append(_value("active_week_ratio", ratio if resolved else None, None if resolved and touched_weeks else "no_resolved_git_identity", {**common, "active_weeks": [f"{y}-W{w:02d}" for y, w in sorted(active)], "active_week_count": len(active), "weeks_in_window": len(touched_weeks), "activity_rows_by_source": dict(source_counts)}))
        result.extend(_end_loading("end_loading", member_pk, {member_pk}, repositories, commits, window_start, window_end, end, as_of, common))
    elif role == "tech_lead":
        result.extend(_end_loading("team_end_loading", member_pk, team_member_pks, repositories, commits, window_start, window_end, end, as_of, common))
    result.append(_value("tenure_semesters", member.get("tenure_semesters"), None, {"source": "project_members.tenure_semesters", "project_pk": member["project_pk"]}))
    return result


def _end_loading(key: str, member_pk: str, authors: set[str], repositories: list[dict], commits: list[dict], start: date, real_end: date, as_of_day: date, as_of: datetime, common: dict) -> list[MetricValue]:
    if as_of_day < real_end:
        return [_value(key, None, "semester_not_finished", {**common, "real_window_end": real_end.isoformat()})]
    pairs = {(r["organization"], r["repository"]) for r in repositories}
    selected = [c for c in commits if c.get("on_default_branch") and c.get("authentik_user_pk") in authors and (c["organization"], c["repository"]) in pairs and _timestamp(c["authored_at"]) <= as_of and start <= _day(c["authored_at"]) <= real_end]
    total = sum(c["eligible_lines_added"] for c in selected)
    late_start = date.fromordinal(real_end.toordinal() - 20)
    late = sum(c["eligible_lines_added"] for c in selected if _day(c["authored_at"]) >= late_start)
    return [_value(key, late / total if total else None, None if total else "no_eligible_lines", {**common, "eligible_lines_added": total, "late_eligible_lines_added": late, "late_window_start": late_start.isoformat(), "commit_count": len(selected), "team_member_count": len(authors) if key == "team_end_loading" else 1})]
