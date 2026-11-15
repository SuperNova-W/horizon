"""Deterministic T5.5 engineering flow metrics and calendar-week rules."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from math import isfinite
from typing import Any, Iterable
from zoneinfo import ZoneInfo

NEW_YORK = ZoneInfo("America/New_York")
FLOW_METRIC_KEYS = (
    "prs_opened", "prs_merged", "open_prs_end_of_week",
    "median_open_pr_age_days", "median_time_to_first_review_hours",
    "median_time_to_merge_hours", "prs_touched",
)
COUNT_KEYS = frozenset({"prs_opened", "prs_merged", "open_prs_end_of_week", "prs_touched"})
REVIEW_STATES = frozenset({"APPROVED", "REQUEST_CHANGES", "COMMENT"})


@dataclass(frozen=True)
class FlowMetric:
    project_pk: str
    week_start: date
    metric_key: str
    value: float | None
    missing_reason: str | None
    evidence: dict[str, Any]


@dataclass(frozen=True)
class Week:
    start: datetime
    next_start: datetime
    end: datetime
    partial: bool


def _aware(value: datetime | str | None, field: str) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field} must include a UTC offset")
    return value.astimezone(timezone.utc)


def _median(values: list[float]) -> float | None:
    if not values:
        return None
    values.sort()
    middle = len(values) // 2
    if len(values) % 2:
        return values[middle]
    return (values[middle - 1] + values[middle]) / 2.0


def weeks_for(window_start: date, as_of: datetime) -> list[Week]:
    """Weeks run Monday-to-Monday in New York; elapsed times use UTC instants."""
    as_of_utc = _aware(as_of, "as_of")
    assert as_of_utc is not None
    as_of_local = as_of_utc.astimezone(NEW_YORK)
    cursor = window_start - timedelta(days=window_start.weekday())
    last = as_of_local.date() - timedelta(days=as_of_local.weekday())
    result: list[Week] = []
    while cursor <= last:
        next_date = cursor + timedelta(days=7)
        start = datetime.combine(cursor, time.min, NEW_YORK)
        next_start = datetime.combine(next_date, time.min, NEW_YORK)
        end = min(next_start.astimezone(timezone.utc), as_of_utc)
        result.append(Week(start, next_start, end, end < next_start.astimezone(timezone.utc)))
        cursor = next_date
    return result


def _duration_hours(start: datetime, end: datetime) -> float:
    hours = (end - start).total_seconds() / 3600.0
    if not isfinite(hours) or hours < 0:
        raise ValueError("source chronology produces an invalid negative duration")
    return hours


def _event_in_week(value: datetime | None, week: Week) -> bool:
    return value is not None and week.start.astimezone(timezone.utc) <= value < week.end


def _project_rows(project: dict[str, Any], repositories: list[dict[str, Any]],
                  pull_requests: list[dict[str, Any]], reviews: list[dict[str, Any]],
                  source_runs: dict[str, str], complete_pins: dict[str, dict[str, Any]],
                  as_of: datetime) -> list[FlowMetric]:
    project_pk = project["project_pk"]
    as_of_utc = _aware(as_of, "as_of")
    assert as_of_utc is not None
    project_repos = [r for r in repositories if r["project_pk"] == project_pk]
    pinned: dict[str, str] = {}
    missing_repos: list[str] = []
    repo_pairs: set[tuple[str, str]] = set()
    for repo in project_repos:
        org, name = repo["organization"], repo["repository"]
        slug = f"{org}/{name}"
        if (org, name) in repo_pairs:
            raise ValueError(f"duplicate project repository identity: {slug}")
        repo_pairs.add((org, name))
        run_id = source_runs.get(slug)
        if run_id is None:
            missing_repos.append(slug)
            continue
        proof = complete_pins.get(run_id)
        if (proof is None or proof.get("organization") != org or proof.get("repository") != name
                or proof.get("status") != "complete"):
            raise ValueError(f"invalid pinned source run for {slug}")
        completed_at = _aware(proof.get("completed_at"), "source completed_at")
        if completed_at is None or completed_at > as_of_utc:
            raise ValueError(f"pinned source run for {slug} completed after as_of")
        pinned[slug] = run_id
    if set(source_runs) - {f"{r['organization']}/{r['repository']}" for r in project_repos}:
        # A project run may contain pins for other season projects. They are valid
        # globally and are intentionally omitted from this project's evidence.
        pass

    prs = []
    identities: set[tuple[str, str, int]] = set()
    for row in pull_requests:
        identity = (row["organization"], row["repository"], int(row["number"]))
        if identity in identities:
            raise ValueError(f"duplicate pull request identity: {identity}")
        identities.add(identity)
        if f"{identity[0]}/{identity[1]}" not in pinned:
            continue
        created = _aware(row["created_at"], "PR created_at")
        if created is None:
            raise ValueError("PR created_at is required")
        merged_at = _aware(row.get("merged_at"), "PR merged_at")
        closed_at = _aware(row.get("closed_at"), "PR closed_at")
        if merged_at and merged_at < created:
            raise ValueError(f"PR {identity} merged before creation")
        if closed_at and closed_at < created:
            raise ValueError(f"PR {identity} closed before creation")
        prs.append({**row, "_id": identity, "_created": created, "_merged": merged_at,
                    "_closed": closed_at})

    reviews_by_pr: dict[tuple[str, str, int], list[datetime]] = {}
    review_ids: set[tuple[str, str, int, int]] = set()
    pr_by_id = {pr["_id"]: pr for pr in prs}
    for review in reviews:
        identity = (review["organization"], review["repository"], int(review["pr_number"]))
        rid = (*identity, int(review["review_id"]))
        if rid in review_ids:
            raise ValueError(f"duplicate review identity: {rid}")
        review_ids.add(rid)
        pr = pr_by_id.get(identity)
        submitted = _aware(review.get("submitted_at"), "review submitted_at")
        if (pr is None or submitted is None or submitted > as_of_utc
                or str(review.get("state", "")).upper() not in REVIEW_STATES
                or str(review.get("reviewer_login", "")).casefold()
                   == str(pr.get("author_login", "")).casefold()):
            continue
        if submitted < pr["_created"]:
            raise ValueError(f"review {rid} submitted before PR creation")
        reviews_by_pr.setdefault(identity, []).append(submitted)

    weeks = weeks_for(project["window_start"], as_of_utc)
    output: list[FlowMetric] = []
    for week in weeks:
        opened = [pr for pr in prs if _event_in_week(pr["_created"], week)]
        merged = [pr for pr in prs if pr.get("merged") and _event_in_week(pr["_merged"], week)]
        touched = {pr["_id"] for pr in opened} | {pr["_id"] for pr in merged}
        end = week.end
        open_prs = [pr for pr in prs if pr["_created"] < end
                    and (pr["_closed"] is None or pr["_closed"] >= end)]
        ages = [_duration_hours(pr["_created"], end) / 24 for pr in open_prs]
        opened_this_week = [pr for pr in opened]
        review_durations: list[float] = []
        reviewed = waiting = excluded = 0
        for pr in opened_this_week:
            found = [r for r in reviews_by_pr.get(pr["_id"], []) if r <= as_of_utc]
            if found:
                review_durations.append(_duration_hours(pr["_created"], min(found)))
                reviewed += 1
            elif pr["_closed"] is None or pr["_closed"] > as_of_utc:
                review_durations.append(_duration_hours(pr["_created"], as_of_utc))
                waiting += 1
            else:
                excluded += 1
        merge_durations = [_duration_hours(pr["_created"], pr["_merged"])
                           for pr in merged if pr["_merged"] is not None]
        common = {"partial_week": week.partial, "week_start": week.start.isoformat(),
                  "week_end": end.isoformat(), "as_of": as_of_utc.isoformat(),
                  "source_runs": pinned, "source_repositories": sorted(pinned),
                  "missing_source_repositories": sorted(missing_repos),
                  "source_snapshot_policy": (
                      "T1.1 PR/review tables are latest-state and are not versioned by source_runs; "
                      "repository eligibility is pinned and event timestamps are cut off at as_of.")}
        values: dict[str, tuple[float | None, str | None, dict[str, Any]]] = {
            "prs_opened": (float(len(opened)), None, {"opened_count": len(opened)}),
            "prs_merged": (float(len(merged)), None, {"merged_count": len(merged)}),
            "open_prs_end_of_week": (float(len(open_prs)), None, {"open_denominator": len(open_prs)}),
            "median_open_pr_age_days": (_median(ages), "no_open_prs" if not ages else None,
                                        {"open_denominator": len(ages)}),
            "median_time_to_first_review_hours": (_median(review_durations), "no_reviews" if not review_durations else None,
                {"reviewed_prs": reviewed, "waiting_prs": waiting, "excluded_closed_without_review": excluded,
                 "observed_duration_count": len(review_durations)}),
            "median_time_to_merge_hours": (_median(merge_durations), "no_merged_prs" if not merge_durations else None,
                                           {"merged_duration_count": len(merge_durations)}),
            "prs_touched": (float(len(touched)), None, {"distinct_pr_union_count": len(touched),
                                                        "opened_count": len(opened), "merged_count": len(merged)}),
        }
        for key in FLOW_METRIC_KEYS:
            value, reason, specific = values[key]
            if missing_repos:
                value, reason = None, "source_unavailable"
            if value is not None and (not isfinite(value) or value < 0):
                raise ValueError(f"invalid computed duration/count for {key}")
            output.append(FlowMetric(project_pk, week.start.date(), key, value, reason,
                                     {**common, **specific}))
    return output


def compute_project_flow_metrics(*, projects: list[dict[str, Any]], repositories: list[dict[str, Any]],
                                 pull_requests: list[dict[str, Any]], reviews: list[dict[str, Any]],
                                 source_runs: dict[str, str], complete_pins: dict[str, dict[str, Any]],
                                 as_of: datetime) -> list[FlowMetric]:
    """Return seven project/week rows; a missing required pin yields seven NULLs."""
    as_of_utc = _aware(as_of, "as_of")
    assert as_of_utc is not None
    for slug, run_id in source_runs.items():
        proof = complete_pins.get(run_id)
        if ("/" not in slug or proof is None or proof.get("status") != "complete"
                or slug != f"{proof.get('organization')}/{proof.get('repository')}"):
            raise ValueError(f"invalid pinned source run for {slug}")
        completed_at = _aware(proof.get("completed_at"), "source completed_at")
        if completed_at is None or completed_at > as_of_utc:
            raise ValueError(f"pinned source run for {slug} completed after as_of")
    result: list[FlowMetric] = []
    seen_projects: set[str] = set()
    for project in projects:
        pk = project["project_pk"]
        if pk in seen_projects:
            raise ValueError(f"duplicate project {pk}")
        seen_projects.add(pk)
        result.extend(_project_rows(project, repositories, pull_requests, reviews,
                                    source_runs, complete_pins, as_of))
    return result
