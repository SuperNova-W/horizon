"""Run-pinned T5.5 and T5.6 metric rows, computed with Arshia's metric functions.

The weekly project run (T5.3) pins one complete pipeline run per repository and
an ``as_of``. This module keeps that contract: it validates the pins and the
source chronology, and adds the provenance evidence the integrity checks and
the T5.8 publication read. Every metric value comes from the pure functions in
``metrics_flow`` and ``metrics_review`` (Arshia, #154 and #155); the evidence
counts come from her helpers too, so values and counts cannot disagree.

The only key beyond the T5.5 card is ``prs_touched`` (distinct PRs opened or
merged in the week), which the project health rubric (T5.8) reads.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from math import isfinite
from typing import Any

from .metrics_flow import (
    FLOW_METRIC_KEYS as SPEC_FLOW_METRIC_KEYS,
    COUNTING_REVIEW_STATES,
    PROJECT_TIMEZONE,
    PullRequest,
    Review,
    counting_reviews,
    local_midnight,
    open_prs_at,
    project_flow_metrics,
    weeks_between,
)
from .metrics_review import (
    REVIEW_METRIC_KEYS,
    merged_in_week,
    project_review_metrics,
    reviewer_identity,
    reviews_before_merge,
)

NEW_YORK = PROJECT_TIMEZONE
FLOW_METRIC_KEYS = (*SPEC_FLOW_METRIC_KEYS, "prs_touched")
COUNT_KEYS = frozenset({"prs_opened", "prs_merged", "open_prs_end_of_week", "prs_touched"})
SHARE_KEYS = frozenset({
    "merged_prs_without_review_share", "changes_requested_share", "merged_prs_approved_share",
})
MERGE_METRIC_KEYS = frozenset({
    "merged_prs_without_review_share", "reviews_per_merged_pr", "merged_prs_approved_share",
})
SOURCE_SNAPSHOT_POLICY = (
    "T1.1 PR/review tables are latest-state and are not versioned by source_runs; "
    "repository eligibility is pinned and event timestamps are cut off at as_of."
)


@dataclass(frozen=True)
class ProjectMetric:
    """One horizon_projects.project_metrics row of a project run."""

    project_pk: str
    week_start: date
    metric_key: str
    value: float | None
    missing_reason: str | None
    evidence: dict[str, Any]


FlowMetric = ReviewMetric = ProjectMetric


@dataclass(frozen=True)
class RunWeek:
    """A reporting week: [start, next_start) in New York, cut off at ``end``."""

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


def weeks_for(window_start: date, as_of: datetime) -> list[RunWeek]:
    """Every week from the one containing window_start to the one containing as_of."""
    as_of_utc = _aware(as_of, "as_of")
    assert as_of_utc is not None
    return [
        RunWeek(week.start, local_midnight(week.week_start + timedelta(days=7)), week.end, week.partial)
        for week in weeks_between(window_start, as_of_utc)
    ]


def _validate_pins(source_runs: dict[str, str], complete_pins: dict[str, dict[str, Any]],
                   as_of_utc: datetime) -> None:
    for slug, run_id in source_runs.items():
        proof = complete_pins.get(run_id)
        if ("/" not in slug or proof is None or proof.get("status") != "complete"
                or slug != f"{proof.get('organization')}/{proof.get('repository')}"):
            raise ValueError(f"invalid pinned source run for {slug}")
        completed_at = _aware(proof.get("completed_at"), "source completed_at")
        if completed_at is None or completed_at > as_of_utc:
            raise ValueError(f"pinned source run for {slug} completed after as_of")


def _project_sources(project: dict[str, Any], repositories: list[dict[str, Any]],
                     pull_requests: list[dict[str, Any]], reviews: list[dict[str, Any]],
                     source_runs: dict[str, str], as_of_utc: datetime):
    """The project's pinned PRs as Arshia's PullRequest objects, plus provenance."""
    project_pk = project["project_pk"]
    pinned: dict[str, str] = {}
    missing: list[str] = []
    pairs: set[tuple[str, str]] = set()
    for repo in repositories:
        if repo["project_pk"] != project_pk:
            continue
        pair = (repo["organization"], repo["repository"])
        slug = "/".join(pair)
        if pair in pairs:
            raise ValueError(f"duplicate project repository identity: {slug}")
        pairs.add(pair)
        if slug in source_runs:
            pinned[slug] = source_runs[slug]
        else:
            missing.append(slug)

    rows: dict[tuple[str, str, int], dict[str, Any]] = {}
    for row in pull_requests:
        identity = (row["organization"], row["repository"], int(row["number"]))
        if identity in rows:
            raise ValueError(f"duplicate pull request identity: {identity}")
        if f"{identity[0]}/{identity[1]}" not in pinned:
            rows[identity] = None
            continue
        created = _aware(row.get("created_at"), "PR created_at")
        if created is None:
            raise ValueError("PR created_at is required")
        merged_at = _aware(row.get("merged_at"), "PR merged_at") if row.get("merged", True) else None
        closed_at = _aware(row.get("closed_at"), "PR closed_at")
        if merged_at and merged_at < created:
            raise ValueError(f"PR {identity} merged before creation")
        if closed_at and closed_at < created:
            raise ValueError(f"PR {identity} closed before creation")
        rows[identity] = {**row, "_created": created, "_merged": merged_at, "_closed": closed_at}

    by_pr: dict[tuple[str, str, int], list[Review]] = {}
    review_ids: set[tuple[str, str, int, int]] = set()
    for review in reviews:
        identity = (review["organization"], review["repository"], int(review["pr_number"]))
        rid = (*identity, int(review["review_id"]))
        if rid in review_ids:
            raise ValueError(f"duplicate review identity: {rid}")
        review_ids.add(rid)
        pr = rows.get(identity)
        submitted = _aware(review.get("submitted_at"), "review submitted_at")
        state = str(review.get("state") or "").upper()
        login = str(review.get("reviewer_login") or "")
        if pr is None or submitted is None or submitted > as_of_utc:
            continue
        if state in COUNTING_REVIEW_STATES and login.casefold() != str(pr.get("author_login") or "").casefold():
            if submitted < pr["_created"]:
                raise ValueError(f"review {rid} submitted before PR creation")
            if not login and review.get("reviewer_pk") is None:
                raise ValueError("counting review has neither reviewer_pk nor reviewer_login")
        by_pr.setdefault(identity, []).append(
            # Namespace pks so a pk can never collide with a casefolded login.
            Review(login, state, submitted,
                   None if review.get("reviewer_pk") is None else f"pk:{review['reviewer_pk']}"))

    prs: list[tuple[tuple[str, str, int], PullRequest]] = []
    for identity, row in rows.items():
        if row is None:
            continue
        prs.append((identity, PullRequest(
            number=identity[2], author_login=str(row.get("author_login") or ""),
            created_at=row["_created"], merged_at=row["_merged"], closed_at=row["_closed"],
            reviews=tuple(sorted(by_pr.get(identity, []), key=lambda r: r.submitted_at)),
        )))
    return prs, pinned, missing


def _common(week: RunWeek, as_of_utc: datetime, pinned: dict[str, str], missing: list[str]) -> dict:
    return {
        "partial_week": week.partial,
        "week_start": week.start.isoformat(),
        "week_end": week.end.isoformat(),
        "as_of": as_of_utc.isoformat(),
        "source_runs": pinned,
        "source_repositories": sorted(pinned),
        "missing_source_repositories": sorted(missing),
        "source_snapshot_policy": SOURCE_SNAPSHOT_POLICY,
    }


def _in(moment: datetime | None, week: RunWeek) -> bool:
    return moment is not None and week.start <= moment < week.end


def _checked(key: str, value: float | None, *, share: bool = False, integer: bool = False) -> None:
    if value is None:
        return
    if not isfinite(value) or value < 0 or (share and value > 1) or (integer and not float(value).is_integer()):
        raise ValueError(f"invalid computed metric for {key}")


def _flow_counts(key: str, prs: list[PullRequest], identities, week: RunWeek, spec_evidence: dict) -> dict:
    opened = [pr for pr in prs if _in(pr.created_at, week)]
    merged = [pr for pr in prs if _in(pr.merged_at, week)]
    open_now = open_prs_at(prs, week.end)
    if key == "prs_opened":
        return {"opened_count": len(opened)}
    if key == "prs_merged":
        return {"merged_count": len(merged)}
    if key in ("open_prs_end_of_week", "median_open_pr_age_days"):
        return {"open_denominator": len(open_now)}
    if key == "median_time_to_first_review_hours":
        reviewed, waiting = spec_evidence.get("reviewed", 0), spec_evidence.get("waiting", 0)
        return {"reviewed_prs": reviewed, "waiting_prs": waiting,
                "excluded_closed_without_review": spec_evidence.get("excluded", 0),
                "observed_duration_count": reviewed + waiting}
    if key == "median_time_to_merge_hours":
        return {"merged_duration_count": len(merged)}
    raise KeyError(key)


def compute_project_flow_metrics(*, projects: list[dict[str, Any]], repositories: list[dict[str, Any]],
                                 pull_requests: list[dict[str, Any]], reviews: list[dict[str, Any]],
                                 source_runs: dict[str, str], complete_pins: dict[str, dict[str, Any]],
                                 as_of: datetime) -> list[ProjectMetric]:
    """Seven rows per project and week; a project missing a repository pin gets NULLs."""
    as_of_utc = _aware(as_of, "as_of")
    assert as_of_utc is not None
    _validate_pins(source_runs, complete_pins, as_of_utc)
    output: list[ProjectMetric] = []
    seen: set[str] = set()
    for project in projects:
        project_pk = project["project_pk"]
        if project_pk in seen:
            raise ValueError(f"duplicate project {project_pk}")
        seen.add(project_pk)
        pairs, pinned, missing = _project_sources(project, repositories, pull_requests, reviews,
                                                  source_runs, as_of_utc)
        prs = [pr for _, pr in pairs]
        spec_rows = {(row.week_start, row.metric_key): row
                     for row in project_flow_metrics(prs, project["window_start"], as_of_utc)}
        for week in weeks_for(project["window_start"], as_of_utc):
            week_start = week.start.date()
            common = _common(week, as_of_utc, pinned, missing)
            for key in FLOW_METRIC_KEYS:
                if key == "prs_touched":
                    touched = {identity for identity, pr in pairs
                               if _in(pr.created_at, week) or _in(pr.merged_at, week)}
                    opened = sum(1 for _, pr in pairs if _in(pr.created_at, week))
                    merged = sum(1 for _, pr in pairs if _in(pr.merged_at, week))
                    value, reason = float(len(touched)), None
                    detail = {"distinct_pr_union_count": len(touched), "opened_count": opened,
                              "merged_count": merged}
                else:
                    spec = spec_rows[(week_start, key)]
                    value, reason = spec.value, spec.missing_reason
                    detail = {**spec.evidence, **_flow_counts(key, prs, pairs, week, spec.evidence)}
                if missing:
                    value, reason = None, "source_unavailable"
                _checked(key, value, integer=key in COUNT_KEYS)
                output.append(ProjectMetric(project_pk, week_start, key, value, reason, {**common, **detail}))
    return output


def _review_counts(key: str, prs: list[PullRequest], week: RunWeek) -> dict:
    spec_week = _spec_week(week)
    merged = merged_in_week(prs, spec_week)
    if key == "merged_prs_without_review_share":
        return {"merged_prs": len(merged),
                "merged_without_premerge_review": sum(1 for pr in merged if not reviews_before_merge(pr))}
    if key == "changes_requested_share":
        reviewed = requested = 0
        for pr in prs:
            weekly = [r for r in counting_reviews(pr) if _in(r.submitted_at, week)]
            if weekly:
                reviewed += 1
                requested += any(r.state == "REQUEST_CHANGES" for r in weekly)
        return {"reviewed_prs": reviewed, "reviewed_prs_with_changes_requested": requested}
    if key == "reviews_per_merged_pr":
        return {"merged_prs": len(merged),
                "premerge_counting_reviews": sum(len(reviews_before_merge(pr)) for pr in merged),
                "merged_prs_with_premerge_review": sum(1 for pr in merged if reviews_before_merge(pr))}
    if key == "distinct_reviewers":
        weekly = [r for pr in prs for r in counting_reviews(pr) if _in(r.submitted_at, week)]
        return {"weekly_counting_reviews": len(weekly),
                "distinct_reviewer_identities": len({reviewer_identity(r) for r in weekly})}
    if key == "merged_prs_approved_share":
        return {"merged_prs": len(merged),
                "merged_prs_with_premerge_approval": sum(
                    1 for pr in merged if any(r.state == "APPROVED" for r in reviews_before_merge(pr)))}
    raise KeyError(key)


def _spec_week(week: RunWeek):
    from .metrics_flow import Week

    return Week(week.start.date(), week.start, week.end, week.partial)


def compute_project_review_metrics(*, projects: list[dict[str, Any]], repositories: list[dict[str, Any]],
                                   pull_requests: list[dict[str, Any]], reviews: list[dict[str, Any]],
                                   source_runs: dict[str, str], complete_pins: dict[str, dict[str, Any]],
                                   as_of: datetime) -> list[ProjectMetric]:
    """Five rows per project and week; a project missing a repository pin gets NULLs."""
    as_of_utc = _aware(as_of, "as_of")
    assert as_of_utc is not None
    _validate_pins(source_runs, complete_pins, as_of_utc)
    output: list[ProjectMetric] = []
    seen: set[str] = set()
    for project in projects:
        project_pk = project["project_pk"]
        if project_pk in seen:
            raise ValueError(f"duplicate project {project_pk}")
        seen.add(project_pk)
        pairs, pinned, missing = _project_sources(project, repositories, pull_requests, reviews,
                                                  source_runs, as_of_utc)
        prs = [pr for _, pr in pairs]
        spec_rows = {(row.week_start, row.metric_key): row
                     for row in project_review_metrics(prs, project["window_start"], as_of_utc)}
        for week in weeks_for(project["window_start"], as_of_utc):
            week_start = week.start.date()
            common = _common(week, as_of_utc, pinned, missing)
            for key in REVIEW_METRIC_KEYS:
                spec = spec_rows[(week_start, key)]
                value, reason = spec.value, spec.missing_reason
                if missing:
                    value, reason = None, "source_unavailable"
                _checked(key, value, share=key in SHARE_KEYS, integer=key == "distinct_reviewers")
                output.append(ProjectMetric(project_pk, week_start, key, value, reason,
                                            {**common, **spec.evidence, **_review_counts(key, prs, week)}))
    return output
