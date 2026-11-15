"""Deterministic weekly project review-process metrics (T5.6)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from math import isfinite
from typing import Any

from .metrics_flow import REVIEW_STATES, Week, _aware, _event_in_week, weeks_for

REVIEW_METRIC_KEYS = (
    "merged_prs_without_review_share",
    "changes_requested_share",
    "reviews_per_merged_pr",
    "distinct_reviewers",
    "merged_prs_approved_share",
)
SHARE_KEYS = frozenset({
    "merged_prs_without_review_share", "changes_requested_share",
    "merged_prs_approved_share",
})
MERGE_METRIC_KEYS = frozenset({
    "merged_prs_without_review_share", "reviews_per_merged_pr",
    "merged_prs_approved_share",
})
REVIEW_STATE_SET = REVIEW_STATES


@dataclass(frozen=True)
class ReviewMetric:
    project_pk: str
    week_start: date
    metric_key: str
    value: float | None
    missing_reason: str | None
    evidence: dict[str, Any]


def _counting(review: dict[str, Any], pr: dict[str, Any]) -> bool:
    """Return whether a submitted source row is an eligible, non-self review."""
    state = str(review.get("state") or "").upper()
    reviewer = str(review.get("reviewer_login") or "").casefold()
    author = str(pr.get("author_login") or "").casefold()
    return state in REVIEW_STATE_SET and reviewer != author


def _reviewer_identity(review: dict[str, Any]) -> tuple[str, str]:
    reviewer_pk = review.get("reviewer_pk")
    if reviewer_pk is not None:
        return ("pk", str(reviewer_pk))
    login = str(review.get("reviewer_login") or "").casefold()
    if not login:
        raise ValueError("counting review has neither reviewer_pk nor reviewer_login")
    return ("login", login)


def _project_rows(project: dict[str, Any], repositories: list[dict[str, Any]],
                  pull_requests: list[dict[str, Any]], reviews: list[dict[str, Any]],
                  source_runs: dict[str, str], complete_pins: dict[str, dict[str, Any]],
                  as_of: datetime) -> list[ReviewMetric]:
    project_pk = project["project_pk"]
    as_of_utc = _aware(as_of, "as_of")
    assert as_of_utc is not None
    project_repos = [r for r in repositories if r["project_pk"] == project_pk]
    pinned: dict[str, str] = {}
    missing_repos: list[str] = []
    pairs: set[tuple[str, str]] = set()
    for repo in project_repos:
        org, name = repo["organization"], repo["repository"]
        slug = f"{org}/{name}"
        if (org, name) in pairs:
            raise ValueError(f"duplicate project repository identity: {slug}")
        pairs.add((org, name))
        run_id = source_runs.get(slug)
        if run_id is None:
            missing_repos.append(slug)
            continue
        proof = complete_pins.get(run_id)
        if (proof is None or proof.get("organization") != org
                or proof.get("repository") != name or proof.get("status") != "complete"):
            raise ValueError(f"invalid pinned source run for {slug}")
        completed_at = _aware(proof.get("completed_at"), "source completed_at")
        if completed_at is None or completed_at > as_of_utc:
            raise ValueError(f"pinned source run for {slug} completed after as_of")
        pinned[slug] = run_id

    prs: dict[tuple[str, str, int], dict[str, Any]] = {}
    for row in pull_requests:
        identity = (row["organization"], row["repository"], int(row["number"]))
        if identity in prs:
            raise ValueError(f"duplicate pull request identity: {identity}")
        if f"{identity[0]}/{identity[1]}" not in pinned:
            continue
        created = _aware(row.get("created_at"), "PR created_at")
        if created is None:
            raise ValueError("PR created_at is required")
        merged_at = _aware(row.get("merged_at"), "PR merged_at")
        if merged_at and merged_at < created:
            raise ValueError(f"PR {identity} merged before creation")
        prs[identity] = {**row, "_id": identity, "_created": created, "_merged": merged_at}

    reviews_by_pr: dict[tuple[str, str, int], list[dict[str, Any]]] = {}
    review_ids: set[tuple[str, str, int, int]] = set()
    for review in reviews:
        identity = (review["organization"], review["repository"], int(review["pr_number"]))
        rid = (*identity, int(review["review_id"]))
        if rid in review_ids:
            raise ValueError(f"duplicate review identity: {rid}")
        review_ids.add(rid)
        pr = prs.get(identity)
        if pr is None:
            continue
        submitted = _aware(review.get("submitted_at"), "review submitted_at")
        if submitted is None or submitted > as_of_utc or not _counting(review, pr):
            continue
        if submitted < pr["_created"]:
            raise ValueError(f"review {rid} submitted before PR creation")
        reviews_by_pr.setdefault(identity, []).append({**review, "_submitted": submitted})

    output: list[ReviewMetric] = []
    for week in weeks_for(project["window_start"], as_of_utc):
        merged = [pr for pr in prs.values() if pr.get("merged") and pr["_merged"] is not None
                  and _event_in_week(pr["_merged"], week)]
        weekly_reviews: list[tuple[dict[str, Any], dict[str, Any]]] = []
        identities: set[tuple[str, str]] = set()
        pre_merge_review_count = 0
        reviewed_merged_prs = 0
        approved_merged_prs = 0
        no_review_merged_prs = 0
        reviewed_week_prs: set[tuple[str, str, int]] = set()
        requested_week_prs: set[tuple[str, str, int]] = set()
        for pr in prs.values():
            pr_reviews = reviews_by_pr.get(pr["_id"], [])
            weekly = [review for review in pr_reviews if _event_in_week(review["_submitted"], week)]
            for review in weekly:
                weekly_reviews.append((pr, review))
                identities.add(_reviewer_identity(review))
                reviewed_week_prs.add(pr["_id"])
                if str(review.get("state") or "").upper() == "REQUEST_CHANGES":
                    requested_week_prs.add(pr["_id"])
            if pr in merged:
                before_merge = [review for review in pr_reviews if review["_submitted"] <= pr["_merged"]]
                pre_merge_review_count += len(before_merge)
                if before_merge:
                    reviewed_merged_prs += 1
                else:
                    no_review_merged_prs += 1
                if any(str(review.get("state") or "").upper() == "APPROVED"
                       for review in before_merge):
                    approved_merged_prs += 1

        merged_count = len(merged)
        reviewed_count = len(reviewed_week_prs)
        change_requested_count = len(requested_week_prs)
        common = {
            "partial_week": week.partial,
            "week_start": week.start.isoformat(),
            "week_end": week.end.isoformat(),
            "as_of": as_of_utc.isoformat(),
            "source_runs": pinned,
            "source_repositories": sorted(pinned),
            "missing_source_repositories": sorted(missing_repos),
            "source_snapshot_policy": (
                "T1.1 PR/review tables are latest-state and are not versioned by source_runs; "
                "repository eligibility is pinned and event timestamps are cut off at as_of."),
        }
        values: dict[str, tuple[float | None, str | None, dict[str, Any]]] = {
            "merged_prs_without_review_share": (
                no_review_merged_prs / merged_count if merged_count else None,
                "no_merged_prs" if not merged_count else None,
                {"merged_prs": merged_count, "merged_without_premerge_review": no_review_merged_prs}),
            "changes_requested_share": (
                change_requested_count / reviewed_count if reviewed_count else None,
                "no_reviews" if not reviewed_count else None,
                {"reviewed_prs": reviewed_count, "reviewed_prs_with_changes_requested": change_requested_count}),
            "reviews_per_merged_pr": (
                pre_merge_review_count / merged_count if merged_count else None,
                "no_merged_prs" if not merged_count else None,
                {"merged_prs": merged_count, "premerge_counting_reviews": pre_merge_review_count,
                 "merged_prs_with_premerge_review": reviewed_merged_prs}),
            "distinct_reviewers": (float(len(identities)), None,
                                   {"weekly_counting_reviews": len(weekly_reviews),
                                    "distinct_reviewer_identities": len(identities)}),
            "merged_prs_approved_share": (
                approved_merged_prs / merged_count if merged_count else None,
                "no_merged_prs" if not merged_count else None,
                {"merged_prs": merged_count, "merged_prs_with_premerge_approval": approved_merged_prs}),
        }
        for key in REVIEW_METRIC_KEYS:
            value, reason, detail = values[key]
            if missing_repos:
                value, reason = None, "source_unavailable"
            if value is not None and (not isfinite(value) or value < 0
                                      or (key in SHARE_KEYS and value > 1)
                                      or (key == "distinct_reviewers" and not value.is_integer())):
                raise ValueError(f"invalid computed review metric for {key}")
            output.append(ReviewMetric(project_pk, week.start.date(), key, value, reason,
                                       {**common, **detail}))
    return output


def compute_project_review_metrics(*, projects: list[dict[str, Any]],
                                   repositories: list[dict[str, Any]],
                                   pull_requests: list[dict[str, Any]],
                                   reviews: list[dict[str, Any]],
                                   source_runs: dict[str, str],
                                   complete_pins: dict[str, dict[str, Any]],
                                   as_of: datetime) -> list[ReviewMetric]:
    """Compute exactly five weekly rows per eligible project and week."""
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
    result: list[ReviewMetric] = []
    seen: set[str] = set()
    for project in projects:
        project_pk = project["project_pk"]
        if project_pk in seen:
            raise ValueError(f"duplicate project {project_pk}")
        seen.add(project_pk)
        result.extend(_project_rows(project, repositories, pull_requests, reviews,
                                    source_runs, complete_pins, as_of_utc))
    return result
