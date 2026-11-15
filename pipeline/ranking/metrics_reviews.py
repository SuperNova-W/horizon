"""Pure T4.3 review, collaboration and review-spread metrics."""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, time, timedelta
from statistics import median
from zoneinfo import ZoneInfo

from .metrics_code import MetricValue

CLUB_TZ = ZoneInfo("America/New_York")
COUNTING_STATES = {"APPROVED", "REQUEST_CHANGES", "COMMENT"}
ENGINEER_REVIEW_KEYS = ("prs_reviewed", "review_turnaround_hours", "collaborative_prs")
LEAD_REVIEW_KEYS = ("team_prs_reviewed", "review_turnaround_hours", "review_spread")


def _aware(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamps must be timezone-aware")
    return value


def _bounds(member: dict, as_of: datetime) -> tuple[datetime, datetime]:
    as_of = _aware(as_of)
    start = datetime.combine(member["window_start"], time.min, CLUB_TZ)
    end_exclusive = datetime.combine(member["window_end"] + timedelta(days=1), time.min, CLUB_TZ)
    return start, min(as_of, end_exclusive - timedelta(microseconds=1))


def _within(value: datetime, start: datetime, end: datetime) -> bool:
    value = _aware(value)
    return start <= value <= end


def _is_self(pk: str | None, login: str | None, member_pk: str, username: str | None) -> bool:
    if pk is not None:
        return pk == member_pk
    return bool(login and username and login.casefold() == username.casefold())


def _review_counts(review: dict, pr: dict, member: dict) -> bool:
    if review["state"].upper() not in COUNTING_STATES:
        return False
    reviewer_pk, author_pk = review.get("reviewer_pk"), pr.get("author_pk")
    same_person = reviewer_pk == author_pk if reviewer_pk is not None and author_pk is not None else bool(
        review.get("reviewer_login") and pr.get("author_login")
        and review["reviewer_login"].casefold() == pr["author_login"].casefold()
    )
    if same_person:
        return False
    return review.get("reviewer_pk") == member["authentik_user_pk"]


def _pr_evidence(keys: set[tuple], prs: dict[tuple, dict]) -> dict:
    ordered = sorted(keys)
    return {
        "pr_numbers": sorted(key[2] for key in keys),
        "pr_refs": [
            {"organization": key[0], "repository": key[1], "number": int(key[2]), "url": prs[key].get("html_url")}
            for key in ordered
        ],
    }


def compute_review_metrics(*, member: dict, project_members: list[dict], repositories: list[dict], pull_requests: list[dict], reviews: list[dict], requests: list[dict], commits: list[dict], as_of: datetime) -> list[MetricValue]:
    """Return the three role-applicable event metrics from full-identity rows."""
    start, end = _bounds(member, as_of)
    member_pk = str(member["authentik_user_pk"])
    username = member.get("username")
    role = member["role"]
    repo_pairs = {(r["organization"], r["repository"]) for r in repositories}
    roster = {str(m["authentik_user_pk"]): m for m in project_members}
    by_pr = {(p["organization"], p["repository"], p["number"]): p for p in pull_requests
             if (p["organization"], p["repository"]) in repo_pairs}
    reviews_by_pr: dict[tuple, list[dict]] = defaultdict(list)
    for review in reviews:
        key = (review["organization"], review["repository"], review["pr_number"])
        if key in by_pr:
            reviews_by_pr[key].append(review)
    if role == "engineer":
        author_eligible = lambda pk: pk is not None and pk in roster and pk != member_pk
    elif role == "tech_lead":
        author_eligible = lambda pk: pk is not None and pk in roster and "engineer" in roster[pk].get("roles", ())
    else:
        raise ValueError(f"unsupported ranked role: {role}")
    reviewed_prs = set()
    for key, pr in by_pr.items():
        if not author_eligible(pr.get("author_pk")):
            continue
        if any(_review_counts(v, pr, member) and v.get("submitted_at") and _within(v["submitted_at"], start, end)
               for v in reviews_by_pr[key]):
            reviewed_prs.add(key)

    turnaround = []
    turnaround_prs = set()
    for request in requests:
        key = (request["organization"], request["repository"], request["pr_number"])
        pr = by_pr.get(key)
        qtime = request["requested_at"]
        if pr is None or not _within(qtime, start, end):
            continue
        if request.get("requested_pk") != member_pk:
            continue
        if _is_self(pr.get("author_pk"), pr.get("author_login"), member_pk, username):
            continue
        response_times = [v["submitted_at"] for v in reviews_by_pr[key]
                          if _review_counts(v, pr, member) and v.get("submitted_at")
                          and qtime <= _aware(v["submitted_at"]) <= end]
        turnaround.append(((min(response_times) if response_times else end) - _aware(qtime)).total_seconds() / 3600)
        turnaround_prs.add(key)

    contributors: dict[tuple, set[str]] = defaultdict(set)
    for key, pr in by_pr.items():
        if pr.get("author_pk") in roster:
            contributors[key].add(pr["author_pk"])
    for c in commits:
        key = (c["organization"], c["repository"], c["pull_request_number"])
        if key in by_pr and c.get("committed_at") and _aware(c["committed_at"]) <= end and c.get("authentik_user_pk") in roster:
            contributors[key].add(c["authentik_user_pk"])
        if key in by_pr:
            for pk in c.get("trailer_pks", ()):
                if pk in roster:
                    contributors[key].add(pk)
    collaboration = {key for key, pr in by_pr.items()
                     if pr.get("merged") and pr.get("merged_at") and _within(pr["merged_at"], start, end)
                     and member_pk in contributors[key] and len(contributors[key]) >= 2}

    if role == "engineer":
        values = [MetricValue("prs_reviewed", float(len(reviewed_prs)), None, _pr_evidence(reviewed_prs, by_pr)),
                  MetricValue("review_turnaround_hours", float(median(turnaround)) if turnaround else None,
                              None if turnaround else "no_review_requests", {"request_count": len(turnaround), **_pr_evidence(turnaround_prs, by_pr)}),
                  MetricValue("collaborative_prs", float(len(collaboration)), None, _pr_evidence(collaboration, by_pr))]
        return values

    denominator_authors = set()
    spread_authors = set()
    spread_review_prs = set()
    for key, pr in by_pr.items():
        author = pr.get("author_pk")
        if author not in roster or "engineer" not in roster[author].get("roles", ()):
            continue
        if pr.get("created_at") and _within(pr["created_at"], start, end):
            denominator_authors.add(author)
        if any(_review_counts(v, pr, member) and v.get("submitted_at") and _within(v["submitted_at"], start, end) for v in reviews_by_pr[key]):
            spread_authors.add(author)
            spread_review_prs.add(key)
    spread = len(spread_authors & denominator_authors) / len(denominator_authors) if denominator_authors else None
    return [MetricValue("team_prs_reviewed", float(len(reviewed_prs)), None, _pr_evidence(reviewed_prs, by_pr)),
            MetricValue("review_turnaround_hours", float(median(turnaround)) if turnaround else None,
                        None if turnaround else "no_review_requests", {"request_count": len(turnaround), **_pr_evidence(turnaround_prs, by_pr)}),
            MetricValue("review_spread", spread, None if spread is not None else "no_engineer_prs",
                        {"engineer_count": len(denominator_authors), "reviewed_engineer_count": len(spread_authors & denominator_authors), **_pr_evidence(spread_review_prs, by_pr)})]
