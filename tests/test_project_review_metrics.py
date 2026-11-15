from datetime import date, datetime

import pytest

from pipeline.projects.metrics_review import REVIEW_METRIC_KEYS, compute_project_review_metrics

AS_OF = datetime.fromisoformat("2026-11-08T23:59:00-05:00")
PROJECTS = [{"project_pk": "p", "window_start": date(2026, 11, 2)}]
REPOSITORIES = [{"project_pk": "p", "organization": "org", "repository": "repo"}]
SOURCE_RUNS = {"org/repo": "pin"}
PINS = {"pin": {"organization": "org", "repository": "repo", "status": "complete",
                 "completed_at": datetime.fromisoformat("2026-11-08T23:00:00-05:00")}}


def pr(number, created, *, author="author", merged_at=None):
    return {"organization": "org", "repository": "repo", "number": number,
            "author_login": author, "created_at": datetime.fromisoformat(created),
            "merged": merged_at is not None,
            "merged_at": datetime.fromisoformat(merged_at) if merged_at else None}


def review(number, review_id, login, state, submitted, *, reviewer_pk=None):
    return {"organization": "org", "repository": "repo", "pr_number": number,
            "review_id": review_id, "reviewer_login": login, "reviewer_pk": reviewer_pk,
            "state": state, "submitted_at": datetime.fromisoformat(submitted)}


def calculate(pull_requests, reviews=(), *, as_of=AS_OF, projects=PROJECTS,
              repositories=REPOSITORIES, source_runs=SOURCE_RUNS, pins=PINS):
    return compute_project_review_metrics(projects=projects, repositories=repositories,
                                          pull_requests=pull_requests, reviews=list(reviews),
                                          source_runs=source_runs, complete_pins=pins, as_of=as_of)


def by_week(rows, key, week="2026-11-02"):
    return next(row for row in rows if row.week_start.isoformat() == week and row.metric_key == key)


def test_live_worked_example_counts_distinct_prs_and_excludes_author_review():
    prs = [pr(30, "2026-11-02T09:00:00-05:00", merged_at="2026-11-03T09:00:00-05:00"),
           pr(31, "2026-11-04T10:00:00-05:00", author="self"),
           pr(32, "2026-11-05T12:00:00-05:00", merged_at="2026-11-05T13:00:00-05:00")]
    reviews = [review(30, 1, "Alice", "APPROVED", "2026-11-02T15:00:00-05:00", reviewer_pk="member-a"),
               review(31, 2, "SELF", "COMMENT", "2026-11-05T10:00:00-05:00", reviewer_pk="member-self")]
    rows = calculate(prs, reviews)
    assert len(rows) == len(REVIEW_METRIC_KEYS)
    assert by_week(rows, "merged_prs_without_review_share").value == 0.5
    assert by_week(rows, "changes_requested_share").value == 0
    assert by_week(rows, "reviews_per_merged_pr").value == 0.5
    assert by_week(rows, "distinct_reviewers").value == 1
    assert by_week(rows, "merged_prs_approved_share").value == 0.5


def test_after_merge_review_counts_in_weekly_process_but_not_merge_approval():
    prs = [pr(1, "2026-11-03T09:00:00-05:00", merged_at="2026-11-03T12:00:00-05:00")]
    reviews = [review(1, 1, "alice", "APPROVED", "2026-11-03T11:00:00-05:00", reviewer_pk="a"),
               review(1, 2, "bob", "REQUEST_CHANGES", "2026-11-03T13:00:00-05:00", reviewer_pk="b")]
    rows = calculate(prs, reviews)
    assert by_week(rows, "changes_requested_share").value == 1
    assert by_week(rows, "distinct_reviewers").value == 2
    assert by_week(rows, "reviews_per_merged_pr").value == 1
    assert by_week(rows, "merged_prs_approved_share").value == 1
    # An approval only after merge cannot create an approved merge or a reviewed merge.
    late_only = calculate(prs, [review(1, 1, "bob", "APPROVED", "2026-11-03T13:00:00-05:00")])
    assert by_week(late_only, "merged_prs_without_review_share").value == 1
    assert by_week(late_only, "reviews_per_merged_pr").value == 0
    assert by_week(late_only, "merged_prs_approved_share").value == 0


def test_zero_merge_week_is_null_with_reason_and_review_only_process_remains_defined():
    prs = [pr(1, "2026-11-03T09:00:00-05:00")]
    rows = calculate(prs, [review(1, 1, "alice", "REQUEST_CHANGES", "2026-11-04T10:00:00-05:00")])
    for key in ("merged_prs_without_review_share", "reviews_per_merged_pr", "merged_prs_approved_share"):
        metric = by_week(rows, key)
        assert metric.value is None and metric.missing_reason == "no_merged_prs"
    assert by_week(rows, "changes_requested_share").value == 1
    assert by_week(rows, "distinct_reviewers").value == 1


def test_no_reviews_is_null_for_share_but_distinct_reviewers_is_real_zero():
    rows = calculate([])
    assert by_week(rows, "changes_requested_share").missing_reason == "no_reviews"
    assert by_week(rows, "distinct_reviewers").value == 0
    assert by_week(rows, "distinct_reviewers").missing_reason is None


def test_reviewer_identity_is_namespaced_and_casefolds_unresolved_logins():
    prs = [pr(1, "2026-11-02T09:00:00-05:00"), pr(2, "2026-11-02T10:00:00-05:00"),
           pr(3, "2026-11-02T11:00:00-05:00")]
    reviews = [review(1, 1, "MiXeD", "COMMENT", "2026-11-02T12:00:00-05:00"),
               review(2, 2, "mixed", "APPROVED", "2026-11-02T13:00:00-05:00"),
               review(3, 3, "other", "COMMENT", "2026-11-02T14:00:00-05:00", reviewer_pk="mixed")]
    assert by_week(calculate(prs, reviews), "distinct_reviewers").value == 2


@pytest.mark.parametrize("pull_requests,reviews", [
    ([pr(1, "2026-11-02T09:00:00-05:00", merged_at="2026-11-02T08:59:00-05:00")], []),
    ([pr(1, "2026-11-02T09:00:00-05:00")],
     [review(1, 1, "reviewer", "APPROVED", "2026-11-02T08:59:00-05:00")]),
])
def test_invalid_source_chronology_fails_before_any_result(pull_requests, reviews):
    with pytest.raises(ValueError):
        calculate(pull_requests, reviews)

