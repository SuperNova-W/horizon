from datetime import date, datetime, timezone

import pytest

from pipeline.projects.metrics_flow import (
    FLOW_METRIC_KEYS, compute_project_flow_metrics, weeks_for,
)

AS_OF = datetime.fromisoformat("2026-11-11T12:00:00-05:00")
PROJECTS = [{"project_pk": "p", "window_start": date(2026, 10, 26)}]
REPOSITORIES = [{"project_pk": "p", "organization": "org", "repository": "repo"}]
SOURCE_RUNS = {"org/repo": "pin"}
PINS = {"pin": {"organization": "org", "repository": "repo", "status": "complete",
                  "completed_at": datetime.fromisoformat("2026-11-11T11:00:00-05:00")}}


def pr(number, created, *, merged=False, merged_at=None, closed_at=None, repo="repo", author="dev"):
    return {"organization": "org", "repository": repo, "number": number,
            "author_login": author, "state": "closed" if closed_at else "open", "merged": merged,
            "created_at": datetime.fromisoformat(created),
            "merged_at": datetime.fromisoformat(merged_at) if merged_at else None,
            "closed_at": datetime.fromisoformat(closed_at) if closed_at else None}


def review(pr_num, review_id, login, state, at, repo="repo"):
    return {"organization": "org", "repository": repo, "pr_number": pr_num,
            "review_id": review_id, "reviewer_login": login, "state": state,
            "submitted_at": datetime.fromisoformat(at) if at else None}


def calculate(prs, reviews=(), *, as_of=AS_OF, projects=PROJECTS, repos=REPOSITORIES,
              source_runs=SOURCE_RUNS, pins=PINS):
    return compute_project_flow_metrics(projects=projects, repositories=repos, pull_requests=prs,
                                        reviews=list(reviews), source_runs=source_runs,
                                        complete_pins=pins, as_of=as_of)


def by_week(rows, week, key):
    return next(row for row in rows if row.week_start == date.fromisoformat(week)
                and row.metric_key == key)


def test_three_week_hand_checked_flow_metrics_and_late_review_recompute():
    prs = [
        pr(1, "2026-10-26T00:00:00-04:00", merged=True, merged_at="2026-10-27T00:00:00-04:00",
           closed_at="2026-10-27T00:00:00-04:00"),
        pr(2, "2026-11-02T00:00:00-05:00"),
        pr(3, "2026-11-08T23:59:00-05:00", merged=True, merged_at="2026-11-09T00:00:00-05:00", closed_at="2026-11-09T00:00:00-05:00"),
        pr(4, "2026-11-09T00:00:00-05:00", merged=True, merged_at="2026-11-10T00:00:00-05:00", closed_at="2026-11-10T00:00:00-05:00", author="Dev"),
        pr(5, "2026-11-11T11:00:00-05:00"),
    ]
    # Extend the project repository/source pin manifest for the second repo.
    repos = REPOSITORIES + [{"project_pk": "p", "organization": "org", "repository": "other"}]
    pins = {**PINS, "pin2": {"organization": "org", "repository": "other", "status": "complete",
                              "completed_at": PINS["pin"]["completed_at"]}}
    source_runs = {**SOURCE_RUNS, "org/other": "pin2"}
    reviews = [
        review(1, 1, "reviewer", "APPROVED", "2026-10-26T01:00:00-04:00"),
        review(2, 2, "reviewer", "COMMENT", "2026-11-10T00:00:00-05:00"),
        review(4, 4, "dev", "APPROVED", "2026-11-09T02:00:00-05:00"),
        review(4, 5, "other", "REQUEST_CHANGES", "2026-11-09T03:00:00-05:00"),
        review(5, 6, "other", "COMMENT", "2026-11-11T12:00:00-05:00"),
        review(5, 7, "other", "PENDING", "2026-11-11T11:30:00-05:00"),
    ]
    rows = calculate(prs, reviews, repos=repos, pins=pins, source_runs=source_runs)
    assert len(rows) == 3 * len(FLOW_METRIC_KEYS)
    assert by_week(rows, "2026-10-26", "prs_opened").value == 1
    assert by_week(rows, "2026-10-26", "prs_merged").value == 1
    assert by_week(rows, "2026-10-26", "median_time_to_first_review_hours").value == 1
    assert by_week(rows, "2026-10-26", "median_time_to_merge_hours").value == 24
    assert by_week(rows, "2026-11-02", "prs_opened").value == 2
    assert by_week(rows, "2026-11-02", "open_prs_end_of_week").value == 2
    assert by_week(rows, "2026-11-02", "median_open_pr_age_days").value == pytest.approx(3.5003472222)
    delayed = by_week(rows, "2026-11-02", "median_time_to_first_review_hours")
    assert delayed.value == 192
    assert delayed.evidence["reviewed_prs"] == 1 and delayed.evidence["excluded_closed_without_review"] == 1
    assert by_week(rows, "2026-11-02", "median_time_to_merge_hours").missing_reason == "no_merged_prs"
    assert by_week(rows, "2026-11-09", "prs_opened").value == 2
    assert by_week(rows, "2026-11-09", "prs_merged").value == 2
    assert by_week(rows, "2026-11-09", "open_prs_end_of_week").value == 2
    assert by_week(rows, "2026-11-09", "median_open_pr_age_days").value == pytest.approx(4.7708333333)
    assert by_week(rows, "2026-11-09", "median_time_to_first_review_hours").value == 2
    assert by_week(rows, "2026-11-09", "median_time_to_merge_hours").value == pytest.approx(12.0083333333)
    assert by_week(rows, "2026-11-09", "prs_touched").value == 3


def test_worked_seven_metric_week_exact_values_and_review_denominators():
    as_of = datetime.fromisoformat("2026-11-08T23:59:00-05:00")
    projects = [{"project_pk": "p", "window_start": date(2026, 11, 2)}]
    prs = [
        pr(30, "2026-11-02T09:00:00-05:00", merged=True,
           merged_at="2026-11-03T09:00:00-05:00", closed_at="2026-11-03T09:00:00-05:00"),
        pr(31, "2026-11-04T10:00:00-05:00"),
        pr(32, "2026-11-05T12:00:00-05:00", merged=True,
           merged_at="2026-11-05T13:00:00-05:00", closed_at="2026-11-05T13:00:00-05:00"),
    ]
    reviews = [review(30, 1, "reviewer", "APPROVED", "2026-11-02T15:00:00-05:00")]
    pins = {"pin": {**PINS["pin"], "completed_at": datetime.fromisoformat("2026-11-08T23:00:00-05:00")}}
    rows = calculate(prs, reviews, as_of=as_of, projects=projects, pins=pins)
    assert [by_week(rows, "2026-11-02", key).value for key in FLOW_METRIC_KEYS[:3]] == [3, 2, 1]
    assert by_week(rows, "2026-11-02", "median_open_pr_age_days").value == pytest.approx(4.5826388889)
    first = by_week(rows, "2026-11-02", "median_time_to_first_review_hours")
    assert first.value == pytest.approx(57.9916666667)
    assert (first.evidence["reviewed_prs"], first.evidence["waiting_prs"],
            first.evidence["excluded_closed_without_review"]) == (1, 1, 1)
    assert by_week(rows, "2026-11-02", "median_time_to_merge_hours").value == 12.5
    assert by_week(rows, "2026-11-02", "prs_touched").value == 3


def test_dst_week_elapsed_hours_and_exact_as_of_exclusion():
    week = weeks_for(date(2026, 10, 26), datetime.fromisoformat("2026-11-02T00:00:00-05:00"))[0]
    elapsed = (week.next_start.astimezone(timezone.utc)
               - week.start.astimezone(timezone.utc)).total_seconds() / 3600
    assert elapsed == 169
    as_of = datetime.fromisoformat("2026-11-11T12:00:00-05:00")
    rows = calculate([pr(1, "2026-11-09T00:00:00-05:00"),
                      pr(2, "2026-11-11T12:00:00-05:00"),
                      pr(3, "2026-11-11T11:00:00-05:00", closed_at="2026-11-11T12:00:00-05:00")], as_of=as_of,
                     projects=[{"project_pk": "p", "window_start": date(2026, 11, 9)}])
    assert by_week(rows, "2026-11-09", "prs_opened").value == 2
    assert by_week(rows, "2026-11-09", "prs_touched").value == 2
    assert by_week(rows, "2026-11-09", "median_time_to_first_review_hours").evidence["waiting_prs"] == 1
    assert by_week(rows, "2026-11-09", "median_time_to_first_review_hours").evidence["excluded_closed_without_review"] == 1


def test_midweek_project_start_still_emits_full_containing_partial_week():
    as_of = datetime.fromisoformat("2026-11-02T12:00:00-05:00")
    pins = {"pin": {**PINS["pin"], "completed_at": datetime.fromisoformat("2026-11-02T11:00:00-05:00")}}
    rows = calculate([], as_of=as_of,
                     projects=[{"project_pk": "p", "window_start": date(2026, 11, 4)}], pins=pins)
    assert len(rows) == len(FLOW_METRIC_KEYS)
    assert {row.week_start for row in rows} == {date(2026, 11, 2)}
    assert all(row.evidence["partial_week"] for row in rows)
    count_rows = [row for row in rows if row.metric_key in {"prs_opened","prs_merged","open_prs_end_of_week","prs_touched"}]
    assert len(count_rows) == 4 and all(row.value == 0 for row in count_rows)


def test_missing_repository_pin_is_null_for_all_keys_but_empty_observed_is_zero():
    missing = calculate([], source_runs={}, pins={})
    assert len(missing) == 21
    assert all(row.value is None and row.missing_reason == "source_unavailable" for row in missing)
    empty = calculate([], repos=[])
    count_rows = [row for row in empty if row.metric_key in {"prs_opened", "prs_merged", "open_prs_end_of_week", "prs_touched"}]
    assert len(count_rows) == 12 and all(row.value == 0 for row in count_rows)
    assert {row.missing_reason for row in empty if row.value is None} == {"no_open_prs", "no_reviews", "no_merged_prs"}


@pytest.mark.parametrize("bad", [
    lambda: calculate([pr(1, "2026-11-02T00:00:00-05:00", merged=True,
                          merged_at="2026-11-01T23:59:00-05:00")]),
    lambda: calculate([pr(1, "2026-11-02T00:00:00-05:00",
                          closed_at="2026-11-01T23:59:00-05:00")]),
    lambda: calculate([pr(1, "2026-11-02T00:00:00-05:00")],
                       [review(1, 1, "r", "APPROVED", "2026-11-01T23:59:00-05:00")]),
    lambda: calculate([], source_runs={"org/repo": "wrong"}),
    lambda: calculate([], pins={"pin": {"organization": "org", "repository": "repo",
                                          "status": "complete", "completed_at": datetime.fromisoformat("2026-11-12T00:00:00-05:00")}}),
])
def test_invalid_chronology_and_pins_fail_closed(bad):
    with pytest.raises(ValueError):
        bad()


def test_deduplicates_are_errors_and_pr_number_is_scoped_by_repository():
    rows = calculate([pr(1, "2026-11-02T00:00:00-05:00"),
                      pr(1, "2026-11-02T01:00:00-05:00", repo="other")],
                     repos=REPOSITORIES + [{"project_pk": "p", "organization": "org", "repository": "other"}],
                     source_runs={**SOURCE_RUNS, "org/other": "pin2"},
                     pins={**PINS, "pin2": {"organization": "org", "repository": "other", "status": "complete",
                                              "completed_at": PINS["pin"]["completed_at"]}})
    assert by_week(rows, "2026-11-02", "prs_opened").value == 2
    with pytest.raises(ValueError, match="duplicate pull request"):
        calculate([pr(1, "2026-11-02T00:00:00-05:00"), pr(1, "2026-11-02T01:00:00-05:00")])
    with pytest.raises(ValueError, match="duplicate review"):
        calculate([pr(1, "2026-11-02T00:00:00-05:00")],
                  [review(1, 5, "a", "APPROVED", "2026-11-02T01:00:00-05:00"),
                   review(1, 5, "b", "COMMENT", "2026-11-02T02:00:00-05:00")])
