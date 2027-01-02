"""project-health-v3: proportionate scores, minimum samples and calendar-aware activity."""
from datetime import date

from pipeline.academic_calendar import semester
from pipeline.health_rubric import (
    QUIET_PERIOD_REASON, RUBRIC_VERSION, RUBRIC_VERSIONS, band_score, combine_dimensions,
    compute_flow, compute_ownership, compute_quality, compute_risk, quiet_period_reason,
    teaching_days_between, trailing_window_inputs,
)

FALL = semester("FALL", 2026)


def _screenshot_dimensions(*, quiet_reason=None):
    """The 2026-12-14 Agroecology Lab page that read 53/100 "At risk" under v2."""
    delivery = {"key": "delivery", "weight": 30, "score": 100, "missingReason": None, "measures": []}
    flow = compute_flow(values={"median_open_pr_age_days": 10.8, "median_time_to_first_review_hours": 50.4,
                                "prs_merged": 5, "open_prs_end_of_week": 6, "reviewed_total": 9},
                        prs_touched=20, active_contributors=3)
    quality = compute_quality(merged=20, approved_share=1.0, changes_requested_share=0.1)
    ownership = compute_ownership(top_owner_share=0.33, former_member_line_share=0.0, active_engineers=0,
                                  team_size_engineering=6, complete_source=True, has_members=True,
                                  quiet_reason=quiet_reason)
    risk = compute_risk(delta=None, current_finding_rows_exist=False, previous_published_count_exists=False)
    return combine_dimensions([delivery, flow, quality, ownership, risk])


def test_one_weak_measure_no_longer_zeroes_a_dimension():
    health = _screenshot_dimensions()
    dims = {d["key"]: d for d in health["dimensions"]}
    # v2 scored Flow and Ownership 0 because of one off-track measure each.
    assert dims["flow"]["score"] == 81.8
    assert dims["ownership"]["score"] == 66.7
    # The weak measures still say so on their own.
    assert dims["flow"]["measures"][0]["band"] == "off_track"
    assert dims["ownership"]["measures"][2]["band"] == "off_track"
    assert health["status"] == "on_track" and round(health["score"], 1) == 87.9


def test_activity_outside_teaching_weeks_is_not_scored():
    health = _screenshot_dimensions(quiet_reason=QUIET_PERIOD_REASON)
    ownership = next(d for d in health["dimensions"] if d["key"] == "ownership")
    active = ownership["measures"][2]
    assert active["value"] == 0 and active["score"] is None and active["skippedReason"] == QUIET_PERIOD_REASON
    assert ownership["score"] == 100 and round(health["score"], 1) == 95.7


def test_scores_move_gradually_with_the_metric():
    ages = [3, 4.5, 5.5, 6.5, 7.5, 9, 12, 20]
    scores = [band_score(age, "lower", (4, 7), equality=(False, True))[1] for age in ages]
    assert scores == sorted(scores, reverse=True)
    assert max(a - b for a, b in zip(scores, scores[1:])) < 20  # no 50-point cliffs


def test_minimum_samples_skip_instead_of_alarming():
    flow = compute_flow(values={"median_open_pr_age_days": 30, "median_time_to_first_review_hours": 200,
                                "prs_merged": 2, "open_prs_end_of_week": 1, "reviewed_total": 2},
                        prs_touched=5, active_contributors=2)
    age, review = flow["measures"][0], flow["measures"][1]
    assert (age["skippedReason"], age["score"], age["value"]) == ("too_few_open_prs", None, 30)
    assert (review["skippedReason"], review["score"]) == ("too_few_reviews", None)
    lone = compute_ownership(top_owner_share=None, former_member_line_share=None, active_engineers=0,
                             team_size_engineering=1, complete_source=True, has_members=True)
    assert lone["measures"][2]["skippedReason"] == "small_team"


def test_dimension_with_only_skipped_measures_reports_why():
    flow = compute_flow(values={"median_open_pr_age_days": 9, "median_time_to_first_review_hours": 90,
                                "prs_merged": 0, "open_prs_end_of_week": 4, "reviewed_total": 4},
                        prs_touched=5, active_contributors=None, quiet_reason=QUIET_PERIOD_REASON)
    assert flow["score"] is None and flow["missingReason"] == QUIET_PERIOD_REASON


def test_quiet_periods_follow_the_umd_calendar():
    assert teaching_days_between(FALL, date(2026, 11, 23), date(2026, 11, 29)) == (2, 5)  # Thanksgiving
    assert quiet_period_reason(FALL, date(2026, 11, 16), date(2026, 11, 29)) is None       # 7 of 10
    assert quiet_period_reason(FALL, date(2026, 12, 10), date(2026, 12, 23)) == QUIET_PERIOD_REASON  # finals
    assert quiet_period_reason(None, date(2026, 12, 10), date(2026, 12, 23)) is None       # unknown calendar


def test_prs_merged_is_paced_per_teaching_week():
    weeks = [date(2026, 11, 30), date(2026, 11, 23), date(2026, 11, 16), date(2026, 11, 9)]

    def metric(week, key):
        return (2.0, {}) if key == "prs_merged" else (5.0, {}) if key == "prs_touched" else None

    calendar = trailing_window_inputs(weeks, metric)
    teaching = trailing_window_inputs(weeks, metric, teaching_days=17)   # Thanksgiving week had 2
    assert calendar["prs_merged"] == 2 and round(teaching["prs_merged"], 2) == 2.35


def test_v4_is_current_and_earlier_rows_stay_valid():
    assert RUBRIC_VERSION == "project-health-v4"
    assert RUBRIC_VERSIONS == ("project-health-v1", "project-health-v2", "project-health-v3", "project-health-v4")


def test_suggested_dates_are_never_past_due_gaps():
    from datetime import date

    from pipeline.health_rubric import compute_delivery
    late = {"today": date(2026, 12, 30), "due_date": date(2026, 12, 4), "completion": "not_done", "evidence_state": "none"}
    done = {**late, "completion": "done", "evidence_state": "supported"}
    suggested = compute_delivery(tasks=[{**t, "due_date_source": "none"} for t in (done, late)], has_sow=True)
    assert suggested["measures"][1]["skippedReason"] == "no_stated_deadlines" and suggested["score"] == 50
    stated = compute_delivery(tasks=[{**done, "due_date_source": "none"}, {**late, "due_date_source": "stated"}], has_sow=True)
    assert stated["measures"][1]["value"] == 1 and stated["score"] < 50
