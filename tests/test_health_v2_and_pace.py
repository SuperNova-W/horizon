"""Rubric project-health-v2 (trailing 4 weeks, no-repository state) and the UMD-paced SOW schedule."""

from datetime import date

from pipeline.academic_calendar import even_pace, schedule_window, semester, to_teaching_day
from pipeline.health_rubric import (RUBRIC_VERSION, combine_dimensions, compute_flow, compute_ownership,
                                    compute_quality, compute_risk, trailing_window_inputs)
from pipeline.projects.sow_breakdown import Task, schedule_tasks

FALL = semester("FALL", 2026)
W = [date(2026, 11, 23), date(2026, 11, 16), date(2026, 11, 9), date(2026, 11, 2)]  # newest first


def rows(**weeks):
    """weeks: week_index -> {key: (value, evidence)}"""
    data = {}
    for index, metrics in weeks.items():
        for key, row in metrics.items():
            data[(W[int(index[1:])], key)] = row
    return lambda week, key: data.get((week, key))


def test_a_quiet_week_no_longer_empties_flow_and_quality():
    metric = rows(
        w0={"prs_touched": (0, {}), "prs_merged": (0, {}), "open_prs_end_of_week": (6, {}),
            "median_open_pr_age_days": (9.0, {})},  # Thanksgiving week: nothing happened
        w1={"prs_touched": (4, {}), "prs_merged": (3, {}),
            "median_time_to_first_review_hours": (10.0, {"reviewed_prs": 2}),
            "merged_prs_approved_share": (1.0, {"merged_prs": 3, "merged_prs_with_premerge_approval": 3}),
            "changes_requested_share": (0.5, {"reviewed_prs": 2, "reviewed_prs_with_changes_requested": 1})},
        w2={"prs_touched": (6, {}), "prs_merged": (5, {}),
            "median_time_to_first_review_hours": (40.0, {"reviewed_prs": 6}),
            "merged_prs_approved_share": (0.6, {"merged_prs": 5, "merged_prs_with_premerge_approval": 3}),
            "changes_requested_share": (0.0, {"reviewed_prs": 6, "reviewed_prs_with_changes_requested": 0})},
        w3={"prs_touched": (2, {}), "prs_merged": (0, {})},
    )
    f = trailing_window_inputs(W, metric)
    assert f["prs_touched"] == 12 and f["merged_total"] == 8 and f["prs_merged"] == 2.0  # 8 PRs over 4 weeks
    assert f["median_time_to_first_review_hours"] == (10 * 2 + 40 * 6) / 8           # weighted by PRs reviewed
    assert f["merged_prs_approved_share"] == 6 / 8 and f["changes_requested_share"] == 1 / 8
    assert (f["open_prs_end_of_week"], f["median_open_pr_age_days"]) == (6, 9.0)      # newest week, point in time
    flow = compute_flow(values=f, prs_touched=f["prs_touched"], active_contributors=3)
    quality = compute_quality(merged=f["merged_total"], approved_share=f["merged_prs_approved_share"],
                              changes_requested_share=f["changes_requested_share"])
    assert flow["score"] is not None and flow["missingReason"] is None
    assert quality["score"] is not None and quality["missingReason"] is None


def test_no_weeks_and_missing_evidence_stay_unmeasured():
    assert trailing_window_inputs([], lambda week, key: None)["prs_touched"] is None
    f = trailing_window_inputs(W, rows(w0={"prs_merged": (2, None)}))
    assert f["merged_prs_approved_share"] is None and f["median_time_to_first_review_hours"] is None


def test_projects_without_repositories_say_so():
    flow = compute_flow(values={}, prs_touched=None, active_contributors=None, missing_reason="no_repository")
    quality = compute_quality(merged=None, approved_share=None, changes_requested_share=None, missing_reason="no_repository")
    ownership = compute_ownership(top_owner_share=None, former_member_line_share=None, active_engineers=None,
                                  team_size_engineering=4, complete_source=False, has_members=True,
                                  missing_reason="no_repository")
    assert {d["missingReason"] for d in (flow, quality, ownership)} == {"no_repository"}
    delivery = {"key": "delivery", "weight": 30, "score": 100, "missingReason": None, "measures": []}
    risk = compute_risk(delta=0, current_finding_rows_exist=True, previous_published_count_exists=True)
    combined = combine_dimensions([delivery, flow, quality, ownership, risk])
    assert combined["rubricVersion"] == RUBRIC_VERSION == "project-health-v2"
    assert combined["status"] == "insufficient_data" and combined["coverage"] == 0.45  # the API shows "No code yet"


def test_umd_fall_2026_calendar_and_pace_window():
    assert (FALL.first_day, FALL.last_day) == (date(2026, 8, 31), date(2026, 12, 11))
    assert FALL.is_break(date(2026, 11, 26)) and FALL.is_break(date(2026, 10, 13)) and FALL.is_break(date(2026, 9, 7))
    assert not FALL.is_teaching_day(date(2026, 11, 28)) and FALL.is_teaching_day(date(2026, 11, 24))
    # Teams start later than classes; the pace always ends on UMD's last day of classes,
    # even when the roster's team end date is wrong (two projects say Sep 11).
    assert schedule_window(FALL, date(2026, 9, 8)) == (date(2026, 9, 8), date(2026, 12, 11))
    assert schedule_window(FALL, None) == (date(2026, 8, 31), date(2026, 12, 11))
    window = schedule_window(FALL, date(2026, 9, 8))
    assert to_teaching_day(FALL, date(2026, 11, 27), window) == date(2026, 11, 24)   # Thanksgiving -> Tuesday before
    assert to_teaching_day(FALL, date(2026, 12, 25), window) == date(2026, 12, 11)   # past classes -> last day
    pace = even_pace(FALL, window, 4)
    assert pace[-1] == date(2026, 12, 11) and pace == sorted(pace)
    assert all(FALL.is_teaching_day(day) for day in pace)


def _task(key, due=None, recommended=None, rationale=None):
    return Task(task_key=key, title=key, description="d", acceptance_criteria="a", deliverable_type="code",
                milestone=None, due_date=due, due_date_source="stated" if due else "none", source_ref="s",
                recommended_due_date=recommended, pace_rationale=rationale)


def test_schedule_follows_the_sow_then_the_recommendation_then_an_even_pace():
    window = schedule_window(FALL, date(2026, 9, 8))
    tasks = [_task("stated", due=date(2026, 10, 2), recommended=date(2026, 11, 1)),
             _task("recommended", recommended=date(2026, 11, 26), rationale="Before the demo."),
             _task("outside", recommended=date(2027, 1, 15)),
             _task("missing")]
    scheduled = schedule_tasks(tasks, FALL, window)
    assert scheduled[0] == (date(2026, 10, 2), "sow", None)                      # the SOW's own date wins
    assert scheduled[1] == (date(2026, 11, 24), "recommended_pace", "Before the demo.")  # snapped off Thanksgiving
    fallback = even_pace(FALL, window, 4)
    assert scheduled[2][0] == fallback[2] and scheduled[2][1] == "recommended_pace"
    assert scheduled[3][0] == fallback[3] == date(2026, 12, 11)
    assert schedule_tasks([_task("x")], None, window) == [(None, "sow", None)]  # unknown semester: undated
