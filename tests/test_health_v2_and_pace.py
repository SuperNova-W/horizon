"""Rubric project-health-v2 (trailing 4 weeks, no-repository state) and the UMD-paced SOW schedule."""

from datetime import date

from types import SimpleNamespace

from pipeline.academic_calendar import even_pace, schedule_window, semester, teaching_weeks, to_teaching_day
from pipeline.health_rubric import (RUBRIC_VERSION, combine_dimensions, compute_flow, compute_ownership,
                                    compute_quality, compute_risk, trailing_window_inputs)
from pipeline.projects.sow_breakdown import Task, build_messages, schedule_tasks, structured_call, uncovered_weeks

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
    assert combined["rubricVersion"] == RUBRIC_VERSION == "project-health-v3"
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


WINDOW = schedule_window(FALL, date(2026, 9, 8))
WEEKS = teaching_weeks(FALL, WINDOW)


def _raw(key, recommended):
    return {"task_key": key, "title": key, "description": "d", "acceptance_criteria": "a", "deliverable_type": "code",
            "milestone": None, "due_date": None, "due_date_source": "none", "source_ref": "s", "assignees": [],
            "recommended_due_date": recommended.isoformat(), "pace_rationale": "r"}


class _Model:
    def __init__(self, results):
        self.results, self.calls, self.messages = list(results), [], self

    def create(self, **kwargs):
        self.calls.append(kwargs)
        return SimpleNamespace(content=[SimpleNamespace(type="tool_use", id="tu_1", name="sow_breakdown",
                                                        input=self.results.pop(0))])


def test_teaching_weeks_include_short_weeks_and_reach_the_prompt():
    assert len(WEEKS) == 14 and WEEKS[0] == (date(2026, 9, 8), date(2026, 9, 11))
    assert (date(2026, 11, 23), date(2026, 11, 24)) in WEEKS          # Thanksgiving week still needs work
    assert (date(2026, 10, 14), date(2026, 10, 16)) in WEEKS          # Fall Break week
    from io import BytesIO

    from docx import Document

    doc, out = Document(), BytesIO()
    doc.add_paragraph("Build the dashboard.")
    doc.save(out)
    _, messages = build_messages(file_name="s.docx", content_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                                 content=out.getvalue(), project_name="P", window_start=WINDOW[0], window_end=WINDOW[1],
                                 today=date(2026, 9, 8), calendar=FALL.describe(), schedule_window=WINDOW, weeks=WEEKS)
    text = messages[0]["content"][0]["text"]
    assert "Teaching weeks in the pace window (14;" in text
    assert "Week 1: Tue Sep 08 to Fri Sep 11" in text and "Week 14: Mon Dec 07 to Fri Dec 11" in text


def test_a_plan_with_an_empty_week_is_sent_back_once_naming_the_weeks():
    one_per_week = [_raw(f"T{n}", last) for n, (_, last) in enumerate(WEEKS, 1)]
    clustered = [_raw(f"T{n}", WEEKS[0][1]) for n in range(1, 15)]
    model = _Model([{"tasks": clustered, "warnings": []}, {"tasks": one_per_week, "warnings": []}])
    result, _ = structured_call(model, model="m", messages=[{"role": "user", "content": "SOW"}], system="s",
                                window_start=date(2026, 8, 31), window_end=date(2026, 12, 11), term=FALL, pace_window=WINDOW)
    assert len(model.calls) == 2 and not uncovered_weeks(result.tasks, FALL, WINDOW)
    retry = model.calls[1]["messages"]
    # Feedback is a plain user turn; the rejected call is not replayed (Gemini 3 needs its signature).
    assert retry[-1]["role"] == "user" and all(m["role"] == "user" for m in retry)
    feedback = retry[-1]["content"]
    assert "13 teaching week(s) have no task due" in feedback and "Mon Dec 07" in feedback


def test_a_plan_still_short_after_the_retry_is_kept_with_a_warning():
    short = {"tasks": [_raw("T1", date(2026, 9, 11))], "warnings": []}
    model = _Model([short, short])
    result, _ = structured_call(model, model="m", messages=[{"role": "user", "content": "SOW"}], system="s",
                                window_start=date(2026, 8, 31), window_end=date(2026, 12, 11), term=FALL, pace_window=WINDOW)
    assert len(model.calls) == 2 and "13 teaching week(s) without a task" in result.warnings[-1]


def test_schedule_fills_every_week_in_order_when_there_are_enough_tasks():
    tasks = [_task(f"T{n}", recommended=date(2026, 9, 11)) for n in range(1, 15)]
    tasks.append(_task("stated", due=date(2026, 12, 9)))               # the SOW's own date covers the last week
    tasks.append(_task("T15", recommended=date(2026, 9, 10)))
    scheduled = schedule_tasks(tasks, FALL, WINDOW)
    dates = [day for day, _, _ in scheduled]
    assert all(any(a <= day <= b for day in dates) for a, b in WEEKS)
    assert scheduled[14] == (date(2026, 12, 9), "sow", None)           # stated dates never move
    paced = [scheduled[i][0] for i in [15, *range(14)]]                # planned order: T15 (Sep 10), then T1..T14
    assert paced == sorted(paced) and all(FALL.is_teaching_day(day) for day in paced)
    assert "every teaching week" in scheduled[13][2]
