"""Week-over-week project changes: pure comparison rules."""
from datetime import date

from pipeline.projects.weekly_changes import (Baseline, FlagState, HealthState, ProjectState, TaskState,
                                              compute_project_changes, format_hours)

RUN_WEEK = date(2026, 11, 30)
LATEST = date(2026, 11, 23)
PRIOR = date(2026, 11, 16)


def _task(task_id, completion="not_done", timeline="not_started", breakdown="b1", title=None):
    return TaskState(task_id, breakdown, title or f"Task {task_id}", completion, timeline)


def _changes(current, previous, metrics=None, baseline_week=date(2026, 11, 23)):
    baseline = Baseline("run-prev", baseline_week, {"p": previous} if previous else {})
    return {row["change_key"]: row for row in compute_project_changes(
        current=current, baseline=baseline, baseline_state=previous, run_week=RUN_WEEK,
        latest_complete_week=LATEST, metrics=metrics or {})}


def test_health_status_change_is_notable_and_score_row_is_kept_but_not_shown():
    rows = _changes(ProjectState(HealthState("project-health-v2", 64, "at_risk")),
                    ProjectState(HealthState("project-health-v2", 82, "on_track")))
    status, score = rows["health_status"], rows["health_score"]
    assert (status["direction"], status["notable"]) == ("worsened", True)
    assert status["message"] == "Health moved from On track to At risk (score 82 to 64)."
    assert (score["previous_value"], score["current_value"], score["delta"]) == (82, 64, -18)
    assert score["notable"] is False  # the status line already says it
    assert status["priority"] < score["priority"]
    assert all(row["baseline_run_id"] == "run-prev" for row in rows.values())


def test_small_score_moves_are_stored_but_not_notable():
    rows = _changes(ProjectState(HealthState("v2", 63, "at_risk")), ProjectState(HealthState("v2", 60, "at_risk")))
    assert rows["health_score"]["notable"] is False and rows["health_score"]["delta"] == 3
    rows = _changes(ProjectState(HealthState("v2", 70, "at_risk")), ProjectState(HealthState("v2", 60, "at_risk")))
    assert rows["health_score"]["notable"] is True
    assert rows["health_score"]["message"] == "Health score rose from 60 to 70."


def test_rubric_change_suppresses_score_comparison():
    rows = _changes(ProjectState(HealthState("v2", 30, "off_track")), ProjectState(HealthState("v1", 86, "on_track")))
    assert "health_score" not in rows
    assert rows["health_rubric_changed"]["notable"] is False
    assert rows["health_status"]["message"] == "Health moved from On track to Off track after the switch to v2."


def test_task_completion_overdue_and_reopened_against_same_breakdown():
    before = (_task("1"), _task("2", "done", "done"), _task("3", timeline="in_progress"), _task("4"))
    after = (_task("1", "done", "done", title="Login page"), _task("2", "partial", "in_progress"),
             _task("3", timeline="overdue", title="API docs"), _task("4", "partial", "in_progress"))
    rows = _changes(ProjectState(HealthState("v2", 50, "at_risk"), after),
                    ProjectState(HealthState("v2", 50, "at_risk"), before))
    assert rows["tasks_completed"]["current_value"] == 1
    assert rows["tasks_completed"]["message"] == "Finished 1 SOW task: Login page."
    assert rows["tasks_newly_overdue"]["message"] == "No finished work found by the planned date for 1 SOW task: API docs."
    assert rows["tasks_reopened"]["notable"] is True
    assert rows["sow_completion"]["previous_value"] == 0.25 and rows["sow_completion"]["current_value"] == 0.5


def test_zero_task_changes_are_stored_as_real_zeros():
    tasks = (_task("1"),)
    rows = _changes(ProjectState(HealthState("v2", 50, "at_risk"), tasks),
                    ProjectState(HealthState("v2", 50, "at_risk"), tasks))
    assert rows["tasks_completed"]["current_value"] == 0 and rows["tasks_completed"]["notable"] is False


def test_new_breakdown_reports_once_instead_of_false_task_diffs():
    rows = _changes(ProjectState(None, (_task("9", breakdown="b2"),) * 2),
                    ProjectState(None, (_task("1"), _task("2", "done", "done"))))
    assert rows["sow_breakdown"]["notable"] is True
    assert "tasks_completed" not in rows and "tasks_reopened" not in rows


def test_risk_raised_cleared_and_severity_change():
    rows = _changes(
        ProjectState(None, flags={"overdue_tasks": FlagState("critical", "x."), "review_bottleneck": FlagState("warning", "y."),
                                  "unresolved_identities": FlagState("info", "z.")}),
        ProjectState(None, flags={"overdue_tasks": FlagState("warning", "x."), "no_recent_merges": FlagState("warning", "w.")}))
    assert rows["risk_severity:overdue_tasks"]["direction"] == "worsened"
    assert rows["risk_raised:review_bottleneck"]["message"] == "New warning risk: slow first reviews."
    assert rows["risk_raised:unresolved_identities"]["notable"] is False  # info only
    assert rows["risk_cleared:no_recent_merges"]["message"] == "Risk cleared: no recent merged PRs."
    assert (rows["open_risks"]["previous_value"], rows["open_risks"]["current_value"]) == (2, 2)


def test_activity_compares_latest_complete_week_with_the_week_before():
    metrics = {(PRIOR, "prs_merged"): 3, (LATEST, "prs_merged"): 7,
               (PRIOR, "prs_opened"): 4, (LATEST, "prs_opened"): 5,
               (PRIOR, "median_time_to_first_review_hours"): 9, (LATEST, "median_time_to_first_review_hours"): 60,
               (PRIOR, "open_prs_end_of_week"): 1, (LATEST, "open_prs_end_of_week"): 9,
               (LATEST, "median_time_to_merge_hours"): 5}
    rows = _changes(ProjectState(None), None, metrics)
    merged = rows["activity:prs_merged"]
    assert (merged["direction"], merged["notable"], merged["week_start"]) == ("improved", True, LATEST)
    assert merged["message"] == "PRs merged rose from 3 to 7 (week of Nov 23)."
    assert rows["activity:prs_opened"]["notable"] is False
    review = rows["activity:median_time_to_first_review_hours"]
    assert review["direction"] == "worsened" and review["message"].endswith("from 9 hours to 2.5 days (week of Nov 23).")
    assert rows["activity:open_prs_end_of_week"]["notable"] is False  # no better/worse direction
    assert "activity:median_time_to_merge_hours" not in rows  # one week is missing


def test_no_baseline_still_reports_activity():
    rows = {row["change_key"]: row for row in compute_project_changes(
        current=ProjectState(HealthState("v2", 50, "at_risk")), baseline=None, baseline_state=None,
        run_week=RUN_WEEK, latest_complete_week=LATEST,
        metrics={(PRIOR, "prs_merged"): 0, (LATEST, "prs_merged"): 4})}
    assert rows["baseline"]["evidence"] == {"reason": "no_baseline_run"}
    assert rows["activity:prs_merged"]["baseline_run_id"] is None
    assert set(rows) == {"baseline", "activity:prs_merged"}


def test_format_hours():
    assert [format_hours(h) for h in (0.2, 1, 47.4, 60)] == ["under an hour", "1 hour", "47 hours", "2.5 days"]


def test_risks_are_not_called_cleared_once_the_semester_is_over():
    health = HealthState("v2", 50, "at_risk")
    rows = compute_project_changes(
        current=ProjectState(health), baseline_state=ProjectState(health, (), {"no_sow": FlagState("warning", "No SOW")}),
        baseline=Baseline("run-prev", LATEST, {}), run_week=RUN_WEEK, latest_complete_week=LATEST, metrics={},
        semester_over=True)
    assert not [row for row in rows if row["category"] == "risk"]
