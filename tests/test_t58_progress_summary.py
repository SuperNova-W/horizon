"""T5.8 summary builder stays aligned with the shared worked-task fixture."""

from test_metrics_delivery import AS_OF, _worked

from pipeline.projects.progress_summary import summarize_project_progress


def test_t58_published_summary_matches_five_task_worked_example():
    tasks, statuses = _worked()
    timeline_status = {"1": "done", "2": "done", "3": "overdue", "4": "overdue", "5": "upcoming"}
    rows = [
        {"due_date": task["due_date"], "completion": statuses[task["task_id"]]["completion"],
         "timeline_status": timeline_status[task["task_id"]]}
        for task in tasks
    ]

    summary = summarize_project_progress(rows, ["critical"], local_today=AS_OF.date())

    assert summary == {
        "tasks_total": 5,
        "tasks_due": 4,
        "tasks_done": 3,
        "tasks_partial": 1,
        "tasks_overdue": 2,
        "percent_complete": .70,
        "risk_counts": {"info": 0, "warning": 0, "critical": 1},
    }


def test_t58_published_empty_summary_is_zeroed():
    assert summarize_project_progress([], [], local_today=AS_OF.date()) == {
        "tasks_total": 0,
        "tasks_due": 0,
        "tasks_done": 0,
        "tasks_partial": 0,
        "tasks_overdue": 0,
        "percent_complete": 0.0,
        "risk_counts": {"info": 0, "warning": 0, "critical": 0},
    }
