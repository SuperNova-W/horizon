"""Deterministic task progress totals used by the T5.8 public summary."""


def summarize_project_progress(tasks, risk_severities, *, local_today):
    """Return the existing T5.8 progress and risk-count fields for one project."""
    tasks = list(tasks)
    total = len(tasks)
    due = sum(task["due_date"] is not None and task["due_date"] <= local_today for task in tasks)
    done = sum(task["completion"] == "done" for task in tasks)
    partial = sum(task["completion"] == "partial" for task in tasks)
    overdue = sum(task["due_date"] is not None and task["due_date"] < local_today
                  and task["timeline_status"] == "overdue" for task in tasks)
    completion_sum = sum(1 if task["completion"] == "done" else .5 if task["completion"] == "partial" else 0
                         for task in tasks)
    severities = list(risk_severities)
    return {
        "tasks_total": total,
        "tasks_due": due,
        "tasks_done": done,
        "tasks_partial": partial,
        "tasks_overdue": overdue,
        "percent_complete": completion_sum / total if total else 0.0,
        "risk_counts": {level: sum(severity == level for severity in severities)
                        for level in ("info", "warning", "critical")},
    }
