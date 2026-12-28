"""GET /api/v1/portfolio maps published project documents onto the dashboard snapshot."""
from app.portfolio import portfolio_project


def test_portfolio_project_uses_published_health_flags_and_latest_metrics():
    row = {"project_pk": "p1", "friendly_name": "IonQ", "has_sow": True, "detail": {
        "health": {"status": "at_risk", "score": 62.5, "coverage": 0.75},
        "riskFlags": [{"severity": "info", "message": "low"}, {"severity": "critical", "message": "overdue"},
                      {"severity": "warning", "message": "slow reviews"}],
        "metrics": {"series": {"open_prs_end_of_week": [3, 5, None], "median_time_to_first_review_hours": [48, None]}}}}
    project = portfolio_project(row, "Fall 2026")
    assert project["status"] == "watch"
    assert project["concerns"] == ["overdue", "slow reviews"]
    assert (project["openPrs"], project["reviewLatencyDays"]) == (5, 2.0)
    assert project["summary"].startswith("Health score 62")
    # Never estimated: fields the publication does not carry stay null.
    assert project["oldestPrDays"] is None and project["openIssues"] is None


def test_missing_health_is_insufficient_not_clear():
    project = portfolio_project({"project_pk": "p2", "friendly_name": "X", "has_sow": False, "detail": {}}, "")
    assert project["status"] == "insufficient" and project["openPrs"] is None


def test_activity_uses_the_frozen_source_snapshot_including_zero_and_unknown():
    row = {"project_pk": "p1", "friendly_name": "X", "has_sow": False, "detail": {
        "metrics": {"series": {"open_prs_end_of_week": [42]}},
        "activity": {"openPrs": 0, "oldestPrDays": None, "branchesAhead": 2, "openIssues": 7}}}
    project = portfolio_project(row, "Fall 2026")
    assert [project[key] for key in ('openPrs', 'oldestPrDays', 'branchesAhead', 'openIssues')] == [0, None, 2, 7]
    row['detail']['activity']['openPrs'] = None
    assert portfolio_project(row, '')['openPrs'] is None  # no fallback to stale weekly data


def _change(pk, name, key, message, priority=50, notable=True, baseline="run-prev"):
    return {"project_pk": pk, "friendly_name": name, "change_key": key, "message": message,
            "priority": priority, "notable": notable, "baseline_run_id": baseline}


def test_weekly_change_lines_are_ordered_named_and_capped():
    from app.portfolio import MAX_CHANGES, weekly_change_lines
    rows = [_change("p1", "MITRE", "baseline", "Compared.", 90, False),
            _change("p2", "Amazon", "baseline", "Compared.", 90, False),
            _change("p1", "MITRE", "tasks_completed", "Finished 1 SOW task: Login.", 35),
            _change("p2", "Amazon", "health_status", "Health moved from On track to At risk.", 10)]
    lines, state = weekly_change_lines(rows)
    assert state == "computed"
    assert lines == ["Amazon: Health moved from On track to At risk.", "MITRE: Finished 1 SOW task: Login."]
    many = [_change("p1", "X", f"k{i:02}", f"m{i}.", 60) for i in range(MAX_CHANGES + 3)]
    lines, _ = weekly_change_lines(many)
    assert len(lines) == MAX_CHANGES + 1 and lines[-1].startswith("…and 3 more")


def test_weekly_change_states():
    from app.portfolio import weekly_change_lines
    assert weekly_change_lines([]) == ([], "unavailable")
    first_week = [_change("p1", "X", "baseline", "No snapshot.", 90, False, None)]
    assert weekly_change_lines(first_week) == ([], "no_baseline")
    quiet = [_change("p1", "X", "baseline", "Compared.", 90, False)]
    assert weekly_change_lines(quiet) == ([], "computed")


def test_snapshot_options_list_every_season_run_newest_first():
    from datetime import datetime, timezone
    from app.portfolio import snapshot_options
    dec23 = datetime(2026, 12, 24, 2, 27, tzinfo=timezone.utc)
    dec24 = datetime(2026, 12, 24, 21, 14, tzinfo=timezone.utc)
    rows = [{"run_id": "b", "published_at": dec24}, {"run_id": "a", "published_at": dec23}]
    assert snapshot_options(rows, "a", dec23) == [
        {"id": "b", "label": "Latest Dec 24, 2026"},
        {"id": "a", "label": "Published Dec 23, 2026"},
    ]
    same_day = [{"run_id": "c", "published_at": datetime(2026, 12, 24, 23, 0, tzinfo=timezone.utc)}, *rows]
    assert [o["label"] for o in snapshot_options(same_day, "a", dec23)][:2] == [
        "Latest Dec 24, 2026 6:00 PM ET", "Published Dec 24, 2026 4:14 PM ET"]
    # A failed list read still offers the run being shown.
    assert snapshot_options([], "a", dec23) == [{"id": "a", "label": "Latest Dec 23, 2026"}]
