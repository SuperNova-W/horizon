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
