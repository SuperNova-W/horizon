from app.portfolio import portfolio_project


def _row(dimensions, score=None, status="insufficient_data"):
    return {"project_pk": "p1", "friendly_name": "Structora", "has_sow": False, "tasks_total": 0,
            "detail": {"health": {"score": score, "status": status, "coverage": 0.15, "dimensions": dimensions},
                       "metrics": {"series": {}}, "riskFlags": []}}


def test_a_project_without_repositories_reads_no_code_yet():
    dims = [{"key": key, "missingReason": "no_repository"} for key in ("flow", "quality", "ownership")]
    project = portfolio_project(_row(dims), "Fall 2026")
    assert project["status"] == "no_code"
    assert project["summary"] == "No Gitea repository is linked to Horizon · No SOW yet"


def test_projects_with_code_keep_their_health_status():
    dims = [{"key": "flow", "missingReason": "insufficient_pr_activity"}]
    assert portfolio_project(_row(dims), "Fall 2026")["status"] == "insufficient"
    assert portfolio_project(_row([], score=80.0, status="on_track"), "Fall 2026")["status"] == "clear"


def test_a_project_without_a_sow_reads_no_sow_yet():
    dims = [{"key": "delivery", "missingReason": "no_sow"}, {"key": "risk", "missingReason": "no_sow"}]
    project = portfolio_project(_row(dims), "Fall 2026")
    assert project["status"] == "no_sow" and project["summary"].startswith("No SOW yet")


def test_a_project_without_a_progress_list_is_not_asked_for_a_sow():
    dims = [{"key": "delivery", "missingReason": "no_progress_list"}]
    project = portfolio_project(_row(dims), "Fall 2026")
    assert project["status"] == "no_progress_list" and project["summary"] == "Not tracked against a SOW"
    scored = portfolio_project(_row(dims, score=80.0, status="on_track"), "Fall 2026")
    assert scored["status"] == "clear" and "SOW" not in scored["summary"]
