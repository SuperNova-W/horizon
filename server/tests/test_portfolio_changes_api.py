"""GET /api/v1/portfolio serves the publication's stored week-over-week changes."""
import psycopg
from psycopg.types.json import Jsonb

from test_projects import project_publications  # noqa: F401 - shared publication fixture

PORTFOLIO = "/api/v1/portfolio"


def test_portfolio_reads_published_weekly_changes(api, database_url, project_publications):  # noqa: F811
    client, _ = api
    with psycopg.connect(database_url) as conn:
        conn.execute("DELETE FROM horizon_api.project_weekly_changes WHERE run_id LIKE 'project-run-%'")
        conn.cursor().executemany(
            """INSERT INTO horizon_api.project_weekly_changes
               (run_id,project_pk,change_key,category,direction,week_start,baseline_run_id,previous_value,
                current_value,delta,notable,priority,message,evidence)
               VALUES ('project-run-current','project-a',%s,%s,%s,'2026-10-26','project-run-old',%s,%s,%s,%s,%s,%s,%s)""",
            [("baseline", "baseline", "neutral", None, None, None, False, 90, "Compared.", Jsonb({"baseline_week": "2026-10-19"})),
             ("health_status", "health", "worsened", 2, 1, -1, True, 10,
              "Health moved from On track to At risk (score 82 to 64).",
              Jsonb({"previous_status": "on_track", "current_status": "at_risk"})),
             ("health_score", "health", "worsened", 82, 64, -18, False, 45, "Health score fell from 82 to 64.",
              Jsonb({})),
             ("tasks_completed", "delivery", "improved", None, 1, None, True, 35,
              "Finished 1 SOW task: Login page.", Jsonb({"titles": ["Login page"], "task_ids": ["t1"]}))])
    body = client.get(PORTFOLIO + "?season=FALL-2026").json()
    assert body["changesState"] == "computed"
    assert body["changes"] == ["Albatross: Health moved from On track to At risk (score 82 to 64).",
                               "Albatross: Finished 1 SOW task: Login page."]
    [project] = body["projectChanges"]
    assert (project["project"], project["baselineWeek"]) == ("Albatross", "2026-10-19")
    items = {item["key"]: item for item in project["items"]}
    assert set(items) == {"health_status", "health_score", "tasks_completed"}
    assert (items["health_status"]["previousStatus"], items["health_status"]["currentStatus"]) == ("clear", "watch")
    assert (items["health_score"]["previous"], items["health_score"]["current"]) == (82, 64)
    assert items["tasks_completed"]["titles"] == ["Login page"]
    older = client.get(PORTFOLIO + "?season=FALL-2026&run=project-run-old").json()
    assert (older["changes"], older["changesState"]) == ([], "unavailable")
    assert older["projectChanges"] == []


def test_portfolio_still_loads_without_the_changes_table(api, database_url, project_publications):  # noqa: F811
    client, _ = api
    with psycopg.connect(database_url) as conn:
        conn.execute("ALTER TABLE horizon_api.project_weekly_changes RENAME TO project_weekly_changes_hidden")
    try:
        response = client.get(PORTFOLIO + "?season=FALL-2026")
        assert response.status_code == 200, response.text
        assert (response.json()["changes"], response.json()["changesState"]) == ([], "unavailable")
        assert response.json()["projects"][0]["company"] == "Albatross"
    finally:
        with psycopg.connect(database_url) as conn:
            conn.execute("ALTER TABLE horizon_api.project_weekly_changes_hidden RENAME TO project_weekly_changes")
