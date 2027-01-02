"""Weekly changes stage on Postgres: baseline selection across runs and stored rows."""
import os
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

import psycopg
import pytest
from psycopg.types.json import Jsonb

from pipeline.database_target_guard import validate_local_test_database
from pipeline.projects.assets import ProjectRun
from pipeline.projects.run_metrics import NEW_YORK
from pipeline.projects.weekly_changes_asset import find_baseline_run, project_weekly_changes
from pipeline.storage import PostgresResource

pytestmark = pytest.mark.skipif(not os.getenv("HORIZON_TEST_DATABASE_URL"), reason="isolated Postgres required")
CONTEXT = SimpleNamespace(add_output_metadata=lambda _metadata: None)
# Thursday 2026-12-03 18:00 UTC; its New York week starts Monday 2026-11-30.
AS_OF = datetime(2026, 12, 3, 18, tzinfo=timezone.utc)


def _run(db, run_id, as_of, status):
    db.execute("""INSERT INTO horizon_projects.project_runs(run_id,season_type,season_year,as_of,status,published_at)
                  VALUES(%s,'FALL',2026,%s,%s,%s)""", (run_id, as_of, status, as_of if status == "published" else None))
    return ProjectRun(run_id, "FALL", 2026, as_of, {}, status)


def _health(db, run_id, pk, score, status):
    db.execute("""INSERT INTO horizon_projects.project_health(run_id,project_pk,rubric_version,reporting_week,
                  health_score,health_status,coverage,dimensions) VALUES(%s,%s,'project-health-v2','2026-11-23',%s,%s,0.8,%s)""",
               (run_id, pk, score, status, Jsonb([])))


def _status(db, run_id, task_id, completion, timeline):
    value = {"done": 1, "partial": 0.5, "not_done": 0}[completion]
    db.execute("""INSERT INTO horizon_projects.sow_task_status(run_id,task_id,as_of,completion,completion_value,
                  timeline_status,evidence_state,rationale) VALUES(%s,%s,%s,%s,%s,%s,'none','fixture')""",
               (run_id, task_id, AS_OF, completion, value, timeline))


@pytest.fixture()
def postgres():
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    validate_local_test_database(url)
    with psycopg.connect(url) as db:
        for schema in ("horizon_api", "horizon_ranking", "horizon_projects", "horizon_gt_features"):
            db.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    resource = PostgresResource(database_url=url)
    resource.ensure_schema()
    return resource


def test_changes_compare_with_last_weeks_published_run_not_this_weeks(postgres):
    pk = f"proj-{uuid4().hex[:8]}"
    with postgres.connect() as db:
        db.execute("""INSERT INTO horizon_projects.sow_documents(sow_id,project_pk,season_type,season_year,file_name,
                      content_type,sha256,uploaded_by_pk,uploaded_at,retrieved_at)
                      VALUES('sow-1',%s,'FALL',2026,'sow.pdf','application/pdf',%s,'u',%s,%s)""",
                   (pk, "a" * 64, AS_OF, AS_OF))
        breakdown = db.execute("""INSERT INTO horizon_projects.sow_breakdowns(sow_id,sha256,model,prompt_version,raw_output)
                                  VALUES('sow-1',%s,'m','v4','{}') RETURNING breakdown_id""", ("a" * 64,)).fetchone()[0]
        tasks = [db.execute("""INSERT INTO horizon_projects.sow_tasks(breakdown_id,project_pk,task_key,title,description,
                               acceptance_criteria,deliverable_type,due_date_source,source_ref,sort_order)
                               VALUES(%s,%s,%s,%s,'d','a','code','none','s',%s) RETURNING task_id""",
                            (breakdown, pk, f"T{i}", title, i)).fetchone()[0]
                 for i, title in enumerate(("Login page", "API docs"))]
        old = _run(db, "run-two-weeks-ago", AS_OF - timedelta(days=17), "published")
        last_week = _run(db, "run-last-week", AS_OF - timedelta(days=4), "published")  # Sun 2026-11-29
        earlier_this_week = _run(db, "run-this-monday", AS_OF - timedelta(days=2), "published")
        current = _run(db, "run-now", AS_OF, "running")
        for run, score, status, done in ((old, 40, "off_track", False), (last_week, 82, "on_track", False),
                                         (earlier_this_week, 10, "off_track", True), (current, 64, "at_risk", True)):
            _health(db, run.run_id, pk, score, status)
            _status(db, run.run_id, tasks[0], "done" if done else "not_done", "done" if done else "in_progress")
            _status(db, run.run_id, tasks[1], "not_done", "overdue" if run is current else "in_progress")
        db.execute("""INSERT INTO horizon_projects.project_risk_flags(run_id,project_pk,flag_key,severity,message,evidence)
                      VALUES('run-now',%s,'review_bottleneck','warning','Review the queue.','{}')""", (pk,))
        db.cursor().executemany("""INSERT INTO horizon_projects.project_metrics(run_id,project_pk,week_start,metric_key,value)
                                   VALUES('run-now',%s,%s,'prs_merged',%s)""",
                                [(pk, datetime(2026, 11, 16).date(), 2), (pk, datetime(2026, 11, 23).date(), 6)])

        assert find_baseline_run(db, current)[0] == "run-last-week"
        assert (datetime(2026, 11, 30, tzinfo=NEW_YORK) > last_week.as_of)

    count = project_weekly_changes.op.compute_fn.decorated_fn(CONTEXT, current, 1, postgres)
    with postgres.connect() as db:
        rows = {r[0]: r[1:] for r in db.execute(
            """SELECT change_key,direction,notable,message,baseline_run_id,week_start FROM horizon_projects.project_weekly_changes
               WHERE run_id='run-now' AND project_pk=%s""", (pk,)).fetchall()}
    assert count == len(rows)
    assert {r[3] for r in rows.values()} == {"run-last-week"}
    assert rows["health_status"][:3] == ("worsened", True, "Health moved from On track to At risk (score 82 to 64).")
    assert rows["tasks_completed"][2] == "Finished 1 SOW task: Login page."
    assert rows["tasks_newly_overdue"][2] == "No finished work found by the planned date for 1 SOW task: API docs."
    assert rows["risk_raised:review_bottleneck"][:2] == ("worsened", True)
    assert rows["activity:prs_merged"][2] == "PRs merged rose from 2 to 6 (week of Nov 23)."
    assert str(rows["activity:prs_merged"][4]) == "2026-11-23" and str(rows["health_status"][4]) == "2026-11-30"

    # Re-running before publication replaces rows; after publication the stage is read-only.
    assert project_weekly_changes.op.compute_fn.decorated_fn(CONTEXT, current, 1, postgres) == count
    with postgres.connect() as db:
        db.execute("UPDATE horizon_projects.project_runs SET status='published' WHERE run_id='run-now'")
        db.execute("DELETE FROM horizon_projects.project_weekly_changes WHERE run_id='run-now' AND change_key='baseline'")
    assert project_weekly_changes.op.compute_fn.decorated_fn(CONTEXT, current, 1, postgres) == count - 1
