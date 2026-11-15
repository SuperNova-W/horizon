"""Registered PostgreSQL coverage for T4.4's real key-scoped writer."""
import os
from datetime import date, datetime, timezone
from uuid import uuid4

import psycopg
import pytest
from dagster import AssetKey, DagsterInstance, Definitions, SourceAsset
from psycopg.types.json import Jsonb

from pipeline.assets.ranking_delivery import delivery_metrics, delivery_metric_integrity
from pipeline.ranking.rubric import load_rubric
from pipeline.storage import PostgresResource

pytestmark = pytest.mark.skipif(not os.getenv("HORIZON_TEST_DATABASE_URL"), reason="requires registered local Postgres")


def _run(url: str, dagster_id: str):
    sources = [SourceAsset(AssetKey(["horizon_ranking", "ranked_members"])),
               SourceAsset(AssetKey(["horizon_projects", "sow_task_status"]))]
    definitions = Definitions(assets=[*sources, delivery_metrics],
        asset_checks=[delivery_metric_integrity], resources={"postgres": PostgresResource(database_url=url)})
    job = definitions.resolve_implicit_global_asset_job_def()
    return job.execute_in_process(op_selection=["horizon_ranking__delivery_metrics",
        "horizon_ranking__delivery_metrics_delivery_metric_integrity"], resources={"postgres":PostgresResource(database_url=url)},
        instance=DagsterInstance.ephemeral(), run_id=dagster_id, raise_on_error=False)


def test_null_project_run_writes_only_own_keys_and_terminal_replay_is_read_only():
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    postgres = PostgresResource(database_url=url)
    postgres.ensure_schema()
    dagster_id = str(uuid4())
    project = f"t44-project-{uuid4()}"
    run_id = None
    try:
        with psycopg.connect(url) as db:
            rubric = load_rubric("v1")
            db.execute("""INSERT INTO horizon_ranking.rubric_versions(rubric_version,definition,definition_sha256)
                VALUES (%s,%s,%s) ON CONFLICT (rubric_version) DO NOTHING""",
                (rubric.version,Jsonb(rubric.definition),rubric.sha256))
            run_id = db.execute("""INSERT INTO horizon_ranking.ranking_runs
                (dagster_run_id,season_type,season_year,as_of,rubric_version,role_mapping_version,source_runs,
                 selection_evidence,status,snapshot_complete,project_run_id)
                VALUES (%s,'FALL',2099,%s,%s,'fixture-v1','{}','{}','running',true,NULL) RETURNING ranking_run_id::text""",
                (dagster_id,datetime(2099,11,8,18,tzinfo=timezone.utc),rubric.version)).fetchone()[0]
            for user, role in (("eng","engineer"),("lead","tech_lead")):
                db.execute("""INSERT INTO horizon_ranking.ranked_members
                    (ranking_run_id,authentik_user_pk,project_pk,role,display_name,project_name,comparison_group,
                     tenure_semesters,window_start,window_end)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,1,%s,%s)""",
                    (run_id,user,project,role,user,project,"club:tech_lead" if role=="tech_lead" else f"project:{project}:engineer",
                     date(2099,8,31),date(2099,12,11)))
            # Existing metrics owned by T4.3 must survive replacement of T4.4's two keys.
            db.execute("""INSERT INTO horizon_ranking.metric_values
                (ranking_run_id,authentik_user_pk,project_pk,bucket_key,metric_key,raw_value,missing_reason,evidence)
                VALUES (%s,'eng',%s,'review_collaboration','prs_reviewed',2,NULL,'{}')""",(run_id,project))
        first = _run(url,dagster_id)
        assert first.success
        with psycopg.connect(url) as db:
            rows = db.execute("""SELECT authentik_user_pk,metric_key,raw_value,missing_reason FROM horizon_ranking.metric_values
                WHERE ranking_run_id=%s ORDER BY authentik_user_pk,metric_key""",(run_id,)).fetchall()
            assert len(rows)==5
            assert all(value is None and reason=="no_sow" for _,key,value,reason in rows if key in {
                "verified_completion","on_time_rate","team_verified_completion","team_on_time_rate"})
            assert db.execute("SELECT raw_value FROM horizon_ranking.metric_values WHERE ranking_run_id=%s AND metric_key='prs_reviewed'",(run_id,)).fetchone()[0]==2
            before_replay = db.execute("""SELECT authentik_user_pk,metric_key,raw_value,missing_reason
                FROM horizon_ranking.metric_values WHERE ranking_run_id=%s ORDER BY authentik_user_pk,metric_key""",
                (run_id,)).fetchall()
            db.execute("UPDATE horizon_ranking.ranking_runs SET status='scored' WHERE ranking_run_id=%s",(run_id,))
        replay = _run(url,dagster_id)
        assert replay.success
        event = next(event for event in replay.get_asset_materialization_events()
                     if event.asset_key.to_user_string()=="horizon_ranking/delivery_metrics")
        metadata = event.event_specific_data.materialization.metadata
        assert metadata["ranking_run_id"].value==run_id
        assert metadata["persisted_rows"].value==4
        assert metadata["ranked_members"].value==2
        assert metadata["null_rows"].value==4
        assert metadata["null_reasons"].value=={"no_sow":4}
        assert metadata["retry"].value=="read-only terminal replay"
        with psycopg.connect(url) as db:
            after_replay = db.execute("""SELECT authentik_user_pk,metric_key,raw_value,missing_reason
                FROM horizon_ranking.metric_values WHERE ranking_run_id=%s ORDER BY authentik_user_pk,metric_key""",
                (run_id,)).fetchall()
            assert after_replay==before_replay
            db.execute("DELETE FROM horizon_ranking.metric_values WHERE ranking_run_id=%s AND metric_key='on_time_rate'",(run_id,))
        rejected = _run(url,dagster_id)
        assert not rejected.success
        with psycopg.connect(url) as db:
            assert db.execute("SELECT count(*) FROM horizon_ranking.metric_values WHERE ranking_run_id=%s AND metric_key='on_time_rate'",(run_id,)).fetchone()[0]==0
    finally:
        if run_id:
            with psycopg.connect(url) as db:
                db.execute("DELETE FROM horizon_ranking.metric_values WHERE ranking_run_id=%s",(run_id,))
                db.execute("DELETE FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s",(run_id,))
                db.execute("DELETE FROM horizon_ranking.ranking_runs WHERE ranking_run_id=%s",(run_id,))
                db.execute("""DELETE FROM horizon_ranking.rubric_versions WHERE rubric_version='v1' AND NOT EXISTS
                    (SELECT 1 FROM horizon_ranking.ranking_runs WHERE rubric_version='v1')""")
