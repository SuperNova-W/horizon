"""Postgres regressions for T4.2's frozen snapshot, retries and writer boundary."""
from __future__ import annotations

import os
from datetime import date, datetime, timezone
from uuid import uuid4

import psycopg
import pytest
from dagster import DagsterInstance

from pipeline.definitions import defs
from pipeline.ranking.metrics_code import CODE_TENURE_METRIC_KEYS, MetricValue
from pipeline.ranking.store import replace_metric_values
from pipeline.storage import PostgresResource


def _database() -> str:
    value = os.getenv("HORIZON_TEST_DATABASE_URL")
    if not value:
        pytest.skip("HORIZON_TEST_DATABASE_URL is not set")
    return value


def _run(connection, *, dagster_id: str, status: str, source_runs: dict | None = None, season_year: int = 2026, is_final: bool = False) -> str:
    connection.execute("""INSERT INTO horizon_ranking.rubric_versions(rubric_version,definition,definition_sha256)
        VALUES ('t42-db-test-v1','{}'::jsonb,'fixture') ON CONFLICT DO NOTHING""")
    return connection.execute("""INSERT INTO horizon_ranking.ranking_runs
        (dagster_run_id,season_type,season_year,as_of,rubric_version,role_mapping_version,source_runs,status,snapshot_complete,is_final)
        VALUES (%s,'FALL',%s,%s,'t42-db-test-v1','fixture-v1',%s,%s,true,%s)
        RETURNING ranking_run_id::text""", (dagster_id, season_year, datetime(2026, 9, 6, 16, tzinfo=timezone.utc), psycopg.types.json.Jsonb(source_runs or {}), status, is_final)).fetchone()[0]


def _member(connection, run_id: str, user: str, project: str, role: str, *, start=date(2026, 8, 24), end=date(2026, 9, 6)) -> None:
    connection.execute("""INSERT INTO horizon_ranking.ranked_members
        (ranking_run_id,authentik_user_pk,project_pk,role,display_name,project_name,comparison_group,tenure_semesters,window_start,window_end)
        VALUES (%s,%s,%s,%s,%s,%s,%s,1,%s,%s)""", (run_id,user,project,role,user,project,"club:tech_lead" if role == "tech_lead" else f"project:{project}:engineer",start,end))


def _insert_metric(connection, run_id: str, user: str, project: str, key: str, value: float) -> None:
    connection.execute("""INSERT INTO horizon_ranking.metric_values
        (ranking_run_id,authentik_user_pk,project_pk,bucket_key,metric_key,raw_value,missing_reason,evidence)
        VALUES (%s,%s,%s,'test',%s,%s,NULL,'{}'::jsonb)""", (run_id,user,project,key,value))


def _insert_null_metric(connection, run_id: str, user: str, project: str, key: str, reason: str) -> None:
    connection.execute("""INSERT INTO horizon_ranking.metric_values
        (ranking_run_id,authentik_user_pk,project_pk,bucket_key,metric_key,raw_value,missing_reason,evidence)
        VALUES (%s,%s,%s,'test',%s,NULL,%s,'{}'::jsonb)""", (run_id,user,project,key,reason))


def _commit(connection, org: str, repo: str, sha: str, user: str, authored_at: datetime, lines: int, *, on_default: bool = True) -> None:
    connection.execute("""INSERT INTO horizon_gt_features.git_commits
        (organization,repository,commit_sha,parent_shas,author_name,author_email,authentik_user_pk,identity_resolution,
         authored_at,committer_name,committer_email,committed_at,subject,files_changed,lines_added,lines_deleted,
         eligible_lines_added,eligible_lines_deleted,on_default_branch,first_seen_run_id,last_seen_run_id)
        VALUES (%s,%s,%s,ARRAY[]::text[],'Member','member@example.test',%s,'directory_email',%s,'Member',
         'member@example.test',%s,'fixture',1,%s,0,%s,0,%s,'source-run','source-run')""",
        (org,repo,sha,user,authored_at,authored_at,lines,lines,on_default))


def _run_metric_asset(dagster_id: str, url: str):
    return defs.resolve_job_def("weekly_ranking").execute_in_process(
        op_selection=["horizon_ranking__code_and_tenure_metrics", "horizon_ranking__code_and_tenure_metrics_code_tenure_metric_integrity"],
        resources={"postgres": PostgresResource(database_url=url)},
        instance=DagsterInstance.ephemeral(), run_id=dagster_id, raise_on_error=False,
    )


def test_t42_asset_uses_frozen_snapshot_start_when_current_project_start_changes():
    url = _database(); PostgresResource(database_url=url).ensure_schema()
    project = f"t42-snapshot-{uuid4().hex}"; org = project; repo = "repo"
    dagster_id = str(uuid4())
    with psycopg.connect(url) as connection:
        run_id = _run(connection, dagster_id=dagster_id, status="running", source_runs={f"{org}/{repo}": "source-run"})
        connection.execute("""INSERT INTO horizon_gt_features.projects
            (project_pk,season_type,season_year,name,gitea_org,friendly_name,window_start,window_end,archived,retrieved_at)
            VALUES (%s,'FALL',2026,%s,%s,%s,'2026-09-01','2026-12-11',false,now())""", (project,project,org,project))
        connection.execute("""INSERT INTO horizon_gt_features.project_members
            (project_pk,authentik_user_pk,username,display_name,roles,role_titles,tenure_semesters,role_mapping_version,retrieved_at)
            VALUES (%s,'member','member','Member',ARRAY['engineer'],'{}',1,'fixture-v1',now())""", (project,))
        connection.execute("""INSERT INTO horizon_gt_features.project_repositories
            (project_pk,organization,repository,default_branch,retrieved_at) VALUES (%s,%s,%s,'main',now())""", (project,org,repo))
        _member(connection,run_id,"member",project,"engineer",start=date(2026,8,24),end=date(2026,9,6))
        _commit(connection,org,repo,"abc","member",datetime(2026,8,31,12,tzinfo=timezone.utc),1)
    result = _run_metric_asset(dagster_id,url)
    assert result.success, result.error
    with psycopg.connect(url) as connection:
        ratio = connection.execute("""SELECT raw_value FROM horizon_ranking.metric_values
            WHERE ranking_run_id=%s AND authentik_user_pk='member' AND metric_key='active_week_ratio'""", (run_id,)).fetchone()[0]
        assert ratio == .5  # snapshot spans W35–W36; current project start spans only W36.


def test_t42_asset_end_loading_includes_late_window_start_and_excludes_after_as_of_and_non_default_commits():
    url = _database(); PostgresResource(database_url=url).ensure_schema()
    project = f"t42-late-{uuid4().hex}"; org = project; repo = "repo"
    dagster_id = str(uuid4())
    with psycopg.connect(url) as connection:
        run_id = _run(connection, dagster_id=dagster_id, status="running", source_runs={f"{org}/{repo}": "source-run"})
        connection.execute("""UPDATE horizon_ranking.ranking_runs SET as_of=%s WHERE ranking_run_id=%s""", (datetime(2026,12,11,17,tzinfo=timezone.utc),run_id))
        connection.execute("""INSERT INTO horizon_gt_features.projects
            (project_pk,season_type,season_year,name,gitea_org,friendly_name,window_start,window_end,archived,retrieved_at)
            VALUES (%s,'FALL',2026,%s,%s,%s,'2026-08-31','2026-12-11',false,now())""", (project,project,org,project))
        connection.execute("""INSERT INTO horizon_gt_features.project_members
            (project_pk,authentik_user_pk,username,display_name,roles,role_titles,tenure_semesters,role_mapping_version,retrieved_at)
            VALUES (%s,'member','member','Member',ARRAY['engineer'],'{}',1,'fixture-v1',now())""", (project,))
        connection.execute("""INSERT INTO horizon_gt_features.project_repositories
            (project_pk,organization,repository,default_branch,retrieved_at) VALUES (%s,%s,%s,'main',now())""", (project,org,repo))
        _member(connection,run_id,"member",project,"engineer",start=date(2026,8,31),end=date(2026,12,11))
        _commit(connection,org,repo,"early","member",datetime(2026,11,20,16,tzinfo=timezone.utc),300)
        _commit(connection,org,repo,"late-start","member",datetime(2026,11,21,16,tzinfo=timezone.utc),100)
        _commit(connection,org,repo,"end-day-before","member",datetime(2026,12,11,16,tzinfo=timezone.utc),100)
        _commit(connection,org,repo,"end-day-after","member",datetime(2026,12,11,18,tzinfo=timezone.utc),800)
        _commit(connection,org,repo,"off-default","member",datetime(2026,12,5,16,tzinfo=timezone.utc),900,on_default=False)
        _commit(connection,org,repo,"outside-team","outsider",datetime(2026,12,5,16,tzinfo=timezone.utc),1000)
        _commit(connection,org,repo,"outside-window","member",datetime(2026,7,31,16,tzinfo=timezone.utc),500)
    result = _run_metric_asset(dagster_id,url)
    assert result.success
    with psycopg.connect(url) as connection:
        value = connection.execute("""SELECT raw_value FROM horizon_ranking.metric_values
            WHERE ranking_run_id=%s AND authentik_user_pk='member' AND metric_key='end_loading'""", (run_id,)).fetchone()[0]
        assert value == .4  # 200 late / 500 total; Nov 21 is inclusive and Dec 11 18Z is after as_of.


def test_t42_terminal_empty_snapshot_replay_succeeds_without_writes_but_incomplete_nonempty_fails():
    url = _database(); PostgresResource(database_url=url).ensure_schema()
    empty_dag_ids, missing_dag_id = [str(uuid4()) for _ in range(3)], str(uuid4())
    test_year = 2200 + uuid4().int % 100_000
    with psycopg.connect(url) as connection:
        empty_runs = [
            _run(connection,dagster_id=empty_dag_ids[0],status="scored",season_year=test_year),
            _run(connection,dagster_id=empty_dag_ids[1],status="published",season_year=test_year + 1),
            _run(connection,dagster_id=empty_dag_ids[2],status="published",season_year=test_year + 2,is_final=True),
        ]
        missing_run = _run(connection,dagster_id=missing_dag_id,status="scored")
        _member(connection,missing_run,"missing","missing-project","engineer")
    for empty_dag_id, empty_run in zip(empty_dag_ids, empty_runs):
        empty = _run_metric_asset(empty_dag_id,url)
        assert empty.success
        check_results = {row.check_name: row.passed for row in empty.get_asset_check_evaluations()}
        assert check_results.get("code_tenure_metric_integrity") is True
        with psycopg.connect(url) as connection:
            assert connection.execute("SELECT count(*) FROM horizon_ranking.metric_values WHERE ranking_run_id=%s", (empty_run,)).fetchone()[0] == 0
    missing = _run_metric_asset(missing_dag_id,url)
    assert not missing.success
    with psycopg.connect(url) as connection:
        assert connection.execute("SELECT count(*) FROM horizon_ranking.metric_values WHERE ranking_run_id=%s", (missing_run,)).fetchone()[0] == 0


def test_t42_terminal_replay_metadata_counts_actual_null_rows():
    url = _database(); PostgresResource(database_url=url).ensure_schema()
    dagster_id = str(uuid4()); user = f"member-{uuid4().hex}"; project = f"project-{uuid4().hex}"
    with psycopg.connect(url) as connection:
        run_id = _run(connection,dagster_id=dagster_id,status="published")
        _member(connection,run_id,user,project,"engineer")
        for key in ("files_majority_owned","non_boundary_lines","surviving_commits","tenure_semesters"):
            _insert_metric(connection,run_id,user,project,key,1)
        _insert_null_metric(connection,run_id,user,project,"active_week_ratio","no_resolved_git_identity")
        _insert_null_metric(connection,run_id,user,project,"end_loading","semester_not_finished")

    result = _run_metric_asset(dagster_id,url)
    assert result.success
    event = next(event for event in result.get_asset_materialization_events()
                 if event.asset_key.to_user_string() == "horizon_ranking/code_and_tenure_metrics")
    metadata = event.event_specific_data.materialization.metadata
    assert metadata["persisted_rows"].value == 6
    assert metadata["ranked_members"].value == 1
    assert metadata["null_rows"].value == 2
    with psycopg.connect(url) as connection:
        assert connection.execute("SELECT count(*) FROM horizon_ranking.metric_values WHERE ranking_run_id=%s", (run_id,)).fetchone()[0] == 6


def test_t42_writer_replaces_only_owned_keys_and_rolls_back_delete_when_insert_fails():
    url = _database(); PostgresResource(database_url=url).ensure_schema()
    dagster_id = str(uuid4()); user = f"member-{uuid4().hex}"; project = f"project-{uuid4().hex}"
    with psycopg.connect(url) as connection:
        run_id = _run(connection,dagster_id=dagster_id,status="running")
        _member(connection,run_id,user,project,"engineer")
        _insert_metric(connection,run_id,user,project,"files_majority_owned",1)
        _insert_metric(connection,run_id,user,project,"survey_rating",3)
    updated = MetricValue("files_majority_owned",4,None,{"fixture":"replacement"})
    with psycopg.connect(url) as connection:
        assert replace_metric_values(connection,run_id,[(user,project,"code_ownership",updated)],metric_keys=CODE_TENURE_METRIC_KEYS) == 1
    with psycopg.connect(url) as connection:
        rows = dict(connection.execute("SELECT metric_key,raw_value FROM horizon_ranking.metric_values WHERE ranking_run_id=%s", (run_id,)).fetchall())
        assert rows == {"files_majority_owned":4.0,"survey_rating":3.0}
    with pytest.raises(ValueError, match="explicitly replaced"):
        with psycopg.connect(url) as connection:
            replace_metric_values(connection,run_id,[(user,project,"test",MetricValue("survey_rating",1,None,{}))],metric_keys=CODE_TENURE_METRIC_KEYS)
    with pytest.raises(ValueError, match="unique"):
        with psycopg.connect(url) as connection:
            replace_metric_values(connection,run_id,[(user,project,"test",updated),(user,project,"test",updated)],metric_keys=CODE_TENURE_METRIC_KEYS)
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        with psycopg.connect(url) as connection:
            replace_metric_values(connection,run_id,[("not-ranked",project,"test",updated)],metric_keys=CODE_TENURE_METRIC_KEYS)
    with psycopg.connect(url) as connection:
        rows = dict(connection.execute("SELECT metric_key,raw_value FROM horizon_ranking.metric_values WHERE ranking_run_id=%s", (run_id,)).fetchall())
        assert rows == {"files_majority_owned":4.0,"survey_rating":3.0}
        connection.execute("UPDATE horizon_ranking.ranking_runs SET status='published' WHERE ranking_run_id=%s", (run_id,))
    with pytest.raises(RuntimeError, match="immutable for writes"):
        with psycopg.connect(url) as connection:
            replace_metric_values(connection,run_id,[(user,project,"test",updated)],metric_keys=CODE_TENURE_METRIC_KEYS)
    with psycopg.connect(url) as connection:
        rows = dict(connection.execute("SELECT metric_key,raw_value FROM horizon_ranking.metric_values WHERE ranking_run_id=%s", (run_id,)).fetchall())
        assert rows == {"files_majority_owned":4.0,"survey_rating":3.0}
