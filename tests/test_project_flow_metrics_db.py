"""Registered T5.5 materialization against the feature-owned disposable cluster."""

import os
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, time, timedelta, timezone
from uuid import uuid4

import psycopg
import pytest
from dagster import AssetKey, AssetSelection, DagsterInstance, Definitions, define_asset_job

from pipeline.database_target_guard import validate_local_test_database
from pipeline.definitions import ALL_ASSETS, ALL_CHECKS
from pipeline.projects.assets import ProjectRun
from pipeline.projects.run_metrics import FLOW_METRIC_KEYS
from pipeline.projects.metrics_flow_asset import project_flow_metrics, project_flow_metric_integrity
from pipeline.resources import build_resources
from pipeline.storage import PostgresResource

pytestmark = pytest.mark.skipif(not os.getenv("HORIZON_TEST_DATABASE_URL"),
                                reason="requires the registered feature-owned loopback PostgreSQL target")


def test_registered_project_run_and_flow_asset_reconcile_retry_scope_and_rollback():
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    validate_local_test_database(url)
    postgres = PostgresResource(database_url=url)
    postgres.ensure_schema()
    offset = timezone(timedelta(hours=-5))
    probe_date = datetime.fromisoformat("2199-01-31T00:00:00-05:00").date()
    week_start = probe_date - timedelta(days=probe_date.weekday())
    at = datetime.combine(week_start + timedelta(days=6), time(23, 59), tzinfo=offset)
    created_open = datetime.combine(week_start, time(9), tzinfo=offset)
    created_merged = datetime.combine(week_start + timedelta(days=2), time(10), tzinfo=offset)
    merged_at = created_merged + timedelta(hours=2)
    reviewed_at = created_open + timedelta(hours=6)
    project = f"flow-{uuid4()}"
    missing_project = f"flow-missing-{uuid4()}"
    archived_project = f"flow-archived-{uuid4()}"
    other_season_project = f"flow-other-season-{uuid4()}"
    source_run = f"flow-source-{uuid4()}"
    org, repo = f"org-{uuid4().hex[:6]}", f"repo-{uuid4().hex[:6]}"
    with psycopg.connect(url) as conn:
        # The feature-owned database is intentionally persistent across suite runs.
        # Remove only this test's own synthetic project prefix before reseeding.
        conn.execute("DELETE FROM horizon_gt_features.project_repositories WHERE project_pk LIKE 'flow-%'")
        conn.execute("DELETE FROM horizon_gt_features.projects WHERE project_pk LIKE 'flow-%'")
        conn.execute("""INSERT INTO horizon_gt_features.projects
          (project_pk,season_type,season_year,name,gitea_org,friendly_name,window_start,window_end,archived,retrieved_at)
          VALUES (%s,'FALL',2199,'Engineering flow',%s,'Engineering flow',%s,%s,FALSE,%s),
                 (%s,'FALL',2199,'Missing source',%s,'Missing source',%s,%s,FALSE,%s),
                 (%s,'FALL',2199,'Archived project',%s,'Archived project',%s,%s,TRUE,%s),
                 (%s,'FALL',2200,'Other season',%s,'Other season',%s,%s,FALSE,%s)""",
          (project,org,week_start,week_start+timedelta(days=39),at,
           missing_project,org,week_start,week_start+timedelta(days=39),at,
           archived_project,org,week_start,week_start+timedelta(days=39),at,
           other_season_project,org,week_start,week_start+timedelta(days=39),at))
        conn.execute("""INSERT INTO horizon_gt_features.project_repositories
          (project_pk,organization,repository,default_branch,retrieved_at) VALUES
          (%s,%s,%s,'main',%s),(%s,%s,'unavailable','main',%s),
          (%s,%s,'archived-repo','main',%s),(%s,%s,'other-season-repo','main',%s)""",
          (project,org,repo,at,missing_project,org,at,archived_project,org,at,other_season_project,org,at))
        conn.execute("""INSERT INTO horizon_gt_features.pipeline_runs
          (run_id,status,organization,repository,default_branch,source_commit_sha,source_retrieved_at,
           files_tracked,files_captured,files_skipped_binary,files_empty,files_failed,roster_source,roster_retrieved_at,
           started_at,completed_at)
          VALUES (%s,'complete',%s,%s,'main','sha',%s,0,0,0,0,0,'fixture',%s,%s,%s)""",
          (source_run,org,repo,at,at,at,at))
        conn.execute("""INSERT INTO horizon_gt_features.gitea_pull_requests
          (organization,repository,number,title,body,author_login,author_pk,state,merged,created_at,merged_at,
           closed_at,base_branch,head_branch,html_url,retrieved_at)
          VALUES (%s,%s,1,'One','body','alice',NULL,'open',FALSE,%s,NULL,NULL,
                  'main','feature','https://gitea.invalid/pr/1',%s),
                 (%s,%s,2,'Two','body','bob',NULL,'closed',TRUE,%s,
                  %s,%s,'main','feature',
                  'https://gitea.invalid/pr/2',%s)""",
          (org,repo,created_open,at,org,repo,created_merged,merged_at,merged_at,at))
        conn.execute("""INSERT INTO horizon_gt_features.gitea_pr_reviews
          (organization,repository,pr_number,review_id,reviewer_login,reviewer_pk,state,submitted_at,retrieved_at)
          VALUES (%s,%s,1,1,'reviewer',NULL,'APPROVED',%s,%s)""", (org,repo,reviewed_at,at))

    flow_key = AssetKey(["horizon_projects", "project_flow_metrics"])
    first_job = define_asset_job(
        "t55_registered_parent",
        selection=AssetSelection.assets(AssetKey(["horizon_gt_features", "feature_store_schema"]),
                                       AssetKey(["horizon_projects", "project_run"]), flow_key),
    )
    retry_job = define_asset_job("t55_registered_flow_only_retry",
                                 selection=AssetSelection.assets(flow_key))
    resources = build_resources()
    resources["postgres"] = postgres
    definitions = Definitions(assets=ALL_ASSETS, asset_checks=ALL_CHECKS, resources=resources,
                              jobs=[first_job, retry_job])
    config = {"ops": {"horizon_projects__project_run": {"config": {
        "season_type": "FALL", "season_year": 2199, "as_of": at.isoformat()}}}}
    with DagsterInstance.ephemeral() as instance:
        first = definitions.resolve_job_def("t55_registered_parent").execute_in_process(
            instance=instance, run_config=config, raise_on_error=False)
        retry = definitions.resolve_job_def("t55_registered_flow_only_retry").execute_in_process(
            instance=instance, raise_on_error=False)
    assert first.success
    assert retry.success
    run_id = first.output_for_node("horizon_projects__project_run").run_id
    assert first.output_for_node("horizon_projects__project_flow_metrics") == 14
    assert retry.output_for_node("horizon_projects__project_flow_metrics") == 14
    first_checks = first.get_asset_check_evaluations()
    retry_checks = retry.get_asset_check_evaluations()
    assert first_checks and all(check.passed for check in first_checks)
    assert retry_checks and all(check.passed for check in retry_checks)
    assert retry.run_id != run_id
    with psycopg.connect(url) as conn:
        rows = conn.execute("""SELECT project_pk,week_start,metric_key,value,missing_reason,evidence
          FROM horizon_projects.project_metrics WHERE run_id=%s AND metric_key=ANY(%s)
          ORDER BY project_pk,metric_key""", (run_id,list(FLOW_METRIC_KEYS))).fetchall()
        assert len(rows) == 14
        by_project = {}
        for row in rows:
            by_project.setdefault(row[0], []).append(row)
        valid = by_project[project]
        assert {row[2]: row[3] for row in valid} == {
            "prs_opened": 2.0, "prs_merged": 1.0, "open_prs_end_of_week": 1.0,
            "median_open_pr_age_days": pytest.approx(6.624305555555555),
            "median_time_to_first_review_hours": 6.0,
            "median_time_to_merge_hours": 2.0, "prs_touched": 2.0}
        missing = by_project[missing_project]
        assert all(row[3] is None and row[4] == "source_unavailable" for row in missing)
        assert conn.execute("SELECT status FROM horizon_projects.project_runs WHERE run_id=%s",(run_id,)).fetchone()[0] == "running"
        assert conn.execute("SELECT count(*) FROM horizon_projects.project_runs WHERE run_id=%s",(retry.run_id,)).fetchone()[0] == 0
        assert conn.execute("SELECT count(*) FROM horizon_projects.project_metrics WHERE run_id=%s",(retry.run_id,)).fetchone()[0] == 0
        conn.execute("""INSERT INTO horizon_projects.project_metrics
          (run_id,project_pk,week_start,metric_key,value,missing_reason,evidence)
          VALUES (%s,%s,%s,'review_quality_sentinel',9,NULL,'{}')""",(run_id,project,week_start))

    from types import SimpleNamespace
    with psycopg.connect(url) as conn:
        season, year, as_of, source_map, status = conn.execute(
            "SELECT season_type,season_year,as_of,source_runs,status FROM horizon_projects.project_runs WHERE run_id=%s",
            (run_id,)).fetchone()
    record = ProjectRun(run_id, season, year, as_of, dict(source_map), status)
    ctx = SimpleNamespace(run=SimpleNamespace(run_id=retry.run_id), add_output_metadata=lambda _metadata: None)
    replay_count = project_flow_metrics.op.compute_fn.decorated_fn(ctx, record, postgres)
    assert replay_count == 14
    check = project_flow_metric_integrity.op.compute_fn.decorated_fn(ctx, 14, record, postgres)
    assert check.passed
    assert check.metadata["execution_run_id"].value == retry.run_id
    assert check.metadata["project_run_id"].value == run_id
    mismatched_scope = replace(record, season_type="SPRING")
    assert not project_flow_metric_integrity.op.compute_fn.decorated_fn(
        ctx, 14, mismatched_scope, postgres).passed
    with psycopg.connect(url) as conn:
        conn.execute("UPDATE horizon_projects.project_runs SET status='computed' WHERE run_id=%s", (run_id,))
    with pytest.raises(Exception, match="computed"):
        project_flow_metrics.op.compute_fn.decorated_fn(ctx, record, postgres)
    assert project_flow_metric_integrity.op.compute_fn.decorated_fn(ctx, 14, record, postgres).passed
    with psycopg.connect(url) as conn:
        conn.execute("UPDATE horizon_projects.project_runs SET status='running' WHERE run_id=%s", (run_id,))
    with psycopg.connect(url) as conn:
        conn.execute("""DELETE FROM horizon_projects.project_metrics WHERE run_id=%s
          AND project_pk=%s AND metric_key='prs_opened'""", (run_id, project))
    corrupt = project_flow_metric_integrity.op.compute_fn.decorated_fn(ctx, 14, record, postgres)
    assert not corrupt.passed
    project_flow_metrics.op.compute_fn.decorated_fn(ctx, record, postgres)
    assert project_flow_metric_integrity.op.compute_fn.decorated_fn(ctx, 14, record, postgres).passed
    missing_context = SimpleNamespace(run=SimpleNamespace(run_id=f"missing-{uuid4()}"))
    missing_record = ProjectRun(missing_context.run.run_id, season, year, as_of, dict(source_map), status)
    assert not project_flow_metric_integrity.op.compute_fn.decorated_fn(missing_context, 14, missing_record, postgres).passed
    with psycopg.connect(url) as conn:
        assert conn.execute("SELECT value FROM horizon_projects.project_metrics WHERE run_id=%s AND metric_key='review_quality_sentinel'",
                            (run_id,)).fetchone() == (9.0,)
        before = conn.execute("SELECT count(*) FROM horizon_projects.project_metrics WHERE run_id=%s AND metric_key=ANY(%s)",
                              (run_id,list(FLOW_METRIC_KEYS))).fetchone()[0]

    class FailingConnection:
        def __init__(self, connection): self.connection, self.inserts = connection, 0
        def execute(self, query, params=None):
            if "INSERT INTO horizon_projects.project_metrics" in str(query):
                self.inserts += 1
                if self.inserts == 4: raise RuntimeError("synthetic metric insert fault")
            return self.connection.execute(query, params)
    class FailingPostgres:
        def __init__(self, database_url): self.database_url = database_url
        @contextmanager
        def connect(self):
            with psycopg.connect(self.database_url) as connection:
                yield FailingConnection(connection)
    with pytest.raises(RuntimeError, match="synthetic metric insert fault"):
        project_flow_metrics.op.compute_fn.decorated_fn(ctx, record, FailingPostgres(url))
    with psycopg.connect(url) as conn:
        assert conn.execute("SELECT count(*) FROM horizon_projects.project_metrics WHERE run_id=%s AND metric_key=ANY(%s)",
                            (run_id,list(FLOW_METRIC_KEYS))).fetchone()[0] == before
        print(f"T5.5 actual Dagster run={run_id}; reconciled_rows={before}; distinct_projects=2; weeks=1; atomic_retry=passed")
        conn.execute("DELETE FROM horizon_gt_features.project_repositories WHERE project_pk LIKE 'flow-%'")
        conn.execute("DELETE FROM horizon_gt_features.projects WHERE project_pk LIKE 'flow-%'")

    empty_config = {"ops": {"horizon_projects__project_run": {"config": {
        "season_type": "SPRING", "season_year": 2199, "as_of": at.isoformat()}}}}
    with DagsterInstance.ephemeral() as instance:
        empty_result = definitions.resolve_job_def("t55_registered_parent").execute_in_process(
            instance=instance, run_config=empty_config, raise_on_error=False)
    assert empty_result.success
    assert empty_result.output_for_node("horizon_projects__project_flow_metrics") == 0
    empty_checks = empty_result.get_asset_check_evaluations()
    assert empty_checks and all(check.passed for check in empty_checks)
