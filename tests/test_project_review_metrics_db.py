"""Real registered T5.6 project-run materialization and business-run subset replay."""

import os
from contextlib import contextmanager
from datetime import datetime, time, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

import psycopg
import pytest
from dagster import AssetKey, AssetSelection, DagsterInstance, Definitions, define_asset_job

from pipeline.database_target_guard import validate_local_test_database
from pipeline.definitions import ALL_ASSETS, ALL_CHECKS
from pipeline.projects.assets import ProjectRun
from pipeline.projects.metrics_review import REVIEW_METRIC_KEYS
from pipeline.projects.metrics_review_asset import project_review_metric_integrity, project_review_metrics
from pipeline.resources import build_resources
from pipeline.storage import PostgresResource

pytestmark = pytest.mark.skipif(not os.getenv("HORIZON_TEST_DATABASE_URL"),
                                reason="requires the registered T5.6 feature-owned loopback PostgreSQL target")


def test_registered_project_review_metrics_parent_subset_retry_and_sql_corruption():
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    validate_local_test_database(url)
    postgres = PostgresResource(database_url=url)
    postgres.ensure_schema()
    local = timezone(timedelta(hours=-5))
    probe_day = datetime.fromisoformat("2198-01-31T00:00:00-05:00").date()
    monday = probe_day - timedelta(days=probe_day.weekday())
    as_of = datetime.combine(monday + timedelta(days=6), time(23, 59), tzinfo=local)
    project, missing_project = f"review-{uuid4()}", f"review-missing-{uuid4()}"
    org, repo = f"org-{uuid4().hex[:7]}", f"repo-{uuid4().hex[:7]}"
    source = f"review-source-{uuid4()}"
    created = datetime.combine(monday, time(9), tzinfo=local)
    merge_a = created + timedelta(hours=27)
    merge_b = created + timedelta(days=3, hours=3)
    merge_c = created + timedelta(days=4, hours=3)
    with psycopg.connect(url) as conn:
        old_repos = conn.execute(
            "SELECT organization,repository FROM horizon_gt_features.project_repositories WHERE project_pk LIKE 'review-%'"
        ).fetchall()
        for old_org, old_repo in old_repos:
            conn.execute("DELETE FROM horizon_gt_features.gitea_pr_reviews WHERE organization=%s AND repository=%s",
                         (old_org, old_repo))
            conn.execute("DELETE FROM horizon_gt_features.gitea_pull_requests WHERE organization=%s AND repository=%s",
                         (old_org, old_repo))
        conn.execute("DELETE FROM horizon_projects.project_metrics WHERE run_id IN (SELECT run_id FROM horizon_projects.project_runs WHERE season_type='FALL' AND season_year=2198)")
        conn.execute("DELETE FROM horizon_projects.project_runs WHERE season_type='FALL' AND season_year=2198")
        conn.execute("DELETE FROM horizon_gt_features.project_repositories WHERE project_pk LIKE 'review-%'")
        conn.execute("DELETE FROM horizon_gt_features.projects WHERE project_pk LIKE 'review-%'")
        conn.execute("DELETE FROM horizon_gt_features.pipeline_runs WHERE run_id LIKE 'review-source-%'")
        conn.execute("""INSERT INTO horizon_gt_features.projects
          (project_pk,season_type,season_year,name,gitea_org,friendly_name,window_start,window_end,archived,retrieved_at)
          VALUES (%s,'FALL',2198,'Review acceptance',%s,'Review acceptance',%s,%s,FALSE,%s),
                 (%s,'FALL',2198,'Missing review source',%s,'Missing review source',%s,%s,FALSE,%s)""",
          (project, org, monday, monday + timedelta(days=40), as_of,
           missing_project, f"{org}-missing", monday, monday + timedelta(days=40), as_of))
        conn.execute("""INSERT INTO horizon_gt_features.project_repositories
          (project_pk,organization,repository,default_branch,retrieved_at) VALUES
          (%s,%s,%s,'main',%s),(%s,%s,'missing','main',%s)""",
          (project, org, repo, as_of, missing_project, f"{org}-missing", as_of))
        conn.execute("""INSERT INTO horizon_gt_features.pipeline_runs
          (run_id,status,organization,repository,default_branch,source_commit_sha,source_retrieved_at,
           files_tracked,files_captured,files_skipped_binary,files_empty,files_failed,roster_source,
           roster_retrieved_at,started_at,completed_at)
          VALUES (%s,'complete',%s,%s,'main','sha',%s,0,0,0,0,0,'fixture',%s,%s,%s)""",
          (source, org, repo, as_of, as_of, as_of, as_of))
        conn.execute("""INSERT INTO horizon_gt_features.gitea_pull_requests
          (organization,repository,number,title,body,author_login,author_pk,state,merged,created_at,merged_at,
           closed_at,base_branch,head_branch,html_url,retrieved_at)
          VALUES (%s,%s,1,'A','body','author',NULL,'closed',TRUE,%s,%s,%s,'main','a','https://gitea.invalid/a',%s),
                 (%s,%s,2,'B','body','author',NULL,'closed',TRUE,%s,%s,%s,'main','b','https://gitea.invalid/b',%s),
                 (%s,%s,3,'C','body','author',NULL,'closed',TRUE,%s,%s,%s,'main','c','https://gitea.invalid/c',%s),
                 (%s,%s,4,'D','body','author',NULL,'open',FALSE,%s,NULL,NULL,'main','d','https://gitea.invalid/d',%s)""",
          (org, repo, created, merge_a, merge_a, as_of,
           org, repo, created + timedelta(days=2), merge_b, merge_b, as_of,
           org, repo, created + timedelta(days=3), merge_c, merge_c, as_of,
           org, repo, created + timedelta(days=4), as_of))
        conn.execute("""INSERT INTO horizon_gt_features.gitea_pr_reviews
          (organization,repository,pr_number,review_id,reviewer_login,reviewer_pk,state,submitted_at,retrieved_at)
          VALUES (%s,%s,1,1,'alice','pk-alice','APPROVED',%s,%s),
                 (%s,%s,1,2,'bob','pk-bob','REQUEST_CHANGES',%s,%s),
                 (%s,%s,2,3,'bob','pk-bob','COMMENT',%s,%s),
                 (%s,%s,2,4,'bob','pk-bob','APPROVED',%s,%s),
                 (%s,%s,3,5,'carol',NULL,'COMMENT',%s,%s),
                 (%s,%s,4,6,'late','pk-late','APPROVED',%s,%s)""",
          (org, repo, created + timedelta(hours=10), as_of,
           org, repo, merge_a + timedelta(hours=1), as_of,
           org, repo, merge_b - timedelta(hours=2), as_of,
           org, repo, merge_b - timedelta(hours=1), as_of,
           org, repo, merge_c - timedelta(hours=1), as_of,
           org, repo, merge_c + timedelta(hours=1), as_of))

    review_key = AssetKey(["horizon_projects", "project_review_metrics"])
    parent_job = define_asset_job("t56_registered_parent", selection=AssetSelection.assets(
        AssetKey(["horizon_gt_features", "feature_store_schema"]),
        AssetKey(["horizon_projects", "project_run"]), review_key))
    subset_job = define_asset_job("t56_registered_subset_retry", selection=AssetSelection.assets(review_key))
    resources = build_resources()
    resources["postgres"] = postgres
    definitions = Definitions(assets=ALL_ASSETS, asset_checks=ALL_CHECKS, resources=resources,
                              jobs=[parent_job, subset_job])
    config = {"ops": {"horizon_projects__project_run": {"config": {
        "season_type": "FALL", "season_year": 2198, "as_of": as_of.isoformat()}}}}
    with DagsterInstance.ephemeral() as instance:
        parent = definitions.resolve_job_def("t56_registered_parent").execute_in_process(
            instance=instance, run_config=config, raise_on_error=False)
        business_run = parent.output_for_node("horizon_projects__project_run").run_id
        with psycopg.connect(url) as conn:
            week_start = conn.execute(
                "SELECT week_start FROM horizon_projects.project_metrics WHERE run_id=%s AND metric_key=ANY(%s) LIMIT 1",
                (business_run, list(REVIEW_METRIC_KEYS))).fetchone()[0]
            conn.execute("""INSERT INTO horizon_projects.project_metrics
              (run_id,project_pk,week_start,metric_key,value,missing_reason,evidence)
              VALUES (%s,%s,%s,'prs_opened',9,NULL,'{}'),
                     (%s,%s,%s,'future_t57_sentinel',7,NULL,'{}')""",
              (business_run, project, week_start, business_run, project, week_start))
        subset = definitions.resolve_job_def("t56_registered_subset_retry").execute_in_process(
            instance=instance, raise_on_error=False)
    assert parent.success
    assert subset.success
    business_run = parent.output_for_node("horizon_projects__project_run").run_id
    assert parent.output_for_node("horizon_projects__project_review_metrics") == 10
    assert subset.output_for_node("horizon_projects__project_review_metrics") == 10
    assert subset.run_id != business_run
    assert all(item.passed for item in parent.get_asset_check_evaluations())
    assert all(item.passed for item in subset.get_asset_check_evaluations())

    with psycopg.connect(url) as conn:
        records = conn.execute("""SELECT project_pk,week_start,metric_key,value,missing_reason,evidence
          FROM horizon_projects.project_metrics WHERE run_id=%s AND metric_key=ANY(%s)
          ORDER BY project_pk,metric_key""", (business_run, list(REVIEW_METRIC_KEYS))).fetchall()
        assert len(records) == 10
        rows = {key: (value, reason, dict(evidence)) for pk, _week, key, value, reason, evidence in records
                if pk == project}
        assert rows["merged_prs_without_review_share"][0] == 0
        assert rows["changes_requested_share"][0] == pytest.approx(1 / 4)
        assert rows["reviews_per_merged_pr"][0] == pytest.approx(4 / 3)
        assert rows["distinct_reviewers"][0] == 4
        assert rows["merged_prs_approved_share"][0] == pytest.approx(2 / 3)
        assert rows["merged_prs_approved_share"][2]["merged_prs"] == 3
        missing = [row for row in records if row[0] == missing_project]
        assert len(missing) == 5
        assert all(row[3] is None and row[4] == "source_unavailable" for row in missing)
        assert conn.execute("SELECT count(*) FROM horizon_projects.project_runs WHERE run_id=%s",
                            (subset.run_id,)).fetchone()[0] == 0
        assert conn.execute("SELECT count(*) FROM horizon_projects.project_metrics WHERE run_id=%s",
                            (subset.run_id,)).fetchone()[0] == 0
        assert conn.execute("""SELECT metric_key,value FROM horizon_projects.project_metrics
          WHERE run_id=%s AND metric_key IN ('prs_opened','future_t57_sentinel') ORDER BY metric_key""",
                            (business_run,)).fetchall() == [("future_t57_sentinel", 7.0), ("prs_opened", 9.0)]

    with psycopg.connect(url) as conn:
        season, year, stored_as_of, source_map, status = conn.execute(
            "SELECT season_type,season_year,as_of,source_runs,status FROM horizon_projects.project_runs WHERE run_id=%s",
            (business_run,)).fetchone()
    record = ProjectRun(business_run, season, year, stored_as_of, dict(source_map), status)
    ctx = SimpleNamespace(run=SimpleNamespace(run_id=subset.run_id), add_output_metadata=lambda _metadata: None)
    integrity = project_review_metric_integrity.op.compute_fn.decorated_fn(ctx, 10, record, postgres)
    assert integrity.passed
    bad_scope = ProjectRun(business_run, "SPRING", year, stored_as_of, dict(source_map), status)
    assert not project_review_metric_integrity.op.compute_fn.decorated_fn(ctx, 10, bad_scope, postgres).passed
    with psycopg.connect(url) as conn:
        before = conn.execute("""SELECT project_pk,week_start,metric_key,value,missing_reason,evidence
          FROM horizon_projects.project_metrics WHERE run_id=%s AND metric_key=ANY(%s)
          ORDER BY project_pk,week_start,metric_key""", (business_run, list(REVIEW_METRIC_KEYS))).fetchall()

    class FailingConnection:
        def __init__(self, connection):
            self.connection, self.inserts = connection, 0

        def execute(self, query, params=None):
            if "INSERT INTO horizon_projects.project_metrics" in str(query):
                self.inserts += 1
                if self.inserts == 4:
                    raise RuntimeError("synthetic T5.6 metric insert fault")
            return self.connection.execute(query, params)

    class FailingPostgres:
        def __init__(self, database_url):
            self.database_url = database_url

        @contextmanager
        def connect(self):
            with psycopg.connect(self.database_url) as connection:
                yield FailingConnection(connection)

    with pytest.raises(RuntimeError, match="synthetic T5.6 metric insert fault"):
        project_review_metrics.op.compute_fn.decorated_fn(ctx, record, FailingPostgres(url))
    with psycopg.connect(url) as conn:
        after = conn.execute("""SELECT project_pk,week_start,metric_key,value,missing_reason,evidence
          FROM horizon_projects.project_metrics WHERE run_id=%s AND metric_key=ANY(%s)
          ORDER BY project_pk,week_start,metric_key""", (business_run, list(REVIEW_METRIC_KEYS))).fetchall()
        assert after == before
    with psycopg.connect(url) as conn:
        conn.execute("UPDATE horizon_projects.project_metrics SET value=1.25 WHERE run_id=%s AND project_pk=%s AND metric_key='merged_prs_approved_share'",
                     (business_run, project))
    assert not project_review_metric_integrity.op.compute_fn.decorated_fn(ctx, 10, record, postgres).passed
    with psycopg.connect(url) as conn:
        conn.execute("UPDATE horizon_projects.project_metrics SET value=2.0,evidence='[]'::jsonb WHERE run_id=%s AND project_pk=%s AND metric_key='merged_prs_approved_share'",
                     (business_run, project))
    corrupted_evidence = project_review_metric_integrity.op.compute_fn.decorated_fn(ctx, 10, record, postgres)
    assert not corrupted_evidence.passed
    assert any("evidence is not a JSON object" in issue for issue in corrupted_evidence.metadata["problems"].value)
    with psycopg.connect(url) as conn:
        conn.execute("UPDATE horizon_projects.project_metrics SET value=NULL,missing_reason='no_reviews' WHERE run_id=%s AND project_pk=%s AND metric_key='distinct_reviewers'",
                     (business_run, project))
    null_reviewer_count = project_review_metric_integrity.op.compute_fn.decorated_fn(ctx, 10, record, postgres)
    assert not null_reviewer_count.passed
    assert any("distinct_reviewers is NULL with complete source" in issue
               for issue in null_reviewer_count.metadata["problems"].value)
    with psycopg.connect(url) as conn:
        conn.execute("DELETE FROM horizon_projects.project_metrics WHERE run_id=%s", (business_run,))
        conn.execute("DELETE FROM horizon_projects.project_runs WHERE run_id=%s", (business_run,))
        conn.execute("DELETE FROM horizon_gt_features.gitea_pr_reviews WHERE organization=%s AND repository=%s",
                     (org, repo))
        conn.execute("DELETE FROM horizon_gt_features.gitea_pull_requests WHERE organization=%s AND repository=%s",
                     (org, repo))
        conn.execute("DELETE FROM horizon_gt_features.pipeline_runs WHERE run_id=%s", (source,))
        conn.execute("DELETE FROM horizon_gt_features.project_repositories WHERE project_pk LIKE 'review-%'")
        conn.execute("DELETE FROM horizon_gt_features.projects WHERE project_pk LIKE 'review-%'")
