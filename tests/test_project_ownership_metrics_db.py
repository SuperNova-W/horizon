"""Real registered T5.7 ProjectRun-to-metric execution on the feature-owned DB."""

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
from pipeline.projects.metrics_flow import FLOW_METRIC_KEYS
from pipeline.projects.metrics_ownership import OWNERSHIP_METRIC_KEYS
from pipeline.projects.metrics_ownership_asset import (
    project_ownership_metric_integrity,
    project_ownership_metrics,
)
from pipeline.projects.metrics_review import REVIEW_METRIC_KEYS
from pipeline.resources import build_resources
from pipeline.storage import PostgresResource

pytestmark = pytest.mark.skipif(not os.getenv("HORIZON_TEST_DATABASE_URL"),
                                reason="requires the registered feature-owned loopback PostgreSQL target")


def test_registered_t57_run_materialization_retry_check_math_and_atomic_replacement():
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    validate_local_test_database(url)
    postgres = PostgresResource(database_url=url)
    postgres.ensure_schema()
    at = datetime(2026, 11, 14, 12, tzinfo=timezone(timedelta(hours=-5)))
    week_start = at.astimezone(timezone.utc).astimezone(
        timezone(timedelta(hours=-5))).date() - timedelta(days=at.weekday())
    season_year = 2197
    suffix = uuid4().hex[:8]
    org = f"t57-{suffix}"
    project_ids = {name: f"t57-{name}-{suffix}" for name in
                   ("main", "ties", "unresolved", "missing", "zero", "no-repos", "archived", "other-season")}
    repo_names = {name: f"{name}-{suffix}" for name in
                  ("main", "ties", "unresolved", "missing", "zero", "archived", "other-season")}
    run_ids = {name: f"t57-source-{name}-{suffix}" for name in ("main", "ties", "unresolved", "zero")}

    with psycopg.connect(url) as conn:
        for name, project_pk in project_ids.items():
            archived = name == "archived"
            year = 2200 if name == "other-season" else season_year
            conn.execute(
                """INSERT INTO horizon_gt_features.projects
                   (project_pk,season_type,season_year,name,gitea_org,friendly_name,window_start,window_end,
                    archived,retrieved_at) VALUES (%s,'FALL',%s,%s,%s,%s,%s,%s,%s,%s)""",
                (project_pk, year, name, org, name, week_start - timedelta(days=30),
                 week_start + timedelta(days=60), archived, at),
            )
        repository_rows = []
        for name in repo_names:
            repository_rows.append((project_ids[name], org, repo_names[name], "main", at))
        with conn.cursor() as cursor:
            cursor.executemany(
                """INSERT INTO horizon_gt_features.project_repositories
                   (project_pk,organization,repository,default_branch,retrieved_at)
                   VALUES (%s,%s,%s,%s,%s)""", repository_rows,
            )
        roster = [
            (project_ids["main"], "a", ["engineer"]),
            (project_ids["main"], "b", ["engineer", "tech_lead"]),
            (project_ids["main"], "pm", ["project_manager"]),
            (project_ids["main"], "silent-pm", ["project_manager"]),
            (project_ids["ties"], "tie-a", ["engineer"]),
            (project_ids["ties"], "tie-b", ["engineer"]),
            (project_ids["unresolved"], "u-roster", ["tech_lead"]),
            (project_ids["missing"], "missing-eng", ["engineer"]),
            (project_ids["zero"], "zero-eng", ["engineer"]),
            (project_ids["no-repos"], "empty-eng", ["engineer"]),
        ]
        with conn.cursor() as cursor:
            cursor.executemany(
                """INSERT INTO horizon_gt_features.project_members
                   (project_pk,authentik_user_pk,username,email,display_name,roles,role_titles,
                    tenure_semesters,role_mapping_version,retrieved_at)
                   VALUES (%s,%s,%s,NULL,%s,%s,'{}',0,'t57-fixture',%s)""",
                [(project, pk, pk, pk, roles, at) for project, pk, roles in roster],
            )
        for name, source_id in run_ids.items():
            conn.execute(
                """INSERT INTO horizon_gt_features.pipeline_runs
                   (run_id,status,organization,repository,default_branch,source_commit_sha,source_retrieved_at,
                    files_tracked,files_captured,files_skipped_binary,files_empty,files_failed,roster_source,
                    roster_retrieved_at,started_at,completed_at)
                   VALUES (%s,'complete',%s,%s,'main','sha',%s,0,0,0,0,0,'fixture',%s,%s,%s)""",
                (source_id, org, repo_names[name], at, at, at - timedelta(minutes=2), at - timedelta(minutes=1)),
            )

        summaries = []
        def add_summary(name, person, count, index):
            resolution = "unmatched" if person is None else "directory_email"
            summaries.append((run_ids[name], org, repo_names[name], f"src/{index}.py", f"sha-{index}",
                              person or "unknown", f"{person or 'unknown'}@example.test", person,
                              resolution, at - timedelta(days=1), True, "eligible", False, count))
        add_summary("main", "a", 600, 1)
        add_summary("main", "b", 300, 2)
        add_summary("main", "former", 50, 3)
        add_summary("main", None, 50, 4)
        add_summary("ties", "tie-a", 50, 5)
        add_summary("ties", "tie-b", 50, 6)
        add_summary("unresolved", None, 600, 7)
        with conn.cursor() as cursor:
            cursor.executemany(
                """INSERT INTO horizon_gt_features.blame_commit_summary
                   (run_id,organization,repository,blamed_file_path,commit_sha,author_name,author_email,
                    authentik_user_pk,identity_resolution,authored_at,eligible,eligibility_reason,
                    reaches_history_boundary,line_count)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""", summaries,
            )
        for sha, person, lines in (("main-default", "a", 10), ("zero-default", "silent-pm", 0)):
            conn.execute(
                """INSERT INTO horizon_gt_features.git_commits
                   (organization,repository,commit_sha,parent_shas,author_name,author_email,authentik_user_pk,
                    identity_resolution,authored_at,committer_name,committer_email,committed_at,subject,
                    files_changed,lines_added,lines_deleted,eligible_lines_added,eligible_lines_deleted,
                    on_default_branch,first_seen_run_id,last_seen_run_id)
                   VALUES (%s,%s,%s,ARRAY[]::text[],%s,%s,%s,'directory_email',%s,%s,%s,%s,'fixture',
                           1,%s,0,%s,0,TRUE,%s,%s)""",
                (org, repo_names["main"], sha, person, f"{person}@example.test", person, at,
                 person, f"{person}@example.test", at, lines, lines, run_ids["main"], run_ids["main"]),
            )
        conn.execute(
            """INSERT INTO horizon_gt_features.pr_linked_commit_messages
               (organization,repository,pull_request_number,commit_sha,author_name,author_email,
                authentik_user_pk,identity_resolution,candidate_count,committed_at,message,dagster_run_id)
               VALUES (%s,%s,1,'main-pr-pm','pm','pm@example.test','pm','directory_email',1,%s,'fixture',%s)""",
            (org, repo_names["main"], at, run_ids["main"]),
        )

    metric_key = AssetKey(["horizon_projects", "project_ownership_metrics"])
    parent_job = define_asset_job(
        "t57_registered_parent",
        selection=AssetSelection.assets(AssetKey(["horizon_gt_features", "feature_store_schema"]),
                                         AssetKey(["horizon_projects", "project_run"]), metric_key),
    )
    retry_job = define_asset_job("t57_registered_metric_subset", selection=AssetSelection.assets(metric_key))
    resources = build_resources()
    resources["postgres"] = postgres
    definitions = Definitions(assets=ALL_ASSETS, asset_checks=ALL_CHECKS, resources=resources,
                              jobs=[parent_job, retry_job])
    run_config = {"ops": {"horizon_projects__project_run": {"config": {
        "season_type": "FALL", "season_year": season_year, "as_of": at.isoformat()}}}}
    with DagsterInstance.ephemeral() as instance:
        parent = definitions.resolve_job_def("t57_registered_parent").execute_in_process(
            instance=instance, run_config=run_config, raise_on_error=False)
        retry = definitions.resolve_job_def("t57_registered_metric_subset").execute_in_process(
            instance=instance, raise_on_error=False)
    assert parent.success and retry.success
    run_id = parent.output_for_node("horizon_projects__project_run").run_id
    assert parent.output_for_node("horizon_projects__project_ownership_metrics") == 48
    assert retry.output_for_node("horizon_projects__project_ownership_metrics") == 48
    assert all(check.passed for check in parent.get_asset_check_evaluations())
    assert all(check.passed for check in retry.get_asset_check_evaluations())
    assert retry.run_id != run_id

    with psycopg.connect(url) as conn:
        rows = conn.execute(
            """SELECT project_pk,week_start,metric_key,value,missing_reason,evidence
                 FROM horizon_projects.project_metrics WHERE run_id=%s AND metric_key=ANY(%s)
                 ORDER BY project_pk,metric_key""", (run_id, list(OWNERSHIP_METRIC_KEYS)),
        ).fetchall()
        assert len(rows) == 48
        assert {row[1] for row in rows} == {week_start}
        values = {(project, key): (value, reason) for project, _, key, value, reason, _ in rows}
        assert values[(project_ids["main"], "bus_factor_50")] == (1, None)
        assert values[(project_ids["main"], "top_owner_share")] == (0.6, None)
        assert values[(project_ids["main"], "ownership_hhi")][0] == pytest.approx(181 / 361)
        assert values[(project_ids["main"], "unresolved_identity_share")] == (0.05, None)
        assert values[(project_ids["main"], "former_member_line_share")] == (0.05, None)
        assert values[(project_ids["main"], "active_contributors")] == (2, None)
        assert values[(project_ids["main"], "team_size_engineering")] == (2, None)
        assert values[(project_ids["main"], "active_engineers")] == (1, None)
        assert values[(project_ids["ties"], "bus_factor_50")] == (2, None)
        assert values[(project_ids["unresolved"], "bus_factor_50")] == (None, "too_many_unresolved")
        assert values[(project_ids["unresolved"], "top_owner_share")] == (0, None)
        assert values[(project_ids["unresolved"], "ownership_hhi")] == (None, "no_resolved_lines")
        assert values[(project_ids["missing"], "active_contributors")] == (None, "source_unavailable")
        assert values[(project_ids["missing"], "team_size_engineering")] == (1, None)
        assert values[(project_ids["zero"], "bus_factor_50")] == (None, "no_eligible_lines")
        assert values[(project_ids["no-repos"], "team_size_engineering")] == (1, None)
        assert values[(project_ids["no-repos"], "active_contributors")] == (0, None)
        assert {project for project, *_ in rows} == set(project_ids[n] for n in
            ("main", "ties", "unresolved", "missing", "zero", "no-repos"))
        assert conn.execute("SELECT count(*) FROM horizon_projects.project_metrics WHERE run_id=%s",
                            (retry.run_id,)).fetchone()[0] == 0
        peer_keys = (*FLOW_METRIC_KEYS, *REVIEW_METRIC_KEYS)
        with conn.cursor() as cursor:
            cursor.executemany(
                """INSERT INTO horizon_projects.project_metrics
                   (run_id,project_pk,week_start,metric_key,value,missing_reason,evidence)
                   VALUES (%s,%s,%s,%s,3,NULL,'{}')""",
                [(run_id, project_ids["main"], week_start, key) for key in peer_keys],
            )
        conn.execute(
            "UPDATE horizon_projects.project_metrics SET value=0.9 WHERE run_id=%s AND project_pk=%s AND metric_key='top_owner_share'",
            (run_id, project_ids["main"]),
        )
        conn.execute("UPDATE horizon_projects.project_runs SET status='computed' WHERE run_id=%s", (run_id,))
        scope = conn.execute("""SELECT season_type,season_year,as_of,source_runs,status
                                 FROM horizon_projects.project_runs WHERE run_id=%s""", (run_id,)).fetchone()
        peer_before = conn.execute(
            "SELECT metric_key,value FROM horizon_projects.project_metrics WHERE run_id=%s AND metric_key=ANY(%s) ORDER BY metric_key",
            (run_id, list(peer_keys)),
        ).fetchall()
        assert len(peer_before) == len(FLOW_METRIC_KEYS) + len(REVIEW_METRIC_KEYS) == 12

    record = ProjectRun(run_id, scope[0], scope[1], scope[2], dict(scope[3]), scope[4])
    retry_context = SimpleNamespace(run=SimpleNamespace(run_id=retry.run_id),
                                    add_output_metadata=lambda _metadata: None)
    with pytest.raises(Exception, match="computed"):
        project_ownership_metrics.op.compute_fn.decorated_fn(retry_context, record, postgres)
    assert project_ownership_metric_integrity.op.compute_fn.decorated_fn(
        retry_context, 48, record, postgres).passed is False  # deliberate corruption is detected
    with psycopg.connect(url) as conn:
        conn.execute("UPDATE horizon_projects.project_runs SET status='running' WHERE run_id=%s", (run_id,))
    assert project_ownership_metric_integrity.op.compute_fn.decorated_fn(
        retry_context, 48, record, postgres).passed is False
    with psycopg.connect(url) as conn:
        conn.execute("UPDATE horizon_projects.project_metrics SET value=0.6 WHERE run_id=%s AND project_pk=%s AND metric_key='top_owner_share'",
                     (run_id, project_ids["main"]))
    assert project_ownership_metric_integrity.op.compute_fn.decorated_fn(
        retry_context, 48, record, postgres).passed

    class FailingConnection:
        def __init__(self, connection): self.connection, self.inserts = connection, 0
        def execute(self, query, params=None):
            if "INSERT INTO horizon_projects.project_metrics" in str(query):
                self.inserts += 1
                if self.inserts == 7:
                    raise RuntimeError("synthetic T5.7 insert fault")
            return self.connection.execute(query, params)

    class FailingPostgres:
        def connect(self):
            @contextmanager
            def transaction():
                with psycopg.connect(url) as connection:
                    yield FailingConnection(connection)
            return transaction()

    with pytest.raises(RuntimeError, match="synthetic T5.7 insert fault"):
        project_ownership_metrics.op.compute_fn.decorated_fn(retry_context, record, FailingPostgres())
    with psycopg.connect(url) as conn:
        assert conn.execute("SELECT count(*) FROM horizon_projects.project_metrics WHERE run_id=%s AND metric_key=ANY(%s)",
                            (run_id, list(OWNERSHIP_METRIC_KEYS))).fetchone()[0] == 48
        assert conn.execute(
            "SELECT metric_key,value FROM horizon_projects.project_metrics WHERE run_id=%s AND metric_key=ANY(%s) ORDER BY metric_key",
            (run_id, list(peer_keys)),
        ).fetchall() == peer_before
        conn.execute("DELETE FROM horizon_gt_features.project_members WHERE project_pk LIKE %s", (f"t57-%-{suffix}",))
        conn.execute("DELETE FROM horizon_gt_features.project_repositories WHERE project_pk LIKE %s", (f"t57-%-{suffix}",))
        conn.execute("DELETE FROM horizon_gt_features.projects WHERE project_pk LIKE %s", (f"t57-%-{suffix}",))
    print(f"T5.7 actual ProjectRun={run_id}; retry execution={retry.run_id}; persisted_rows=48; preserved_flow_keys={len(FLOW_METRIC_KEYS)}; preserved_review_keys={len(REVIEW_METRIC_KEYS)}; current_week={week_start}; rollback=passed")
