"""T6.9 snapshot tests use synthetic, run-pinned ownership rows in the disposable suite DB."""

from datetime import date, datetime, timezone
import os
from datetime import timedelta
from uuid import uuid4

import psycopg
import pytest
from psycopg.types.json import Jsonb
from dagster import AssetKey, DagsterInstance, Definitions, SourceAsset

from pipeline.assets.persistence import feature_store_schema
from pipeline.assets.ranking import ranked_members, ranking_run
from pipeline.storage import PostgresResource
from pipeline.ownership import EligibleFileOwnership
from pipeline.ranking.members import RankedMember
from pipeline.ranking import store


def _run_ranking_snapshot(url, dagster_id, as_of, season_year=2099):
    resources = {"postgres": PostgresResource(database_url=url)}
    definitions = Definitions(assets=[
        feature_store_schema,
        SourceAsset(AssetKey(["horizon_gt_features", "persist_project_sources"])),
        SourceAsset(AssetKey(["horizon_gt_features", "pipeline_run_completed"])),
        ranking_run,
        ranked_members,
    ], resources=resources)
    job = definitions.resolve_implicit_global_asset_job_def()
    return job.execute_in_process(
        op_selection=["feature_store_schema", "horizon_ranking__ranking_run", "horizon_ranking__ranked_members"],
        run_config={"ops": {"horizon_ranking__ranking_run": {"config": {
            "season_type": "FALL", "season_year": season_year, "as_of": as_of.isoformat(),
        }}}},
        instance=DagsterInstance.ephemeral(), run_id=dagster_id, raise_on_error=False,
    )


def test_snapshot_freezes_reconciled_source_lines_and_survives_source_retention():
    url = os.getenv("HORIZON_TEST_DATABASE_URL")
    if not url:
        pytest.skip("HORIZON_TEST_DATABASE_URL is not set")
    suffix = uuid4().hex
    user, project = f"user-{suffix}", f"project-{suffix}"
    dagster_run, source_run = str(uuid4()), str(uuid4())
    resource = PostgresResource(database_url=url)
    resource.ensure_schema()
    as_of = datetime(2026, 11, 15, tzinfo=timezone.utc)
    with psycopg.connect(url) as conn:
        conn.execute("INSERT INTO horizon_gt_features.project_repositories(project_pk,organization,repository,default_branch,retrieved_at) VALUES (%s,'org',%s,'main',%s)", (project, f"repo-{suffix}", as_of))
        conn.execute("""INSERT INTO horizon_gt_features.projects
            (project_pk,season_type,season_year,name,gitea_org,friendly_name,window_start,window_end,archived,retrieved_at)
            VALUES (%s,'FALL',2099,'Fixture Project','org','Fixture Project',%s,%s,false,%s)""",
            (project,date(2026,8,1),date(2026,12,1),as_of))
        conn.execute("""INSERT INTO horizon_gt_features.project_members
            (project_pk,authentik_user_pk,username,email,display_name,roles,role_titles,tenure_semesters,role_mapping_version,retrieved_at)
            VALUES (%s,%s,'fixture','fixture@example.test','Fixture Person',ARRAY['engineer'],%s,1,'t69-fixture-v1',%s)""",
            (project,user,Jsonb({"engineer":"Engineer"}),as_of))
        conn.execute("""INSERT INTO horizon_gt_features.pipeline_runs
            (run_id,status,organization,repository,default_branch,source_commit_sha,source_retrieved_at,
             files_tracked,files_captured,files_skipped_binary,files_empty,files_failed,roster_source,roster_retrieved_at)
            VALUES (%s,'incomplete','org',%s,'main','sha',%s,1,1,0,0,0,'fixture',%s)""",
            (source_run, f"repo-{suffix}", as_of, as_of))
        conn.execute("""INSERT INTO horizon_gt_features.blame_records
            (run_id,organization,repository,blamed_file_path,line_number_in_file,commit_sha,commit_summary,
             consecutive_line_count,line_number_at_origin,author_name,author_email,authored_at_epoch,
             author_utc_offset,committer_name,committer_email,committed_at_epoch,committer_utc_offset,
             origin_file_path,reaches_history_boundary,authentik_user_pk,identity_resolution)
            VALUES (%s,'org',%s,'src/app.py',1,'sha','fixture',1,1,'Fixture','fixture@example.test',1,
             '+0000','Fixture','fixture@example.test',1,'+0000','src/app.py',false,%s,'directory_email')""",
            (source_run, f"repo-{suffix}", user))
        conn.execute("""INSERT INTO horizon_gt_features.member_roster_snapshot
            (run_id,authentik_user_pk,username,email,display_name,is_active,retrieved_at,source_name)
            VALUES (%s,%s,'fixture','fixture@example.test','Fixture Person',true,%s,'fixture')""", (source_run,user,as_of))
    ownership = [
        EligibleFileOwnership("org", f"repo-{suffix}", "src/app.py", user, "directory_email", [{"email":"fixture@example.test"}], 2, 10, 2, 0.2, 0.2),
        EligibleFileOwnership("org", f"repo-{suffix}", "src/util.py", user, "directory_email", [{"email":"fixture@example.test"}], 3, 10, 3, 0.3, 0.3),
    ]
    assert resource.write_eligible_file_ownership(source_run, ownership) == 2
    resource.complete_pipeline_run(source_run, {
        "blame_records": 1, "blame_commit_summary": 0, "member_roster_snapshot": 1, "git_identity_mapping": 0,
        "file_ownership": 0, "member_repository_ownership": 0, "member_ownership": 0,
        "eligible_file_ownership": 2, "engineering_contribution": 0, "member_pr_review_counts": 0,
        "pr_linked_commit_messages": 0, "git_commits": 0, "git_commit_coauthors": 0,
    })
    with psycopg.connect(url) as conn:
        manifest = conn.execute("SELECT status,persisted_counts->>'eligible_file_ownership' FROM horizon_gt_features.pipeline_runs WHERE run_id=%s", (source_run,)).fetchone()
        actual_source_rows = conn.execute("SELECT count(*) FROM horizon_gt_features.eligible_file_ownership WHERE run_id=%s", (source_run,)).fetchone()[0]
        assert manifest == ("complete", "2") and actual_source_rows == 2
    snapshot_as_of = datetime.now(timezone.utc) + timedelta(seconds=2)
    source_result = _run_ranking_snapshot(url, dagster_run, snapshot_as_of)
    assert source_result.success
    with psycopg.connect(url) as conn:
        ranking_run = conn.execute("SELECT ranking_run_id::text FROM horizon_ranking.ranking_runs WHERE dagster_run_id=%s", (dagster_run,)).fetchone()[0]
        frozen = conn.execute("SELECT file_type_evidence FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s", (ranking_run,)).fetchone()[0]
        assert frozen == {"schemaVersion":"language-extensions-v1","status":"available","missingReason":None,
                          "extensionCounts":{".py":5},"totalEligibleSourceLines":5}
        conn.execute("DELETE FROM horizon_gt_features.eligible_file_ownership WHERE run_id=%s", (source_run,))
        assert conn.execute("SELECT file_type_evidence FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s", (ranking_run,)).fetchone()[0] == frozen

        # A separate complete, reconciled producer with zero eligible rows is observed zero.
        empty_project, empty_source, empty_ranking = f"project-empty-{suffix}", f"source-empty-{suffix}", str(uuid4())
        conn.execute("INSERT INTO horizon_gt_features.project_repositories(project_pk,organization,repository,default_branch,retrieved_at) VALUES (%s,'org',%s,'main',%s)", (empty_project, f"repo-empty-{suffix}", as_of))
        conn.execute("""INSERT INTO horizon_gt_features.pipeline_runs
            (run_id,status,organization,repository,default_branch,source_commit_sha,source_retrieved_at,
             files_tracked,files_captured,files_skipped_binary,files_empty,files_failed,roster_source,
             roster_retrieved_at,completed_at,persisted_counts)
            VALUES (%s,'complete','org',%s,'main','sha',%s,0,0,0,0,0,'fixture',%s,%s,%s)""",
            (empty_source, f"repo-empty-{suffix}", as_of, as_of, as_of, Jsonb({"eligible_file_ownership": 0})))
        conn.execute("""INSERT INTO horizon_ranking.ranking_runs
            (ranking_run_id,dagster_run_id,season_type,season_year,as_of,rubric_version,role_mapping_version,
             source_runs,selection_evidence,status,snapshot_complete)
            VALUES (%s,%s,'FALL',2099,%s,'v1','t69-fixture-v1',%s,'{}','running',false)""",
            (empty_ranking, f"dagster-empty-{suffix}", as_of, Jsonb({f"org/repo-empty-{suffix}": empty_source})))
        empty_member = RankedMember(user, empty_project, "engineer", "Fixture Person", None, "Empty Project",
                                   f"project:{empty_project}:engineer", 1, date(2026,8,1), date(2026,12,1))
        assert store.replace_ranked_members(conn, empty_ranking, [empty_member], {}) == 1
        zero = conn.execute("SELECT file_type_evidence FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s", (empty_ranking,)).fetchone()[0]
        assert zero == {"schemaVersion":"language-extensions-v1","status":"available","missingReason":None,
                        "extensionCounts":{},"totalEligibleSourceLines":0}

        mismatch_project, mismatch_source, mismatch_ranking = f"project-mismatch-{suffix}", f"source-mismatch-{suffix}", str(uuid4())
        conn.execute("INSERT INTO horizon_gt_features.project_repositories(project_pk,organization,repository,default_branch,retrieved_at) VALUES (%s,'org',%s,'main',%s)", (mismatch_project, f"repo-mismatch-{suffix}", as_of))
        conn.execute("""INSERT INTO horizon_gt_features.pipeline_runs
            (run_id,status,organization,repository,default_branch,source_commit_sha,source_retrieved_at,
             files_tracked,files_captured,files_skipped_binary,files_empty,files_failed,roster_source,
             roster_retrieved_at,completed_at,persisted_counts)
            VALUES (%s,'complete','org',%s,'main','sha',%s,0,0,0,0,0,'fixture',%s,%s,%s)""",
            (mismatch_source, f"repo-mismatch-{suffix}", as_of, as_of, as_of, Jsonb({"eligible_file_ownership": 1})))
        conn.execute("""INSERT INTO horizon_ranking.ranking_runs
            (ranking_run_id,dagster_run_id,season_type,season_year,as_of,rubric_version,role_mapping_version,
             source_runs,selection_evidence,status,snapshot_complete)
            VALUES (%s,%s,'FALL',2099,%s,'v1','t69-fixture-v1',%s,'{}','running',false)""",
            (mismatch_ranking, f"dagster-mismatch-{suffix}", as_of, Jsonb({f"org/repo-mismatch-{suffix}": mismatch_source})))
        mismatch_member = RankedMember(user, mismatch_project, "engineer", "Fixture Person", None, "Mismatch Project",
                                       f"project:{mismatch_project}:engineer", 1, date(2026,8,1), date(2026,12,1))
        assert store.replace_ranked_members(conn, mismatch_ranking, [mismatch_member], {}) == 1
        unavailable = conn.execute("SELECT file_type_evidence FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s", (mismatch_ranking,)).fetchone()[0]
        assert unavailable["status"] == "unavailable" and unavailable["missingReason"] == "source_count_mismatch"
        assert unavailable["totalEligibleSourceLines"] is None

        # Keep the shared suite database independent for legacy backfill tests.
        conn.execute("DELETE FROM horizon_ranking.ranked_members WHERE ranking_run_id = ANY(%s)",
                     ([ranking_run, empty_ranking, mismatch_ranking],))
        conn.execute("DELETE FROM horizon_ranking.ranking_runs WHERE ranking_run_id = ANY(%s)",
                     ([ranking_run, empty_ranking, mismatch_ranking],))
        conn.execute("DELETE FROM horizon_gt_features.eligible_file_ownership WHERE run_id = ANY(%s)",
                     ([source_run, empty_source, mismatch_source],))
        conn.execute("DELETE FROM horizon_gt_features.blame_records WHERE run_id = %s", (source_run,))
        conn.execute("DELETE FROM horizon_gt_features.member_roster_snapshot WHERE run_id = %s", (source_run,))
        conn.execute("DELETE FROM horizon_gt_features.pipeline_runs WHERE run_id = ANY(%s)",
                     ([source_run, empty_source, mismatch_source],))
        conn.execute("DELETE FROM horizon_gt_features.project_members WHERE project_pk = ANY(%s)",
                     ([project, empty_project, mismatch_project],))
        conn.execute("DELETE FROM horizon_gt_features.project_repositories WHERE project_pk = ANY(%s)",
                     ([project, empty_project, mismatch_project],))
        conn.execute("DELETE FROM horizon_gt_features.projects WHERE project_pk = ANY(%s)",
                     ([project, empty_project, mismatch_project],))

