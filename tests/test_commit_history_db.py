import os
from uuid import uuid4

import pytest
from psycopg import connect

from pipeline.fixture_t26 import run_t26_history_fixture


@pytest.mark.skipif(not os.environ.get("HORIZON_TEST_DATABASE_URL"), reason="requires local Postgres 16")
def test_force_push_latest_state_and_member_activity_view():
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    fixture = run_t26_history_fixture(url, persistent_instance=False)
    org, repo = fixture["organization"], fixture["repository"]
    old, current, run_id = fixture["force_pushed_sha"], fixture["current_sha"], fixture["second_run_id"]
    with connect(url) as db:
        db.execute("UPDATE horizon_gt_features.git_commit_coauthors SET authentik_user_pk='t26-author' WHERE organization=%s AND repository=%s AND commit_sha=%s", (org, repo, current))
        for sha in (old, current):
            db.execute("""INSERT INTO horizon_gt_features.pr_linked_commit_messages
                (organization,repository,pull_request_number,commit_sha,author_name,author_email,authentik_user_pk,
                 identity_resolution,candidate_count,committed_at,message,dagster_run_id)
                VALUES (%s,%s,1,%s,'Fixture Author','t26-author@example.test','t26-author','directory_email',1,now(),'fixture',%s)""",
                (org, repo, sha, run_id))
        activity = db.execute("""SELECT commit_sha,source,count(*) FROM horizon_gt_features.member_commit_activity
             WHERE organization=%s AND repository=%s AND authentik_user_pk='t26-author'
             GROUP BY commit_sha,source ORDER BY commit_sha""", (org, repo)).fetchall()
        assert set(activity) == {(current, "default_branch", 1), (old, "pr_branch", 1)}
        counts = db.execute("SELECT persisted_counts FROM horizon_gt_features.pipeline_runs WHERE run_id=%s", (run_id,)).fetchone()[0]
        actual_commits = db.execute("SELECT count(*) FROM horizon_gt_features.git_commits WHERE last_seen_run_id=%s", (run_id,)).fetchone()[0]
        actual_coauthors = db.execute("""SELECT count(*) FROM horizon_gt_features.git_commit_coauthors c
            JOIN horizon_gt_features.git_commits g USING(organization,repository,commit_sha) WHERE g.last_seen_run_id=%s""", (run_id,)).fetchone()[0]
        assert counts["git_commits"] == actual_commits
        assert counts["git_commit_coauthors"] == actual_coauthors
        db.execute("DELETE FROM horizon_gt_features.pr_linked_commit_messages WHERE organization=%s AND repository=%s", (org, repo))


@pytest.mark.skipif(not os.environ.get("HORIZON_TEST_DATABASE_URL"), reason="requires local Postgres 16")
def test_history_writer_rolls_back_duplicate_coauthor_rows():
    from datetime import datetime, timezone
    from psycopg.errors import UniqueViolation
    from pipeline.assets.commit_history import ResolvedCommit, ResolvedCoauthor
    from pipeline.commit_log_parser import GitCommit
    from pipeline.storage import PostgresResource

    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    org, repo, run_id = f"fixture-{uuid4().hex[:8]}", "rollback", str(uuid4())
    store = PostgresResource(database_url=url); store.ensure_schema()
    with connect(url) as db:
        db.execute("""INSERT INTO horizon_gt_features.pipeline_runs
            (run_id,status,organization,repository,default_branch,source_commit_sha,source_retrieved_at,
             files_tracked,files_captured,files_skipped_binary,files_empty,files_failed,roster_source,roster_retrieved_at)
            VALUES (%s,'incomplete',%s,%s,'main',%s,now(),1,1,0,0,0,'fixture',now())""",
            (run_id,org,repo,"b"*40))
    now = datetime.now(timezone.utc)
    commit = GitCommit("a"*40, (), "A", "a@example.test", now, "A", "a@example.test", now,
                       "subject", 0, 0, 0, 0, 0, ())
    duplicate = ResolvedCoauthor("C", "c@example.test", None, "unmatched")
    row = ResolvedCommit(commit, None, "unmatched", (duplicate, duplicate))
    with pytest.raises(UniqueViolation):
        store.write_git_commit_history(run_id, org, repo, [row])
    with connect(url) as db:
        assert db.execute("SELECT count(*) FROM horizon_gt_features.git_commits WHERE organization=%s AND repository=%s", (org,repo)).fetchone()[0] == 0
