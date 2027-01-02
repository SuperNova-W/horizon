import os
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from psycopg import connect

from pipeline.fixture_t26 import run_t26_history_fixture
from pipeline.ranking.store import read_member_commit_activity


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
        # Ranking counts a pull request's commits only once it was merged.
        db.execute("""INSERT INTO horizon_gt_features.gitea_pull_requests
            (organization,repository,number,title,body,author_login,state,merged,created_at,base_branch,html_url,retrieved_at)
            VALUES (%s,%s,1,'t','','a','closed',false,now(),'main','u',now())""", (org, repo))

        def counted():
            rows = read_member_commit_activity(db, [(org, repo)], datetime.now(timezone.utc) + timedelta(days=1))
            return {row.commit_sha for row in rows if row.authentik_user_pk == "t26-author"}

        assert counted() == {current}
        db.execute("""UPDATE horizon_gt_features.gitea_pull_requests SET merged=true,merged_at=now()
            WHERE organization=%s AND repository=%s""", (org, repo))
        assert counted() == {current, old}
        db.execute("DELETE FROM horizon_gt_features.gitea_pull_requests WHERE organization=%s", (org,))
        counts = db.execute("SELECT persisted_counts FROM horizon_gt_features.pipeline_runs WHERE run_id=%s", (run_id,)).fetchone()[0]
        actual_commits = db.execute("SELECT count(*) FROM horizon_gt_features.git_commits WHERE last_seen_run_id=%s", (run_id,)).fetchone()[0]
        actual_coauthors = db.execute("""SELECT count(*) FROM horizon_gt_features.git_commit_coauthors c
            JOIN horizon_gt_features.git_commits g USING(organization,repository,commit_sha) WHERE g.last_seen_run_id=%s""", (run_id,)).fetchone()[0]
        assert counts["git_commits"] == actual_commits
        assert counts["git_commit_coauthors"] == actual_coauthors
        db.execute("DELETE FROM horizon_gt_features.pr_linked_commit_messages WHERE organization=%s AND repository=%s", (org, repo))


@pytest.mark.skipif(not os.environ.get("HORIZON_TEST_DATABASE_URL"), reason="requires local Postgres 16")
def test_history_writer_rolls_back_invalid_coauthor_resolution():
    from psycopg.errors import CheckViolation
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
    invalid = ResolvedCoauthor("C", "c@example.test", None, "guessed")
    row = ResolvedCommit(commit, None, "unmatched", (invalid,))
    with pytest.raises(CheckViolation):
        store.write_git_commit_history(run_id, org, repo, [row])
    with connect(url) as db:
        assert db.execute("SELECT count(*) FROM horizon_gt_features.git_commits WHERE organization=%s AND repository=%s", (org,repo)).fetchone()[0] == 0


@pytest.mark.skipif(not os.environ.get("HORIZON_TEST_DATABASE_URL"), reason="requires local Postgres 16")
def test_same_sha_coauthor_replacement_removal_and_first_seen_stability():
    from datetime import datetime, timezone
    from pipeline.assets.commit_history import ResolvedCoauthor, ResolvedCommit
    from pipeline.commit_log_parser import GitCommit
    from pipeline.storage import PostgresResource

    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    fixture = run_t26_history_fixture(url, persistent_instance=False)
    org, repo, sha = fixture["organization"], fixture["repository"], fixture["current_sha"]
    store = PostgresResource(database_url=url)
    run_id = str(uuid4())
    with connect(url) as db:
        raw = db.execute("""SELECT commit_sha,parent_shas,author_name,author_email,authored_at,
            committer_name,committer_email,committed_at,subject,files_changed,lines_added,lines_deleted,
            eligible_lines_added,eligible_lines_deleted,authentik_user_pk,identity_resolution,first_seen_run_id
            FROM horizon_gt_features.git_commits WHERE organization=%s AND repository=%s AND commit_sha=%s""",
            (org,repo,sha)).fetchone()
        assert raw
        db.execute("""INSERT INTO horizon_gt_features.pipeline_runs
            (run_id,status,organization,repository,default_branch,source_commit_sha,source_retrieved_at,
             files_tracked,files_captured,files_skipped_binary,files_empty,files_failed,roster_source,roster_retrieved_at)
            VALUES (%s,'incomplete',%s,%s,'main',%s,now(),1,1,0,0,0,'fixture',now())""",
            (run_id,org,repo,sha))
        isolated_org = org + "-isolated"
        db.execute("""INSERT INTO horizon_gt_features.git_commits
            (organization,repository,commit_sha,parent_shas,author_name,author_email,authentik_user_pk,
             identity_resolution,authored_at,committer_name,committer_email,committed_at,subject,
             files_changed,lines_added,lines_deleted,eligible_lines_added,eligible_lines_deleted,
             on_default_branch,first_seen_run_id,last_seen_run_id)
            VALUES (%s,'other-repo',%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,true,%s,%s)""",
            (isolated_org,"e"*40,raw[1],raw[2],raw[3],raw[14],raw[15],raw[4],raw[5],raw[6],
             raw[7],raw[8],raw[9],raw[10],raw[11],raw[12],raw[13],fixture["first_run_id"],fixture["first_run_id"]))
    commit = GitCommit(*raw[:14], ())
    replacement = ResolvedCoauthor("Replacement Coauthor", "replacement@example.test", None, "unmatched")
    row = ResolvedCommit(commit, raw[14], raw[15], (replacement,))
    assert store.write_git_commit_history(run_id, org, repo, [row]) == {"git_commits": 1, "git_commit_coauthors": 1}
    assert store.write_git_commit_history(run_id, org, repo, [row]) == {"git_commits": 1, "git_commit_coauthors": 1}
    with connect(url) as db:
        assert db.execute("SELECT count(*) FROM horizon_gt_features.git_commit_coauthors WHERE organization=%s AND repository=%s AND commit_sha=%s", (org,repo,sha)).fetchone()[0] == 1
        assert db.execute("SELECT coauthor_email FROM horizon_gt_features.git_commit_coauthors WHERE organization=%s AND repository=%s AND commit_sha=%s", (org,repo,sha)).fetchone()[0] == "replacement@example.test"
    row_without_coauthors = ResolvedCommit(commit, raw[14], raw[15], ())
    assert store.write_git_commit_history(run_id, org, repo, [row_without_coauthors]) == {"git_commits": 1, "git_commit_coauthors": 0}
    assert store.write_git_commit_history(run_id, org, repo, [row_without_coauthors]) == {"git_commits": 1, "git_commit_coauthors": 0}
    with connect(url) as db:
        current = db.execute("SELECT first_seen_run_id,last_seen_run_id FROM horizon_gt_features.git_commits WHERE organization=%s AND repository=%s AND commit_sha=%s", (org,repo,sha)).fetchone()
        assert current == (raw[16], run_id)
        assert db.execute("SELECT count(*) FROM horizon_gt_features.git_commit_coauthors WHERE organization=%s AND repository=%s AND commit_sha=%s", (org,repo,sha)).fetchone()[0] == 0
        assert db.execute("SELECT on_default_branch FROM horizon_gt_features.git_commits WHERE organization=%s AND repository='other-repo' AND commit_sha=%s", (isolated_org,"e"*40)).fetchone()[0] is True


@pytest.mark.skipif(not os.environ.get("HORIZON_TEST_DATABASE_URL"), reason="requires local Postgres 16")
def test_missing_persisted_coauthor_prevents_manifest_completion():
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    fixture = run_t26_history_fixture(url, persistent_instance=False)
    run_id = fixture["second_run_id"]
    from pipeline.storage import PostgresResource
    store = PostgresResource(database_url=url)
    with connect(url) as db:
        counts = db.execute("SELECT persisted_counts FROM horizon_gt_features.pipeline_runs WHERE run_id=%s", (run_id,)).fetchone()[0]
        assert counts["git_commit_coauthors"] > 0
        db.execute("UPDATE horizon_gt_features.pipeline_runs SET status='incomplete',completed_at=NULL WHERE run_id=%s", (run_id,))
        db.execute("""DELETE FROM horizon_gt_features.git_commit_coauthors c USING horizon_gt_features.git_commits g
            WHERE c.organization=g.organization AND c.repository=g.repository AND c.commit_sha=g.commit_sha
              AND g.last_seen_run_id=%s""", (run_id,))
    with pytest.raises(RuntimeError, match="history persisted counts"):
        store.complete_pipeline_run(run_id, counts)
    with connect(url) as db:
        assert db.execute("SELECT status FROM horizon_gt_features.pipeline_runs WHERE run_id=%s", (run_id,)).fetchone()[0] == "incomplete"
