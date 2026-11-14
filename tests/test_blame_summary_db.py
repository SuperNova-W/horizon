from __future__ import annotations

import ipaddress
import os
from datetime import datetime, timezone
from urllib.parse import urlparse
from uuid import uuid4

from dagster import DagsterInstance
import pytest
from psycopg import connect

from pipeline.blame_parser import BlameRecord
from pipeline.blame_summary import summarize_blame
from pipeline.backfill import backfill_blame_commit_summary
from pipeline.identity import IdentityCluster
from pipeline.fixture_t25 import run_t25_blame_fixture
from pipeline.storage import PostgresResource
from t25_fixture_runner import run_t25_fixture


def _url():
    value = os.getenv("HORIZON_TEST_DATABASE_URL")
    if not value:
        pytest.skip("HORIZON_TEST_DATABASE_URL is not set")
    if not ipaddress.ip_address(urlparse(value).hostname or "").is_loopback:
        pytest.fail("T2.5 DB tests require a loopback Postgres database")
    return value


def _record(org, repo):
    return BlameRecord(org, repo, "src/app.py", 1, "a" * 40, "fixture", None, 1,
        "Fixture Author", "author@example.test", 1_700_000_000, "+0000", "Fixture Author",
        "author@example.test", 1_700_000_000, "+0000", "src/app.py", None, None, False)


def _identity():
    return IdentityCluster("Fixture Author", "author@example.test", "fixture-pk", "directory_email", 1,
        ("git_blame",), 1, 0, "fixture", datetime(2026, 1, 1, tzinfo=timezone.utc))


def _new_run(connection, org, repo, run_id):
    connection.execute("""INSERT INTO horizon_gt_features.pipeline_runs (
        run_id,status,organization,repository,default_branch,source_commit_sha,source_retrieved_at,
        files_tracked,files_captured,files_skipped_binary,files_empty,files_failed,roster_source,
        roster_retrieved_at,started_at,completed_at,persisted_counts)
        VALUES (%s,'incomplete',%s,%s,'main',%s,now(),1,1,0,0,0,'fixture',now(),now(),NULL,'{}')""",
        (run_id, org, repo, run_id))


def _cleanup_fixture_runs(connection):
    connection.execute("""
        DELETE FROM horizon_gt_features.blame_commit_summary
        WHERE run_id IN (SELECT run_id FROM horizon_gt_features.pipeline_runs WHERE organization LIKE 'fixture-%')
    """)
    connection.execute("""
        DELETE FROM horizon_gt_features.pr_linked_commit_messages
        WHERE dagster_run_id IN (SELECT run_id FROM horizon_gt_features.pipeline_runs WHERE organization LIKE 'fixture-%')
    """)
    connection.execute("""
        DELETE FROM horizon_gt_features.blame_commit_summary
        WHERE run_id IN (SELECT run_id FROM horizon_gt_features.pipeline_runs WHERE organization LIKE 'fixture-%')
    """)
    connection.execute("""
        DELETE FROM horizon_gt_features.blame_records
        WHERE run_id IN (SELECT run_id FROM horizon_gt_features.pipeline_runs WHERE organization LIKE 'fixture-%')
    """)
    connection.execute("""
        DELETE FROM horizon_gt_features.git_identity_mapping
        WHERE run_id IN (SELECT run_id FROM horizon_gt_features.pipeline_runs WHERE organization LIKE 'fixture-%')
    """)
    connection.execute("DELETE FROM horizon_gt_features.pipeline_runs WHERE organization LIKE 'fixture-%'")


def test_retention_keeps_latest_summary_and_never_prunes_unindexed_run():
    url = _url()
    store = PostgresResource(database_url=url)
    store.ensure_schema()
    store.ensure_schema()
    with connect(url) as connection:
        _cleanup_fixture_runs(connection)
    org, repo = f"fixture-{uuid4().hex[:8]}", "repo"
    first, second, no_summary, third, incomplete, other_run = (str(uuid4()) for _ in range(6))
    with connect(url) as connection:
        for run_id in (first, second):
            _new_run(connection, org, repo, run_id)
    for run_id in (first, second):
        record = _record(org, repo)
        store.write_blame_records(run_id, [record], [_identity()])
        store.write_blame_commit_summary(run_id, summarize_blame([record], [_identity()]))
        with connect(url) as connection:
            connection.execute("UPDATE horizon_gt_features.pipeline_runs SET status='complete',completed_at=now() WHERE run_id=%s", (run_id,))
        if run_id == first:
            store.ensure_schema()
            with connect(url) as connection:
                assert connection.execute("SELECT count(*) FROM horizon_gt_features.blame_records WHERE run_id=%s", (first,)).fetchone()[0] == 1
    with connect(url) as connection:
        connection.execute("UPDATE horizon_gt_features.pipeline_runs SET completed_at=now() - interval '1 second' WHERE run_id=%s", (first,))
        connection.execute("UPDATE horizon_gt_features.pipeline_runs SET completed_at=now() + interval '1 second' WHERE run_id=%s", (second,))
    assert store.prune_blame_lines(second, 1) == 1
    with connect(url) as connection:
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.blame_records WHERE run_id=%s", (first,)).fetchone()[0] == 0
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.blame_records WHERE run_id=%s", (second,)).fetchone()[0] == 1
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.blame_commit_summary WHERE run_id IN (%s,%s)", (first, second)).fetchone()[0] == 2
        _new_run(connection, org, repo, incomplete)
    incomplete_record = _record(org, repo)
    store.write_blame_records(incomplete, [incomplete_record], [_identity()])
    store.write_blame_commit_summary(incomplete, summarize_blame([incomplete_record], [_identity()]))
    with connect(url) as connection:
        _new_run(connection, org, repo, third)
    third_record = _record(org, repo)
    store.write_blame_records(third, [third_record], [_identity()])
    store.write_blame_commit_summary(third, summarize_blame([third_record], [_identity()]))
    with connect(url) as connection:
        connection.execute("UPDATE horizon_gt_features.pipeline_runs SET status='complete',completed_at=now() + interval '2 seconds' WHERE run_id=%s", (third,))
        _new_run(connection, org, "other-repo", other_run)
    other_record = _record(org, "other-repo")
    store.write_blame_records(other_run, [other_record], [_identity()])
    store.write_blame_commit_summary(other_run, summarize_blame([other_record], [_identity()]))
    with connect(url) as connection:
        connection.execute("UPDATE horizon_gt_features.pipeline_runs SET status='complete',completed_at=now() + interval '2 seconds' WHERE run_id=%s", (other_run,))
    assert store.prune_blame_lines(third, 2) == 0
    assert store.prune_blame_lines(third, 1) == 1
    with connect(url) as connection:
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.blame_records WHERE run_id=%s", (incomplete,)).fetchone()[0] == 1
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.blame_records WHERE run_id=%s", (third,)).fetchone()[0] == 1
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.blame_records WHERE run_id=%s", (other_run,)).fetchone()[0] == 1
        _new_run(connection, org, repo, no_summary)
    store.write_blame_records(no_summary, [_record(org, repo)], [_identity()])
    with connect(url) as connection:
        connection.execute("UPDATE horizon_gt_features.pipeline_runs SET status='incomplete',completed_at=NULL WHERE run_id=%s", (no_summary,))
    assert store.prune_blame_lines(no_summary, 1) == 0
    with connect(url) as connection:
        connection.execute("UPDATE horizon_gt_features.pipeline_runs SET status='complete',completed_at=now() + interval '2 seconds' WHERE run_id=%s", (no_summary,))
    assert store.prune_blame_lines(no_summary, 1) == 0
    with connect(url) as connection:
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.blame_records WHERE run_id=%s", (no_summary,)).fetchone()[0] == 1
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.blame_records WHERE run_id=%s", (second,)).fetchone()[0] == 0
    store.write_identity_clusters(no_summary, [_identity()])
    assert store.backfill_blame_commit_summaries(run_ids=[no_summary]) == 1
    assert store.backfill_blame_commit_summaries(run_ids=[no_summary]) == 0


def test_backfill_dagster_job_is_idempotent_and_leaves_complete_manifest():
    url = _url()
    store = PostgresResource(database_url=url)
    store.ensure_schema()
    with connect(url) as connection:
        _cleanup_fixture_runs(connection)
    org, repo, run_id = f"fixture-{uuid4().hex[:8]}", "repo", str(uuid4())
    with connect(url) as connection:
        _new_run(connection, org, repo, run_id)
    store.write_blame_records(run_id, [_record(org, repo)], [_identity()])
    store.write_identity_clusters(run_id, [_identity()])
    with connect(url) as connection:
        connection.execute("UPDATE horizon_gt_features.pipeline_runs SET status='complete',completed_at=now() WHERE run_id=%s", (run_id,))
    first = backfill_blame_commit_summary.execute_in_process(resources={"postgres": store}, instance=DagsterInstance.ephemeral())
    second = backfill_blame_commit_summary.execute_in_process(resources={"postgres": store}, instance=DagsterInstance.ephemeral())
    assert first.success and second.success
    assert first.output_for_node("backfill_blame_commit_summaries_op") == 1
    assert second.output_for_node("backfill_blame_commit_summaries_op") == 0
    with connect(url) as connection:
        row = connection.execute("SELECT status, persisted_counts FROM horizon_gt_features.pipeline_runs WHERE run_id=%s", (run_id,)).fetchone()
        assert row[0] == "complete"
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.blame_commit_summary WHERE run_id=%s", (run_id,)).fetchone()[0] == 1


def test_full_fixture_blame_job_completes_with_summary_and_prunes_line_rows():
    url = _url()
    with connect(url) as connection:
        _cleanup_fixture_runs(connection)
    result, org, repo = run_t25_blame_fixture(url)
    assert result.success
    asset_checks = {
        event.asset_check_evaluation_data.check_name: event.asset_check_evaluation_data.passed
        for event in result.all_events
        if event.event_type_value == "ASSET_CHECK_EVALUATION"
    }
    assert asset_checks.get("summary_matches_blame") is True
    run_id = result.run_id
    with connect(url) as connection:
        row = connection.execute("""
            SELECT status, persisted_counts->>'blame_commit_summary'
            FROM horizon_gt_features.pipeline_runs WHERE run_id=%s
        """, (run_id,)).fetchone()
        assert row == ("complete", "1")
        assert connection.execute("SELECT sum(line_count) FROM horizon_gt_features.blame_commit_summary WHERE run_id=%s", (run_id,)).fetchone()[0] == 1
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.blame_records WHERE run_id=%s", (run_id,)).fetchone()[0] == 1
        assert connection.execute("SELECT organization, repository FROM horizon_gt_features.pipeline_runs WHERE run_id=%s", (run_id,)).fetchone() == (org, repo)


def test_corrupted_persisted_summary_fails_blocking_gate_before_completion():
    url = _url()
    result, _org, _repo = run_t25_fixture(url, corrupt_summary=True)
    assert not result.success
    checks = result.get_asset_check_evaluations()
    assert checks and all(not check.passed for check in checks)
    with connect(url) as connection:
        status = connection.execute("SELECT status FROM horizon_gt_features.pipeline_runs WHERE run_id=%s", (result.run_id,)).fetchone()[0]
        assert status == "incomplete"


def test_schema_rejects_incompatible_legacy_constraint_without_dropping_it():
    url = _url()
    store = PostgresResource(database_url=url)
    store.ensure_schema()
    with connect(url) as connection:
        connection.execute("ALTER TABLE horizon_gt_features.pipeline_runs ADD CONSTRAINT t2_test_legacy_status CHECK (status <> 'failed') NOT VALID")
    try:
        with pytest.raises(Exception, match="migration required"):
            store.ensure_schema()
        with connect(url) as connection:
            assert connection.execute("SELECT 1 FROM pg_constraint WHERE conname='t2_test_legacy_status'").fetchone()
    finally:
        with connect(url) as connection:
            connection.execute("ALTER TABLE horizon_gt_features.pipeline_runs DROP CONSTRAINT IF EXISTS t2_test_legacy_status")


def test_schema_rejects_malformed_constraint_even_with_expected_name_and_literals():
    url = _url()
    store = PostgresResource(database_url=url)
    store.ensure_schema()
    with connect(url) as connection:
        connection.execute("ALTER TABLE horizon_gt_features.pipeline_runs DROP CONSTRAINT pipeline_runs_status_allowed_check")
        connection.execute("""
            ALTER TABLE horizon_gt_features.pipeline_runs
            ADD CONSTRAINT pipeline_runs_status_allowed_check
            CHECK (status <> 'incomplete' AND status <> 'complete') NOT VALID
        """)
    try:
        with pytest.raises(Exception, match="status constraint.*migration required"):
            store.ensure_schema()
        with connect(url) as connection:
            definition = connection.execute("""
                SELECT pg_get_constraintdef(oid) FROM pg_constraint
                WHERE conrelid='horizon_gt_features.pipeline_runs'::regclass
                  AND conname='pipeline_runs_status_allowed_check'
            """).fetchone()
            assert "<> 'incomplete'" in definition[0] and "<> 'complete'" in definition[0]
    finally:
        with connect(url) as connection:
            connection.execute("ALTER TABLE horizon_gt_features.pipeline_runs DROP CONSTRAINT IF EXISTS pipeline_runs_status_allowed_check")
        store.ensure_schema()


def test_schema_preserves_parentheses_when_recognizing_completion_check():
    url = _url()
    store = PostgresResource(database_url=url)
    store.ensure_schema()
    seed_run_id = str(uuid4())
    with connect(url) as connection:
        original = connection.execute(
            "SELECT run_id, status, completed_at FROM horizon_gt_features.pipeline_runs"
        ).fetchall()
        if not original:
            _new_run(connection, "fixture-constraint-guard", "repo", seed_run_id)
            original = connection.execute(
                "SELECT run_id, status, completed_at FROM horizon_gt_features.pipeline_runs"
            ).fetchall()
        before = len(original)
        connection.execute("""
            UPDATE horizon_gt_features.pipeline_runs
            SET status='complete', completed_at=coalesce(completed_at, now())
        """)
        connection.execute("ALTER TABLE horizon_gt_features.pipeline_runs DROP CONSTRAINT pipeline_runs_completion_check")
        connection.execute("""
            ALTER TABLE horizon_gt_features.pipeline_runs
            ADD CONSTRAINT pipeline_runs_completion_check
            CHECK (((status='incomplete' AND completed_at IS NULL) OR status='complete')
                   AND completed_at IS NOT NULL)
        """)
    try:
        with pytest.raises(Exception, match="completion constraint.*migration required"):
            store.ensure_schema()
        with connect(url) as connection:
            after = connection.execute("SELECT count(*) FROM horizon_gt_features.pipeline_runs").fetchone()[0]
            definition, validated = connection.execute("""
                SELECT pg_get_constraintdef(oid), convalidated FROM pg_constraint
                WHERE conrelid='horizon_gt_features.pipeline_runs'::regclass
                  AND conname='pipeline_runs_completion_check'
            """).fetchone()
            assert after == before
            assert validated is True
            assert definition == "CHECK (((((status = 'incomplete'::text) AND (completed_at IS NULL)) OR (status = 'complete'::text)) AND (completed_at IS NOT NULL)))"
    finally:
        with connect(url) as connection:
            connection.execute("ALTER TABLE horizon_gt_features.pipeline_runs DROP CONSTRAINT IF EXISTS pipeline_runs_completion_check")
            if seed_run_id not in {row[0] for row in original if row}:
                for run_id, status, completed_at in original:
                    connection.execute(
                        "UPDATE horizon_gt_features.pipeline_runs SET status=%s, completed_at=%s WHERE run_id=%s",
                        (status, completed_at, run_id),
                    )
            else:
                connection.execute("DELETE FROM horizon_gt_features.pipeline_runs WHERE run_id=%s", (seed_run_id,))
        store.ensure_schema()
