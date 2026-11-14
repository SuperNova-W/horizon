from __future__ import annotations

import ipaddress
import os
from datetime import datetime, timezone
from urllib.parse import urlparse
from uuid import uuid4

import pytest
from psycopg import connect

from pipeline.blame_parser import BlameRecord
from pipeline.blame_summary import summarize_blame
from pipeline.identity import IdentityCluster
from pipeline.storage import PostgresResource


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


def test_retention_keeps_latest_summary_and_never_prunes_unindexed_run():
    url = _url()
    store = PostgresResource(database_url=url)
    store.ensure_schema()
    store.ensure_schema()
    org, repo = f"fixture-{uuid4().hex[:8]}", "repo"
    first, second, no_summary = (str(uuid4()) for _ in range(3))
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
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.blame_records WHERE run_id=%s", (second,)).fetchone()[0] == 1
    store.write_identity_clusters(no_summary, [_identity()])
    assert store.backfill_blame_commit_summaries(run_ids=[no_summary]) == 1
    assert store.backfill_blame_commit_summaries(run_ids=[no_summary]) == 0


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
