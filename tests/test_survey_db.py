"""T3.4 transactional survey source proof regressions on the registered local database."""

import os
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import psycopg
import pytest

from pipeline.source_fetches import lock_source_fetch_scope, record_complete_source_fetch
from pipeline.storage import PostgresResource

pytestmark = pytest.mark.skipif(not os.environ.get("HORIZON_TEST_DATABASE_URL"), reason="requires local Postgres")


def _scope(run_id=None):
    return {"dagster_run_id": run_id or str(uuid4()), "source_key": "survey", "season_type": "FALL",
            "season_year": 2026, "retrieved_at": datetime.now(timezone.utc)}


def _round(connection, round_id, run_id, retrieved_at):
    connection.execute("""INSERT INTO horizon_gt_features.survey_rounds
        (round_id,season_type,season_year,month,opens_at,closes_at,status,retrieved_at,last_seen_fetch_run_id)
        VALUES (%s,'FALL',2026,'2026-11',%s,%s,'closed',%s,%s)""",
        (round_id, retrieved_at, retrieved_at.replace(year=retrieved_at.year + 1), retrieved_at, run_id))


def test_successful_empty_export_records_zero_counts_and_current_marker():
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    PostgresResource(database_url=url).ensure_schema()
    args = _scope()
    with psycopg.connect(url) as connection:
        assert lock_source_fetch_scope(connection, **args) is None
        actual = {
            "survey_rounds": connection.execute("SELECT count(*) FROM horizon_gt_features.survey_rounds WHERE last_seen_fetch_run_id=%s", (args["dagster_run_id"],)).fetchone()[0],
            "survey_answers": connection.execute("SELECT count(*) FROM horizon_gt_features.survey_answers WHERE last_seen_fetch_run_id=%s", (args["dagster_run_id"],)).fetchone()[0],
        }
        proof = record_complete_source_fetch(connection, **args,
            expected_counts={"survey_rounds": 0, "survey_answers": 0}, actual_counts=actual, source_version="empty-fixture")
    assert proof.row_counts == {"survey_rounds": 0, "survey_answers": 0}


def test_invalid_count_reconciliation_rolls_back_rows_and_success_proof():
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    PostgresResource(database_url=url).ensure_schema()
    args = _scope()
    round_id = f"rollback-{uuid4()}"
    with pytest.raises(ValueError, match="persisted counts"):
        with psycopg.connect(url) as connection:
            lock_source_fetch_scope(connection, **args)
            _round(connection, round_id, args["dagster_run_id"], args["retrieved_at"])
            actual = {"survey_rounds": 1, "survey_answers": 0}
            record_complete_source_fetch(connection, **args,
                expected_counts={"survey_rounds": 2, "survey_answers": 0}, actual_counts=actual)
    with psycopg.connect(url) as connection:
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.survey_rounds WHERE round_id=%s", (round_id,)).fetchone()[0] == 0
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.source_fetch_runs WHERE dagster_run_id=%s AND source_key='survey'", (args["dagster_run_id"],)).fetchone()[0] == 0


def test_empty_a_nonempty_b_replay_a_does_not_rewind_current_survey_rows():
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    PostgresResource(database_url=url).ensure_schema()
    a = _scope()
    b = {**_scope(), "retrieved_at": a["retrieved_at"] + timedelta(seconds=1)}
    round_id = f"current-{uuid4()}"
    with psycopg.connect(url) as connection:
        assert lock_source_fetch_scope(connection, **a) is None
        record_complete_source_fetch(connection, **a,
            expected_counts={"survey_rounds": 0, "survey_answers": 0},
            actual_counts={"survey_rounds": 0, "survey_answers": 0})
    with psycopg.connect(url) as connection:
        assert lock_source_fetch_scope(connection, **b) is None
        _round(connection, round_id, b["dagster_run_id"], b["retrieved_at"])
        record_complete_source_fetch(connection, **b,
            expected_counts={"survey_rounds": 1, "survey_answers": 0},
            actual_counts={"survey_rounds": 1, "survey_answers": 0})
    with psycopg.connect(url) as connection:
        prior = lock_source_fetch_scope(connection, **a)
        assert prior and prior.dagster_run_id == a["dagster_run_id"]
        assert connection.execute("SELECT last_seen_fetch_run_id FROM horizon_gt_features.survey_rounds WHERE round_id=%s", (round_id,)).fetchone()[0] == b["dagster_run_id"]
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.survey_rounds WHERE last_seen_fetch_run_id=%s", (b["dagster_run_id"],)).fetchone()[0] == 1
