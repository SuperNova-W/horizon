"""Optional empty exports need real fetch proof, not fabricated data rows."""

import os
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import psycopg
import pytest

from pipeline.source_fetches import (latest_complete_source_fetch, lock_source_fetch_scope,
                                     record_complete_source_fetch)
from pipeline.storage import PostgresResource

pytestmark = pytest.mark.skipif(not os.environ.get("HORIZON_TEST_DATABASE_URL"), reason="requires local Postgres")


def scope(source_key="sows", year=2026):
    return {"dagster_run_id": str(uuid4()), "source_key": source_key,
            "season_type": "FALL", "season_year": year,
            "retrieved_at": datetime.now(timezone.utc)}


def test_empty_exports_have_separate_complete_provenance_and_retry_is_immutable():
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    PostgresResource(database_url=url).ensure_schema()
    args = scope()
    counts = {"sow_documents": 0}
    with psycopg.connect(url) as connection:
        first = record_complete_source_fetch(connection, **args, expected_counts=counts, actual_counts=counts)
        again = record_complete_source_fetch(connection, **args, expected_counts=counts, actual_counts=counts)
        assert first == again and first.row_counts == counts
        survey = record_complete_source_fetch(connection, **{**args, "source_key": "survey"},
            expected_counts={"survey_rounds": 0, "survey_answers": 0},
            actual_counts={"survey_rounds": 0, "survey_answers": 0}, source_version="fixture-v1")
        assert survey.source_version == "fixture-v1"
        assert latest_complete_source_fetch(connection, "sows", "FALL", args["season_year"]) == first
        assert latest_complete_source_fetch(connection, "survey", "FALL", 2026) == survey
        assert latest_complete_source_fetch(connection, "sows", "SPRING", 2026) is None
        assert latest_complete_source_fetch(connection, "sows", "FALL", 2099) is None
    with psycopg.connect(url) as connection, pytest.raises(ValueError, match="immutable"):
        record_complete_source_fetch(connection, **args,
            expected_counts={"sow_documents": 1}, actual_counts={"sow_documents": 1})
    with psycopg.connect(url) as connection:
        assert latest_complete_source_fetch(connection, "sows", "FALL", args["season_year"]) == first


def test_count_mismatch_rolls_back_source_writes_and_creates_no_fetch_proof():
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    PostgresResource(database_url=url).ensure_schema()
    args = scope()
    with psycopg.connect(url) as connection:
        connection.execute("CREATE TABLE IF NOT EXISTS horizon_gt_features.source_fetch_rollback_fixture (run_id text)")
    with pytest.raises(ValueError, match="persisted counts"):
        with psycopg.connect(url) as connection:
            connection.execute("INSERT INTO horizon_gt_features.source_fetch_rollback_fixture VALUES (%s)", (args["dagster_run_id"],))
            actual = connection.execute("SELECT count(*) FROM horizon_gt_features.source_fetch_rollback_fixture WHERE run_id=%s", (args["dagster_run_id"],)).fetchone()[0]
            record_complete_source_fetch(connection, **args,
                expected_counts={"sow_documents": 2}, actual_counts={"sow_documents": actual})
    with psycopg.connect(url) as connection:
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.source_fetch_rollback_fixture WHERE run_id=%s", (args["dagster_run_id"],)).fetchone()[0] == 0
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.source_fetch_runs WHERE dagster_run_id=%s", (args["dagster_run_id"],)).fetchone()[0] == 0


def test_source_count_shape_and_timezone_are_validated_before_writes():
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    PostgresResource(database_url=url).ensure_schema()
    args = scope()
    with psycopg.connect(url) as connection:
        for counts in ({}, {"sow_documents": True}, {"sow_documents": -1}, {"survey_answers": 0}):
            with pytest.raises(ValueError):
                record_complete_source_fetch(connection, **args, expected_counts=counts, actual_counts=counts)
        with pytest.raises(ValueError, match="timezone-aware"):
            record_complete_source_fetch(connection, **{**args, "retrieved_at": datetime(2026, 11, 14)},
                expected_counts={"sow_documents": 0}, actual_counts={"sow_documents": 0})
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.source_fetch_runs WHERE dagster_run_id=%s", (args["dagster_run_id"],)).fetchone()[0] == 0


def test_scope_validation_does_not_touch_connection():
    class NoConnection:
        def execute(self, *_args):
            raise AssertionError("validation must happen before SQL")

    with pytest.raises(ValueError):
        lock_source_fetch_scope(NoConnection(), source_key="unknown", season_type="FALL",
                                season_year=2026, retrieved_at=datetime.now(timezone.utc),
                                dagster_run_id="run")
    with pytest.raises(ValueError, match="timezone-aware"):
        lock_source_fetch_scope(NoConnection(), source_key="sows", season_type="FALL",
                                season_year=2026, retrieved_at=datetime(2026, 11, 14),
                                dagster_run_id="run")


def test_scope_lock_rejects_out_of_order_first_fetch_and_allows_newer_scope():
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    PostgresResource(database_url=url).ensure_schema()
    year = 2115
    base = datetime(year, 11, 14, tzinfo=timezone.utc)
    newer = {"dagster_run_id": str(uuid4()), "source_key": "sows", "season_type": "FALL",
             "season_year": year, "retrieved_at": base.replace(day=15)}
    older = {**newer, "dagster_run_id": str(uuid4()), "retrieved_at": base}
    counts = {"sow_documents": 0}
    with psycopg.connect(url) as connection:
        assert lock_source_fetch_scope(connection, **newer) is None
        record_complete_source_fetch(connection, **newer, expected_counts=counts, actual_counts=counts)
    with psycopg.connect(url) as connection, pytest.raises(ValueError, match="Stale"):
        lock_source_fetch_scope(connection, **older)
    with psycopg.connect(url) as connection:
        assert latest_complete_source_fetch(connection, "sows", "FALL", year).dagster_run_id == newer["dagster_run_id"]
        # The same completed fetch is a read-only retry, and other seasons have
        # independent serialization scopes.
        replay = {**newer, "retrieved_at": newer["retrieved_at"] + timedelta(minutes=5)}
        proof = lock_source_fetch_scope(connection, **replay)
        assert proof.dagster_run_id == newer["dagster_run_id"]
        assert proof.retrieved_at == newer["retrieved_at"]
        assert lock_source_fetch_scope(connection, **{**older, "season_year": 2027}) is None
