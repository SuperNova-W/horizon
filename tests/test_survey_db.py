"""T3.4 transactional survey source proof regressions on the registered local database."""

import os
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from threading import Event
from uuid import uuid4

import psycopg
import pytest

from pipeline.source_fetches import lock_source_fetch_scope, record_complete_source_fetch
from pipeline.storage import PostgresResource
from pipeline.assets.survey import SurveyExport, persist_survey_responses, survey_responses
from pipeline.assets.project_sources import ProjectSourcesConfig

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


@pytest.mark.parametrize("old_is_empty", [True, False])
def test_overlapping_asset_fetch_uses_start_watermark_and_rejects_stale_result(old_is_empty):
    """Exercise real fetch/persist asset functions across a delayed HTTP response."""
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    postgres = PostgresResource(database_url=url)
    postgres.ensure_schema()
    old_started, new_started, release_old = Event(), Event(), Event()
    round_id = f"overlap-{uuid4()}"
    season_year = 2098 if old_is_empty else 2099

    class Context:
        def __init__(self, run_id):
            self.run_id = run_id
        def add_output_metadata(self, _metadata):
            pass

    def payload(status):
        return {"surveyVersion": "2026-11-v1", "rounds": [{
            "roundId": round_id, "month": f"{season_year}-11", "opensAt": f"{season_year}-11-01T00:00:00Z",
            "closesAt": f"{season_year}-12-01T00:00:00Z", "status": status}], "responses": []}

    class SlowPortal:
        def get_survey_responses(self, season_type, season_year):
            old_started.set()
            assert release_old.wait(10)
            return {"surveyVersion": "2026-11-v1", "rounds": [] if old_is_empty else payload("open")["rounds"], "responses": []}

    class FastPortal:
        def get_survey_responses(self, season_type, season_year):
            new_started.set()
            return payload("closed")

    slow_context = Context(str(uuid4()))
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(survey_responses.op.compute_fn.decorated_fn, slow_context,
                              ProjectSourcesConfig(season_type="SPRING", season_year=season_year), SlowPortal())
        assert old_started.wait(10)
        newer_run_id = str(uuid4())
        newer_context = Context(newer_run_id)
        newer = survey_responses.op.compute_fn.decorated_fn(
            newer_context, ProjectSourcesConfig(season_type="SPRING", season_year=season_year), FastPortal())
        assert new_started.is_set()
        persist_survey_responses.op.compute_fn.decorated_fn(newer_context, "horizon_gt_features", newer, postgres)
        release_old.set()
        older = pending.result(timeout=10)
        assert older.retrieved_at < newer.retrieved_at
        with pytest.raises(ValueError, match="Stale optional-source retrieval cannot replace newer completed data"):
            persist_survey_responses.op.compute_fn.decorated_fn(slow_context, "horizon_gt_features", older, postgres)

    with psycopg.connect(url) as connection:
        status, latest_run = connection.execute(
            "SELECT status,last_seen_fetch_run_id FROM horizon_gt_features.survey_rounds WHERE round_id=%s",
            (round_id,),
        ).fetchone()
        assert status == "closed"
        assert latest_run == newer_run_id
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.source_fetch_runs WHERE dagster_run_id=%s AND source_key='survey'", (slow_context.run_id,)).fetchone()[0] == 0
