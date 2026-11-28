"""End to end: Michael's T4 pipeline publishes, and the Horizon API serves it.

Runs the worked example through scoring, explanations and publication, then
reads it back through the FastAPI app as the read-only ``anon`` role.
"""

import sys
from pathlib import Path

import psycopg
import pytest

from pipeline.assets.ranking_explanations import explain_run
from pipeline.assets.ranking_publish import _publish
from pipeline.assets.ranking_scores import _score_run

from ranking_db import SCHEMA, FakeContext, needs_postgres, seed_worked_example

pytest.importorskip("fastapi")
pytestmark = needs_postgres
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "server"))


@pytest.fixture
def published(ranking_postgres):
    run = seed_worked_example(ranking_postgres, dagster_run_id="dagster-api")
    _score_run(FakeContext(), run, ranking_postgres)
    explain_run(FakeContext(), run, ranking_postgres, None, "none")
    assert _publish(FakeContext(), run, ranking_postgres) == 4
    url = ranking_postgres.database_url
    with psycopg.connect(url, autocommit=True) as connection:
        connection.execute("""DO $$ BEGIN
            IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'anon') THEN CREATE ROLE anon NOLOGIN; END IF;
            END $$""")
        connection.execute(SCHEMA.read_text())  # idempotent; its grant block now finds anon
    return run, url


@pytest.fixture
def client(published):
    from fastapi.testclient import TestClient
    from app.config import Settings
    from app.main import create_app

    run, url = published
    with TestClient(create_app(Settings(api_database_url=url, _env_file=None))) as test_client:
        yield run, test_client


def test_api_serves_the_stack_publication(client):
    run, api = client
    semesters = api.get("/api/v1/semesters")
    assert semesters.status_code == 200
    assert semesters.json()["data"][0]["season"] == "FALL-2026"

    board = api.get("/api/v1/rankings?season=FALL-2026")
    assert board.status_code == 200, board.text
    rows = board.json()["data"]
    assert {row["userPk"] for row in rows} == {"A", "B", "C", "D"}

    member = api.get("/api/v1/rankings/members/A?season=FALL-2026&projectPk=proj-x")
    assert member.status_code == 200, member.text
    [document] = member.json()["data"]
    assert document["rankingRunId"] == run.ranking_run_id
    assert document["overall"]["rankInGroup"] == 1 and document["buckets"]


def test_lead_matching_reads_the_publication_ledger_and_file_evidence(client):
    run, api = client
    response = api.post("/api/v1/lead-matching/candidates?season=FALL-2026", json={"skills": [], "domains": []})
    assert response.status_code == 200, response.text
    payload = response.json()
    assert payload["currentPublication"]["runId"] == run.ranking_run_id
    # The engineer ranked first in the group is a candidate; the run's frozen
    # T6.9 evidence reaches the API (no repository mapping in this fixture).
    assert [row["userPk"] for row in payload["data"]] == ["A"]
