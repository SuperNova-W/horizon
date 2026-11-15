import asyncio
from threading import Event
from types import SimpleNamespace

from fastapi.testclient import TestClient
import psycopg
from psycopg.types.json import Jsonb

from app.config import Settings
from app.main import create_app
from app.lead_matching import ExtractionRequest, extract


def test_extraction_uses_forced_tool_and_returns_editable_lists(monkeypatch):
    monkeypatch.delenv("HORIZON_ANTHROPIC_API_KEY", raising=False)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    calls = []

    class Messages:
        def create(self, **kwargs):
            calls.append(kwargs)
            return SimpleNamespace(content=[SimpleNamespace(type="tool_use", input={"skills": ["Python"], "domains": ["healthcare"]})])

    monkeypatch.setattr("app.lead_matching.create_anthropic_client", lambda *args, **kwargs: SimpleNamespace(messages=Messages()))
    app = create_app(Settings(_env_file=None, anthropic_api_key="test-key", api_database_url=None))
    with TestClient(app) as client:
        response = client.post("/api/v1/lead-matching", json={"sowText": "Use Python."})
    assert response.status_code == 200
    assert response.json() == {"skills": ["Python"], "domains": ["healthcare"]}
    assert calls[0]["tool_choice"] == {"type": "tool", "name": "extract_sow_requirements"}
    assert calls[0]["max_tokens"] == 1200


def test_extraction_missing_provider_is_sanitized(monkeypatch):
    monkeypatch.delenv("HORIZON_ANTHROPIC_API_KEY", raising=False)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    app = create_app(Settings(_env_file=None, anthropic_api_key=None, api_database_url=None))
    with TestClient(app) as client:
        response = client.post("/api/v1/lead-matching", json={"sowText": "private statement"})
    assert response.status_code == 503
    assert response.json() == {"error": {"code": "unavailable", "message": "Skill extraction is temporarily unavailable."}}


def test_extraction_rejects_bounded_output_before_response(monkeypatch):
    monkeypatch.delenv("HORIZON_ANTHROPIC_API_KEY", raising=False)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    class Messages:
        def create(self, **kwargs):
            return SimpleNamespace(content=[SimpleNamespace(type="tool_use", input={"skills": ["x" * 121], "domains": []})])

    monkeypatch.setattr("app.lead_matching.create_anthropic_client", lambda *args, **kwargs: SimpleNamespace(messages=Messages()))
    app = create_app(Settings(_env_file=None, anthropic_api_key="test-key", api_database_url=None))
    with TestClient(app) as client:
        response = client.post("/api/v1/lead-matching", json={"sowText": "private statement"})
    assert response.status_code == 503
    assert "x" * 121 not in response.text


def test_cancelled_extraction_holds_provider_slot_until_worker_exits(monkeypatch):
    monkeypatch.delenv("HORIZON_ANTHROPIC_API_KEY", raising=False)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    started, release, finished = Event(), Event(), Event()

    class Messages:
        def create(self, **kwargs):
            started.set()
            release.wait(timeout=3)
            finished.set()
            return SimpleNamespace(content=[SimpleNamespace(type="tool_use", input={"skills": [], "domains": []})])

    monkeypatch.setattr("app.lead_matching.create_anthropic_client", lambda *args, **kwargs: SimpleNamespace(messages=Messages()))
    settings = Settings(_env_file=None, anthropic_api_key="test-key", api_database_url=None)
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(settings=settings)))

    async def exercise():
        task = asyncio.create_task(extract(ExtractionRequest(sowText="fixture SOW"), request))
        assert await asyncio.to_thread(started.wait, 1)
        task.cancel()
        await asyncio.sleep(0.02)
        assert not task.done() and not finished.is_set()
        release.set()
        try:
            await task
        except asyncio.CancelledError:
            pass
        else:
            raise AssertionError("request cancellation should propagate")

    asyncio.run(exercise())
    assert finished.is_set()


def test_candidates_include_current_rank_one_and_historical_final_lead_without_private_fields(api, database_url):
    with psycopg.connect(database_url) as connection:
        connection.execute("""INSERT INTO horizon_api.ranking_leaderboard
            (ranking_run_id,season_type,season_year,as_of,authentik_user_pk,project_pk,display_name,project_name,
             role,comparison_group,comparison_group_label,status,overall_score,coverage,rank_in_group,ranked_in_group,
             tenure_semesters,bucket_scores,file_type_evidence)
            VALUES ('00000000-0000-0000-0000-000000000001','FALL',2026,now()-interval '12 days',
              'historical-lead','old-project','Historical Lead','Old Project','tech_lead','club:tech_lead',
              'Tech leads','ranked',88,0.8,1,2,3,'{}',%s)""",
            (Jsonb({"schemaVersion":"language-extensions-v1","status":"available","missingReason":None,
                    "extensionCounts":{".py":4},"totalEligibleSourceLines":4}),))
    client, _ = api
    response = client.post("/api/v1/lead-matching/candidates?season=FALL-2026", json={"skills":["Python"],"domains":["healthcare"]})
    assert response.status_code == 200, response.text
    payload = response.json()
    assert payload["currentPublication"]["runId"] == "00000000-0000-0000-0000-000000000002"
    historical = next(row for row in payload["data"] if row["userPk"] == "historical-lead")
    assert historical["fit"] == 100.0
    assert historical["eligibilityContexts"][0]["eligibility"] == "tech_lead"
    assert historical["scoreContext"]["runId"] == "00000000-0000-0000-0000-000000000001"
    assert historical["domainsUnverified"] is True
    assert "identity_key" not in response.text and "raw_author" not in response.text

