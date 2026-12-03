import asyncio
from contextlib import asynccontextmanager
from threading import Event
from types import SimpleNamespace

from fastapi.testclient import TestClient
import psycopg
import pytest
from psycopg.types.json import Jsonb

from app.config import Settings
from app.main import create_app
from app import lead_matching
from app.lead_matching import ExtractionRequest, extract


def test_extraction_uses_forced_tool_and_returns_editable_lists(monkeypatch):
    monkeypatch.delenv("HORIZON_ANTHROPIC_API_KEY", raising=False)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    calls = []

    class Messages:
        def create(self, **kwargs):
            calls.append(kwargs)
            return SimpleNamespace(content=[SimpleNamespace(type="tool_use", input={"skills": ["Python"], "domains": ["healthcare"]})])

    monkeypatch.setattr("pipeline.anthropic_factory.create_anthropic_client", lambda *args, **kwargs: SimpleNamespace(messages=Messages()))
    app = create_app(Settings(_env_file=None, anthropic_api_key="test-key", api_database_url=None))
    with TestClient(app) as client:
        response = client.post("/api/v1/lead-matching", json={"sowText": "Use Python."})
    assert response.status_code == 200
    assert response.json() == {"skills": ["Python"], "domains": ["healthcare"]}
    assert calls[0]["tool_choice"] == {"type": "tool", "name": "extract_sow_requirements"}
    assert calls[0]["max_tokens"] == 1200


def test_extraction_follows_the_configured_llm_provider(monkeypatch):
    for name in ("HORIZON_ANTHROPIC_API_KEY", "ANTHROPIC_API_KEY", "GEMINI_API_KEY", "HORIZON_LLM_PROVIDER"):
        monkeypatch.delenv(name, raising=False)
    built = []

    class FakeGemini:
        def __init__(self, api_key, **options):
            built.append((api_key, options))
            self.messages = SimpleNamespace(create=lambda **kwargs: SimpleNamespace(
                content=[SimpleNamespace(type="tool_use", input={"skills": ["Go"], "domains": ["fintech"]})]))

    monkeypatch.setattr("pipeline.llm.GeminiClient", FakeGemini)
    monkeypatch.setattr("pipeline.anthropic_factory.create_anthropic_client",
                        lambda *args, **kwargs: pytest.fail("the Anthropic client must not be built"))
    app = create_app(Settings(_env_file=None, api_database_url=None, HORIZON_LLM_PROVIDER="gemini",
                              GEMINI_API_KEY="g-key", anthropic_api_key="unused"))
    with TestClient(app) as client:
        response = client.post("/api/v1/lead-matching", json={"sowText": "Use Go."})
    assert response.status_code == 200 and response.json() == {"skills": ["Go"], "domains": ["fintech"]}
    assert built[0][0] == "g-key" and built[0][1]["fallback_models"] == ("gemini-3.5-flash-lite",)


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

    monkeypatch.setattr("pipeline.anthropic_factory.create_anthropic_client", lambda *args, **kwargs: SimpleNamespace(messages=Messages()))
    app = create_app(Settings(_env_file=None, anthropic_api_key="test-key", api_database_url=None))
    with TestClient(app) as client:
        response = client.post("/api/v1/lead-matching", json={"sowText": "private statement"})
    assert response.status_code == 503
    assert "x" * 121 not in response.text


def test_cancelled_extraction_holds_provider_slot_until_worker_exits(monkeypatch):
    monkeypatch.setattr(lead_matching, "_provider_slots", asyncio.Semaphore(1))
    monkeypatch.setattr(lead_matching, "_provider_admission_lock", asyncio.Lock())
    monkeypatch.setattr(lead_matching, "_provider_admissions", 0)
    monkeypatch.delenv("HORIZON_ANTHROPIC_API_KEY", raising=False)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    started, release, finished = Event(), Event(), Event()

    class Messages:
        def create(self, **kwargs):
            started.set()
            release.wait(timeout=3)
            finished.set()
            return SimpleNamespace(content=[SimpleNamespace(type="tool_use", input={"skills": [], "domains": []})])

    monkeypatch.setattr("pipeline.anthropic_factory.create_anthropic_client", lambda *args, **kwargs: SimpleNamespace(messages=Messages()))
    settings = Settings(_env_file=None, anthropic_api_key="test-key", api_database_url=None)
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(settings=settings)))

    async def exercise():
        task = asyncio.create_task(extract(ExtractionRequest(sowText="fixture SOW"), request))
        assert await asyncio.to_thread(started.wait, 1)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        else:
            raise AssertionError("request cancellation should propagate")
        # Repeated cancellation cannot release the SDK's bounded worker slot early.
        task.cancel()
        await asyncio.sleep(0.02)
        assert task.done() and not finished.is_set()
        assert lead_matching._provider_admissions == 1
        assert lead_matching._provider_slots.locked()
        release.set()
        assert await asyncio.to_thread(finished.wait, 1)
        for _ in range(10):
            if lead_matching._provider_admissions == 0:
                break
            await asyncio.sleep(0)
        assert lead_matching._provider_admissions == 0
        assert not lead_matching._provider_slots.locked()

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
    with psycopg.connect(database_url) as connection:
        connection.execute("DELETE FROM horizon_api.ranking_leaderboard WHERE authentik_user_pk='historical-lead'")


@pytest.mark.parametrize("newer_evidence,expected_fit", [
    (Jsonb({"schemaVersion":"language-extensions-v1","status":"available","missingReason":None,
            "extensionCounts":{".java":10},"totalEligibleSourceLines":10}), 0),
    (Jsonb({"schemaVersion":"language-extensions-v1","status":"unavailable","missingReason":"legacy_snapshot",
            "extensionCounts":{},"totalEligibleSourceLines":None}), None),
])
def test_newer_missing_score_context_controls_evidence_without_losing_older_score(api, database_url, newer_evidence, expected_fit):
    client, _ = api
    legacy_evidence = Jsonb({"schemaVersion":"language-extensions-v1","status":"available","missingReason":None,
                             "extensionCounts":{".py":10},"totalEligibleSourceLines":10})
    with psycopg.connect(database_url) as connection:
        connection.execute("""INSERT INTO horizon_api.ranking_leaderboard
            (ranking_run_id,season_type,season_year,as_of,authentik_user_pk,project_pk,display_name,project_name,
             role,comparison_group,comparison_group_label,status,overall_score,coverage,rank_in_group,ranked_in_group,
             tenure_semesters,bucket_scores,file_type_evidence)
            VALUES ('00000000-0000-0000-0000-000000000001','FALL',2026,now()-interval '12 days',
             'context-person','old-project','Context Person','Old Project','tech_lead','club:tech_lead',
             'Tech leads','ranked',88,0.9,1,2,3,'{}',%s)""", (legacy_evidence,))
        connection.execute("""INSERT INTO horizon_api.ranking_leaderboard
            (ranking_run_id,season_type,season_year,as_of,authentik_user_pk,project_pk,display_name,project_name,
             role,comparison_group,comparison_group_label,status,overall_score,coverage,rank_in_group,ranked_in_group,
             tenure_semesters,bucket_scores,file_type_evidence)
            VALUES
             ('00000000-0000-0000-0000-000000000002','FALL',2026,now()-interval '8 days',
              'context-person','aaa-project','Context Person','A New Project','engineer','project:aaa-project:engineer',
              'A New Project engineers','insufficient_data',NULL,0.4,NULL,1,3,'{}',%s),
             ('00000000-0000-0000-0000-000000000002','FALL',2026,now()-interval '8 days',
              'context-person','zzz-project','Context Person','Z Newer Project','engineer','project:zzz-project:engineer',
              'Z Newer Project engineers','insufficient_data',NULL,0.4,NULL,1,3,'{}',%s)""",
            (newer_evidence, Jsonb({"schemaVersion":"language-extensions-v1","status":"available","missingReason":None,
                                    "extensionCounts":{".py":10},"totalEligibleSourceLines":10})))
    try:
        response = client.post("/api/v1/lead-matching/candidates?season=FALL-2026", json={"skills":["Python"],"domains":[]})
        assert response.status_code == 200, response.text
        candidate = next(row for row in response.json()["data"] if row["userPk"] == "context-person")
        assert candidate["fit"] == expected_fit
        assert candidate["evidenceContext"]["runId"] == "00000000-0000-0000-0000-000000000002"
        assert candidate["evidenceContext"]["projectName"] == "A New Project"
        assert candidate["scoreContext"]["runId"] == "00000000-0000-0000-0000-000000000001"
        assert candidate["latestMissingScoreContext"]["runId"] == "00000000-0000-0000-0000-000000000002"
    finally:
        with psycopg.connect(database_url) as connection:
            connection.execute("DELETE FROM horizon_api.ranking_leaderboard WHERE authentik_user_pk='context-person'")


def test_default_season_matches_all_domain_semester_registry_and_keeps_final_candidates(api, database_url):
    client, _ = api
    with psycopg.connect(database_url) as connection:
        connection.execute("""INSERT INTO horizon_api.ranking_leaderboard
            (ranking_run_id,season_type,season_year,as_of,authentik_user_pk,project_pk,display_name,project_name,
             role,comparison_group,comparison_group_label,status,overall_score,coverage,rank_in_group,ranked_in_group,
             tenure_semesters,bucket_scores,file_type_evidence)
            VALUES ('00000000-0000-0000-0000-000000000001','FALL',2026,now()-interval '12 days',
             'all-domain-final','old-project','Final Candidate','Old Project','tech_lead','club:tech_lead',
             'Tech leads','ranked',88,0.9,1,2,3,'{}',%s)""", (Jsonb({"schemaVersion":"language-extensions-v1","status":"available","missingReason":None,"extensionCounts":{".py":1},"totalEligibleSourceLines":1}),))
    try:
        semesters = client.get("/api/v1/semesters")
        response = client.post("/api/v1/lead-matching/candidates", json={"skills":[],"domains":[]})
        assert semesters.status_code == response.status_code == 200
        assert semesters.json()["data"][0]["season"] == "SPRING-2027"
        payload = response.json()
        assert payload["currentPublication"] is None
        assert "person-001" not in [row["userPk"] for row in payload["data"]]
        assert "all-domain-final" in [row["userPk"] for row in payload["data"]]
    finally:
        with psycopg.connect(database_url) as connection:
            connection.execute("DELETE FROM horizon_api.ranking_leaderboard WHERE authentik_user_pk='all-domain-final'")


def test_candidate_endpoint_uses_only_three_curated_selects(api):
    client, app = api
    database = app.state.database
    original_snapshot = database.snapshot
    statements = []

    @asynccontextmanager
    async def counted_snapshot():
        async with original_snapshot() as connection:
            class CountedConnection:
                async def execute(self, query, params=()):
                    if query.lstrip().upper().startswith("SELECT") or query.lstrip().upper().startswith("WITH"):
                        statements.append(query)
                    return await connection.execute(query, params)
            yield CountedConnection()

    database.snapshot = counted_snapshot
    response = client.post("/api/v1/lead-matching/candidates?season=FALL-2026", json={"skills":["Python"],"domains":[]})
    assert response.status_code == 200
    assert len(statements) == 3
    assert all("horizon_api." in query and "horizon_ranking." not in query for query in statements)


def test_anon_read_role_is_read_only_and_cannot_access_private_or_write(api, database_url):
    with psycopg.connect(database_url) as connection:
        connection.execute("SET TRANSACTION READ ONLY")
        connection.execute("SET ROLE anon")
        assert connection.execute("SELECT current_user,current_setting('transaction_read_only')").fetchone() == ("anon", "on")
        assert connection.execute("SELECT count(*) FROM horizon_api.ranking_leaderboard").fetchone()[0] >= 0
    with psycopg.connect(database_url) as connection:
        connection.execute("SET ROLE anon")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            connection.execute("SELECT count(*) FROM horizon_ranking.ranked_members")
    with psycopg.connect(database_url) as connection:
        connection.execute("SET ROLE anon")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            connection.execute("UPDATE horizon_api.ranking_leaderboard SET display_name='mutated' WHERE false")


def test_malformed_published_file_evidence_is_sanitized_before_fit(api, database_url):
    malformed = [
        {"schemaVersion": "future-schema", "status": "available", "missingReason": None,
         "extensionCounts": {".py": 2}, "totalEligibleSourceLines": 2},
        {"schemaVersion": "language-extensions-v1", "status": "available", "missingReason": None,
         "extensionCounts": {".private": 2}, "totalEligibleSourceLines": 2},
        {"schemaVersion": "language-extensions-v1", "status": "available", "missingReason": None,
         "extensionCounts": {".py": 2}, "totalEligibleSourceLines": 3},
    ]
    client, _ = api
    with psycopg.connect(database_url) as connection:
        original = connection.execute("""SELECT file_type_evidence FROM horizon_api.ranking_leaderboard
            WHERE ranking_run_id='00000000-0000-0000-0000-000000000002' AND authentik_user_pk='person-001' AND role='engineer'""").fetchone()[0]
    try:
        for evidence in malformed:
            with psycopg.connect(database_url) as connection:
                connection.execute("""UPDATE horizon_api.ranking_leaderboard SET file_type_evidence=%s
                    WHERE ranking_run_id='00000000-0000-0000-0000-000000000002' AND authentik_user_pk='person-001' AND role='engineer'""", (Jsonb(evidence),))
            response = client.post("/api/v1/lead-matching/candidates?season=FALL-2026", json={"skills": ["Python"], "domains": []})
            assert response.status_code == 503
            assert "language-extensions-v1" not in response.text and ".private" not in response.text
            assert "unavailable" in response.text
    finally:
        with psycopg.connect(database_url) as connection:
            connection.execute("""UPDATE horizon_api.ranking_leaderboard SET file_type_evidence=%s
                WHERE ranking_run_id='00000000-0000-0000-0000-000000000002' AND authentik_user_pk='person-001' AND role='engineer'""", (Jsonb(original),))

