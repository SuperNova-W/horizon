import os

import psycopg
import pytest
from datetime import datetime, timezone

from pipeline.monitoring import ProjectRunDecision, apply_project_run_gate, project_run_gate
from pipeline.sensors import notify_logical_failure


@pytest.mark.skipif(not os.getenv("HORIZON_TEST_DATABASE_URL"), reason="isolated Postgres required")
def test_public_read_grants_are_exact_idempotent_and_keep_raw_data_private():
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute("DROP SCHEMA IF EXISTS horizon_api CASCADE")
        conn.execute("DROP SCHEMA IF EXISTS horizon_gt_features CASCADE")
        conn.execute("DROP ROLE IF EXISTS anon")
        conn.execute("CREATE ROLE anon NOLOGIN")
        conn.execute("CREATE SCHEMA horizon_api")
        conn.execute("CREATE SCHEMA horizon_gt_features")
        published = (
            "publications", "ranking_leaderboard", "ranking_member_detail",
            "project_summaries", "project_detail", "project_sow_timeline",
        )
        for name in published:
            conn.execute(f"CREATE TABLE horizon_api.{name} (id integer)")
            conn.execute(f"ALTER TABLE horizon_api.{name} ENABLE ROW LEVEL SECURITY")
        conn.execute("CREATE TABLE horizon_gt_features.private_contract_fixture (id integer)")

        schema_sql = open("pipeline/schema.sql", encoding="utf8").read()
        conn.execute(schema_sql)
        conn.execute(schema_sql)

        assert conn.execute(
            "SELECT has_schema_privilege('anon', 'horizon_api', 'USAGE')"
        ).fetchone()[0]
        for name in published:
            assert conn.execute(
                "SELECT has_table_privilege('anon', %s, 'SELECT')", (f"horizon_api.{name}",)
            ).fetchone()[0]
            policies = conn.execute(
                "SELECT count(*) FROM pg_policy p JOIN pg_class c ON c.oid=p.polrelid "
                "JOIN pg_namespace n ON n.oid=c.relnamespace "
                "WHERE n.nspname='horizon_api' AND c.relname=%s AND p.polname='horizon_public_read'",
                (name,),
            ).fetchone()[0]
            assert policies == 1
        assert not conn.execute(
            "SELECT has_table_privilege('anon', 'horizon_gt_features.private_contract_fixture', 'SELECT')"
        ).fetchone()[0]

        conn.execute("SET ROLE anon")
        conn.execute("SELECT * FROM horizon_api.publications")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("SELECT * FROM horizon_gt_features.private_contract_fixture")


@pytest.mark.skipif(not os.getenv("HORIZON_TEST_DATABASE_URL"), reason="isolated Postgres required")
def test_failed_gate_writes_failed_contract_status_and_preserves_last_publication(monkeypatch):
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    sent = []

    class Response:
        def raise_for_status(self):
            return None

    monkeypatch.setattr(
        "pipeline.sensors.httpx.post",
        lambda endpoint, *, json, timeout: (sent.append(json["text"]) or Response()),
    )
    with psycopg.connect(url) as conn:
        conn.execute("""
            CREATE TEMP TABLE t72_contract_fixture_project_runs (
                run_id text PRIMARY KEY,
                status text NOT NULL CHECK (status IN ('running','computed','published','failed')),
                failure_reason text
            )
        """)
        conn.execute("CREATE TEMP TABLE t72_contract_fixture_publications (run_id text PRIMARY KEY)")
        conn.execute("INSERT INTO t72_contract_fixture_project_runs VALUES ('new-run','running',NULL)")
        conn.execute("INSERT INTO t72_contract_fixture_publications VALUES ('last-good-run')")

        decision = project_run_gate(
            project_source_at=datetime(2026, 11, 14, tzinfo=timezone.utc),
            pull_requests_source_at=datetime(2026, 11, 14, tzinfo=timezone.utc),
            survey_source_at=None, sow_source_at=None, repositories={("org", "repo")},
            completed_pipeline_runs={}, as_of=datetime(2026, 11, 14, tzinfo=timezone.utc),
        )
        assert decision.status == "failed"
        apply_project_run_gate(
            decision,
            lambda status, reason: conn.execute(
                "UPDATE t72_contract_fixture_project_runs SET status=%s, failure_reason=%s WHERE run_id='new-run'",
                (status, reason),
            ),
            alert_failure=lambda reason: notify_logical_failure(
                kind="project", name="new-run", reason=reason,
                run_url="http://localhost:3000/runs/new-run", webhook_url="https://stub.invalid/webhook",
            ),
        )
        assert conn.execute(
            "SELECT status, failure_reason FROM t72_contract_fixture_project_runs WHERE run_id='new-run'"
        ).fetchone() == ("failed", "survey source contract unavailable")
        assert conn.execute("SELECT run_id FROM t72_contract_fixture_publications").fetchone() == ("last-good-run",)
    assert len(sent) == 1 and "survey source contract unavailable" in sent[0]
