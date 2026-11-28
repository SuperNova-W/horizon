"""Postgres tests run only on HORIZON_TEST_DATABASE_URL (an isolated scratch DB)."""

from datetime import datetime, timedelta, timezone
import os
from uuid import uuid4

import psycopg
import pytest
from dagster import DagsterInstance, build_sensor_context, job, op
from psycopg.types.json import Jsonb

from pipeline.monitoring import (
    ProjectGateTables,
    apply_project_run_gate_from_database,
)
from pipeline.resources import PostgresResource
from pipeline.sensors import horizon_logical_failure_sensor


AS_OF = datetime(2026, 11, 14, tzinfo=timezone.utc)
READ_MODELS = {
    "publications": "domain text, season_type text, season_year integer, run_id text, as_of timestamptz, published_at timestamptz, previous_run_id text, PRIMARY KEY (domain, season_type, season_year)",
    "publication_runs": "domain text, run_id text, season_type text, season_year integer, as_of timestamptz, published_at timestamptz, PRIMARY KEY (domain, run_id)",
    "ranking_leaderboard": "ranking_run_id uuid, season_type text, season_year integer, as_of timestamptz, authentik_user_pk text, project_pk text, display_name text, project_name text, role text, comparison_group text, comparison_group_label text, status text, overall_score double precision, coverage double precision, rank_in_group integer, ranked_in_group integer, tenure_semesters integer, bucket_scores jsonb, PRIMARY KEY (ranking_run_id, authentik_user_pk, project_pk)",
    "ranking_member_detail": "ranking_run_id uuid, authentik_user_pk text, project_pk text, document jsonb, PRIMARY KEY (ranking_run_id, authentik_user_pk, project_pk)",
    "project_summaries": "run_id text, season_type text, season_year integer, as_of timestamptz, project_pk text, friendly_name text, window_start date, window_end date, has_sow boolean, tasks_total integer, tasks_due integer, tasks_done integer, tasks_partial integer, tasks_overdue integer, percent_complete double precision, risk_counts jsonb, member_pks text[], leadership_pks text[], PRIMARY KEY (run_id, project_pk)",
    "project_detail": "run_id text, project_pk text, document jsonb, PRIMARY KEY (run_id, project_pk)",
    "project_sow_timeline": "run_id text, project_pk text, document jsonb, PRIMARY KEY (run_id, project_pk)",
}


def _schema_sql() -> str:
    return ("pipeline/schema.sql") and open("pipeline/schema.sql", encoding="utf8").read()


@pytest.mark.skipif(not os.getenv("HORIZON_TEST_DATABASE_URL"), reason="isolated Postgres required")
def test_public_read_grants_enforce_exact_select_only_models_and_skip_absent_contracts():
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    with psycopg.connect(url, autocommit=True) as conn:
        # This database is a dedicated scratch Postgres, never Supabase.
        conn.execute("DROP TABLE IF EXISTS public.t72_legacy_rls_fixture CASCADE")
        for schema in ("horizon_api", "horizon_gt_features", "horizon_projects", "horizon_ranking"):
            conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        conn.execute("DROP ROLE IF EXISTS anon")

        # Missing role is safe. T4.1 owns publications; screen read models land later.
        conn.execute(_schema_sql())
        assert not conn.execute("SELECT 1 FROM pg_roles WHERE rolname='anon'").fetchone()
        assert conn.execute("SELECT to_regclass('horizon_api.publications')").fetchone()[0] is not None
        assert conn.execute("SELECT to_regclass('horizon_api.publication_runs')").fetchone()[0] is not None
        conn.execute("CREATE ROLE anon NOLOGIN")
        conn.execute(_schema_sql())
        assert conn.execute("SELECT has_schema_privilege('anon','horizon_api','USAGE')").fetchone()[0]
        assert conn.execute("SELECT to_regclass('horizon_api.publications')").fetchone()[0] is not None

        # Contract fixture tables use the named read-model columns, with one synthetic row each.
        conn.execute("CREATE SCHEMA IF NOT EXISTS horizon_gt_features")
        conn.execute("CREATE TABLE horizon_gt_features.private_contract_fixture (project_pk text PRIMARY KEY, secret_value text)")
        conn.execute("INSERT INTO horizon_gt_features.private_contract_fixture VALUES ('private-project','private')")
        conn.execute("CREATE TABLE horizon_api.unpublished_calculation_fixture (run_id text PRIMARY KEY, score double precision)")
        conn.execute("INSERT INTO horizon_api.unpublished_calculation_fixture VALUES ('unpublished-run',99)")
        for table, columns in READ_MODELS.items():
            if table not in {"publications", "publication_runs", "ranking_leaderboard", "ranking_member_detail"}:
                conn.execute(f"CREATE TABLE IF NOT EXISTS horizon_api.{table} ({columns})")
            conn.execute(f"ALTER TABLE horizon_api.{table} ENABLE ROW LEVEL SECURITY")
            conn.execute(f"GRANT ALL PRIVILEGES ON TABLE horizon_api.{table} TO anon")
        conn.execute("""INSERT INTO horizon_api.publications
            VALUES ('projects','FALL',2026,'last-good-run',%s,%s,NULL)""", (AS_OF, AS_OF))
        conn.execute("INSERT INTO horizon_api.publication_runs VALUES ('ranking','last-good-run','FALL',2026,%s,%s)", (AS_OF, AS_OF))
        conn.execute("""INSERT INTO horizon_api.ranking_leaderboard VALUES
            (%s,'FALL',2026,%s,'member-pk','project-pk','Member','Project','engineer',
             'group','Engineers','ranked',80,1,1,1,2,'{}'::jsonb)""", (uuid4(), AS_OF))
        conn.execute("INSERT INTO horizon_api.ranking_member_detail VALUES (%s,'member-pk','project-pk','{}'::jsonb)", (uuid4(),))
        conn.execute("""INSERT INTO horizon_api.project_summaries
            (run_id,season_type,season_year,as_of,project_pk,friendly_name,window_start,window_end,
             has_sow,tasks_total,tasks_due,tasks_done,tasks_partial,tasks_overdue,percent_complete,risk_counts,
             member_pks,leadership_pks,health_score,health_status,health_coverage,rubric_version)
            VALUES ('project-run','FALL',2026,%s,'project-pk','Project','2026-08-31','2026-12-11',
             false,0,0,0,0,0,0,'{}'::jsonb,ARRAY['member-pk'],ARRAY[]::text[],NULL,
             'insufficient_data',0,'project-health-v1')""", (AS_OF,))
        conn.execute("INSERT INTO horizon_api.project_detail VALUES ('project-run','project-pk','{}'::jsonb)")
        conn.execute("INSERT INTO horizon_api.project_sow_timeline VALUES ('project-run','project-pk','{}'::jsonb)")

        # Existing legacy public RLS state is preserved by the T7.2 adjunct.
        conn.execute("CREATE TABLE public.t72_legacy_rls_fixture (id integer PRIMARY KEY)")
        conn.execute("INSERT INTO public.t72_legacy_rls_fixture VALUES (1),(2)")
        conn.execute("ALTER TABLE public.t72_legacy_rls_fixture ENABLE ROW LEVEL SECURITY")
        conn.execute("CREATE POLICY existing_legacy_policy ON public.t72_legacy_rls_fixture FOR SELECT TO anon USING (id=2)")
        conn.execute("GRANT SELECT ON public.t72_legacy_rls_fixture TO anon")
        conn.execute(_schema_sql())
        conn.execute(_schema_sql())

        for table in READ_MODELS:
            assert conn.execute("SELECT has_table_privilege('anon',%s,'SELECT')", (f"horizon_api.{table}",)).fetchone()[0]
            for privilege in ("INSERT", "UPDATE", "DELETE", "TRUNCATE"):
                assert not conn.execute("SELECT has_table_privilege('anon',%s,%s)", (f"horizon_api.{table}", privilege)).fetchone()[0]
            rls_enabled = conn.execute(
                "SELECT c.relrowsecurity FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='horizon_api' AND c.relname=%s", (table,),
            ).fetchone()[0]
            assert conn.execute(
                "SELECT count(*) FROM pg_policy p JOIN pg_class c ON c.oid=p.polrelid "
                "JOIN pg_namespace n ON n.oid=c.relnamespace "
                "WHERE n.nspname='horizon_api' AND c.relname=%s AND p.polname='horizon_public_read'", (table,),
            ).fetchone()[0] == (1 if rls_enabled else 0)
        assert not conn.execute("SELECT has_table_privilege('anon','horizon_api.unpublished_calculation_fixture','SELECT')").fetchone()[0]
        assert not conn.execute("SELECT has_table_privilege('anon','horizon_gt_features.private_contract_fixture','SELECT')").fetchone()[0]
        legacy_state = conn.execute(
            "SELECT c.relrowsecurity,(SELECT count(*) FROM pg_policy p WHERE p.polrelid=c.oid) "
            "FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
            "WHERE n.nspname='public' AND c.relname='t72_legacy_rls_fixture'",
        ).fetchone()
        assert legacy_state == (True, 1)

        conn.execute("SET ROLE anon")
        for table in READ_MODELS:
            assert conn.execute(f"SELECT count(*) FROM horizon_api.{table}").fetchone()[0] == 1
        assert conn.execute("SELECT id FROM public.t72_legacy_rls_fixture").fetchall() == [(2,)]
        for statement in (
            "INSERT INTO horizon_api.publications VALUES ('other','FALL',2026,'x',now(),now(),NULL)",
            "UPDATE horizon_api.publications SET run_id='other'",
            "DELETE FROM horizon_api.publications",
            "TRUNCATE horizon_api.publications",
            "SELECT * FROM horizon_api.unpublished_calculation_fixture",
            "SELECT * FROM horizon_gt_features.private_contract_fixture",
        ):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                conn.execute(statement)


@op
def _logical_success_fixture_op():
    return "successful Dagster run"


@job(name="logical_success_fixture_job")
def _logical_success_fixture_job():
    _logical_success_fixture_op()


@pytest.mark.skipif(not os.getenv("HORIZON_TEST_DATABASE_URL"), reason="isolated Postgres required")
def test_database_gate_and_logical_sensor_use_exact_future_contracts(monkeypatch):
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    postgres = PostgresResource(database_url=url)
    sent = []

    class Response:
        def raise_for_status(self):
            return None

    monkeypatch.setattr("pipeline.sensors.httpx.post", lambda endpoint, *, json, timeout: (sent.append(json["text"]) or Response()))
    monkeypatch.setenv("HORIZON_SLACK_WEBHOOK_URL", "https://stub.invalid/webhook")
    monkeypatch.setenv("DAGSTER_WEBSERVER_URL", "http://dagster.test")

    # Exact-named local fixtures for absent future Track 3-6 contracts. These are
    # disposable scratch rows only; the feature branch does not create their DDL.
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute("CREATE SCHEMA IF NOT EXISTS horizon_projects")
        conn.execute("CREATE SCHEMA IF NOT EXISTS horizon_ranking")
        conn.execute("""CREATE TABLE IF NOT EXISTS horizon_projects.project_runs (
            run_id text PRIMARY KEY, season_type text NOT NULL, season_year int NOT NULL,
            as_of timestamptz NOT NULL, source_runs jsonb NOT NULL DEFAULT '{}',
            status text NOT NULL CHECK(status IN ('running','computed','published','failed')),
            failure_reason text, created_at timestamptz NOT NULL DEFAULT now(), published_at timestamptz)""")
        conn.execute("""CREATE TABLE IF NOT EXISTS horizon_ranking.ranking_runs (
            ranking_run_id uuid PRIMARY KEY DEFAULT gen_random_uuid(), dagster_run_id text NOT NULL UNIQUE,
            season_type text NOT NULL, season_year int NOT NULL, as_of timestamptz NOT NULL,
            rubric_version text NOT NULL, role_mapping_version text NOT NULL, project_run_id text,
            source_runs jsonb NOT NULL, status text NOT NULL CHECK(status IN ('running','scored','published','failed')),
            failure_reason text, is_final boolean NOT NULL DEFAULT false, created_at timestamptz NOT NULL DEFAULT now(),
            published_at timestamptz)""")
        conn.execute("""CREATE TABLE IF NOT EXISTS horizon_gt_features.survey_rounds (
            round_id text PRIMARY KEY, season_type text NOT NULL, season_year int NOT NULL,
            month text NOT NULL, opens_at timestamptz NOT NULL, closes_at timestamptz NOT NULL,
            status text NOT NULL, retrieved_at timestamptz, last_seen_fetch_run_id text NOT NULL)""")
        conn.execute("""CREATE TABLE IF NOT EXISTS horizon_gt_features.survey_answers (
            response_id text NOT NULL, question_key text NOT NULL, round_id text NOT NULL,
            project_pk text NOT NULL, respondent_pk text NOT NULL, respondent_role text NOT NULL,
            ratee_pk text NOT NULL, ratee_role text NOT NULL, value smallint,
            submitted_at timestamptz NOT NULL, retrieved_at timestamptz, last_seen_fetch_run_id text NOT NULL,
            PRIMARY KEY(response_id, question_key))""")
        conn.execute("""CREATE TABLE IF NOT EXISTS horizon_projects.sow_documents (
            sow_id text PRIMARY KEY, project_pk text NOT NULL, season_type text NOT NULL,
            season_year int NOT NULL, file_name text NOT NULL, content_type text NOT NULL,
            sha256 text NOT NULL, uploaded_by_pk text NOT NULL, uploaded_at timestamptz NOT NULL,
            retrieved_at timestamptz NOT NULL, UNIQUE(project_pk, season_type, season_year))""")
        conn.execute("""CREATE TABLE IF NOT EXISTS horizon_api.publications (
            domain text NOT NULL, season_type text NOT NULL, season_year int NOT NULL,
            run_id text NOT NULL, as_of timestamptz NOT NULL, published_at timestamptz NOT NULL,
            previous_run_id text, PRIMARY KEY(domain, season_type, season_year))""")
        conn.execute("""CREATE TABLE IF NOT EXISTS horizon_api.project_summaries (
            run_id text NOT NULL, project_pk text NOT NULL, PRIMARY KEY(run_id,project_pk))""")
        conn.execute("INSERT INTO horizon_api.publications VALUES ('projects','FALL',2026,'last-good-run',%s,%s,NULL) ON CONFLICT DO NOTHING", (AS_OF, AS_OF))
        conn.execute("""INSERT INTO horizon_gt_features.projects VALUES
            ('project-a','FALL',2026,'Project A','org-a','Project A','2026-08-31','2026-12-11',false,%s),
            ('project-b','FALL',2026,'Project B','org-b','Project B','2026-08-31','2026-12-11',false,%s)
            ON CONFLICT(project_pk) DO UPDATE SET retrieved_at=excluded.retrieved_at""", (AS_OF, AS_OF))
        conn.execute("""INSERT INTO horizon_gt_features.project_repositories VALUES
            ('project-a','org-a','repo-a','main',%s),('project-b','org-b','repo-b','main',%s)
            ON CONFLICT(organization,repository) DO UPDATE SET retrieved_at=excluded.retrieved_at""", (AS_OF, AS_OF))
        conn.execute("""INSERT INTO horizon_gt_features.project_source_runs
            (dagster_run_id,season_type,season_year,status,started_at,completed_at,persisted_counts)
            VALUES ('t72-source','FALL',2026,'complete',%s,%s,%s)
            ON CONFLICT(dagster_run_id) DO UPDATE SET completed_at=excluded.completed_at,persisted_counts=excluded.persisted_counts""",
            (AS_OF, AS_OF, Jsonb({"projects": 2, "project_repositories": 2,
                                  "gitea_pull_requests": 0})))
        for org, repo in (("org-a", "repo-a"), ("org-b", "repo-b")):
            conn.execute("""INSERT INTO horizon_gt_features.pipeline_runs
                (run_id,status,organization,repository,default_branch,source_commit_sha,source_retrieved_at,
                 files_tracked,files_captured,files_skipped_binary,files_empty,files_failed,roster_source,
                 roster_retrieved_at,completed_at)
                VALUES (%s,'complete',%s,%s,'main','sha',%s,0,0,0,0,0,'fixture',%s,%s)
                ON CONFLICT(run_id) DO UPDATE SET completed_at=excluded.completed_at""",
                (f"t72-{repo}", org, repo, AS_OF, AS_OF, AS_OF))
        # A season round with no responses is a completed T3.4 export; a SOW-free
        # project is valid when a different project has a fresh season document.
        conn.execute("""INSERT INTO horizon_gt_features.survey_rounds
            (round_id,season_type,season_year,month,opens_at,closes_at,status,retrieved_at,last_seen_fetch_run_id) VALUES
            ('round-1','FALL',2026,'2026-11',%s,%s,'closed',%s,'t72-survey')
            ON CONFLICT(round_id) DO UPDATE SET retrieved_at=excluded.retrieved_at""", (AS_OF, AS_OF, AS_OF))
        conn.execute("""INSERT INTO horizon_projects.sow_documents VALUES
            ('sow-b','project-b','FALL',2026,'sow.pdf','application/pdf','sha','uploader',%s,%s)
            ON CONFLICT(sow_id) DO UPDATE SET retrieved_at=excluded.retrieved_at""", (AS_OF, AS_OF))
        conn.execute("""INSERT INTO horizon_projects.project_runs
            (run_id,season_type,season_year,as_of,status,failure_reason,created_at)
            VALUES ('gate-ok','FALL',2026,%s,'running',NULL,%s),
                   ('gate-fail','FALL',2026,%s,'running',NULL,%s),
                   ('gate-missing-source','FALL',2026,%s,'running',NULL,%s),
                   ('gate-pr-count','FALL',2026,%s,'running',NULL,%s)
            ON CONFLICT(run_id) DO UPDATE SET status='running',failure_reason=NULL""",
            (AS_OF, AS_OF, AS_OF, AS_OF, AS_OF, AS_OF, AS_OF, AS_OF))
        ranking_dagster_run_id = str(uuid4())
        conn.execute("""INSERT INTO horizon_ranking.rubric_versions
            (rubric_version,definition,definition_sha256)
            VALUES ('rubric-fixture','{}'::jsonb,'fixture') ON CONFLICT DO NOTHING""")
        conn.execute("""INSERT INTO horizon_ranking.ranking_runs
            (dagster_run_id,season_type,season_year,as_of,rubric_version,role_mapping_version,
             source_runs,status,failure_reason,created_at)
            VALUES (%s,'FALL',2026,%s,'rubric-fixture','mapping-fixture',%s,'failed','logical failure',%s)
            ON CONFLICT(dagster_run_id) DO UPDATE SET status='failed',failure_reason='logical failure'""",
            (ranking_dagster_run_id, AS_OF, Jsonb({}), AS_OF))

    # Absent contracts are explicit; there is no fake run output or successful row.
    missing = apply_project_run_gate_from_database(
        postgres, run_id="gate-missing-source", season_type="FALL", season_year=2026,
        as_of=AS_OF, tables=ProjectGateTables(survey_answers="horizon_gt_features.t72_missing_survey_answers"),
    )
    assert missing.status == "failed" and missing.reason == "survey source contract unavailable"
    allowed = apply_project_run_gate_from_database(
        postgres, run_id="gate-ok", season_type="FALL", season_year=2026, as_of=AS_OF,
    )
    assert (allowed.status, allowed.reason) == ("allowed", None)
    with psycopg.connect(url) as conn:
        conn.execute("UPDATE horizon_gt_features.project_source_runs SET persisted_counts="
                     "jsonb_set(persisted_counts,'{gitea_pull_requests}','1') WHERE dagster_run_id='t72-source'")
    pr_incomplete = apply_project_run_gate_from_database(
        postgres, run_id="gate-pr-count", season_type="FALL", season_year=2026, as_of=AS_OF,
    )
    assert pr_incomplete.status == "failed" and pr_incomplete.reason == "pull request source manifest incomplete"
    with psycopg.connect(url) as conn:
        conn.execute("UPDATE horizon_gt_features.project_source_runs SET persisted_counts="
                     "jsonb_set(persisted_counts,'{gitea_pull_requests}','0') WHERE dagster_run_id='t72-source'")
    with psycopg.connect(url) as conn:
        assert conn.execute("SELECT status FROM horizon_projects.project_runs WHERE run_id='gate-ok'").fetchone() == ("running",)
        assert conn.execute("SELECT run_id FROM horizon_api.publications WHERE domain='projects'").fetchone() == ("last-good-run",)
        # A stale season answer/round is not masked by newer rows.
        conn.execute("INSERT INTO horizon_gt_features.survey_rounds VALUES ('round-stale','FALL',2026,'2026-10',%s,%s,'closed',%s,'t72-stale')",
                     (AS_OF - timedelta(days=10), AS_OF, AS_OF - timedelta(days=9)))
        conn.execute("INSERT INTO horizon_gt_features.survey_answers VALUES ('answer-stale','q','round-stale','project-a','r','engineer','m','engineer',2,%s,%s,'t72-stale')",
                     (AS_OF, AS_OF - timedelta(days=9)))
    failed = apply_project_run_gate_from_database(
        postgres, run_id="gate-fail", season_type="FALL", season_year=2026, as_of=AS_OF,
    )
    assert failed.status == "failed" and failed.reason == "survey source missing, stale, or future-dated"
    # Once failed, a later fresh evaluation cannot incorrectly restore it to a green state.
    assert apply_project_run_gate_from_database(
        postgres, run_id="gate-fail", season_type="FALL", season_year=2026, as_of=AS_OF,
    ) == failed
    with psycopg.connect(url) as conn:
        assert conn.execute("SELECT status,failure_reason FROM horizon_projects.project_runs WHERE run_id='gate-fail'").fetchone() == ("failed", failed.reason)
        assert conn.execute("SELECT run_id FROM horizon_api.publications WHERE domain='projects'").fetchone() == ("last-good-run",)

    # A failed logical project state is alerted even though the Dagster job itself succeeds.
    assert _logical_success_fixture_job.execute_in_process(raise_on_error=False).success
    with DagsterInstance.ephemeral() as instance:
        cursor = None
        for _ in range(5):
            tick_context = build_sensor_context(
                instance=instance, sensor_name="horizon_logical_failure_sensor",
                cursor=cursor, resources={"postgres": postgres},
            )
            tick = horizon_logical_failure_sensor.evaluate_tick(tick_context)
            if tick.cursor:
                cursor = tick.cursor
        assert len(sent) == 4
        assert any("Job: ranking_failed_" in text for text in sent)
        assert all("secret" not in text for text in sent)
