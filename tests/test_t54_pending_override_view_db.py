"""Actual T5.4 serving view exposes its exact allowlist to read-only anon."""
import os
from datetime import datetime, timezone
from uuid import uuid4

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict

from pipeline.database_target_guard import validate_local_test_database
from pipeline.projects.sow_breakdown import PROMPT_VERSION
from pipeline.storage import PostgresResource

_PENDING_VIEW_FIXTURE_TARGETS = {
    ("127.0.0.1", "55564", "horizon_t73_feature_fixture"),
    ("127.0.0.1", "55565", "horizon_t73_boss_fixture"),
    ("127.0.0.1", "55566", "horizon_t73_master_fixture"),

    ("127.0.0.1", "55549", "horizon_t69_feature_fixture"),
    ("127.0.0.1", "55550", "horizon_t69_boss_fixture"),
    ("127.0.0.1", "55551", "horizon_t69_master_fixture"),

    ("127.0.0.1", "55540", "horizon_t58_feature_fixture"),
    ("127.0.0.1", "55541", "horizon_t58_boss_fixture"),
    ("127.0.0.1", "55542", "horizon_t58_master_fixture"),

    ("127.0.0.1", "55470", "horizon_t53_feature_fixture"),
    ("127.0.0.1", "55471", "horizon_t53_boss_fixture"),
    ("127.0.0.1", "55472", "horizon_t53_master_fixture"),

    ("127.0.0.1", "55534", "horizon_t59_feature_fixture"),
    ("127.0.0.1", "55535", "horizon_t59_boss_fixture"),
    ("127.0.0.1", "55536", "horizon_t59_master_fixture"),

    ("127.0.0.1", "55525", "horizon_t46_feature_fixture"),
    ("127.0.0.1", "55526", "horizon_t46_boss_fixture"),
    ("127.0.0.1", "55527", "horizon_t46_master_fixture"),
    ("127.0.0.1", "55519", "horizon_t57_feature_fixture"),
    ("127.0.0.1", "55520", "horizon_t57_boss_fixture"),
    ("127.0.0.1", "55521", "horizon_t57_master_fixture"),
    ("127.0.0.1", "55495", "horizon_t44_feature_fixture"),
    ("127.0.0.1", "55496", "horizon_t44_boss_fixture"),
    ("127.0.0.1", "55497", "horizon_t44_master_fixture"),
    ("127.0.0.1", "55510", "horizon_t56_feature_fixture"),
    ("127.0.0.1", "55511", "horizon_t56_boss_fixture"),
    ("127.0.0.1", "55512", "horizon_t56_master_fixture"),
    ("127.0.0.1", "55513", "horizon_t65_feature_fixture"),
    ("127.0.0.1", "55514", "horizon_t65_boss_fixture"),
    ("127.0.0.1", "55515", "horizon_t65_master_fixture"),
    ("127.0.0.1", "55488", "horizon_t43_feature_fixture"),
    ("127.0.0.1", "55489", "horizon_t43_boss_fixture"),
    ("127.0.0.1", "55490", "horizon_t43_master_fixture"),
    ("127.0.0.1", "55504", "horizon_t55_feature_fixture"),
    ("127.0.0.1", "55505", "horizon_t55_boss_fixture"),
    ("127.0.0.1", "55506", "horizon_t55_master_fixture"),
    ("127.0.0.1", "55482", "horizon_t54_feature_fixture"),
    ("127.0.0.1", "55483", "horizon_t54_boss_fixture"),
    ("127.0.0.1", "55484", "horizon_t54_master_fixture"),
}


def _fixture_database_url(value: str | None) -> str:
    """Use only the caller-injected actor fixture pair; never choose an actor DB."""
    if not value:
        pytest.skip("T45_FIXTURE_DATABASE_URL is unset; pending-view DB test requires an injected actor fixture pair.")
    validate_local_test_database(value)
    params = conninfo_to_dict(value)
    target = (params.get("host"), params.get("port"), params.get("dbname"))
    if target not in _PENDING_VIEW_FIXTURE_TARGETS:
        raise ValueError("Pending-override view test requires an exact registered actor fixture pair.")
    return value


def test_actual_pending_override_projection_is_select_only_and_private_sources_are_denied():
    url = _fixture_database_url(os.getenv("T45_FIXTURE_DATABASE_URL"))
    PostgresResource(database_url=url).ensure_schema()
    with psycopg.connect(url) as conn:
        conn.execute("DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='anon') THEN CREATE ROLE anon NOLOGIN; END IF; END $$")
    PostgresResource(database_url=url).ensure_schema()
    task_id, breakdown_id = uuid4(), uuid4()
    run_id, sow_id, project_pk = f"view-run-{uuid4()}", f"view-sow-{uuid4()}", f"view-project-{uuid4()}"
    at = datetime(2026, 11, 14, tzinfo=timezone.utc)
    with psycopg.connect(url) as conn:
        conn.execute("INSERT INTO horizon_projects.project_runs(run_id,season_type,season_year,as_of,status) VALUES (%s,'FALL',2026,%s,'running')",(run_id,at))
        conn.execute("""INSERT INTO horizon_projects.sow_documents(sow_id,project_pk,season_type,season_year,file_name,
          content_type,sha256,uploaded_by_pk,uploaded_at,retrieved_at,is_current) VALUES
          (%s,%s,'FALL',2026,'source.pdf','application/pdf',repeat('a',64),'private-uploader',%s,%s,true)""",(sow_id,project_pk,at,at))
        conn.execute("""INSERT INTO horizon_projects.sow_breakdowns(breakdown_id,sow_id,sha256,model,prompt_version,raw_output,status)
          VALUES (%s,%s,repeat('a',64),'stub',%s,'{}'::jsonb,'complete')""",(breakdown_id,sow_id,PROMPT_VERSION))
        conn.execute("""INSERT INTO horizon_projects.sow_tasks(task_id,breakdown_id,project_pk,task_key,title,description,
          acceptance_criteria,deliverable_type,due_date_source,source_ref,sort_order)
          VALUES (%s,%s,%s,'API-1','Task','Private description','Criteria','code','none','ref',1)""",(task_id,breakdown_id,project_pk))
        conn.execute("""INSERT INTO horizon_projects.sow_task_overrides(task_id,completion,owner_pks,reason,set_by_pk,set_at)
          VALUES (%s,'partial',ARRAY[]::text[],'Intentional public reason','private-actor',%s)""",(task_id,at))
        cols=[r[0] for r in conn.execute("""SELECT column_name FROM information_schema.columns
          WHERE table_schema='horizon_api' AND table_name='pending_sow_task_overrides' ORDER BY ordinal_position""").fetchall()]
        assert cols==["override_id","task_id","project_pk","season_type","season_year","completion","owner_pks","reason","set_at"]
        assert conn.execute("SELECT has_table_privilege('anon','horizon_api.pending_sow_task_overrides','SELECT')").fetchone()[0]
        assert not conn.execute("SELECT has_table_privilege('anon','horizon_projects.sow_task_overrides','SELECT')").fetchone()[0]
    with psycopg.connect(url) as conn:
        conn.execute("SET TRANSACTION READ ONLY")
        conn.execute("SET ROLE anon")
        row=conn.execute("SELECT override_id,task_id,project_pk,season_type,season_year,completion,owner_pks,reason,set_at FROM horizon_api.pending_sow_task_overrides WHERE task_id=%s",(task_id,)).fetchone()
        assert row[1:8]==(task_id,project_pk,"FALL",2026,"partial",[],"Intentional public reason")
    for query in ("SELECT * FROM horizon_projects.sow_task_overrides",
                  "SELECT * FROM horizon_projects.sow_tasks"):
        with psycopg.connect(url) as conn:
            conn.execute("SET ROLE anon")
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                conn.execute(query)
    with psycopg.connect(url) as conn:
        conn.execute("SET ROLE anon")
        with pytest.raises((psycopg.errors.InsufficientPrivilege, psycopg.errors.ObjectNotInPrerequisiteState)):
            conn.execute("INSERT INTO horizon_api.pending_sow_task_overrides(override_id) VALUES (gen_random_uuid())")


@pytest.mark.parametrize("port,database", [
    ("55470", "horizon_t53_feature_fixture"),
    ("55471", "horizon_t53_boss_fixture"),
    ("55472", "horizon_t53_master_fixture"),

    ("55534", "horizon_t59_feature_fixture"),
    ("55535", "horizon_t59_boss_fixture"),
    ("55536", "horizon_t59_master_fixture"),

    ("55525", "horizon_t46_feature_fixture"),
    ("55526", "horizon_t46_boss_fixture"),
    ("55527", "horizon_t46_master_fixture"),
    ("55519", "horizon_t57_feature_fixture"),
    ("55520", "horizon_t57_boss_fixture"),
    ("55521", "horizon_t57_master_fixture"),
    ("55488", "horizon_t43_feature_fixture"),
    ("55489", "horizon_t43_boss_fixture"),
    ("55490", "horizon_t43_master_fixture"),
    ("55504", "horizon_t55_feature_fixture"),
    ("55505", "horizon_t55_boss_fixture"),
    ("55506", "horizon_t55_master_fixture"),
    ("55482", "horizon_t54_feature_fixture"),
    ("55483", "horizon_t54_boss_fixture"),
    ("55484", "horizon_t54_master_fixture"),
])
def test_pending_view_fixture_uses_injected_exact_pair_without_connecting(monkeypatch, port, database):
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Fixture validation must not connect."))
    url = f"postgresql://postgres@127.0.0.1:{port}/{database}"
    assert _fixture_database_url(url) == url


def test_pending_view_fixture_missing_input_skips_without_connecting(monkeypatch):
    calls = []
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: calls.append((a, kw)))
    with pytest.raises(pytest.skip.Exception, match="injected actor fixture pair"):
        _fixture_database_url(None)
    assert calls == []


@pytest.mark.parametrize("url", [
    "postgresql://postgres@127.0.0.1:55479/horizon_t54_feature",
    "postgresql://postgres@127.0.0.1:55482/horizon_t54_boss_fixture",
    "postgresql://postgres@127.0.0.1:55483/horizon_t54_feature_fixture",
    "postgresql://postgres@127.0.0.1:55482/horizon_t54_feature_fixture?host=remote.example",
    "postgresql://postgres@127.0.0.1:55464/horizon_t45_feature_fixture",
])
def test_pending_view_fixture_rejects_actor_or_rerouted_input_without_connecting(monkeypatch, url):
    calls = []
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: calls.append((a, kw)))
    with pytest.raises(ValueError):
        _fixture_database_url(url)
    assert calls == []


@pytest.mark.parametrize("dsn", [
    "postgresql://postgres@127.0.0.1:55470/horizon_t53_boss_fixture",
    "postgresql://postgres@127.0.0.1:55471/horizon_t53_master_fixture",
])
def test_t53_pending_fixture_rejects_crossed_actor_pair_without_connecting(monkeypatch, dsn):
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Must not connect"))
    with pytest.raises(ValueError):
        _fixture_database_url(dsn)
