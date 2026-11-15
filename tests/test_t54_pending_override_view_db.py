"""Actual T5.4 serving view exposes its exact allowlist to read-only anon."""
import os
from datetime import datetime, timezone
from uuid import uuid4

import psycopg
import pytest

from pipeline.database_target_guard import validate_t54_acceptance_database
from pipeline.storage import PostgresResource

FIXTURE_URL = "postgresql://postgres:postgres@127.0.0.1:55482/horizon_t54_feature_fixture"


def test_actual_pending_override_projection_is_select_only_and_private_sources_are_denied():
    validate_t54_acceptance_database(FIXTURE_URL)
    PostgresResource(database_url=FIXTURE_URL).ensure_schema()
    with psycopg.connect(FIXTURE_URL) as conn:
        conn.execute("DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='anon') THEN CREATE ROLE anon NOLOGIN; END IF; END $$")
    PostgresResource(database_url=FIXTURE_URL).ensure_schema()
    task_id, breakdown_id = uuid4(), uuid4()
    run_id, sow_id, project_pk = f"view-run-{uuid4()}", f"view-sow-{uuid4()}", f"view-project-{uuid4()}"
    at = datetime(2026, 11, 14, tzinfo=timezone.utc)
    with psycopg.connect(FIXTURE_URL) as conn:
        conn.execute("INSERT INTO horizon_projects.project_runs(run_id,season_type,season_year,as_of,status) VALUES (%s,'FALL',2026,%s,'running')",(run_id,at))
        conn.execute("""INSERT INTO horizon_projects.sow_documents(sow_id,project_pk,season_type,season_year,file_name,
          content_type,sha256,uploaded_by_pk,uploaded_at,retrieved_at,is_current) VALUES
          (%s,%s,'FALL',2026,'source.pdf','application/pdf',repeat('a',64),'private-uploader',%s,%s,true)""",(sow_id,project_pk,at,at))
        conn.execute("""INSERT INTO horizon_projects.sow_breakdowns(breakdown_id,sow_id,sha256,model,prompt_version,raw_output,status)
          VALUES (%s,%s,repeat('a',64),'stub','sow-breakdown-v1','{}'::jsonb,'complete')""",(breakdown_id,sow_id))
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
    with psycopg.connect(FIXTURE_URL) as conn:
        conn.execute("SET TRANSACTION READ ONLY")
        conn.execute("SET ROLE anon")
        row=conn.execute("SELECT override_id,task_id,project_pk,season_type,season_year,completion,owner_pks,reason,set_at FROM horizon_api.pending_sow_task_overrides WHERE task_id=%s",(task_id,)).fetchone()
        assert row[1:8]==(task_id,project_pk,"FALL",2026,"partial",[],"Intentional public reason")
    for query in ("SELECT * FROM horizon_projects.sow_task_overrides",
                  "SELECT * FROM horizon_projects.sow_tasks"):
        with psycopg.connect(FIXTURE_URL) as conn:
            conn.execute("SET ROLE anon")
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                conn.execute(query)
    with psycopg.connect(FIXTURE_URL) as conn:
        conn.execute("SET ROLE anon")
        with pytest.raises((psycopg.errors.InsufficientPrivilege, psycopg.errors.ObjectNotInPrerequisiteState)):
            conn.execute("INSERT INTO horizon_api.pending_sow_task_overrides(override_id) VALUES (gen_random_uuid())")
