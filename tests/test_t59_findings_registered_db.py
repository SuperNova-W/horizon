"""Registered T5.9 asset/check against actual T5.3/T5.4 SQL and a named T5.8 fixture boundary."""
from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

import psycopg
import pytest
from dagster import Failure, materialize
from psycopg.types.json import Jsonb

from pipeline.database_target_guard import validate_local_test_database
from pipeline.projects.analysis_contracts import ProjectRiskSnapshot, risk_rows_digest, canonical_sha256
from pipeline.projects.sow_findings_asset import sow_findings, sow_findings_integrity
from pipeline.projects.sow_findings_asset import (_load_immutable_replay, _load_inputs, _sql_findings,
    _validate_existing_manifest, _validate_rows)
from pipeline.projects.sow_breakdown import PROMPT_VERSION as SOW_BREAKDOWN_PROMPT_VERSION
from pipeline.storage import PostgresResource
from test_t54_sow_matching_db import ASSETS, _Claude, _Portal, _context, _pdf, _seed


pytestmark = pytest.mark.skipif(not os.getenv("T59_FIXTURE_DATABASE_URL"),
                                reason="requires the registered T5.9 fixture PostgreSQL target")


class _FindingMessages:
    def __init__(self, organization: str, repository: str):
        self.calls = []
        self.organization, self.repository = organization, repository

    def create(self, **kwargs):
        self.calls.append(kwargs)
        return SimpleNamespace(content=[SimpleNamespace(type="tool_use", name="record_sow_findings",
            input={"findings": [
                {"finding_type": "evidence_gap", "severity": "warning",
                 "summary": "The selected task evidence leaves one acceptance detail unconfirmed.",
                 "task_keys": ["API-1", "not-a-real-task"], "pr_refs": []},
                {"finding_type": "unplanned_work", "severity": "info",
                 "summary": "A recent merged change has no matching selected task.",
                 "task_keys": [], "pr_refs": [
                     {"organization": self.organization,
                      "repository": self.repository,
                      "number": 170},
                     {"organization": "unknown", "repository": "other", "number": 170}]},
                {"finding_type": "other", "severity": "info", "summary": "Uncited output is dropped.",
                 "task_keys": ["bad"], "pr_refs": []},
            ]})])


class _FindingsClient:
    def __init__(self, organization: str, repository: str):
        self.messages = _FindingMessages(organization, repository)
        self.timeout_seconds = 1.0
    def require_model(self): return "local-t59-stub"
    def client(self): return self


class _InvalidFindingsClient(_FindingsClient):
    def __init__(self, organization: str, repository: str):
        super().__init__(organization, repository)


class _NetworkFailingClient(_FindingsClient):
    def __init__(self, organization: str, repository: str):
        super().__init__(organization, repository)

        def fail(**kwargs):
            self.messages.calls.append(kwargs)
            raise RuntimeError("synthetic private provider transport details")

        self.messages.create = fail


def _add_no_sow_project(url: str, project_pk: str, org: str, repo: str):
    with psycopg.connect(url) as conn:
        conn.execute("""INSERT INTO horizon_gt_features.projects
          (project_pk,season_type,season_year,name,gitea_org,friendly_name,window_start,window_end,archived,retrieved_at)
          VALUES (%s,'FALL',2026,'No SOW fixture',%s,'No SOW fixture',DATE '2026-08-31',DATE '2026-12-11',FALSE,now())""",
          (project_pk, org))
        conn.execute("""INSERT INTO horizon_gt_features.project_repositories
          (project_pk,organization,repository,default_branch,retrieved_at)
          VALUES (%s,%s,%s,'main',now())""", (project_pk, org, repo))


def _risk_boundary_fixture(url: str, project_run, project_pks: tuple[str, ...],
                           risk_project_pk: str | None = None):
    risk_row = {"project_pk": risk_project_pk or project_pks[0],
        "flag_key": "fixture_observed", "severity": "warning",
        "message": "A fixture risk message with no private contact details.",
        "evidence": {"private_contact": {"email": "risk-private@example.invalid"}}}
    digest = canonical_sha256({"fixture": "named T5.8 risk boundary", "run_id": project_run.run_id,
        "season_type": project_run.season_type, "season_year": project_run.season_year,
        "as_of": project_run.as_of, "source_runs": project_run.source_runs,
        "project_pks": project_pks, "risk_rows": [risk_row]})
    with psycopg.connect(url) as conn:
        conn.execute("""CREATE TABLE IF NOT EXISTS horizon_projects.project_risk_flags (
          run_id TEXT NOT NULL, project_pk TEXT NOT NULL, flag_key TEXT NOT NULL,
          severity TEXT NOT NULL, message TEXT NOT NULL, evidence JSONB NOT NULL DEFAULT '{}'::jsonb,
          PRIMARY KEY(run_id,project_pk,flag_key))""")
        conn.execute("""INSERT INTO horizon_projects.project_risk_flags
          (run_id,project_pk,flag_key,severity,message,evidence)
          VALUES (%s,%s,%s,%s,%s,%s)""",
          (project_run.run_id, risk_row["project_pk"], risk_row["flag_key"],
           risk_row["severity"], risk_row["message"], Jsonb(risk_row["evidence"])))
        conn.execute("""UPDATE horizon_projects.project_runs SET health_baseline_run_id=NULL,
          health_baseline_frozen_at=now(),analysis_input_sha256=%s,findings_manifest='{}'::jsonb
          WHERE run_id=%s AND status='running'""", (digest, project_run.run_id))
        assert conn.execute("SELECT 1 FROM horizon_projects.project_runs WHERE run_id=%s AND analysis_input_sha256=%s",
                            (project_run.run_id, digest)).fetchone()
    risk = ProjectRiskSnapshot(project_run.run_id, project_run.season_type, project_run.season_year,
        project_run.as_of, project_run.source_runs, digest, project_pks, risk_rows_digest([risk_row]))
    return risk


def test_registered_findings_uses_real_t53_t54_and_replays_zero_and_rows_read_only():
    url = os.environ["T59_FIXTURE_DATABASE_URL"]
    validate_local_test_database(url)
    # This is the explicitly disposable T5.9 fixture database. Reset only its
    # Horizon-owned schemas so the fresh-source/no-SOW proof is deterministic.
    with psycopg.connect(url) as conn:
        for schema in ("horizon_api", "horizon_ranking", "horizon_projects", "horizon_gt_features"):
            conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    postgres = PostgresResource(database_url=url)
    postgres.ensure_schema()
    project_pk, repo = f"t59-{uuid4()}", f"repo-{uuid4().hex[:8]}"
    no_sow_pk = f"t59-empty-{uuid4()}"
    as_of = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(minutes=1)
    org, _source_run = _seed(url, project_pk, repo, 83, as_of)
    _add_no_sow_project(url, no_sow_pk, f"org-{no_sow_pk}", f"empty-{uuid4().hex[:8]}")
    body = "Section API: deliver dashboard @alex."
    content = _pdf(body)
    document = {"sow_id": f"sow-{uuid4()}", "project_pk": project_pk,
        "season_type": "FALL", "season_year": 2026, "file_name": "synthetic.pdf",
        "content_type": "application/pdf", "sha256": hashlib.sha256(content).hexdigest(),
        "size_bytes": len(content), "uploaded_by": "uploader", "uploaded_at": as_of,
        "download_url": "https://download.fixture.invalid/source"}
    portal, t54_client = _Portal(document, content), _Claude(83, repo)
    resources = {"postgres": postgres, "peopleportal": portal, "breakdown_client": t54_client}
    run_config = {"ops": {
        "horizon_projects__sow_documents": {"config": {"season_type": "FALL", "season_year": 2026}},
        "horizon_projects__project_run": {"config": {"season_type": "FALL", "season_year": 2026,
                                                         "as_of": as_of.isoformat()}},
    }}
    result = materialize(ASSETS, resources=resources, run_config=run_config, raise_on_error=False)
    assert result.success, result.all_events
    project_run = result.output_for_node("horizon_projects__project_run")
    project_pks = tuple(sorted((project_pk, no_sow_pk)))
    risk = _risk_boundary_fixture(url, project_run, project_pks, project_pk)
    with psycopg.connect(url) as conn:
        conn.execute("""INSERT INTO horizon_gt_features.gitea_pull_requests
          (organization,repository,number,title,body,author_login,state,merged,created_at,merged_at,
           closed_at,base_branch,head_branch,html_url,retrieved_at)
          VALUES (%s,%s,170,'Old-created recent merge','private body','author','closed',TRUE,
            TIMESTAMPTZ '2025-01-01 00:00:00+00',%s,%s,'main','feature',%s,%s)""",
            (org, repo, as_of - timedelta(days=1), as_of,
             f"https://gitea.fixture.invalid/{org}/{repo}/pulls/170", as_of))

    client = _FindingsClient(org, repo)
    actual_tasks = result.output_for_node("horizon_projects__sow_tasks")
    actual_matches = result.output_for_node("horizon_projects__sow_task_matches")
    actual_status = result.output_for_node("horizon_projects__sow_task_status")
    # Inject a same-project match for an unselected historical task. The
    # current T5.4 positive selected-task match to PR83 remains intact.
    with psycopg.connect(url) as conn:
        old_breakdown = conn.execute("""INSERT INTO horizon_projects.sow_breakdowns
          (sow_id,sha256,model,prompt_version,warnings,raw_output,status)
          SELECT sow_id,sha256,'stub','historical-counter-version','[]','{}','complete'
            FROM horizon_projects.sow_documents WHERE project_pk=%s AND is_current
          RETURNING breakdown_id""", (project_pk,)).fetchone()[0]
        old_task = conn.execute("""INSERT INTO horizon_projects.sow_tasks
          (breakdown_id,project_pk,task_key,title,description,acceptance_criteria,
           deliverable_type,milestone,due_date,due_date_source,source_ref,sort_order)
          VALUES (%s,%s,'HISTORY-1','Historical task','','','code',NULL,NULL,'none','History',0)
          RETURNING task_id""", (old_breakdown, project_pk)).fetchone()[0]
        conn.execute("""INSERT INTO horizon_projects.sow_task_matches
          (run_id,task_id,organization,repository,pr_number,confidence,reason)
          VALUES (%s,%s,%s,%s,170,'high','Historical foreign task cannot suppress the current unmatched PR')""",
          (project_run.run_id, old_task, org, repo))
    with pytest.raises(Failure, match="exact selected task/project"):
        sow_findings.op.compute_fn.decorated_fn(_context(result.run_id), project_run,
            actual_tasks, actual_matches, actual_status, risk, client, postgres)
    assert not client.messages.calls
    with psycopg.connect(url) as conn:
        assert conn.execute("SELECT count(*) FROM horizon_projects.sow_findings WHERE run_id=%s",
                            (project_run.run_id,)).fetchone()[0] == 0
        assert conn.execute("SELECT findings_manifest FROM horizon_projects.project_runs WHERE run_id=%s",
                            (project_run.run_id,)).fetchone()[0] == {}
        conn.execute("DELETE FROM horizon_projects.sow_task_matches WHERE run_id=%s AND task_id=%s",
                     (project_run.run_id, old_task))
    failed_client = _NetworkFailingClient(org, repo)
    with pytest.raises(Failure, match="model request failed after two bounded attempts") as failure:
        sow_findings.op.compute_fn.decorated_fn(_context(result.run_id), project_run,
            actual_tasks, actual_matches, actual_status, risk, failed_client, postgres)
    assert len(failed_client.messages.calls) == 2
    assert "synthetic private provider transport details" not in str(failure.value)
    with psycopg.connect(url) as conn:
        assert conn.execute("SELECT count(*) FROM horizon_projects.sow_findings WHERE run_id=%s",
                            (project_run.run_id,)).fetchone()[0] == 0
        assert conn.execute("SELECT findings_manifest FROM horizon_projects.project_runs WHERE run_id=%s",
                            (project_run.run_id,)).fetchone()[0] == {}
    invalid_client = _InvalidFindingsClient(org, repo)
    invalid_client.messages.create = lambda **kwargs: (
        invalid_client.messages.calls.append(kwargs) or
        SimpleNamespace(content=[SimpleNamespace(type="tool_use", name="record_sow_findings",
                                                 input={"findings": [{"invalid": True}]})]))
    with pytest.raises(Failure, match="invalid findings twice"):
        sow_findings.op.compute_fn.decorated_fn(_context(result.run_id), project_run,
            actual_tasks, actual_matches, actual_status, risk, invalid_client, postgres)
    assert len(invalid_client.messages.calls) == 2
    with psycopg.connect(url) as conn:
        assert conn.execute("SELECT count(*) FROM horizon_projects.sow_findings WHERE run_id=%s",
                            (project_run.run_id,)).fetchone()[0] == 0
        assert conn.execute("SELECT findings_manifest FROM horizon_projects.project_runs WHERE run_id=%s",
                            (project_run.run_id,)).fetchone()[0] == {}

    # Force the second SQL insert to fail. The first insert and manifest must
    # roll back together, leaving this same business run safe to retry.
    with psycopg.connect(url) as conn:
        conn.execute("""CREATE FUNCTION horizon_projects.t59_test_reject_insert() RETURNS trigger
          LANGUAGE plpgsql AS $$ BEGIN
            IF NEW.finding_type='unplanned_work' THEN RAISE EXCEPTION 'injected T5.9 insert failure'; END IF;
            RETURN NEW;
          END $$""")
        conn.execute("""CREATE TRIGGER t59_test_reject_insert BEFORE INSERT
          ON horizon_projects.sow_findings FOR EACH ROW
          EXECUTE FUNCTION horizon_projects.t59_test_reject_insert()""")
    with pytest.raises(psycopg.Error, match="injected T5.9 insert failure"):
        sow_findings.op.compute_fn.decorated_fn(_context(result.run_id), project_run,
            actual_tasks, actual_matches, actual_status, risk, client, postgres)
    with psycopg.connect(url) as conn:
        conn.execute("DROP TRIGGER t59_test_reject_insert ON horizon_projects.sow_findings")
        conn.execute("DROP FUNCTION horizon_projects.t59_test_reject_insert()")
        assert conn.execute("SELECT count(*) FROM horizon_projects.sow_findings WHERE run_id=%s",
                            (project_run.run_id,)).fetchone()[0] == 0
        assert conn.execute("SELECT findings_manifest FROM horizon_projects.project_runs WHERE run_id=%s",
                            (project_run.run_id,)).fetchone()[0] == {}

    snapshot = sow_findings.op.compute_fn.decorated_fn(_context(result.run_id), project_run,
        actual_tasks, actual_matches, actual_status, risk, client, postgres)
    assert len(client.messages.calls) == 2  # one rolled-back call, then one successful retry
    prompt_payload = client.messages.calls[0]["messages"][0]["content"]
    payload = json.loads(prompt_payload)
    assert payload["risk_flags"] == [{"key": "fixture_observed", "severity": "warning",
        "message": "A fixture risk message with no private contact details."}]
    assert "risk-private@example.invalid" not in prompt_payload
    assert '"number":170' in prompt_payload
    assert "private@example.invalid" not in prompt_payload
    assert "raw@example.invalid" not in prompt_payload
    assert snapshot.project_states == {project_pk: "complete", no_sow_pk: "no_sow"}
    assert snapshot.project_counts[project_pk] == 2
    assert snapshot.project_counts[no_sow_pk] == 0
    with postgres.connect() as conn:
        replay_inputs = _load_inputs(conn, project_run, risk)
        replay_rows = _sql_findings(conn, project_run.run_id)
        replay_manifest = _validate_existing_manifest(
            replay_inputs["run_meta"]["findings_manifest"], replay_rows, replay_inputs, project_run)
        _validate_rows(replay_rows, replay_inputs, project_run, None)
    assert replay_manifest == snapshot
    with postgres.connect() as conn:
        immutable = _load_immutable_replay(conn, project_run, risk)
    assert immutable == snapshot
    check = sow_findings_integrity.op.compute_fn.decorated_fn(
        _context(result.run_id), snapshot, project_run, risk, postgres)
    assert check.passed

    with psycopg.connect(url) as conn:
        rows = conn.execute("""SELECT project_pk,finding_type,task_ids,pr_refs,review_status
            FROM horizon_projects.sow_findings WHERE run_id=%s ORDER BY finding_type""",
            (project_run.run_id,)).fetchall()
        manifest = conn.execute("SELECT findings_manifest FROM horizon_projects.project_runs WHERE run_id=%s",
                                (project_run.run_id,)).fetchone()[0]
        assert len(rows) == 2
        assert {row[1] for row in rows} == {"evidence_gap", "unplanned_work"}
        assert all(row[4] == "open" for row in rows)
        assert manifest["projects"][no_sow_pk]["state"] == "no_sow"
        assert manifest["projects"][no_sow_pk]["finding_count"] == 0

    # A new Dagster child execution replays the same immutable business run;
    # a later parser version and changed current roster cannot replace it.
    with psycopg.connect(url) as conn:
        conn.execute("UPDATE horizon_projects.project_runs SET status='computed' WHERE run_id=%s",
                     (project_run.run_id,))
        conn.execute("""UPDATE horizon_projects.sow_breakdowns SET prompt_version='future-test-version'
          WHERE sow_id IN (SELECT sow_id FROM horizon_projects.sow_documents
                            WHERE project_pk=%s AND is_current)
            AND prompt_version=%s""", (project_pk, SOW_BREAKDOWN_PROMPT_VERSION))
        conn.execute("UPDATE horizon_gt_features.projects SET archived=TRUE WHERE project_pk=%s",
                     (project_pk,))
    replay = sow_findings.op.compute_fn.decorated_fn(_context("new-child-execution"), project_run,
        actual_tasks, actual_matches, actual_status, risk, client, postgres)
    assert replay == snapshot
    assert len(client.messages.calls) == 2
    check2 = sow_findings_integrity.op.compute_fn.decorated_fn(
        _context("new-child-execution"), replay, project_run, risk, postgres)
    assert check2.passed

    # Tampered persisted input proof is rejected before provider use or writes.
    with psycopg.connect(url) as conn:
        conn.execute("UPDATE horizon_projects.project_runs SET analysis_input_sha256=%s WHERE run_id=%s",
                     ("f" * 64, project_run.run_id))
    with pytest.raises(Failure, match="fingerprint"):
        sow_findings.op.compute_fn.decorated_fn(_context("tampered-child"), project_run,
            actual_tasks, actual_matches, actual_status, risk, client, postgres)
    assert len(client.messages.calls) == 2

