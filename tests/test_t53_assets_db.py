"""Registered-asset T5.3 acceptance against an explicitly task-owned local PG."""
import hashlib
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta, date, datetime, timezone
from io import BytesIO
from types import SimpleNamespace
from urllib.parse import urlparse
from uuid import uuid4

import psycopg
import pytest
from dagster import DagsterInstance, materialize
from docx import Document
from reportlab.pdfgen import canvas
from psycopg.types.json import Jsonb

from pipeline.assets.persistence import feature_store_schema
from pipeline.projects.assets import project_run, sow_documents, sow_tasks
from pipeline.projects.assets import ProjectRun, SowDocumentRef
from pipeline.projects.sow_breakdown import PROMPT_VERSION
from pipeline.checks import sow_fetch_integrity, sow_task_integrity
from pipeline.storage import PostgresResource

pytestmark = pytest.mark.skipif(not os.environ.get("HORIZON_TEST_DATABASE_URL"), reason="requires task-owned Postgres 55467")
ASSETS = [feature_store_schema, sow_documents, project_run, sow_tasks]


def _pdf(text: str) -> bytes:
    output = BytesIO()
    pdf = canvas.Canvas(output)
    pdf.drawString(50, 740, text)
    pdf.showPage()
    pdf.save()
    return output.getvalue()


def _docx(text: str) -> bytes:
    output = BytesIO()
    document = Document()
    document.add_heading("Synthetic SOW", level=1)
    document.add_paragraph(text)
    document.save(output)
    return output.getvalue()


class FakePeoplePortal:
    def __init__(self, rows, content_by_id):
        self.rows = rows
        self.content_by_id = content_by_id
        self.get_calls = 0
        self.download_urls = []
        self.fail = False

    def get_sows(self, season_type, season_year):
        if self.fail:
            raise RuntimeError("synthetic People Portal transport failure")
        self.get_calls += 1
        return [dict(row, download_url=f"https://s3.fixture.invalid/fresh/{self.get_calls}/{row['sow_id']}") for row in self.rows]

    def download_sow(self, url):
        self.download_urls.append(url)
        assert "/source/" not in url, "breakdown must not reuse the source-stage URL"
        sow_id = urlparse(url).path.rsplit("/", 1)[-1]
        return self.content_by_id[sow_id]


class FakeMessages:
    def __init__(self):
        self.calls = []
        self.fail_project_once = True

    def create(self, **kwargs):
        self.calls.append(kwargs)
        project = kwargs["messages"][0]["content"][0]["text"]
        if "Failure Project" in project and self.fail_project_once:
            self.fail_project_once = False
            raise RuntimeError("synthetic Claude project error")
        body = "Section API: deliver dashboard @alex by November 20, 2026."
        task = {"task_key": "API-1", "title": "Deliver dashboard", "description": "Ship the dashboard.",
                "acceptance_criteria": "Dashboard is reachable.", "deliverable_type": "code", "milestone": "API",
                "due_date": "2026-11-20", "due_date_source": "stated", "source_ref": "Section API",
                "assignees": [{"user_pk": None, "username": "alex", "source_text": body, "source_ref": "Section API"}]}
        tasks = [task]
        if getattr(self, "two_tasks", False):
            tasks.append({**task, "task_key": "TASK-2", "title": "Write docs", "assignees": []})
        return SimpleNamespace(content=[SimpleNamespace(type="tool_use", name="sow_breakdown", input={"tasks": tasks, "warnings": []})])


class FakeBreakdownResource:
    def __init__(self):
        self.messages = FakeMessages()

    def require_model(self):
        return "stub-claude-model"

    def client(self):
        return self


def _metadata(sow_id, project_pk, season_year, content, file_name="sow.pdf", uploaded_by="uploader-1"):
    content_type = "application/pdf" if file_name.endswith(".pdf") else "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
    return {"sow_id": sow_id, "project_pk": project_pk, "season_type": "FALL", "season_year": season_year,
            "file_name": file_name, "content_type": content_type, "sha256": hashlib.sha256(content).hexdigest(),
            "size_bytes": len(content), "uploaded_by": uploaded_by,
            "uploaded_at": datetime(2026, 11, 1, tzinfo=timezone.utc),
            "download_url": f"https://s3.fixture.invalid/source/{sow_id}"}


def _seed_project(url, project_pk, friendly_name, season_year, username="alex"):
    resource = PostgresResource(database_url=url)
    resource.ensure_schema()
    with psycopg.connect(url) as connection:
        connection.execute("""INSERT INTO horizon_gt_features.projects
            (project_pk,season_type,season_year,name,gitea_org,friendly_name,window_start,window_end,archived,retrieved_at)
            VALUES (%s,'FALL',%s,%s,%s,%s,%s,%s,FALSE,now())
            ON CONFLICT (project_pk) DO UPDATE SET season_type=EXCLUDED.season_type,season_year=EXCLUDED.season_year,
              name=EXCLUDED.name,gitea_org=EXCLUDED.gitea_org,friendly_name=EXCLUDED.friendly_name,
              window_start=EXCLUDED.window_start,window_end=EXCLUDED.window_end,archived=FALSE,retrieved_at=now()""",
            (project_pk, season_year, friendly_name, f"org-{project_pk}", friendly_name,
             date(season_year, 8, 31), date(season_year, 12, 11)))
        connection.execute("""INSERT INTO horizon_gt_features.project_members
            (project_pk,authentik_user_pk,username,email,display_name,roles,role_titles,tenure_semesters,role_mapping_version,retrieved_at)
            VALUES (%s,'user-100',%s,'test@example.invalid','Alex',ARRAY['engineer'],%s,1,'fixture-v1',now())
            ON CONFLICT (project_pk,authentik_user_pk) DO UPDATE SET username=EXCLUDED.username""",
            (project_pk, username, Jsonb({})))


def _seed_pipeline_run(url, run_id, org, repo, completed_at):
    with psycopg.connect(url) as connection:
        connection.execute("""INSERT INTO horizon_gt_features.pipeline_runs
            (run_id,status,organization,repository,default_branch,source_commit_sha,source_retrieved_at,
             files_tracked,files_captured,files_skipped_binary,files_empty,files_failed,roster_source,
             roster_retrieved_at,completed_at)
            VALUES (%s,'complete',%s,%s,'main','fixture-sha',%s,0,0,0,0,0,'fixture',%s,%s)
            ON CONFLICT (run_id) DO UPDATE SET completed_at=EXCLUDED.completed_at""",
            (run_id, org, repo, completed_at, completed_at, completed_at))


def _run(url, portal, breakdown, year, *, fail_at_asset=None):
    resources = {"postgres": PostgresResource(database_url=url), "peopleportal": portal,
                 "breakdown_client": breakdown}
    run_config = {"ops": {"horizon_projects__sow_documents": {"config": {"season_type": "FALL", "season_year": year}},
                           "horizon_projects__project_run": {"config": {"season_type": "FALL", "season_year": year}}}}
    with DagsterInstance.ephemeral() as instance:
        result = materialize(ASSETS, resources=resources, run_config=run_config,
                             instance=instance, raise_on_error=False)
    if fail_at_asset:
        assert not result.success
    else:
        assert result.success, result.all_events
    return result


def _asset_metadata(result, asset_key):
    event = next(event for event in result.get_asset_materialization_events()
                 if event.asset_key.to_user_string() == asset_key)
    return event.event_specific_data.materialization.metadata


def _replay_source_asset(url, run_id, rows, contents, year):
    from pipeline.projects.assets import SowRunConfig

    class ReplayProvider(FakePeoplePortal):
        def get_sows(self, season_type, season_year):
            self.get_calls += 1
            return [dict(row, download_url=f"https://s3.fixture.invalid/replay/{run_id}/{row['sow_id']}") for row in self.rows]

    portal = ReplayProvider(rows, contents)
    output_metadata = {}
    context = SimpleNamespace(run=SimpleNamespace(run_id=run_id),
                              add_output_metadata=lambda values: output_metadata.update(values))
    refs = sow_documents.op.compute_fn.decorated_fn(
        context, SowRunConfig(season_type="FALL", season_year=year), portal,
        PostgresResource(database_url=url))
    return refs, portal, output_metadata


def test_sows_of_projects_switched_off_never_enter_the_pipeline(monkeypatch):
    """Left-out and no-progress-list projects lose their stored SOW too, and get it back when switched on."""
    from pipeline import project_settings
    url, year = os.environ["HORIZON_TEST_DATABASE_URL"], 2031
    kept, out, research = (f"t53-{name}-{uuid4()}" for name in ("kept", "out", "research"))
    for project_pk in (kept, out, research):
        _seed_project(url, project_pk, project_pk, year)
    content = {f"sow-{pk}": _pdf(pk) for pk in (kept, out, research)}
    rows = [_metadata(f"sow-{pk}", pk, year, content[f"sow-{pk}"]) for pk in (kept, out, research)]

    def fetch():
        refs, portal, _ = _replay_source_asset(url, str(uuid4()), rows, content, year)
        with psycopg.connect(url) as connection:
            current = {row[0] for row in connection.execute("""SELECT project_pk FROM horizon_projects.sow_documents
                WHERE season_year=%s AND is_current""", (year,)).fetchall()}
        assert {ref.project_pk for ref in refs} == current and len(portal.download_urls) == len(current)
        return current

    assert fetch() == {kept, out, research}
    with psycopg.connect(url) as connection:
        connection.execute("UPDATE horizon_gt_features.projects SET archived=TRUE WHERE project_pk=%s", (out,))
    monkeypatch.setattr(project_settings, "load_project_settings",
                        lambda: project_settings.ProjectSettings(no_progress_list=frozenset({research})))
    assert fetch() == {kept}
    with psycopg.connect(url) as connection:
        connection.execute("UPDATE horizon_gt_features.projects SET archived=FALSE WHERE project_pk=%s", (out,))
    monkeypatch.undo()
    assert fetch() == {kept, out, research}


def test_registered_assets_source_proof_replacement_history_cache_failure_isolation_and_empty_export():
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    year = 2026
    project_ok, project_bad = f"t53-ok-{uuid4()}", f"t53-bad-{uuid4()}"
    _seed_project(url, project_ok, "Synthetic API Project", year)
    _seed_project(url, project_bad, "Failure Project", year)
    org_ok, repo_ok = f"org-{project_ok}", f"repo-{project_ok}"
    org_bad, repo_bad = f"org-{project_bad}", f"repo-{project_bad}"
    with psycopg.connect(url) as connection:
        for project_pk, org, repo in ((project_ok, org_ok, repo_ok), (project_bad, org_bad, repo_bad)):
            connection.execute("""INSERT INTO horizon_gt_features.project_repositories
                (project_pk,organization,repository,default_branch,retrieved_at)
                VALUES (%s,%s,%s,'main',now())
                ON CONFLICT(organization,repository) DO UPDATE SET project_pk=EXCLUDED.project_pk""",
                (project_pk, org, repo))
        connection.execute("""INSERT INTO horizon_gt_features.projects
            (project_pk,season_type,season_year,name,gitea_org,friendly_name,window_start,window_end,archived,retrieved_at)
            VALUES ('t53-other-season','SPRING',2026,'Spring Project','spring-org','Spring Project','2026-01-01','2026-05-01',FALSE,now())
            ON CONFLICT(project_pk) DO NOTHING""")
        connection.execute("""INSERT INTO horizon_gt_features.project_repositories
            (project_pk,organization,repository,default_branch,retrieved_at)
            VALUES ('t53-other-season','spring-org','spring-repo','main',now())
            ON CONFLICT(organization,repository) DO UPDATE SET project_pk=EXCLUDED.project_pk""")
    # The project run's as_of defaults to now, so keep "future" ahead of the real clock.
    now = datetime.now(timezone.utc)
    old_at, latest_at, future_at = now - timedelta(days=18), now - timedelta(days=15), now + timedelta(days=7)
    old_run, latest_run, future_run = f"t53-old-{uuid4()}", f"t53-latest-{uuid4()}", f"t53-future-{uuid4()}"
    for source_run_id, completed_at in ((old_run, old_at), (latest_run, latest_at), (future_run, future_at)):
        _seed_pipeline_run(url, source_run_id, org_ok, repo_ok, completed_at)
    _seed_pipeline_run(url, f"t53-spring-{uuid4()}", "spring-org", "spring-repo", latest_at)
    ok_bytes = _pdf("Section API: deliver dashboard @alex by November 20, 2026.")
    bad_bytes = _docx("Section Notes: write operational guide.")
    sow_ok, sow_bad, sow_replacement = f"sow-ok-{uuid4()}", f"sow-bad-{uuid4()}", f"sow-ok-replacement-{uuid4()}"
    rows = [_metadata(sow_ok, project_ok, year, ok_bytes), _metadata(sow_bad, project_bad, year, bad_bytes, "sow.docx")]
    portal = FakePeoplePortal(rows, {sow_ok: ok_bytes, sow_bad: bad_bytes})
    breakdown = FakeBreakdownResource()

    first = _run(url, portal, breakdown, year)
    first_run_id = first.run_id
    first_task_metadata = _asset_metadata(first, "horizon_projects/sow_tasks")
    assert first_task_metadata["tasks"].value == 1
    assert first_task_metadata["selected_breakdowns"].value == 1
    assert first_task_metadata["missing_breakdowns"].value == 1
    with psycopg.connect(url) as connection:
        sow_rows = connection.execute("""SELECT sow_id,project_pk,season_type,season_year,file_name,content_type,
            sha256,uploaded_by_pk,uploaded_at FROM horizon_projects.sow_documents
            WHERE last_seen_fetch_run_id=%s ORDER BY sow_id""", (first_run_id,)).fetchall()
        project_row = connection.execute("SELECT season_type,season_year,as_of,source_runs,status FROM horizon_projects.project_runs WHERE run_id=%s",
                                         (first_run_id,)).fetchone()
    sow_refs = [SowDocumentRef(*row) for row in sow_rows]
    check_context = SimpleNamespace(run=SimpleNamespace(run_id=first_run_id))
    source_check = sow_fetch_integrity.op.compute_fn.decorated_fn(
        check_context, sow_refs, PostgresResource(database_url=url))
    task_check = sow_task_integrity.op.compute_fn.decorated_fn(
        check_context, {}, ProjectRun(first_run_id, *project_row), PostgresResource(database_url=url))
    assert source_check.passed and source_check.metadata["sow_documents"].value == 2
    assert task_check.passed and task_check.metadata["tasks"].value == 1
    assert task_check.metadata["missing_breakdowns"].value == 1
    assert portal.get_calls == 3  # source export, then a fresh metadata fetch per uncached project
    assert len(portal.download_urls) == 4  # two source validation downloads plus two fresh breakdown downloads
    assert all("/fresh/" in value for value in portal.download_urls)
    with psycopg.connect(url) as connection:
        source_runs = connection.execute("SELECT source_runs FROM horizon_projects.project_runs WHERE run_id=%s", (first_run_id,)).fetchone()[0]
        assert source_runs[f"{org_ok}/{repo_ok}"] == latest_run
        assert f"{org_ok}/{repo_ok}" in source_runs and "spring-org/spring-repo" not in source_runs
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.source_fetch_runs WHERE dagster_run_id=%s AND source_key='sows' AND status='complete'", (first_run_id,)).fetchone()[0] == 1
        assert connection.execute("SELECT row_counts FROM horizon_gt_features.source_fetch_runs WHERE dagster_run_id=%s AND source_key='sows'", (first_run_id,)).fetchone()[0] == {"sow_documents": 2}
        assert connection.execute("SELECT count(*) FROM horizon_projects.sow_documents WHERE last_seen_fetch_run_id=%s", (first_run_id,)).fetchone()[0] == 2
        task = connection.execute("""SELECT t.task_key,t.assignee_pks,t.assignee_evidence,d.raw_output,d.model,d.prompt_version
            FROM horizon_projects.sow_tasks t JOIN horizon_projects.sow_breakdowns d USING (breakdown_id)
            WHERE t.project_pk=%s""", (project_ok,)).fetchone()
        assert task[0:3] == ("API-1", ["user-100"], [{"source_text": "Section API: deliver dashboard @alex by November 20, 2026.", "source_ref": "Section API", "resolution": {"claimed_user_pk": None, "claimed_username": "alex", "resolved_user_pk": "user-100"}, "status": "resolved"}])
        assert task[4:] == ("stub-claude-model", PROMPT_VERSION)
        assert connection.execute("SELECT count(*) FROM horizon_projects.sow_breakdowns WHERE sow_id=%s AND status='failed'", (sow_bad,)).fetchone()[0] == 1
        assert connection.execute("SELECT count(*) FROM horizon_projects.project_runs WHERE run_id=%s AND status='running'", (first_run_id,)).fetchone()[0] == 1
    success_calls = sum("Synthetic API Project" in call["messages"][0]["content"][0]["text"] for call in breakdown.messages.calls)
    assert success_calls == 2  # The short fixture plan receives one teaching-week coverage retry.

    before_downloads, before_calls = len(portal.download_urls), len(breakdown.messages.calls)
    retry = _run(url, portal, breakdown, year)
    retry_task_metadata = _asset_metadata(retry, "horizon_projects/sow_tasks")
    assert retry_task_metadata["tasks"].value == 2
    assert retry_task_metadata["selected_breakdowns"].value == 2
    assert retry_task_metadata["cached_sha_prompt_matches"].value == 1
    assert len(portal.download_urls) == before_downloads + 3  # two source validations; failed SOW retries one fresh download
    assert len(breakdown.messages.calls) == before_calls + 2  # only failed project retries, including its coverage retry
    with psycopg.connect(url) as connection:
        assert connection.execute("SELECT count(*) FROM horizon_projects.sow_tasks WHERE project_pk=%s", (project_ok,)).fetchone()[0] == 1
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.source_fetch_runs WHERE dagster_run_id=%s AND source_key='sows'", (retry.run_id,)).fetchone()[0] == 1

    # A corrected SOW is held while the semester keeps its first breakdown (2026-12-24 decision):
    # the broken-down document stays current and the revision waits for an admin.
    replacement_bytes = _pdf("Section API: new upload; deliver the dashboard by December 1, 2026.")
    replacement = _metadata(sow_replacement, project_ok, year, replacement_bytes)
    portal.rows = [replacement, rows[1]]
    portal.content_by_id[sow_replacement] = replacement_bytes
    _run(url, portal, breakdown, year)
    with psycopg.connect(url) as connection:
        assert connection.execute("SELECT sow_id FROM horizon_projects.sow_documents WHERE project_pk=%s AND is_current", (project_ok,)).fetchall() == [(sow_ok,)]
        assert connection.execute("SELECT count(*) FROM horizon_projects.sow_tasks WHERE project_pk=%s", (project_ok,)).fetchone()[0] == 1
        assert connection.execute("""UPDATE horizon_projects.sow_revisions SET accepted_at=now(),accepted_by='test'
            WHERE project_pk=%s AND pending_sow_id=%s AND held_sow_id=%s""", (project_ok, sow_replacement, sow_ok)).rowcount == 1

    # Once accepted, the corrected SOW with a new source ID is current while its old breakdown
    # and task remain reachable through their historical foreign keys.
    replacement_run = _run(url, portal, breakdown, year)
    with psycopg.connect(url) as connection:
        assert connection.execute("SELECT sow_id,is_current FROM horizon_projects.sow_documents WHERE project_pk=%s AND sow_id IN (%s,%s) ORDER BY sow_id", (project_ok, sow_ok, sow_replacement)).fetchall() == [(sow_ok, False), (sow_replacement, True)]
        assert connection.execute("SELECT count(*) FROM horizon_projects.sow_tasks WHERE project_pk=%s", (project_ok,)).fetchone()[0] == 2

    # A validated empty export is successful provenance and deactivates rows.
    portal.rows = []
    empty = _run(url, portal, breakdown, year)
    with psycopg.connect(url) as connection:
        assert connection.execute("SELECT row_counts FROM horizon_gt_features.source_fetch_runs WHERE dagster_run_id=%s AND source_key='sows'", (empty.run_id,)).fetchone()[0] == {"sow_documents": 0}
        assert connection.execute("SELECT count(*) FROM horizon_projects.sow_documents WHERE season_type='FALL' AND season_year=%s AND is_current", (year,)).fetchone()[0] == 0
        assert connection.execute("SELECT count(*) FROM horizon_projects.sow_tasks WHERE project_pk=%s", (project_ok,)).fetchone()[0] == 2

    # Replaying either a completed empty export or older nonempty export is
    # read-only after a later fetch has established the current marker.
    with psycopg.connect(url) as connection:
        before = connection.execute("""SELECT sow_id,is_current,last_seen_fetch_run_id,retrieved_at
            FROM horizon_projects.sow_documents WHERE season_type='FALL' AND season_year=%s ORDER BY sow_id""", (year,)).fetchall()
    empty_refs, empty_portal, empty_meta = _replay_source_asset(url, empty.run_id, [], {}, year)
    assert empty_refs == [] and empty_portal.download_urls == [] and empty_meta["replay"].value is True
    old_rows = [rows[0], rows[1]]
    old_refs, old_portal, old_meta = _replay_source_asset(url, first_run_id, old_rows,
        {sow_ok: ok_bytes, sow_bad: bad_bytes}, year)
    assert len(old_refs) == 2 and len(old_portal.download_urls) == 2 and old_meta["replay"].value is True
    with psycopg.connect(url) as connection:
        after = connection.execute("""SELECT sow_id,is_current,last_seen_fetch_run_id,retrieved_at
            FROM horizon_projects.sow_documents WHERE season_type='FALL' AND season_year=%s ORDER BY sow_id""", (year,)).fetchall()
        assert after == before
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.source_fetch_runs WHERE dagster_run_id=%s AND source_key='sows'", (replacement_run.run_id,)).fetchone()[0] == 1
        assert connection.execute("SELECT count(*) FROM horizon_projects.sow_documents WHERE last_seen_fetch_run_id=%s", (replacement_run.run_id,)).fetchone()[0] == 2

    # A failed export is tested at the asset compute boundary below; it occurs
    # before a connection is opened, so no proof or source mutation is possible.
    assert first_run_id != replacement_run.run_id


def test_signals_stage_reconciles_against_the_pools_source_proof():
    """Stage 2 reads persisted SOW rows and fetches nothing, so its proof is the pool's source run."""
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    year = 2031  # its own season: the other tests here read every current FALL 2026 SOW
    project = f"t53-signals-{uuid4()}"
    _seed_project(url, project, "Signals Project", year)
    content = _pdf("Section API: deliver dashboard by November 20, 2026.")
    sow_id = f"sow-signals-{uuid4()}"
    pool = _run(url, FakePeoplePortal([_metadata(sow_id, project, year, content)], {sow_id: content}),
                FakeBreakdownResource(), year)
    with psycopg.connect(url) as connection:
        rows = connection.execute("""SELECT sow_id,project_pk,season_type,season_year,file_name,content_type,
            sha256,uploaded_by_pk,uploaded_at FROM horizon_projects.sow_documents
            WHERE season_type='FALL' AND season_year=%s AND is_current ORDER BY project_pk""", (year,)).fetchall()
    refs = [SowDocumentRef(*row) for row in rows]
    postgres = PostgresResource(database_url=url)
    check = sow_fetch_integrity.op.compute_fn.decorated_fn

    signals = SimpleNamespace(run=SimpleNamespace(run_id=f"signals-{uuid4()}", tags={
        "horizon/pool_run_id": str(uuid4()), "horizon/source_run_id": pool.run_id}))
    result = check(signals, refs, postgres)
    assert result.passed, result.description
    assert result.metadata["run_id"].value == pool.run_id

    # A run that is not a signals consumption still needs a proof from its own run.
    repository = SimpleNamespace(run=SimpleNamespace(run_id=f"repository-{uuid4()}", tags={
        "horizon/source_run_id": pool.run_id}))
    assert not check(repository, refs, postgres).passed


def test_transport_failure_has_no_success_proof_before_asset_opens_transaction():
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    from pipeline.projects.assets import SowRunConfig

    class FailedProvider:
        def get_sows(self, season_type, season_year):
            raise RuntimeError("synthetic transport failure")

    before = None
    with psycopg.connect(url) as connection:
        before = connection.execute("SELECT count(*) FROM horizon_gt_features.source_fetch_runs WHERE source_key='sows'").fetchone()[0]
    with pytest.raises(RuntimeError, match="transport failure"):
        sow_documents.op.compute_fn.decorated_fn(
            object(), SowRunConfig(season_type="FALL", season_year=2026),
            FailedProvider(), PostgresResource(database_url=url),
        )
    with psycopg.connect(url) as connection:
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.source_fetch_runs WHERE source_key='sows'").fetchone()[0] == before


def test_unavailable_sow_source_preserves_current_rows_and_records_materialization_status():
    from pipeline.projects.assets import SowRunConfig
    from pipeline.resources import SowSourceUnavailable

    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    year = 2026
    projects = [f"t53-outage-{uuid4()}" for _ in range(2)]
    for project_pk in projects:
        _seed_project(url, project_pk, "Outage Project", year)
    content = _pdf("Synthetic SOW retained during source outage.")
    sow_ids = [f"sow-outage-{uuid4()}" for _ in projects]
    run_id = f"t53-unavailable-{uuid4()}"
    with psycopg.connect(url) as connection:
        for project_pk, sow_id in zip(projects, sow_ids):
            row = _metadata(sow_id, project_pk, year, content)
            connection.execute("""INSERT INTO horizon_projects.sow_documents
                (sow_id,project_pk,season_type,season_year,file_name,content_type,sha256,uploaded_by_pk,
                 uploaded_at,retrieved_at,is_current,last_seen_fetch_run_id)
                VALUES (%s,%s,'FALL',%s,%s,%s,%s,%s,%s,now(),TRUE,%s)""",
                (sow_id, project_pk, year, row["file_name"], row["content_type"], row["sha256"],
                 row["uploaded_by"], row["uploaded_at"], run_id))

    class UnavailablePortal:
        def get_sows(self, *_args):
            raise SowSourceUnavailable("fixture offline")

    metadata = {}
    context = SimpleNamespace(run=SimpleNamespace(run_id=run_id + "-retry"),
                              log=SimpleNamespace(warning=lambda _message: None),
                              add_output_metadata=lambda values: metadata.update(values))
    refs = sow_documents.op.compute_fn.decorated_fn(
        context, SowRunConfig(season_type="FALL", season_year=year), UnavailablePortal(),
        PostgresResource(database_url=url))
    assert {ref.sow_id for ref in refs} == set(sow_ids)
    assert metadata["source_status"].value == "source_unavailable"
    with psycopg.connect(url) as connection:
        assert connection.execute("""SELECT sow_id,is_current,last_seen_fetch_run_id
            FROM horizon_projects.sow_documents WHERE sow_id=ANY(%s) ORDER BY sow_id""",
            (sow_ids,)).fetchall() == sorted((sow_id, True, run_id) for sow_id in sow_ids)
        assert connection.execute("""SELECT count(*) FROM horizon_gt_features.source_fetch_runs
            WHERE dagster_run_id=%s AND source_key='sows'""", (context.run.run_id,)).fetchone()[0] == 0


@pytest.mark.parametrize("prompt_version", ["sow-breakdown-v4", "sow-breakdown-v3"])
def test_unreadable_current_sow_reuses_latest_completed_breakdown(prompt_version):
    from pipeline.projects.assets import _selected_tasks
    from pipeline.resources import PeoplePortalError

    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    # Its own season per case: sow_tasks and _selected_tasks read every current SOW of a season.
    year = 2032 if prompt_version == "sow-breakdown-v4" else 2033
    project = f"t53-stale-{uuid4()}"
    _seed_project(url, project, "Stale Breakdown Project", year)
    content = _pdf("Synthetic SOW kept for stale reuse.")
    sow_id = f"sow-stale-{uuid4()}"
    row = _metadata(sow_id, project, year, content)
    with psycopg.connect(url) as connection:
        connection.execute("""INSERT INTO horizon_projects.sow_documents
            (sow_id,project_pk,season_type,season_year,file_name,content_type,sha256,uploaded_by_pk,
             uploaded_at,retrieved_at,is_current,last_seen_fetch_run_id)
            VALUES (%s,%s,'FALL',%s,%s,%s,%s,%s,%s,now(),TRUE,'stale-fixture')""",
            (sow_id, project, year, row["file_name"], row["content_type"], row["sha256"],
             row["uploaded_by"], row["uploaded_at"]))
        breakdown_id = connection.execute("""INSERT INTO horizon_projects.sow_breakdowns
            (sow_id,sha256,model,prompt_version,warnings,raw_output,status)
            VALUES (%s,%s,'fixture-model',%s,'[]'::jsonb,'{}'::jsonb,'complete') RETURNING breakdown_id""",
            (sow_id, row["sha256"], prompt_version)).fetchone()[0]
        connection.execute("""INSERT INTO horizon_projects.sow_tasks
            (breakdown_id,project_pk,task_key,title,description,acceptance_criteria,deliverable_type,
             milestone,due_date,due_date_source,source_ref,sort_order,assignee_pks,assignee_evidence)
            VALUES (%s,%s,'OLD-1','Cached task','Do the cached work.','The work is done.','code',
             'Milestone',%s,'stated','Section: fixture',0,'{}','[]'::jsonb)""",
            (breakdown_id, project, date(year, 11, 20)))

    class BrokenFilePortal:
        def get_sows(self, *_args):
            return [row]

        def download_sow(self, *_args):
            raise PeoplePortalError("fixture file unreadable")

    as_of = datetime(year, 11, 14, tzinfo=timezone.utc)
    run = ProjectRun(f"project-run-{uuid4()}", "FALL", year, as_of, {}, "running")
    output = {}
    context = SimpleNamespace(log=SimpleNamespace(warning=lambda _message: None),
                              add_output_metadata=lambda values: output.update(values))
    result = sow_tasks.op.compute_fn.decorated_fn(
        context, run, [SowDocumentRef(sow_id, project, "FALL", year, row["file_name"],
            row["content_type"], row["sha256"], row["uploaded_by"], row["uploaded_at"])],
        BrokenFilePortal(), FakeBreakdownResource(), PostgresResource(database_url=url))
    assert result["reused_stale"] == (1 if prompt_version != "sow-breakdown-v4" else 0)
    assert output["reused_stale_breakdowns"].value == result["reused_stale"]
    with psycopg.connect(url) as connection:
        selected = _selected_tasks(connection, run)
    assert [(task["task_key"], str(task["breakdown_id"])) for task in selected] == [("OLD-1", str(breakdown_id))]


def test_unreadable_current_sow_without_completed_breakdown_is_a_failure():
    from pipeline.resources import PeoplePortalError

    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    year = 2034  # its own season: sow_tasks counts every current SOW of a season
    project = f"t53-no-stale-{uuid4()}"
    _seed_project(url, project, "No Cached Breakdown", year)
    content = _pdf("Synthetic SOW with no saved breakdown.")
    sow_id = f"sow-no-stale-{uuid4()}"
    row = _metadata(sow_id, project, year, content)
    with psycopg.connect(url) as connection:
        connection.execute("""INSERT INTO horizon_projects.sow_documents
            (sow_id,project_pk,season_type,season_year,file_name,content_type,sha256,uploaded_by_pk,
             uploaded_at,retrieved_at,is_current,last_seen_fetch_run_id)
            VALUES (%s,%s,'FALL',%s,%s,%s,%s,%s,%s,now(),TRUE,'no-stale-fixture')""",
            (sow_id, project, year, row["file_name"], row["content_type"], row["sha256"],
             row["uploaded_by"], row["uploaded_at"]))

    class BrokenFilePortal:
        def get_sows(self, *_args):
            return [row]

        def download_sow(self, *_args):
            raise PeoplePortalError("fixture file unreadable")

    run = ProjectRun(f"project-run-{uuid4()}", "FALL", year,
                     datetime(year, 11, 14, tzinfo=timezone.utc), {}, "running")
    context = SimpleNamespace(log=SimpleNamespace(warning=lambda _message: None), add_output_metadata=lambda _values: None)
    result = sow_tasks.op.compute_fn.decorated_fn(
        context, run, [SowDocumentRef(sow_id, project, "FALL", year, row["file_name"],
            row["content_type"], row["sha256"], row["uploaded_by"], row["uploaded_at"])],
        BrokenFilePortal(), FakeBreakdownResource(), PostgresResource(database_url=url))
    assert result["failed_projects"] == 1
    assert result["reused_stale"] == 0


@pytest.mark.parametrize("older_empty", [False, True])
def test_late_older_fetch_cannot_replace_a_newer_committed_export(older_empty):
    from pipeline.projects.assets import SowRunConfig

    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    year = 2026
    project = f"t53-ordering-{uuid4()}"
    _seed_project(url, project, "Ordering Project", year)
    content = _pdf("Section API: replacement delivery")
    newer_row = _metadata(f"sow-newer-{uuid4()}", project, year, content)
    entered, release = threading.Event(), threading.Event()

    class PausedProvider(FakePeoplePortal):
        def get_sows(self, season_type, season_year):
            entered.set()
            assert release.wait(timeout=10)
            return super().get_sows(season_type, season_year)

    old_rows = [] if older_empty else [_metadata(f"sow-older-{uuid4()}", project, year, content)]
    old_id, new_id = f"t53-old-{uuid4()}", f"t53-new-{uuid4()}"
    old_portal = PausedProvider(old_rows, {row["sow_id"]: content for row in old_rows})
    new_portal = FakePeoplePortal([newer_row], {newer_row["sow_id"]: content})

    def run_old():
        context = SimpleNamespace(run=SimpleNamespace(run_id=old_id), add_output_metadata=lambda _values: None)
        return sow_documents.op.compute_fn.decorated_fn(
            context, SowRunConfig(season_type="FALL", season_year=year),
            old_portal, PostgresResource(database_url=url))

    with ThreadPoolExecutor(max_workers=1) as executor:
        pending_old = executor.submit(run_old)
        assert entered.wait(timeout=10)
        time.sleep(0.03)  # guarantee newer retrieval timestamp follows the paused request
        context = SimpleNamespace(run=SimpleNamespace(run_id=new_id), add_output_metadata=lambda _values: None)
        sow_documents.op.compute_fn.decorated_fn(context, SowRunConfig(season_type="FALL", season_year=year),
                                                   new_portal, PostgresResource(database_url=url))
        release.set()
        with pytest.raises(ValueError, match="Stale"):
            pending_old.result(timeout=10)
    with psycopg.connect(url) as connection:
        assert connection.execute("SELECT sow_id,is_current,last_seen_fetch_run_id FROM horizon_projects.sow_documents WHERE project_pk=%s",
                                  (project,)).fetchone() == (newer_row["sow_id"], True, new_id)
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.source_fetch_runs WHERE dagster_run_id=%s AND source_key='sows'",
                                  (old_id,)).fetchone()[0] == 0
        assert connection.execute("SELECT row_counts FROM horizon_gt_features.source_fetch_runs WHERE dagster_run_id=%s AND source_key='sows'",
                                  (new_id,)).fetchone()[0] == {"sow_documents": 1}


def test_later_task_insert_failure_rolls_back_and_reports_committed_sql_counts():
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    year = 2026
    project = f"t53-rollback-{uuid4()}"
    _seed_project(url, project, "Rollback Project", year)
    content = _pdf("Section API: ship a feature and write docs.")
    sow_id = f"sow-rollback-{uuid4()}"
    portal = FakePeoplePortal([_metadata(sow_id, project, year, content)], {sow_id: content})
    breakdown = FakeBreakdownResource()
    breakdown.messages.two_tasks = True
    trigger = f"fail_late_task_{uuid4().hex}"
    function = f"raise_late_task_{uuid4().hex}"
    with psycopg.connect(url) as connection:
        connection.execute(f"""CREATE FUNCTION horizon_projects.{function}() RETURNS trigger
            LANGUAGE plpgsql AS $$ BEGIN IF NEW.task_key='TASK-2' THEN RAISE EXCEPTION 'injected late task failure'; END IF; RETURN NEW; END $$""")
        connection.execute(f"CREATE TRIGGER {trigger} BEFORE INSERT ON horizon_projects.sow_tasks FOR EACH ROW EXECUTE FUNCTION horizon_projects.{function}()")
    try:
        result = _run(url, portal, breakdown, year)
    finally:
        with psycopg.connect(url) as connection:
            connection.execute(f"DROP TRIGGER IF EXISTS {trigger} ON horizon_projects.sow_tasks")
            connection.execute(f"DROP FUNCTION IF EXISTS horizon_projects.{function}()")
    metadata = _asset_metadata(result, "horizon_projects/sow_tasks")
    assert metadata["tasks"].value == 0
    assert metadata["newly_inserted_tasks"].value == 0
    assert metadata["missing_breakdowns"].value == 1
    assert metadata["failed_projects"].value == 1
    with psycopg.connect(url) as connection:
        assert connection.execute("SELECT count(*) FROM horizon_projects.sow_tasks t JOIN horizon_projects.sow_breakdowns b USING (breakdown_id) WHERE b.sow_id=%s AND b.status='complete'", (sow_id,)).fetchone()[0] == 0
        assert connection.execute("SELECT count(*) FROM horizon_projects.sow_tasks t JOIN horizon_projects.sow_breakdowns b USING (breakdown_id) WHERE b.sow_id=%s", (sow_id,)).fetchone()[0] == 0
        assert connection.execute("SELECT count(*) FROM horizon_projects.sow_breakdowns WHERE sow_id=%s AND status='failed'", (sow_id,)).fetchone()[0] == 1


def test_project_run_rejects_failed_computed_and_published_id_reopens():
    from dagster import Failure
    from pipeline.projects.assets import ProjectRunConfig

    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    for status in ("failed", "computed", "published"):
        run_id = f"t53-immutable-{status}-{uuid4()}"
        with psycopg.connect(url) as connection:
            connection.execute("""INSERT INTO horizon_projects.project_runs
                (run_id,season_type,season_year,as_of,source_runs,status)
                VALUES (%s,'FALL',2026,%s,'{}'::jsonb,%s)""",
                (run_id, datetime(2026, 11, 14, tzinfo=timezone.utc), status))
        context = SimpleNamespace(run=SimpleNamespace(run_id=run_id), add_output_metadata=lambda _metadata: None)
        with pytest.raises(Failure, match=f"is {status}"):
            project_run.op.compute_fn.decorated_fn(context,
                ProjectRunConfig(season_type="FALL", season_year=2026), "fixture-schema",
                PostgresResource(database_url=url))
