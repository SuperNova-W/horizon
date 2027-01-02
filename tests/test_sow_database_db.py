"""Private database SOW upload and download round-trip (requires TEST_POSTGRES_URL)."""
import json
import os
from pathlib import Path

import psycopg
import psycopg.conninfo
import pytest

from pipeline.authentik_roster import AuthentikRosterClient
from scripts.upload_sows import upload

ADMIN_URL = os.environ.get("TEST_POSTGRES_URL")
SCHEMA = Path(__file__).parents[1] / "pipeline" / "schema.sql"
pytestmark = pytest.mark.skipif(not ADMIN_URL, reason="TEST_POSTGRES_URL is not set")


@pytest.fixture
def empty_database():
    name = "hz_sow_test"
    with psycopg.connect(ADMIN_URL, autocommit=True) as admin:
        admin.execute(f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
        admin.execute(f"CREATE DATABASE {name}")
    url = psycopg.conninfo.make_conninfo(ADMIN_URL, dbname=name)
    with psycopg.connect(url) as connection:
        connection.execute(SCHEMA.read_text())
        connection.execute(SCHEMA.read_text())
    yield url
    with psycopg.connect(ADMIN_URL, autocommit=True) as admin:
        admin.execute(f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")


def _insert_project(url):
    with psycopg.connect(url) as connection:
        connection.execute("""INSERT INTO horizon_gt_features.projects
            (project_pk,season_type,season_year,name,gitea_org,friendly_name,window_start,window_end,
             archived,retrieved_at) VALUES ('p1','FALL',2026,'AtlasFALL2026','AtlasFALL2026','Atlas',
             '2026-09-01','2026-12-15',FALSE,now())""")


def test_upload_and_authentik_client_round_trip(empty_database, tmp_path):
    source = tmp_path / "Atlas.pdf"
    source.write_bytes(b"%PDF-1.4 synthetic fixture")
    mapping = tmp_path / "sow_map.json"
    mapping.write_text(json.dumps({"AtlasFALL2026": source.name}))
    assert upload(tmp_path, mapping, "FALL", 2026, empty_database) == ["AtlasFALL2026: inserted"]
    assert upload(tmp_path, mapping, "FALL", 2026, empty_database) == ["AtlasFALL2026: unchanged"]
    source.write_bytes(b"%PDF-1.4 changed synthetic fixture")
    assert upload(tmp_path, mapping, "FALL", 2026, empty_database) == ["AtlasFALL2026: replaced"]

    # get_sows maps Gitea orgs to projects through the persisted season roster.
    _insert_project(empty_database)
    client = AuthentikRosterClient(authentik_url="https://auth.test", authentik_token="t",
                                   database_url=empty_database)
    [row] = client.get_sows("FALL", 2026)
    assert set(row) == {"sow_id", "project_pk", "season_type", "season_year", "file_name",
                        "content_type", "sha256", "size_bytes", "uploaded_by", "uploaded_at", "download_url"}
    assert row["project_pk"] == "p1"
    assert row["uploaded_by"] == "sow-database-import"
    assert row["download_url"] == "https://sow-database.invalid/FALL/2026/AtlasFALL2026/Atlas.pdf"
    assert client.download_sow(row["download_url"]) == b"%PDF-1.4 changed synthetic fixture"


def test_sow_files_are_private_from_public_api(empty_database):
    with psycopg.connect(empty_database) as connection:
        assert connection.execute("""SELECT count(*) FROM information_schema.tables
            WHERE table_schema='horizon_api' AND table_name='sow_files'""").fetchone()[0] == 0
        assert connection.execute("""SELECT column_name FROM information_schema.columns
            WHERE table_schema='horizon_projects' AND table_name='sow_files'
            ORDER BY ordinal_position""").fetchall() == [
                ("season_type",), ("season_year",), ("gitea_org",), ("project_name",),
                ("file_name",), ("content_type",), ("sha256",), ("uploaded_at",), ("content",)]


def _blank_pdf(pages: int) -> bytes:
    from io import BytesIO

    from pypdf import PdfWriter

    writer, buffer = PdfWriter(), BytesIO()
    for _ in range(pages):
        writer.add_blank_page(width=612, height=792)
    writer.write(buffer)
    return buffer.getvalue()


def test_database_sow_source_survives_a_second_pool_run(empty_database, tmp_path):
    """sow_documents mirrors files back into sow_files; an unchanged file must keep its upload time,
    because the database source reports uploaded_at as immutable upload metadata."""
    from dagster import materialize

    from pipeline.projects.assets import sow_documents
    from pipeline.storage import PostgresResource

    source = tmp_path / "Atlas.pdf"
    source.write_bytes(_blank_pdf(1))
    mapping = tmp_path / "sow_map.json"
    mapping.write_text(json.dumps({"AtlasFALL2026": source.name}))
    upload(tmp_path, mapping, "FALL", 2026, empty_database)
    _insert_project(empty_database)

    def run():
        client = AuthentikRosterClient(authentik_url="https://auth.test", authentik_token="t",
                                       database_url=empty_database)
        result = materialize(
            [sow_documents],
            resources={"peopleportal": client, "postgres": PostgresResource(database_url=empty_database)},
            run_config={"ops": {"horizon_projects__sow_documents": {
                "config": {"season_type": "FALL", "season_year": 2026}}}},
            raise_on_error=False,
        )
        assert result.success, [event.event_specific_data for event in result.all_events
                                if event.event_type_value == "STEP_FAILURE"]
        with psycopg.connect(empty_database) as connection:
            return connection.execute("""SELECT uploaded_at FROM horizon_projects.sow_files
                WHERE gitea_org='AtlasFALL2026'""").fetchone()[0]

    first = run()
    assert run() == first
    source.write_bytes(_blank_pdf(2))
    assert upload(tmp_path, mapping, "FALL", 2026, empty_database) == ["AtlasFALL2026: replaced"]
    run()


def test_a_semester_keeps_its_first_sow_breakdown_until_an_admin_accepts_a_revision(empty_database, tmp_path):
    from dagster import materialize

    from pipeline.projects.assets import pin_season_prompt, sow_documents
    from pipeline.projects.sow_breakdown import PROMPT_VERSION
    from pipeline.storage import PostgresResource
    from scripts import sow_freeze

    source = tmp_path / "Atlas.pdf"
    source.write_bytes(_blank_pdf(1))
    mapping = tmp_path / "sow_map.json"
    mapping.write_text(json.dumps({"AtlasFALL2026": source.name}))
    upload(tmp_path, mapping, "FALL", 2026, empty_database)
    _insert_project(empty_database)

    def run():
        client = AuthentikRosterClient(authentik_url="https://auth.test", authentik_token="t",
                                       database_url=empty_database)
        result = materialize(
            [sow_documents],
            resources={"peopleportal": client, "postgres": PostgresResource(database_url=empty_database)},
            run_config={"ops": {"horizon_projects__sow_documents": {
                "config": {"season_type": "FALL", "season_year": 2026}}}},
            raise_on_error=False,
        )
        assert result.success, [event.event_specific_data for event in result.all_events
                                if event.event_type_value == "STEP_FAILURE"]
        with psycopg.connect(empty_database) as connection:
            return connection.execute("""SELECT sow_id,sha256 FROM horizon_projects.sow_documents
                WHERE project_pk='p1' AND is_current""").fetchone()

    first_id, first_sha = run()
    with psycopg.connect(empty_database) as connection:
        assert pin_season_prompt(connection, "FALL", 2026) == PROMPT_VERSION
        # The season's prompt stays pinned even when the code moves on.
        connection.execute("UPDATE horizon_projects.sow_breakdown_seasons SET prompt_version='sow-breakdown-v3'")
        assert pin_season_prompt(connection, "FALL", 2026) == "sow-breakdown-v3"
        assert connection.execute("SELECT horizon_projects.breakdown_prompt_version('FALL',2026,'x'),"
                                  "horizon_projects.breakdown_prompt_version('SPRING',2027,'x')").fetchone() == (
            "sow-breakdown-v3", "x")
        connection.execute("""INSERT INTO horizon_projects.sow_breakdowns (sow_id,sha256,model,prompt_version,raw_output)
            VALUES (%s,%s,'m','sow-breakdown-v3','{}'::jsonb)""", (first_id, first_sha))

    # A revised file is held: the broken-down document stays current, twice over.
    source.write_bytes(_blank_pdf(2))
    upload(tmp_path, mapping, "FALL", 2026, empty_database)
    assert run() == (first_id, first_sha)
    assert run() == (first_id, first_sha)
    with psycopg.connect(empty_database) as connection:
        assert connection.execute("""SELECT count(*),bool_and(accepted_at IS NULL) FROM horizon_projects.sow_revisions
            WHERE project_pk='p1' AND held_sow_id=%s""", (first_id,)).fetchone() == (1, True)
        assert any("held" in line for line in sow_freeze.status(connection, "FALL", 2026))
        assert sow_freeze.accept(connection, "FALL", 2026, "AtlasFALL2026", "test") == 1

    # Accepted: the next pool run makes the revision current and marks it applied.
    new_id, new_sha = run()
    assert new_sha != first_sha
    with psycopg.connect(empty_database) as connection:
        assert connection.execute("""SELECT applied_at IS NOT NULL FROM horizon_projects.sow_revisions
            WHERE project_pk='p1' AND pending_sha256=%s""", (new_sha,)).fetchone() == (True,)
        sow_freeze.pin_prompt(connection, "FALL", 2026, PROMPT_VERSION, "test")
        assert pin_season_prompt(connection, "FALL", 2026) == PROMPT_VERSION
