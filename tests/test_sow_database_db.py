"""Private database SOW upload and download round-trip (requires TEST_POSTGRES_URL)."""
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import psycopg
import psycopg.conninfo
import pytest

from pipeline import authentik_roster
from pipeline.authentik_roster import AuthentikRosterClient
from pipeline.project_sources import ProjectRow, ProjectSources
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


def test_upload_and_authentik_client_round_trip(empty_database, tmp_path, monkeypatch):
    source = tmp_path / "IonQ.pdf"
    source.write_bytes(b"%PDF synthetic fixture")
    mapping = tmp_path / "sow_map.json"
    mapping.write_text(json.dumps({"IonQFALL2026": source.name}))
    assert upload(tmp_path, mapping, "FALL", 2026, empty_database) == ["IonQFALL2026: inserted"]
    assert upload(tmp_path, mapping, "FALL", 2026, empty_database) == ["IonQFALL2026: unchanged"]
    source.write_bytes(b"%PDF changed synthetic fixture")
    assert upload(tmp_path, mapping, "FALL", 2026, empty_database) == ["IonQFALL2026: replaced"]

    project = ProjectRow("p1", "FALL", 2026, "IonQFALL2026", "IonQFALL2026", "IonQ", None, None, False)
    monkeypatch.setitem(authentik_roster._PROJECTS_BY_SEASON, ("FALL", 2026),
                        ProjectSources("FALL", 2026, "v", [project], [], datetime.now(timezone.utc)))
    client = AuthentikRosterClient(authentik_url="https://auth.test", authentik_token="t",
                                   database_url=empty_database)
    [row] = client.get_sows("FALL", 2026)
    assert set(row) == {"sow_id", "project_pk", "season_type", "season_year", "file_name",
                        "content_type", "sha256", "size_bytes", "uploaded_by", "uploaded_at", "download_url"}
    assert row["project_pk"] == "p1"
    assert row["uploaded_by"] == "sow-database-import"
    assert row["download_url"] == "https://sow-database.invalid/FALL/2026/IonQFALL2026/IonQ.pdf"
    assert client.download_sow(row["download_url"]) == b"%PDF changed synthetic fixture"


def test_sow_files_are_private_from_public_api(empty_database):
    with psycopg.connect(empty_database) as connection:
        assert connection.execute("""SELECT count(*) FROM information_schema.tables
            WHERE table_schema='horizon_api' AND table_name='sow_files'""").fetchone()[0] == 0
        assert connection.execute("""SELECT column_name FROM information_schema.columns
            WHERE table_schema='horizon_projects' AND table_name='sow_files'
            ORDER BY ordinal_position""").fetchall() == [
                ("season_type",), ("season_year",), ("gitea_org",), ("project_name",),
                ("file_name",), ("content_type",), ("sha256",), ("uploaded_at",), ("content",)]
