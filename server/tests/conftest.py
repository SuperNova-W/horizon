import os
import subprocess
from pathlib import Path
from urllib.parse import urlsplit
from psycopg.conninfo import conninfo_to_dict

import psycopg
import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app

_ALLOWED_DATABASE_TARGETS = {
    (host, port, database)
    for host in ("127.0.0.1", "localhost")
    for port, database in (
        ("25467", "horizon_t58_feature_api_fixture"),
        ("25468", "horizon_t58_boss_api_fixture"),
        ("25469", "horizon_t58_master_api_fixture"),
        ("55552", "horizon_t69_feature_api_fixture"),
        ("55553", "horizon_t69_boss_api_fixture"),
        ("55554", "horizon_t69_master_api_fixture"),
        ("55543", "horizon_t68_feature_fixture"),
        ("55544", "horizon_t68_boss_fixture"),
        ("55545", "horizon_t68_master_fixture"),
        ("55528", "horizon_t66_feature_fixture"),
        ("55529", "horizon_t66_boss_fixture"),
        ("55530", "horizon_t66_master_fixture"),
    )
} | {
    (host, "55449", "horizon_debug") for host in ("127.0.0.1", "localhost")
} | {
    (host, port, "horizon_api_verify")
    for host in ("127.0.0.1", "localhost")
    for port in ("55450", "55451")
}
_ALLOWED_CONNINFO_KEYS = {"host", "port", "dbname", "user", "password"}
_ROUTING_ENV_KEYS = {
    "PGHOST",
    "PGHOSTADDR",
    "PGPORT",
    "PGDATABASE",
    "PGUSER",
    "PGSERVICE",
    "PGSERVICEFILE",
}


def validate_test_database_target(value: str) -> None:
    """Accept only explicitly named disposable loopback databases, before connecting."""
    if _ROUTING_ENV_KEYS.intersection(os.environ):
        raise ValueError(
            "PostgreSQL routing environment overrides are not accepted for fixture seeding"
        )
    if urlsplit(value).scheme not in ("postgresql", "postgres") or not value.startswith(
        ("postgresql://", "postgres://")
    ):
        raise ValueError("HORIZON_TEST_DATABASE_URL must be an explicit PostgreSQL URI")
    try:
        params = conninfo_to_dict(value)
    except Exception:
        raise ValueError(
            "HORIZON_TEST_DATABASE_URL is not an accepted local test target"
        ) from None
    if set(params) - _ALLOWED_CONNINFO_KEYS:
        raise ValueError(
            "HORIZON_TEST_DATABASE_URL contains unsupported routing options"
        )
    target = (params.get("host"), params.get("port"), params.get("dbname"))
    if target not in _ALLOWED_DATABASE_TARGETS:
        raise ValueError(
            "HORIZON_TEST_DATABASE_URL is not an accepted local test target"
        )


def seed_test_database(value: str) -> None:
    validate_test_database_target(value)
    with psycopg.connect(value, autocommit=True) as conn:
        conn.execute(
            Path(__file__).parent.joinpath("fixtures/horizon_api.sql").read_text()
        )
    root = Path(__file__).parents[2]  # the Horizon repository root
    pipeline_python = Path(
        os.environ.get("HORIZON_PIPELINE_PYTHON", root / ".venv" / "bin" / "python")
    )
    if not pipeline_python.exists():
        pytest.fail(
            "Install the pipeline venv (.venv at the repository root) or set "
            "HORIZON_PIPELINE_PYTHON before preparing the API schema fixture."
        )
    child_env = os.environ.copy()
    child_env["HORIZON_DATABASE_URL"] = value
    child_env["HORIZON_ENV_FILE"] = ""
    subprocess.run(
        [str(pipeline_python), "server/tests/apply_project_api_fixture_schema.py"],
        cwd=root,
        env=child_env,
        check=True,
        capture_output=True,
        text=True,
    )


@pytest.fixture(scope="session")
def database_url():
    value = os.environ.get("HORIZON_TEST_DATABASE_URL")
    if not value:
        pytest.fail(
            "HORIZON_TEST_DATABASE_URL must point to the reserved local PostgreSQL fixture database"
        )
    try:
        seed_test_database(value)
    except ValueError as exc:
        pytest.fail(str(exc))
    return value


@pytest.fixture
def api(database_url):
    app = create_app(Settings(api_database_url=database_url, _env_file=None))
    with TestClient(app) as client:
        yield client, app
