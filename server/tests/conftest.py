import os
from pathlib import Path

import psycopg
import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app


@pytest.fixture(scope="session")
def database_url():
    value = os.environ.get("HORIZON_TEST_DATABASE_URL")
    if not value:
        pytest.fail(
            "HORIZON_TEST_DATABASE_URL must point to the reserved local PostgreSQL fixture database"
        )
    with psycopg.connect(value, autocommit=True) as conn:
        conn.execute(
            Path(__file__).parent.joinpath("fixtures/horizon_api.sql").read_text()
        )
    return value


@pytest.fixture
def api(database_url):
    app = create_app(Settings(api_database_url=database_url, _env_file=None))
    with TestClient(app) as client:
        yield client, app
