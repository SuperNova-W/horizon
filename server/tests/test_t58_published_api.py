"""Real HTTP read of a project row written by the registered T5.8 publisher."""
import os

import psycopg
import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from pipeline.database_target_guard import validate_local_test_database

pytestmark = pytest.mark.skipif(not os.getenv("T58_FIXTURE_DATABASE_URL"),
    reason="requires the retained registered T5.8 producer fixture, separate from API-only fixtures")


def test_api_200_reads_published_nullable_ownership_from_real_producer():
    url=os.environ["T58_FIXTURE_DATABASE_URL"]
    validate_local_test_database(url)
    with psycopg.connect(url) as db:
        pointer=db.execute("""SELECT run_id,season_type,season_year FROM horizon_api.publications
            WHERE domain='projects' AND season_type='FALL' AND season_year=2026""").fetchone()
        assert pointer is not None
        row=db.execute("""SELECT project_pk FROM horizon_api.project_detail
            WHERE run_id=%s AND document #> '{ownership,activeContributors}'='null'::jsonb
            ORDER BY project_pk LIMIT 1""",(pointer[0],)).fetchone()
        assert row is not None
        project_pk=row[0]
    app=create_app(Settings(api_database_url=url,_env_file=None))
    with TestClient(app) as client:
        response=client.get(f"/api/v1/projects/{project_pk}?season=FALL-2026")
    assert response.status_code==200,response.text
    assert response.json()["data"]["detail"]["ownership"]["activeContributors"] is None


@pytest.mark.parametrize("url",[
    "postgresql://postgres@127.0.0.1:55541/horizon_t58_feature_fixture",
    "postgresql://postgres@example.invalid:55540/horizon_t58_feature_fixture",
    "postgresql://postgres@127.0.0.1:55540/horizon_t58_feature_fixture?options=-csearch_path%3dpublic",
])
def test_api_producer_fixture_guard_rejects_unsafe_targets_without_connecting(monkeypatch,url):
    monkeypatch.setattr(psycopg,"connect",lambda *args,**kwargs:pytest.fail("unsafe fixture target must not connect"))
    with pytest.raises(ValueError):
        validate_local_test_database(url)
