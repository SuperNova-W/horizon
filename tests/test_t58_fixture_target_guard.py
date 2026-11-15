"""T5.8 fixtures reject crossed actor targets before any database connection."""
import psycopg
import pytest
from pipeline.database_target_guard import validate_local_test_database
from test_t45_scoring_publish_db import _validate_t45_fixture_database
from test_t54_pending_override_view_db import _fixture_database_url

PAIRS = [('55537', 'horizon_t58_feature'), ('55538', 'horizon_t58_boss'), ('55539', 'horizon_t58_master'), ('55540', 'horizon_t58_feature_fixture'), ('55541', 'horizon_t58_boss_fixture'), ('55542', 'horizon_t58_master_fixture')]

@pytest.mark.parametrize("port,database", PAIRS)
def test_registered_t58_pair_without_connection(monkeypatch, port, database):
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Must not connect"))
    validate_local_test_database(f"postgresql://postgres@127.0.0.1:{port}/{database}")

@pytest.mark.parametrize("index", range(6))
def test_crossed_t58_pair_rejected_without_connection(monkeypatch, index):
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Must not connect"))
    port, _ = PAIRS[index]
    wrong_database = PAIRS[(index+1)%6][1]
    with pytest.raises(ValueError):
        validate_local_test_database(f"postgresql://postgres@127.0.0.1:{port}/{wrong_database}")

@pytest.mark.parametrize("port,database", PAIRS[3:])
def test_inherited_t58_fixture_guards_accept_exact_pair(monkeypatch, port, database):
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Must not connect"))
    dsn = f"postgresql://postgres@127.0.0.1:{port}/{database}"
    _validate_t45_fixture_database(dsn)
    assert _fixture_database_url(dsn) == dsn

@pytest.mark.parametrize("dsn", [
    "postgresql://postgres@127.0.0.1:55540/horizon_t58_boss_fixture",
    "postgresql://postgres@127.0.0.1:55541/horizon_t58_master_fixture",
])
def test_inherited_t58_fixture_guards_reject_crossed_pair(monkeypatch, dsn):
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Must not connect"))
    for guard in (_validate_t45_fixture_database, _fixture_database_url):
        with pytest.raises(ValueError):
            guard(dsn)
