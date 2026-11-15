"""T7.3 fixtures reject crossed actor targets before any database connection."""
import psycopg
import pytest
from pipeline.database_target_guard import validate_local_test_database
from test_t45_scoring_publish_db import _validate_t45_fixture_database
from test_t54_pending_override_view_db import _fixture_database_url

PAIRS = [('55561', 'horizon_t73_feature'), ('55562', 'horizon_t73_boss'), ('55563', 'horizon_t73_master'), ('55564', 'horizon_t73_feature_fixture'), ('55565', 'horizon_t73_boss_fixture'), ('55566', 'horizon_t73_master_fixture')]

@pytest.mark.parametrize("port,database", PAIRS)
def test_registered_t73_pair_without_connection(monkeypatch, port, database):
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Must not connect"))
    validate_local_test_database(f"postgresql://postgres@127.0.0.1:{port}/{database}")

@pytest.mark.parametrize("index", range(6))
def test_crossed_t73_pair_rejected_without_connection(monkeypatch, index):
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Must not connect"))
    port, _ = PAIRS[index]
    wrong_database = PAIRS[(index+1)%6][1]
    with pytest.raises(ValueError):
        validate_local_test_database(f"postgresql://postgres@127.0.0.1:{port}/{wrong_database}")

@pytest.mark.parametrize("port,database", PAIRS[3:])
def test_inherited_t73_fixture_guards_accept_exact_pair(monkeypatch, port, database):
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Must not connect"))
    dsn = f"postgresql://postgres@127.0.0.1:{port}/{database}"
    _validate_t45_fixture_database(dsn)
    assert _fixture_database_url(dsn) == dsn

@pytest.mark.parametrize("dsn", [
    "postgresql://postgres@127.0.0.1:55564/horizon_t73_boss_fixture",
    "postgresql://postgres@127.0.0.1:55565/horizon_t73_master_fixture",
])
def test_inherited_t73_fixture_guards_reject_crossed_pair(monkeypatch, dsn):
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Must not connect"))
    for guard in (_validate_t45_fixture_database, _fixture_database_url):
        with pytest.raises(ValueError):
            guard(dsn)


@pytest.mark.parametrize("port,database", PAIRS)
def test_t73_acceptance_guard_accepts_exact_actor(monkeypatch, port, database):
    from pipeline.database_target_guard import validate_t73_acceptance_database
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Must not connect"))
    validate_t73_acceptance_database(f"postgresql://postgres@127.0.0.1:{port}/{database}")

@pytest.mark.parametrize("dsn", [
    "postgresql://postgres@127.0.0.1:55561/horizon_t73_boss",
    "postgresql://postgres@127.0.0.1:55564/horizon_t73_boss_fixture",
    "postgresql://postgres@127.0.0.1:55561/horizon_t73_feature?host=remote.invalid",
    "postgresql://postgres@127.0.0.1:55561/horizon_t73_feature?hostaddr=192.0.2.1",
    "postgresql://postgres@127.0.0.1:55561/horizon_t73_feature?options=-csearch_path=public",
    "postgresql://postgres@remote.invalid:55561/horizon_t73_feature",
    "postgresql://postgres@127.0.0.1:55552/horizon_t69_feature_api_fixture",
    "postgresql://postgres@127.0.0.1:55537/horizon_t58_feature",
    "postgresql://postgres@127.0.0.1,localhost:55561/horizon_t73_feature",
])
def test_t73_acceptance_guard_rejects_unsafe_or_other_actor(monkeypatch, dsn):
    from pipeline.database_target_guard import validate_t73_acceptance_database
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Must not connect"))
    with pytest.raises(ValueError):
        validate_t73_acceptance_database(dsn)

@pytest.mark.parametrize("key", ["PGHOST","PGHOSTADDR","PGPORT","PGDATABASE","PGUSER","PGSERVICE","PGSERVICEFILE"])
def test_t73_acceptance_guard_rejects_environment_routes(monkeypatch, key):
    from pipeline.database_target_guard import validate_t73_acceptance_database
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Must not connect"))
    monkeypatch.setenv(key,"untrusted-route")
    with pytest.raises(ValueError, match="environment"):
        validate_t73_acceptance_database("postgresql://postgres@127.0.0.1:55561/horizon_t73_feature")
