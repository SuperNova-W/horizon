import psycopg
import pytest

from pipeline.database_target_guard import validate_t54_acceptance_database


@pytest.mark.parametrize("port,database", [
    ("55479", "horizon_t54_feature"), ("55480", "horizon_t54_boss"),
    ("55481", "horizon_t54_master"), ("55482", "horizon_t54_feature_fixture"),
    ("55483", "horizon_t54_boss_fixture"), ("55484", "horizon_t54_master_fixture"),
])
def test_exact_registered_actor_pairs_validate_without_connecting(monkeypatch, port, database):
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Validation must not connect."))
    validate_t54_acceptance_database(f"postgresql://postgres@127.0.0.1:{port}/{database}")


@pytest.mark.parametrize("dsn", [
    "postgresql://postgres@127.0.0.1:55479/horizon_t54_feature_evil",
    "postgresql://postgres@127.0.0.1:55480/horizon_t54_feature",
    "postgresql://postgres@127.0.0.1:55479/horizon_t54_feature?host=localhost",
    "postgresql://postgres@127.0.0.1:55479/horizon_t54_feature?hostaddr=192.0.2.1",
    "postgresql://postgres@127.0.0.1:55479/horizon_t54_feature?options=-csearch_path=public",
    "postgresql://postgres@127.0.0.1,localhost:55479/horizon_t54_feature",
    "postgresql://postgres@db.example:55479/horizon_t54_feature",
    "postgresql://postgres@127.0.0.1:55479/horizon_t54_boss",
])
def test_invalid_targets_fail_before_connect(monkeypatch, dsn):
    calls = []
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: calls.append((a, kw)))
    with pytest.raises(ValueError):
        validate_t54_acceptance_database(dsn)
    assert calls == []


@pytest.mark.parametrize("name", ["PGHOST", "PGHOSTADDR", "PGPORT", "PGDATABASE", "PGUSER", "PGSERVICE", "PGSERVICEFILE"])
def test_environment_routes_fail_before_connect(monkeypatch, name):
    calls = []
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: calls.append((a, kw)))
    monkeypatch.setenv(name, "untrusted-route")
    with pytest.raises(ValueError, match="environment"):
        validate_t54_acceptance_database("postgresql://postgres@127.0.0.1:55479/horizon_t54_feature")
    assert calls == []
