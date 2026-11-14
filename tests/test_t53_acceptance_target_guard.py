"""The registered T5.3 HTTP acceptance harness validates its exact DB allowlist before use."""

import psycopg
import pytest

from pipeline.database_target_guard import validate_t53_acceptance_database


@pytest.mark.parametrize("port,database", [
    ("55467", "horizon_t53_feature"),
    ("55468", "horizon_t53_boss"),
    ("55469", "horizon_t53_master"),
    ("55470", "horizon_t53_feature_fixture"),
    ("55471", "horizon_t53_boss_fixture"),
    ("55472", "horizon_t53_master_fixture"),
])
def test_t53_acceptance_allows_registered_pair_without_connecting(monkeypatch, port, database):
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Guard must not connect."))
    validate_t53_acceptance_database(f"postgresql://postgres@127.0.0.1:{port}/{database}")


@pytest.mark.parametrize("dsn", [
    "postgresql://postgres@127.0.0.1:55467/horizon_t53_feature_evil",
    "postgresql://postgres@127.0.0.1:55468/horizon_t53_feature",
    "postgresql://postgres@127.0.0.1:55467/horizon_t53_feature?host=localhost",
    "postgresql://postgres@127.0.0.1:55467/horizon_t53_feature?hostaddr=192.0.2.1",
    "postgresql://postgres@127.0.0.1:55467/horizon_t53_feature?options=-csearch_path=public",
    "postgresql://postgres@localhost,127.0.0.1:55467/horizon_t53_feature",
])
def test_t53_acceptance_rejects_unsafe_lookalikes_without_connecting(monkeypatch, dsn):
    calls = []
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: calls.append(a))
    with pytest.raises(ValueError):
        validate_t53_acceptance_database(dsn)
    assert calls == []


@pytest.mark.parametrize("name", ["PGHOST", "PGHOSTADDR", "PGPORT", "PGDATABASE", "PGUSER", "PGSERVICE", "PGSERVICEFILE"])
def test_t53_acceptance_rejects_environment_routing_without_connecting(monkeypatch, name):
    calls = []
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: calls.append(a))
    monkeypatch.setenv(name, "untrusted-route")
    with pytest.raises(ValueError, match="environment"):
        validate_t53_acceptance_database("postgresql://postgres@127.0.0.1:55469/horizon_t53_master")
    assert calls == []
