"""Destructive pipeline fixtures must reject unsafe DSNs before connecting."""

import psycopg
import pytest

from conftest import validate_local_test_database


@pytest.mark.parametrize("dsn", [
    "postgresql://postgres@127.0.0.1:55448/horizon_verify",
    "postgresql://postgres@localhost:55452/horizon_ranking_verify",
    "postgresql://postgres@127.0.0.1:55455/horizon_t42_agent",
    "postgresql://postgres@127.0.0.1:55456/horizon_t42_boss",
    "postgresql://postgres@127.0.0.1:55457/horizon_t42_master",
    "postgresql://postgres@127.0.0.1:55458/horizon_t42_agent_fixture",
    "postgresql://postgres@127.0.0.1:55459/horizon_t42_boss_fixture",
    "postgresql://postgres@127.0.0.1:55460/horizon_t42_master_fixture",
])
def test_reserved_disposable_pipeline_targets_are_accepted_without_connecting(monkeypatch, dsn):
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Validation must not connect."))
    validate_local_test_database(dsn)


@pytest.mark.parametrize("dsn", [
    "postgresql://postgres@db.example:55448/horizon_verify",
    "postgresql://postgres@127.0.0.1:5432/postgres",
    "postgresql://postgres@127.0.0.1:55448/production",
    "postgresql://postgres@127.0.0.1:55448/horizon_verify?host=remote.example",
    "postgresql://postgres@127.0.0.1:55448/horizon_verify?hostaddr=192.0.2.1",
    "postgresql://postgres@127.0.0.1:55448/horizon_verify?service=production",
    "postgresql://postgres@127.0.0.1,localhost:55448/horizon_verify",
    "postgresql://postgres@127.0.0.1:55450/horizon_api_verify",
    "host=127.0.0.1 port=55448 dbname=horizon_verify",
    "postgresql:///horizon_verify",
])
def test_unsafe_pipeline_targets_are_rejected_without_connecting(monkeypatch, dsn):
    calls = []
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: calls.append(a))
    with pytest.raises(ValueError):
        validate_local_test_database(dsn)
    assert calls == []


@pytest.mark.parametrize("name", ["PGHOST", "PGHOSTADDR", "PGPORT", "PGDATABASE", "PGUSER", "PGSERVICE", "PGSERVICEFILE"])
def test_environment_routing_is_rejected_without_connecting(monkeypatch, name):
    calls = []
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: calls.append(a))
    monkeypatch.setenv(name, "untrusted-route")
    with pytest.raises(ValueError, match="environment"):
        validate_local_test_database("postgresql://postgres@127.0.0.1:55448/horizon_verify")
    assert calls == []
