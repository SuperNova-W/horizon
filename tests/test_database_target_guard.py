"""Destructive pipeline fixtures must reject unsafe DSNs before connecting."""

import psycopg
import pytest

from pipeline.database_target_guard import validate_local_test_database


@pytest.mark.parametrize("dsn", [
    "postgresql://postgres@127.0.0.1:55531/horizon_t59_feature",
    "postgresql://postgres@127.0.0.1:55532/horizon_t59_boss",
    "postgresql://postgres@127.0.0.1:55533/horizon_t59_master",
    "postgresql://postgres@127.0.0.1:55534/horizon_t59_feature_fixture",
    "postgresql://postgres@127.0.0.1:55535/horizon_t59_boss_fixture",
    "postgresql://postgres@127.0.0.1:55536/horizon_t59_master_fixture",

    "postgresql://postgres@127.0.0.1:55528/horizon_t66_feature_fixture",
    "postgresql://postgres@127.0.0.1:55529/horizon_t66_boss_fixture",
    "postgresql://postgres@127.0.0.1:55530/horizon_t66_master_fixture",

    "postgresql://postgres@127.0.0.1:55522/horizon_t46_feature",
    "postgresql://postgres@127.0.0.1:55523/horizon_t46_boss",
    "postgresql://postgres@127.0.0.1:55524/horizon_t46_master",
    "postgresql://postgres@127.0.0.1:55525/horizon_t46_feature_fixture",
    "postgresql://postgres@127.0.0.1:55526/horizon_t46_boss_fixture",
    "postgresql://postgres@127.0.0.1:55527/horizon_t46_master_fixture",
    "postgresql://postgres@127.0.0.1:55516/horizon_t57_feature",
    "postgresql://postgres@127.0.0.1:55517/horizon_t57_boss",
    "postgresql://postgres@127.0.0.1:55518/horizon_t57_master",
    "postgresql://postgres@127.0.0.1:55519/horizon_t57_feature_fixture",
    "postgresql://postgres@127.0.0.1:55520/horizon_t57_boss_fixture",
    "postgresql://postgres@127.0.0.1:55521/horizon_t57_master_fixture",
    "postgresql://postgres@127.0.0.1:55492/horizon_t44_feature",
    "postgresql://postgres@127.0.0.1:55493/horizon_t44_boss",
    "postgresql://postgres@127.0.0.1:55494/horizon_t44_master",
    "postgresql://postgres@127.0.0.1:55495/horizon_t44_feature_fixture",
    "postgresql://postgres@127.0.0.1:55496/horizon_t44_boss_fixture",
    "postgresql://postgres@127.0.0.1:55497/horizon_t44_master_fixture",
    "postgresql://postgres@127.0.0.1:55507/horizon_t56_feature",
    "postgresql://postgres@127.0.0.1:55508/horizon_t56_boss",
    "postgresql://postgres@127.0.0.1:55509/horizon_t56_master",
    "postgresql://postgres@127.0.0.1:55510/horizon_t56_feature_fixture",
    "postgresql://postgres@127.0.0.1:55511/horizon_t56_boss_fixture",
    "postgresql://postgres@127.0.0.1:55512/horizon_t56_master_fixture",
    "postgresql://postgres@127.0.0.1:55513/horizon_t65_feature_fixture",
    "postgresql://postgres@127.0.0.1:55514/horizon_t65_boss_fixture",
    "postgresql://postgres@127.0.0.1:55515/horizon_t65_master_fixture",
    "postgresql://postgres@127.0.0.1:55501/horizon_t55_feature",
    "postgresql://postgres@127.0.0.1:55502/horizon_t55_boss",
    "postgresql://postgres@127.0.0.1:55503/horizon_t55_master",
    "postgresql://postgres@127.0.0.1:55504/horizon_t55_feature_fixture",
    "postgresql://postgres@127.0.0.1:55505/horizon_t55_boss_fixture",
    "postgresql://postgres@127.0.0.1:55506/horizon_t55_master_fixture",
    "postgresql://postgres@127.0.0.1:55485/horizon_t43_feature",
    "postgresql://postgres@127.0.0.1:55486/horizon_t43_boss",
    "postgresql://postgres@127.0.0.1:55487/horizon_t43_master",
    "postgresql://postgres@127.0.0.1:55488/horizon_t43_feature_fixture",
    "postgresql://postgres@127.0.0.1:55489/horizon_t43_boss_fixture",
    "postgresql://postgres@127.0.0.1:55490/horizon_t43_master_fixture",
    "postgresql://postgres@127.0.0.1:55491/horizon_full_integration",
    "postgresql://postgres@127.0.0.1:55448/horizon_verify",
    "postgresql://postgres@localhost:55452/horizon_ranking_verify",
    "postgresql://postgres@127.0.0.1:55455/horizon_t42_agent",
    "postgresql://postgres@127.0.0.1:55456/horizon_t42_boss",
    "postgresql://postgres@127.0.0.1:55457/horizon_t42_master",
    "postgresql://postgres@127.0.0.1:55458/horizon_t42_agent_fixture",
    "postgresql://postgres@127.0.0.1:55459/horizon_t42_boss_fixture",
    "postgresql://postgres@127.0.0.1:55460/horizon_t42_master_fixture",
    "postgresql://postgres@127.0.0.1:55461/horizon_t45_feature",
    "postgresql://postgres@127.0.0.1:55462/horizon_t45_boss",
    "postgresql://postgres@127.0.0.1:55463/horizon_t45_master",
    "postgresql://postgres@127.0.0.1:55464/horizon_t45_feature_fixture",
    "postgresql://postgres@127.0.0.1:55465/horizon_t45_boss_fixture",
    "postgresql://postgres@127.0.0.1:55466/horizon_t45_master_fixture",
    "postgresql://postgres@127.0.0.1:55467/horizon_t53_feature",
    "postgresql://postgres@127.0.0.1:55468/horizon_t53_boss",
    "postgresql://postgres@127.0.0.1:55469/horizon_t53_master",
    "postgresql://postgres@127.0.0.1:55470/horizon_t53_feature_fixture",
    "postgresql://postgres@127.0.0.1:55471/horizon_t53_boss_fixture",
    "postgresql://postgres@127.0.0.1:55472/horizon_t53_master_fixture",
    "postgresql://postgres@127.0.0.1:55473/horizon_t34_feature",
    "postgresql://postgres@127.0.0.1:55474/horizon_t34_boss",
    "postgresql://postgres@127.0.0.1:55475/horizon_t34_master",
    "postgresql://postgres@127.0.0.1:55476/horizon_t34_feature_fixture",
    "postgresql://postgres@127.0.0.1:55477/horizon_t34_boss_fixture",
    "postgresql://postgres@127.0.0.1:55478/horizon_t34_master_fixture",
    "postgresql://postgres@127.0.0.1:55479/horizon_t54_feature",
    "postgresql://postgres@127.0.0.1:55480/horizon_t54_boss",
    "postgresql://postgres@127.0.0.1:55481/horizon_t54_master",
    "postgresql://postgres@127.0.0.1:55482/horizon_t54_feature_fixture",
    "postgresql://postgres@127.0.0.1:55483/horizon_t54_boss_fixture",
    "postgresql://postgres@127.0.0.1:55484/horizon_t54_master_fixture",
])
def test_reserved_disposable_pipeline_targets_are_accepted_without_connecting(monkeypatch, dsn):
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Validation must not connect."))
    validate_local_test_database(dsn)


@pytest.mark.parametrize("dsn", [
    "postgresql://postgres@db.example:55448/horizon_verify",
    "postgresql://postgres@127.0.0.1:55531/horizon_t59_boss",
    "postgresql://postgres@127.0.0.1:55534/horizon_t59_boss_fixture",
    "postgresql://postgres@127.0.0.1:55528/horizon_t66_boss_fixture",
    "postgresql://postgres@127.0.0.1:55522/horizon_t46_master",
    "postgresql://postgres@127.0.0.1:55525/horizon_t46_boss_fixture",
    "postgresql://postgres@127.0.0.1:55516/horizon_t57_master",
    "postgresql://postgres@127.0.0.1:55519/horizon_t57_boss_fixture",
    "postgresql://postgres@127.0.0.1:55501/horizon_t55_master",
    "postgresql://postgres@127.0.0.1:55504/horizon_t55_boss_fixture",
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
