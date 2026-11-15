"""T58 standard API fixtures remain separate from retained real-publisher data."""
import psycopg
import pytest
from conftest import validate_test_database_target

@pytest.mark.parametrize("port,database", [('25467', 'horizon_t58_feature_api_fixture'), ('25468', 'horizon_t58_boss_api_fixture'), ('25469', 'horizon_t58_master_api_fixture')])
def test_t58_api_fixture_exact_pair_allowed_without_connecting(monkeypatch, port, database):
    monkeypatch.setattr(psycopg,"connect",lambda *a,**kw:pytest.fail("Must not connect"))
    validate_test_database_target(f"postgresql://postgres@127.0.0.1:{port}/{database}")

@pytest.mark.parametrize("dsn", [
    "postgresql://postgres@127.0.0.1:25467/horizon_t58_boss_api_fixture",
    "postgresql://postgres@127.0.0.1:25468/horizon_t58_master_api_fixture",
    "postgresql://postgres@127.0.0.1:55540/horizon_t58_feature_fixture",
    "postgresql://postgres@127.0.0.1:25467/horizon_t58_feature_api_fixture?hostaddr=192.0.2.1",
])
def test_t58_api_fixture_crossed_or_publisher_target_rejected_without_connecting(monkeypatch, dsn):
    monkeypatch.setattr(psycopg,"connect",lambda *a,**kw:pytest.fail("Must not connect"))
    with pytest.raises(ValueError):
        validate_test_database_target(dsn)
