import pytest
import psycopg
from conftest import seed_test_database, validate_test_database_target

from app.db import ReadDatabase


@pytest.mark.parametrize(
    "dsn",
    [
        "postgresql://u:p@remote.example:55449/horizon_debug",
        "postgresql://postgres@127.0.0.1:55528/horizon_t66_boss_fixture",
        "postgresql://u:p@db.supabase.co:5432/postgres",
        "postgresql://u:p@127.0.0.1:5432/postgres",
        "postgresql://u:p@localhost:55452/horizon_api_verify",
        "postgresql://u:p@127.0.0.1:55450/production?host=remote.example",
        "postgresql://u:p@127.0.0.1:55450/wrong_database",
        "postgresql://u:p@127.0.0.1:55449/horizon_debug?hostaddr=192.0.2.1",
        "postgresql://u:p@127.0.0.1,localhost:55449/horizon_debug",
        "postgresql://u:p@127.0.0.1:55449/horizon_debug?service=production",
        "host=127.0.0.1 port=55449 dbname=horizon_debug user=postgres",
        "postgresql:///horizon_debug",
    ],
)
def test_unsafe_database_targets_fail_before_any_connection(monkeypatch, dsn):
    calls = []
    monkeypatch.setattr(psycopg, "connect", lambda *args, **kwargs: calls.append(args))
    with pytest.raises(ValueError):
        seed_test_database(dsn)
    assert calls == []


@pytest.mark.parametrize(
    "env_key",
    [
        "PGHOST",
        "PGHOSTADDR",
        "PGPORT",
        "PGDATABASE",
        "PGUSER",
        "PGSERVICE",
        "PGSERVICEFILE",
    ],
)
def test_libpq_environment_routing_overrides_fail_before_connect(monkeypatch, env_key):
    calls = []
    monkeypatch.setattr(psycopg, "connect", lambda *args, **kwargs: calls.append(args))
    monkeypatch.setenv(env_key, "override-target")
    with pytest.raises(ValueError):
        seed_test_database("postgresql://postgres@127.0.0.1:55449/horizon_debug")
    assert calls == []


def test_pool_is_bounded_and_disables_prepared_statements(database_url):
    database = ReadDatabase(database_url)
    assert database.pool.kwargs["prepare_threshold"] is None
    assert database.pool.max_size == 5


def test_real_transaction_sets_read_only_and_anon(database_url):
    import asyncio

    async def run():
        database = ReadDatabase(database_url)
        await database.open()
        try:
            async with database.snapshot() as connection:
                assert (
                    await (
                        await connection.execute("SHOW transaction_read_only")
                    ).fetchone()
                )["transaction_read_only"] == "on"
                assert (
                    await (await connection.execute("SELECT current_user")).fetchone()
                )["current_user"] == "anon"
                with pytest.raises(Exception):
                    await connection.execute(
                        "UPDATE horizon_api.publications SET run_id='changed'"
                    )
        finally:
            await database.close()

    asyncio.run(run())


@pytest.mark.parametrize("port,database", [
    ("55528", "horizon_t66_feature_fixture"),
    ("55529", "horizon_t66_boss_fixture"),
    ("55530", "horizon_t66_master_fixture"),
])
def test_t66_reserved_fixture_targets_validate_without_connecting(monkeypatch, port, database):
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Must not connect"))
    validate_test_database_target(f"postgresql://postgres@127.0.0.1:{port}/{database}")


@pytest.mark.parametrize("port,database", [
    ("55543", "horizon_t68_feature_fixture"),
    ("55544", "horizon_t68_boss_fixture"),
    ("55545", "horizon_t68_master_fixture"),
])
def test_t68_reserved_fixture_targets_validate_without_connecting(monkeypatch, port, database):
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Must not connect"))
    validate_test_database_target(f"postgresql://postgres@127.0.0.1:{port}/{database}")


@pytest.mark.parametrize("dsn", [
    "postgresql://postgres@127.0.0.1:55543/horizon_t68_boss_fixture",
    "postgresql://postgres@127.0.0.1:55544/horizon_t68_master_fixture",
    "postgresql://postgres@127.0.0.1:55545/horizon_t68_master_fixture?hostaddr=192.0.2.1",
])
def test_t68_crossed_or_rerouted_fixture_rejected_before_connect(monkeypatch, dsn):
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Must not connect"))
    with pytest.raises(ValueError):
        validate_test_database_target(dsn)


@pytest.mark.parametrize("port,database", [('55552', 'horizon_t69_feature_api_fixture'), ('55553', 'horizon_t69_boss_api_fixture'), ('55554', 'horizon_t69_master_api_fixture')])
def test_t69_reserved_api_fixture_targets_validate_without_connecting(monkeypatch, port, database):
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Must not connect"))
    validate_test_database_target(f"postgresql://postgres@127.0.0.1:{port}/{database}")


@pytest.mark.parametrize("dsn", [
    "postgresql://postgres@127.0.0.1:55552/horizon_t69_boss_api_fixture",
    "postgresql://postgres@127.0.0.1:55553/horizon_t69_master_api_fixture",
    "postgresql://postgres@127.0.0.1:55554/horizon_t69_master_api_fixture?hostaddr=192.0.2.1",
])
def test_t69_crossed_or_rerouted_api_fixture_rejected_before_connect(monkeypatch, dsn):
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Must not connect"))
    with pytest.raises(ValueError):
        validate_test_database_target(dsn)
