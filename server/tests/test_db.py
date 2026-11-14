import pytest

from app.db import ReadDatabase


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
