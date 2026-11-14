"""Bounded asynchronous, read-only access to published Horizon data."""

from contextlib import asynccontextmanager
from pathlib import Path

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool, PoolTimeout

from .errors import ReadUnavailable


class ReadDatabase:
    def __init__(self, database_url: str):
        self.pool = AsyncConnectionPool(
            database_url,
            open=False,
            min_size=1,
            max_size=5,
            max_waiting=20,
            timeout=5,
            reconnect_timeout=10,
            kwargs={
                "connect_timeout": 5,
                "application_name": "horizon-read-api",
                "row_factory": dict_row,
                "prepare_threshold": None,
            },
        )
        self.queries = {
            path.stem: path.read_text(encoding="utf-8")
            for path in (Path(__file__).parent / "queries").glob("*.sql")
        }

    async def open(self):
        await self.pool.open(wait=False)

    async def close(self):
        await self.pool.close()

    @asynccontextmanager
    async def snapshot(self):
        try:
            async with self.pool.connection() as connection:
                async with connection.transaction():
                    await connection.execute(
                        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
                    )
                    await connection.execute("SET LOCAL ROLE anon")
                    await connection.execute(
                        "SELECT set_config('statement_timeout', %s, true)", ("5000",)
                    )
                    yield connection
        except (psycopg.Error, PoolTimeout):
            raise ReadUnavailable() from None

    async def fetch(self, connection, query: str, params=()):
        return await (await connection.execute(self.queries[query], params)).fetchall()
