"""Bounded async cache for validated, immutable published payloads.

Publication selection is deliberately outside this cache. Callers resolve the
current public ledger/pointer on every request and key only the immutable run
payload selected by that query.
"""

import asyncio
import json
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Hashable
from dataclasses import dataclass
from time import monotonic
from typing import Any, TypeVar

from fastapi import Request

T = TypeVar("T")


@dataclass(slots=True)
class _Flight:
    task: asyncio.Task[bytes] | None = None
    waiters: int = 0


class CacheUnavailable(Exception):
    """The bounded cache cannot safely accept or serve this payload."""


class PublicationCache:
    def __init__(
        self,
        size: int = 256,
        ttl: float = 60.0,
        *,
        max_inflight: int = 32,
        max_waiters: int = 64,
        loader_timeout: float = 5.0,
        clock: Callable[[], float] = monotonic,
    ):
        if size < 1 or max_inflight < 1 or max_waiters < 1:
            raise ValueError("cache bounds must be positive")
        if ttl <= 0 or loader_timeout <= 0:
            raise ValueError("cache durations must be positive")
        self.size = size
        self.ttl = ttl
        self.max_inflight = max_inflight
        self.max_waiters = max_waiters
        self.loader_timeout = loader_timeout
        self.clock = clock
        self.entries: OrderedDict[Hashable, tuple[float, bytes]] = OrderedDict()
        self.loading: dict[Hashable, _Flight] = {}
        self.lock = asyncio.Lock()
        self.closed = False

    async def get(
        self,
        key: Hashable,
        load: Callable[[], Awaitable[T]],
        validate: Callable[[T], Any],
    ) -> T:
        async with self.lock:
            if self.closed:
                raise CacheUnavailable("cache is closed")
            entry = self.entries.pop(key, None)
            if entry is not None and entry[0] > self.clock():
                self.entries[key] = entry
                return json.loads(entry[1])
            if entry is not None:
                del entry
            flight = self.loading.get(key)
            if flight is not None:
                if flight.waiters >= self.max_waiters:
                    raise CacheUnavailable("too many concurrent cache waiters")
                flight.waiters += 1
            else:
                if len(self.loading) >= self.max_inflight:
                    raise CacheUnavailable("cache loader capacity reached")
                flight = _Flight(waiters=1)
                flight.task = asyncio.create_task(
                    self._produce(key, flight, load, validate)
                )
                flight.task.add_done_callback(self._consume_task_exception)
                self.loading[key] = flight
            task = flight.task
            assert task is not None
        try:
            # Caller cancellation cannot cancel a producer shared by other
            # requests. The cache owns producer lifetime and shutdown.
            payload = await asyncio.shield(task)
            return json.loads(payload)
        finally:
            async with self.lock:
                # Cleanup belongs to this generation. A failed producer may
                # already have been replaced under the same key.
                flight.waiters -= 1

    async def _produce(
        self,
        key: Hashable,
        flight: _Flight,
        load: Callable[[], Awaitable[T]],
        validate: Callable[[T], Any],
    ) -> bytes:
        try:
            value = await asyncio.wait_for(load(), timeout=self.loader_timeout)
            validate(value)
            payload = json.dumps(
                value, ensure_ascii=False, allow_nan=False, separators=(",", ":")
            ).encode("utf-8")
            async with self.lock:
                if not self.closed:
                    self.entries[key] = (self.clock() + self.ttl, payload)
                    self.entries.move_to_end(key)
                    while len(self.entries) > self.size:
                        self.entries.popitem(last=False)
            return payload
        except (asyncio.TimeoutError, TypeError, ValueError) as exc:
            raise CacheUnavailable("published payload could not be cached") from exc
        finally:
            async with self.lock:
                if self.loading.get(key) is flight:
                    self.loading.pop(key, None)

    async def close(self) -> None:
        async with self.lock:
            if self.closed:
                return
            self.closed = True
            tasks = [flight.task for flight in self.loading.values() if flight.task]
            self.loading.clear()
            self.entries.clear()
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    @staticmethod
    def _consume_task_exception(task: asyncio.Task[bytes]) -> None:
        if not task.cancelled():
            task.exception()


def get_cache(request: Request) -> PublicationCache:
    return request.app.state.publication_cache
