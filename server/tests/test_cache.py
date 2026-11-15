import asyncio

import pytest

from app.cache import CacheUnavailable, PublicationCache


def run(coro):
    return asyncio.run(coro)


def test_ttl_lru_and_failure_retry_without_sleep():
    async def scenario():
        now = [0.0]
        cache = PublicationCache(2, 10, clock=lambda: now[0])
        calls = []

        async def value(name):
            calls.append(name)
            return {"name": name}

        validate = lambda item: None
        assert await cache.get("a", lambda: value("a"), validate) == {"name": "a"}
        assert await cache.get("a", lambda: value("a"), validate) == {"name": "a"}
        assert calls == ["a"]
        now[0] = 10
        await cache.get("a", lambda: value("a"), validate)
        await cache.get("b", lambda: value("b"), validate)
        await cache.get("c", lambda: value("c"), validate)
        await cache.get("a", lambda: value("a"), validate)
        assert calls == ["a", "a", "b", "c", "a"]

        fail = True

        async def flaky():
            nonlocal fail
            if fail:
                raise ValueError("invalid")
            return {"ready": True}

        for _ in range(2):
            with pytest.raises(CacheUnavailable):
                await cache.get("retry", flaky, validate)
        fail = False
        assert await cache.get("retry", flaky, validate) == {"ready": True}
        await cache.close()

    run(scenario())


def test_singleflight_is_async_bounded_and_isolates_mutation():
    async def scenario():
        cache = PublicationCache(4, 30, max_inflight=3, max_waiters=2)
        started = asyncio.Event()
        release = asyncio.Event()
        calls = 0

        async def load():
            nonlocal calls
            calls += 1
            started.set()
            await release.wait()
            return {"nested": [1]}

        validate = lambda item: None
        first = asyncio.create_task(cache.get("same", load, validate))
        await started.wait()
        second = asyncio.create_task(cache.get("same", load, validate))
        await asyncio.sleep(0)
        heartbeat = asyncio.Event()
        asyncio.get_running_loop().call_soon(heartbeat.set)
        await heartbeat.wait()
        with pytest.raises(CacheUnavailable):
            await cache.get("same", load, validate)
        assert await cache.get(
            "other", lambda: asyncio.sleep(0, result={"ok": True}), validate
        ) == {"ok": True}
        release.set()
        one, two = await asyncio.gather(first, second)
        assert one == two == {"nested": [1]}
        one["nested"].append(2)
        assert await cache.get("same", load, validate) == {"nested": [1]}
        assert calls == 1
        await cache.close()

    run(scenario())


def test_timeout_retry_and_leader_follower_cancellation_are_owned_by_cache():
    async def scenario():
        cache = PublicationCache(4, 30, loader_timeout=0.03)
        entered = asyncio.Event()
        calls = 0

        async def slow():
            nonlocal calls
            calls += 1
            entered.set()
            await asyncio.sleep(1)

        first = asyncio.create_task(cache.get("slow", slow, lambda _: None))
        await entered.wait()
        follower = asyncio.create_task(cache.get("slow", slow, lambda _: None))
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        with pytest.raises(CacheUnavailable):
            await follower
        assert calls == 1
        assert not cache.loading

        async def ready():
            return {"ready": True}

        assert await cache.get("slow", ready, lambda _: None) == {"ready": True}
        await cache.close()

    run(scenario())


def test_failed_flight_cleanup_cannot_decrement_replacement_waiters():
    async def scenario():
        cache = PublicationCache(max_waiters=2)
        old_ready, old_release, new_ready, new_release = [
            asyncio.Event() for _ in range(4)
        ]
        replacement_requests = []

        async def old_load():
            old_ready.set()
            await old_release.wait()
            return {"old": True}

        async def new_load():
            new_ready.set()
            await new_release.wait()
            return {"new": True}

        def retry_before_old_callers_cleanup(_):
            asyncio.get_running_loop().call_soon(
                lambda: replacement_requests.append(
                    asyncio.create_task(cache.get("same", new_load, lambda _: None))
                )
            )
            raise ValueError("old flight fails validation")

        old1 = asyncio.create_task(
            cache.get("same", old_load, retry_before_old_callers_cleanup)
        )
        await old_ready.wait()
        old2 = asyncio.create_task(
            cache.get("same", old_load, retry_before_old_callers_cleanup)
        )
        await asyncio.sleep(0)
        old_release.set()
        old_results = await asyncio.gather(old1, old2, return_exceptions=True)
        assert all(isinstance(result, CacheUnavailable) for result in old_results)
        await new_ready.wait()

        current_flight = cache.loading["same"]
        assert current_flight.waiters == 1
        extra1 = asyncio.create_task(cache.get("same", new_load, lambda _: None))
        extra2 = asyncio.create_task(cache.get("same", new_load, lambda _: None))
        await asyncio.sleep(0)
        assert (
            sum(not task.done() for task in (replacement_requests[0], extra1, extra2))
            == 2
        )
        assert current_flight.waiters == 2
        new_release.set()
        results = await asyncio.gather(
            *replacement_requests, extra1, extra2, return_exceptions=True
        )
        assert sum(isinstance(result, CacheUnavailable) for result in results) == 1
        assert current_flight.waiters == 0
        assert not cache.loading
        await cache.close()

    run(scenario())


def test_close_cancels_and_drains_producer():
    async def scenario():
        cache = PublicationCache(4, 30)
        entered = asyncio.Event()

        async def loader():
            entered.set()
            await asyncio.Event().wait()

        caller = asyncio.create_task(cache.get("key", loader, lambda _: None))
        await entered.wait()
        await cache.close()
        with pytest.raises(asyncio.CancelledError):
            await caller
        assert not cache.loading
        with pytest.raises(CacheUnavailable):
            await cache.get("key", loader, lambda _: None)

    run(scenario())
