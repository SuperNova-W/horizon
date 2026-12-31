from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import email.utils
import threading

import httpx
import pytest

from pipeline import safe_http
from pipeline.safe_http import HostLimiter, UpstreamProtectionAbort


class FakeClock:
    def __init__(self):
        self.now = 0.0
        self.waits = []

    def __call__(self):
        return self.now

    def sleep(self, duration):
        self.waits.append(duration)
        self.now += duration


@pytest.fixture(autouse=True)
def _isolated_policy_state():
    """Each test starts with fresh limiters and settings, so env overrides never leak."""
    from pipeline.config import get_pipeline_settings
    safe_http.clear_stats()
    get_pipeline_settings.cache_clear()
    yield
    safe_http.clear_stats()
    get_pipeline_settings.cache_clear()


def _response(code=200, headers=None):
    return httpx.Response(code, headers=headers or {}, request=httpx.Request("GET", "https://fake.test/"))


def _limiter(clock=None, **kwargs):
    clock = clock or FakeClock()
    return HostLimiter("test", minimum_interval=kwargs.pop("interval", 1), request_budget=kwargs.pop("budget", 100),
                       clock=clock, sleep=clock.sleep, jitter=kwargs.pop("jitter", lambda: 0),
                       wall_clock=kwargs.pop("wall_clock", lambda: datetime(2026, 12, 5, tzinfo=timezone.utc)),
                       **kwargs), clock


def test_paces_request_starts_and_serializes_threads():
    limiter, clock = _limiter(interval=2)
    limiter.request(lambda: _response())
    limiter.request(lambda: _response())
    assert clock.waits == [2]

    active = 0
    largest = 0
    guard = threading.Lock()

    def send():
        nonlocal active, largest
        with guard:
            active += 1
            largest = max(largest, active)
        threading.Event().wait(0.01)
        with guard:
            active -= 1
        return _response()

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(lambda _: limiter.request(send), range(8)))
    assert largest == 1


def test_backoff_jitter_bounds_and_five_attempt_limit():
    # 429 is backpressure: retried up to five attempts, never trips the breaker.
    limiter, clock = _limiter(jitter=lambda: 0.75)
    sends = 0

    def send():
        nonlocal sends
        sends += 1
        return _response(429 if sends < 5 else 200)

    assert limiter.request(send).status_code == 200
    backoffs = [w for w in clock.waits if w >= 2]
    assert len(backoffs) == 4
    assert all(base <= wait <= base + 1 for base, wait in zip((2, 4, 8, 16), backoffs))
    assert sends == 5 and limiter.stats.retries == 4 and not limiter.stats.breaker_open

    limiter, clock = _limiter()
    response = limiter.request(lambda: _response(429))
    assert response.status_code == 429
    assert limiter.stats.requests == 5 and not limiter.stats.breaker_open


def test_three_server_errors_in_a_row_open_the_breaker():
    limiter, clock = _limiter()
    sends = 0

    def send():
        nonlocal sends
        sends += 1
        return _response(503)

    with pytest.raises(UpstreamProtectionAbort):
        limiter.request(send)
    assert sends == 3 and limiter.stats.breaker_open
    with pytest.raises(UpstreamProtectionAbort):
        limiter.request(send)
    assert sends == 3  # nothing more is sent once the breaker is open


def test_client_errors_do_not_trip_the_breaker():
    limiter, clock = _limiter()
    for _ in range(6):
        assert limiter.request(lambda: _response(404)).status_code == 404
    assert limiter.stats.requests == 6 and not limiter.stats.breaker_open


def test_server_500_is_a_failure_and_not_retried():
    limiter, clock = _limiter()
    assert limiter.request(lambda: _response(500)).status_code == 500
    assert limiter.stats.requests == 1 and limiter.stats.consecutive_failures == 1


def test_timeout_and_connection_errors_are_retried():
    limiter, clock = _limiter()
    attempts = 0

    def send():
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise httpx.ConnectError("offline")
        if attempts == 2:
            raise httpx.ReadTimeout("slow")
        return _response()

    assert limiter.request(send).status_code == 200
    assert attempts == 3 and clock.waits == [2, 4]


@pytest.mark.parametrize("error", [httpx.RemoteProtocolError("server disconnected"), httpx.ReadError("reset")])
def test_a_connection_dropped_mid_reply_is_retried(error):
    limiter, clock = _limiter()
    replies = [error, _response()]

    def send():
        reply = replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return reply

    assert limiter.request(send).status_code == 200
    assert clock.waits == [2]


@pytest.mark.parametrize("retry_after,expected", [("7", 7.0)])
def test_retry_after_seconds(retry_after, expected):
    limiter, clock = _limiter()
    codes = iter((429, 200))
    limiter.request(lambda: _response(next(codes), {"Retry-After": retry_after}))
    assert clock.waits == [expected]


def test_retry_after_http_date_and_cap():
    now = datetime(2026, 12, 5, tzinfo=timezone.utc)
    limiter, clock = _limiter(wall_clock=lambda: now)
    date = email.utils.format_datetime(now + timedelta(seconds=45), usegmt=True)
    codes = iter((503, 200))
    limiter.request(lambda: _response(next(codes), {"Retry-After": date}))
    assert clock.waits == [45]

    limiter, clock = _limiter()
    codes = iter((429, 200))
    limiter.request(lambda: _response(next(codes), {"Retry-After": "999"}))
    assert clock.waits == [120]


@pytest.mark.parametrize("status", [400, 401, 403, 404, 500])
def test_nonretry_statuses_are_sent_once(status):
    limiter, _ = _limiter()
    calls = 0

    def send():
        nonlocal calls
        calls += 1
        return _response(status)

    assert limiter.request(send).status_code == status
    assert calls == 1 and limiter.stats.retries == 0


def test_breaker_opens_after_three_failed_requests_and_blocks_future_sends():
    limiter, _ = _limiter()
    calls = 0

    def send():
        nonlocal calls
        calls += 1
        return _response(500)

    limiter.request(send)
    limiter.request(send)
    with pytest.raises(UpstreamProtectionAbort):
        limiter.request(send)
    count = calls
    with pytest.raises(UpstreamProtectionAbort):
        limiter.request(send)
    assert calls == count == 3


def test_request_budget_caps_all_attempts():
    limiter, _ = _limiter(budget=1)
    calls = 0

    def send():
        nonlocal calls
        calls += 1
        return _response(503)

    with pytest.raises(UpstreamProtectionAbort, match="budget"):
        limiter.request(send)
    assert calls == 1


def test_slowdown_doubles_then_recovers_interval_and_abort_threshold():
    limiter, clock = _limiter(interval=0.5)
    for _ in range(5):
        limiter.request(lambda: _response())
    # The fake send advances the clock to model response latency.
    def slow_response():
        clock.now += 4
        return _response()
    limiter.request(slow_response)
    assert limiter.stats.current_interval == 1.0
    for _ in range(10):
        limiter.request(lambda: _response())
    assert limiter.stats.current_interval == 0.5

    limiter, clock = _limiter(abort_latency=10)
    def slow():
        clock.now += 10.1
        return _response()
    with pytest.raises(UpstreamProtectionAbort, match="latency"):
        limiter.request(slow)

    limiter, clock = _limiter(abort_latency=10)
    with pytest.raises(UpstreamProtectionAbort, match=r"on /api/v1/repos/o/r/issues/7/timeline\."):
        limiter.request(slow, label="/api/v1/repos/o/r/issues/7/timeline")


def test_max_pages_guard_and_pagination_size(monkeypatch):
    monkeypatch.setenv("HORIZON_HTTP_MAX_PAGES", "1")
    safe_http.clear_stats()
    from pipeline.resources import GiteaClient

    pages = []
    transport = httpx.MockTransport(lambda request: (
        pages.append(request.url.params.get("limit")) or httpx.Response(
            200, json=[{"id": 1}], headers={"X-Total-Count": "2", "Link": '<https://git.test/api/v1/items?page=2>; rel="next"'}, request=request
        )
    ))
    client = GiteaClient(base_url="https://git.test")
    with safe_http.safe_client("gitea", transport=transport) as http:
        with pytest.raises(UpstreamProtectionAbort, match="pagination"):
            client._get_paginated_list(http, "https://git.test/api/v1", "/items")
    assert pages == ["50"]


def test_slow_response_baseline_is_first_five_successes():
    limiter, clock = _limiter(interval=0.5)
    for _ in range(5):
        limiter.request(lambda: _response())
    def slow_response():
        clock.now += 1.1
        return _response()
    limiter.request(slow_response)
    assert limiter.stats.current_interval == 1.0


def test_ping_request_counts_and_roster_memoization(monkeypatch):
    monkeypatch.setenv("HORIZON_GITEA_MIN_INTERVAL_SECONDS", "0")
    monkeypatch.setenv("HORIZON_AUTHENTIK_MIN_INTERVAL_SECONDS", "0")
    safe_http.clear_stats()
    from pipeline.resources import AuthentikClient, GiteaClient, clear_authentik_roster_cache

    seen = []
    transport = httpx.MockTransport(lambda request: (
        seen.append((request.url.host, request.url.path, request.url.params, request.headers.get("authorization")))
        or httpx.Response(200, json={"results": [], "pagination": {"total_pages": 0}}, request=request)
    ))
    real_client = httpx.Client
    monkeypatch.setattr(httpx, "Client", lambda **kwargs: real_client(transport=transport, **kwargs))

    GiteaClient(base_url="https://git.test", api_token="fake").ping()
    assert [row[1] for row in seen] == ["/api/v1/version", "/api/v1/user"]
    assert seen[1][3] == "token fake"

    seen.clear()
    AuthentikClient(base_url="https://auth.test", api_token="fake").ping()
    assert [row[1] for row in seen] == ["/-/health/live/", "/api/v3/core/users/"]
    assert seen[0][3] is None and seen[1][2]["page_size"] == "1" and seen[1][3] == "Bearer fake"

    clear_authentik_roster_cache()
    seen.clear()
    def roster_handler(request):
        seen.append(request)
        page = int(request.url.params["page"])
        user = {"pk": page, "username": f"u{page}", "email": f"u{page}@test", "name": "User",
                "is_active": True}
        return httpx.Response(200, json={"results": [user], "pagination": {"total_pages": 3}}, request=request)
    transport = httpx.MockTransport(roster_handler)
    monkeypatch.setattr(httpx, "Client", lambda **kwargs: real_client(transport=transport, **kwargs))
    client = AuthentikClient(base_url="https://auth.roster.test", api_token="fake")
    first = client.get_peopleportal_roster()
    second = client.get_peopleportal_roster()
    assert first is second and len(seen) == 3
    assert [request.url.params["page_size"] for request in seen] == ["50", "50", "50"]


def test_fall_2026_fake_roster_and_identity_request_budget(monkeypatch):
    """Measure the requested 8-root/55-child/117-user Fall 2026 source shape."""
    from pipeline.authentik_roster import AuthentikRosterClient, clear_authentik_project_cache
    from pipeline.resources import AuthentikClient, clear_authentik_roster_cache

    clear_authentik_project_cache()
    clear_authentik_roster_cache()
    clock = FakeClock()
    limiter = HostLimiter("authentik", minimum_interval=1.0, request_budget=300,
                          clock=clock, sleep=clock.sleep, jitter=lambda: 0)
    monkeypatch.setattr(safe_http, "limiter_for", lambda target, url: limiter)
    roots = []
    children_by_pk = {}
    groups = []
    for index in range(8):
        pk = f"root-{index}"
        children = []
        for child_index in range(7 if index < 7 else 6):
            child_pk = f"child-{index}-{child_index}"
            child = {"pk": child_pk, "name": f"Team-{child_pk}", "attributes": {}, "parent": pk}
            children.append(child)
            children_by_pk[child_pk] = child
            groups.append(child)
        root = {"pk": pk, "name": f"Project{index}FALL2026", "parent": None,
                "attributes": {"seasonType": "FALL", "seasonYear": 2026,
                               "peoplePortalCreation": True, "teamType": "PROJECT"}}
        roots.append(root)
        groups.append(root)
    seen = []

    def handler(request):
        seen.append(request)
        path = request.url.path
        if path.endswith("/groups/"):
            page = int(request.url.params["page"])
            start = (page - 1) * 50
            batch = groups[start:start + 50]
            return httpx.Response(200, json={"results": batch,
                "pagination": {"next": "next" if page == 1 else None}}, request=request)
        if "/groups/" in path:
            pk = path.rstrip("/").split("/")[-1]
            if pk in children_by_pk:
                group = children_by_pk[pk]
                return httpx.Response(200, json={**group, "users_obj": [], "children_obj": []}, request=request)
            root = next(item for item in roots if item["pk"] == pk)
            kids = [{**child, "attributes": {}} for child in children_by_pk.values()
                    if child["parent"] == pk]
            return httpx.Response(200, json={**root, "users_obj": [], "children_obj": kids}, request=request)
        page = int(request.url.params["page"])
        start = (page - 1) * 50
        users = [{"pk": ix + 1, "username": f"user{ix + 1}", "email": f"u{ix + 1}@test",
                  "name": f"User {ix + 1}", "is_active": True}
                 for ix in range(start, min(117, start + 50))]
        return httpx.Response(200, json={"results": users, "pagination": {"total_pages": 3}}, request=request)

    real_client = httpx.Client
    monkeypatch.setattr(httpx, "Client", lambda **kwargs: real_client(transport=httpx.MockTransport(handler), **kwargs))
    AuthentikRosterClient(authentik_url="https://auth.shape.test", authentik_token="fake").get_projects("FALL", 2026)
    AuthentikClient(base_url="https://auth.shape.test", api_token="fake").get_peopleportal_roster()
    assert len(seen) == limiter.stats.requests == 68
    assert limiter.stats.total_wait == 67
    assert clock.now == 67
