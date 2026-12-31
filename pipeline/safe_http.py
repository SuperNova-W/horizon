"""Process-wide pacing, retry, budget, and circuit-breaker policy for source APIs."""
from __future__ import annotations

import email.utils
import logging
import os
import random
import re
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable
from urllib.parse import urlparse, urlsplit

import httpx

LOG = logging.getLogger("horizon.safe_http")
RETRY_STATUSES = {429, 502, 503, 504}


class UpstreamProtectionAbort(RuntimeError):
    """An upstream is unhealthy or a safety cap was reached; stop this phase."""


class UpstreamUnhealthy(RuntimeError):
    """A preflight health check found an unavailable source service."""

    def __init__(self, service: str):
        self.service = service
        super().__init__(service)


def _setting(name: str, default: float | int) -> float | int:
    raw = os.environ.get(name)
    if raw is not None and raw.strip():
        try:
            return type(default)(raw)
        except (TypeError, ValueError):
            pass
    from .config import get_pipeline_settings

    fields = {
        "HORIZON_AUTHENTIK_MIN_INTERVAL_SECONDS": "authentik_min_interval_seconds",
        "HORIZON_GITEA_MIN_INTERVAL_SECONDS": "gitea_min_interval_seconds",
        "HORIZON_AUTHENTIK_MAX_REQUESTS": "authentik_max_requests",
        "HORIZON_GITEA_MAX_REQUESTS": "gitea_max_requests",
        "HORIZON_HTTP_ABORT_LATENCY_SECONDS": "http_abort_latency_seconds",
        "HORIZON_HTTP_REQUEST_TIMEOUT_SECONDS": "http_request_timeout_seconds",
        "HORIZON_HTTP_MAX_PAGES": "http_max_pages",
        "HORIZON_GIT_CLONE_MIN_INTERVAL_SECONDS": "git_clone_min_interval_seconds",
    }
    try:
        return getattr(get_pipeline_settings(), fields[name])
    except Exception:
        pass
    return default


@dataclass
class HostStats:
    requests: int = 0
    retries: int = 0
    total_wait: float = 0.0
    max_latency: float = 0.0
    current_interval: float = 0.0
    consecutive_failures: int = 0
    normal_responses: int = 0
    latencies: deque = field(default_factory=lambda: deque(maxlen=5))
    breaker_open: bool = False
    last_started: float | None = None


class HostLimiter:
    """One synchronized policy state for one API target and hostname."""

    def __init__(self, target: str, *, minimum_interval: float, request_budget: int,
                 abort_latency: float = 10.0, clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep,
                 jitter: Callable[[], float] = random.random,
                 wall_clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc)):
        self.target = target
        self.minimum_interval = minimum_interval
        self.request_budget = request_budget
        self.abort_latency = abort_latency
        self.clock, self.sleep, self.jitter = clock, sleep, jitter
        self.wall_clock = wall_clock
        self.lock = threading.RLock()
        self.stats = HostStats(current_interval=minimum_interval)

    def _wait(self, duration: float) -> None:
        duration = max(0.0, duration)
        if duration:
            self.sleep(duration)
            self.stats.total_wait += duration

    def _fail(self, error: BaseException | None = None) -> None:
        """Count one failed attempt; three in a row open the breaker and stop the phase."""
        self.stats.consecutive_failures += 1
        if self.stats.consecutive_failures >= 3:
            self.stats.breaker_open = True
            raise UpstreamProtectionAbort(f"{self.target} circuit breaker opened after 3 failed attempts.") from error

    def request(self, send: Callable[[], httpx.Response], label: str = "") -> httpx.Response:
        """Send one GET under the host policy.

        Failures are timeouts, refused or dropped connections and 5xx: three failed attempts in a row
        open the breaker, so a struggling server sees at most three tries. 429 is
        backpressure, not failure: honor Retry-After, double the interval, up to five
        attempts. Other 4xx mean the server is healthy and go straight to the caller.
        """
        with self.lock:
            stats = self.stats
            if stats.breaker_open:
                raise UpstreamProtectionAbort(f"{self.target} circuit breaker is open.")
            for attempt in range(1, 6):
                if stats.requests >= self.request_budget:
                    raise UpstreamProtectionAbort(f"{self.target} request budget exceeded.")
                if stats.last_started is not None:
                    self._wait(stats.current_interval - (self.clock() - stats.last_started))
                stats.last_started = started = self.clock()
                stats.requests += 1
                response: httpx.Response | None = None
                error: BaseException | None = None
                try:
                    response = send()
                except (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError) as exc:
                    error = exc
                latency = max(0.0, self.clock() - started)
                stats.max_latency = max(stats.max_latency, latency)
                if latency > self.abort_latency:
                    stats.breaker_open = True
                    raise UpstreamProtectionAbort(
                        f"{self.target} response exceeded latency safety limit ({latency:.2f}s)"
                        + (f" on {label}" if label else "") + ".") from error

                status = response.status_code if response is not None else None
                if error is None and status is not None and status < 500 and status != 429:
                    stats.consecutive_failures = 0  # the server answered: healthy
                    if status < 400:
                        self._observe_latency(latency)
                    return response
                if status == 429:
                    stats.current_interval = min(8.0, max(self.minimum_interval, stats.current_interval * 2))
                    stats.normal_responses = 0
                else:
                    self._fail(error)  # raises once three attempts in a row have failed
                if attempt == 5 or status == 500:
                    if error is not None:
                        raise error
                    return response  # type: ignore[return-value]  # caller reports the final status
                stats.retries += 1
                retry_after = self._retry_after(response, self.wall_clock()) if response is not None else None
                backoff = min(60.0, float(2 ** attempt)) + min(1.0, max(0.0, self.jitter()))
                self._wait(min(120.0, retry_after) if retry_after is not None else backoff)
            raise AssertionError("unreachable")

    def _observe_latency(self, latency: float) -> None:
        stats = self.stats
        if len(stats.latencies) < 5:
            stats.latencies.append(latency)
            return
        baseline = sorted(stats.latencies)[2]
        if latency > 1.0 and latency > 3 * baseline:
            stats.current_interval = min(8.0, max(self.minimum_interval, stats.current_interval * 2))
            stats.normal_responses = 0
        else:
            stats.normal_responses += 1
            if stats.normal_responses >= 10:
                stats.current_interval = max(self.minimum_interval, stats.current_interval / 2)
                stats.normal_responses = 0

    @staticmethod
    def _retry_after(response: httpx.Response | None, now: datetime | None = None) -> float | None:
        if response is None:
            return None
        value = response.headers.get("Retry-After")
        if not value:
            return None
        try:
            return max(0.0, float(value))
        except ValueError:
            try:
                stamp = email.utils.parsedate_to_datetime(value)
                if stamp.tzinfo is None:
                    stamp = stamp.replace(tzinfo=timezone.utc)
                now = now or datetime.now(timezone.utc)
                return max(0.0, (stamp - now).total_seconds())
            except (TypeError, ValueError, OverflowError):
                return None


_REGISTRY: dict[tuple[str, str], HostLimiter] = {}
_REGISTRY_LOCK = threading.Lock()


def _policy(target: str) -> tuple[float, int]:
    if target == "authentik":
        return (float(_setting("HORIZON_AUTHENTIK_MIN_INTERVAL_SECONDS", 1.0)),
                int(_setting("HORIZON_AUTHENTIK_MAX_REQUESTS", 300)))
    return (float(_setting("HORIZON_GITEA_MIN_INTERVAL_SECONDS", 0.5)),
            int(_setting("HORIZON_GITEA_MAX_REQUESTS", 20_000)))


def max_pages() -> int:
    return int(_setting("HORIZON_HTTP_MAX_PAGES", 500))


def limiter_for(target: str, url: str) -> HostLimiter:
    host = (urlparse(url).hostname or "").lower()
    if not host:
        raise ValueError(f"{target} request URL has no hostname")
    key = (target, host)
    with _REGISTRY_LOCK:
        if key not in _REGISTRY:
            interval, budget = _policy(target)
            _REGISTRY[key] = HostLimiter(
                target, minimum_interval=interval, request_budget=budget,
                abort_latency=float(_setting("HORIZON_HTTP_ABORT_LATENCY_SECONDS", 10.0)),
            )
        return _REGISTRY[key]


class SafeHTTPClient:
    """Small httpx client facade that routes every GET through a shared limiter."""

    def __init__(self, target: str, **kwargs):
        kwargs["timeout"] = float(_setting("HORIZON_HTTP_REQUEST_TIMEOUT_SECONDS", 30.0))
        kwargs["follow_redirects"] = False
        self.target = target
        self.client = httpx.Client(**kwargs)

    def __enter__(self):
        self.client.__enter__()
        return self

    def __exit__(self, *args):
        return self.client.__exit__(*args)

    def get(self, url: str, **kwargs) -> httpx.Response:
        actual = str(self.client.base_url.join(url)) if self.client.base_url else url
        limiter = limiter_for(self.target, actual)
        return limiter.request(lambda: self.client.get(url, **kwargs), label=urlsplit(str(url)).path)

    @property
    def base_url(self):
        return self.client.base_url


def safe_client(target: str, **kwargs) -> SafeHTTPClient:
    return SafeHTTPClient(target, **kwargs)


def stats_summary() -> str:
    with _REGISTRY_LOCK:
        rows = [(key, limiter.stats) for key, limiter in sorted(_REGISTRY.items())]
    parts = []
    for (target, host), stats in rows:
        parts.append(f"{target}@{host}: requests={stats.requests}, retries={stats.retries}, "
                     f"wait={stats.total_wait:.1f}s, max_latency={stats.max_latency:.2f}s, "
                     f"interval={stats.current_interval:.2f}s")
    summary = " | ".join(parts) or "no source requests"
    LOG.info("Safe HTTP summary: %s", summary)
    return summary


def clear_stats() -> None:
    """Reset shared policy state for tests and explicitly isolated runs."""
    with _REGISTRY_LOCK:
        _REGISTRY.clear()


_CLONE_LOCK = threading.Lock()
_CLONE_LAST_START: float | None = None


def paced_clone(url: str, invoke: Callable[[], object]) -> object:
    """Run one clone at a time with bounded retries, sharing Gitea breaker state."""
    global _CLONE_LAST_START
    host = urlparse(url).hostname
    if host is None:
        match = re.search(r"@([^:/]+)[:/]", url)
        host = match.group(1) if match else "unknown-gitea"
    limiter = limiter_for("gitea", f"https://{host}/")
    with _CLONE_LOCK:
        if limiter.stats.breaker_open:
            raise UpstreamProtectionAbort("Gitea circuit breaker is open.")
        for attempt in range(3):
            interval = float(_setting("HORIZON_GIT_CLONE_MIN_INTERVAL_SECONDS", 5.0))
            if _CLONE_LAST_START is not None:
                wait = max(0.0, interval - (limiter.clock() - _CLONE_LAST_START))
                if wait:
                    limiter.sleep(wait)
                    limiter.stats.total_wait += wait
            _CLONE_LAST_START = limiter.clock()
            try:
                result = invoke()
                if getattr(result, "ok", True):
                    limiter.stats.consecutive_failures = 0
                    return result
                raise RuntimeError("clone command failed")
            except Exception:
                limiter.stats.consecutive_failures += 1
                if limiter.stats.consecutive_failures >= 3:
                    limiter.stats.breaker_open = True
                if attempt == 2:
                    if limiter.stats.breaker_open:
                        raise UpstreamProtectionAbort("Gitea clone circuit breaker opened.")
                    raise
                limiter.sleep(30.0 * (attempt + 1))
                limiter.stats.total_wait += 30.0 * (attempt + 1)
                if limiter.stats.breaker_open:
                    raise UpstreamProtectionAbort("Gitea clone circuit breaker opened.")
    raise AssertionError("unreachable")
