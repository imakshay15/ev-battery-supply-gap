"""Shared plumbing for source adapters. Standard library only, so it runs inside AWS Lambda
without a dependency layer (boto3 is provided by the Lambda Python runtime).

An adapter turns one public API into a list of raw payloads. It never cleans or reshapes
the data: Bronze keeps what the source sent, byte for byte, plus a metadata record.
"""
from __future__ import annotations

import hashlib
import json
import logging
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from typing import Any, Callable, Protocol

log = logging.getLogger("evsg.sources")

USER_AGENT = "ev-supply-gap/1.1 (portfolio research project; contact via repository owner)"


class SourceError(RuntimeError):
    """The source could not be reached or returned something unusable."""


class DeadlineExceeded(SourceError):
    """Not enough time left (for example in Lambda) to make another request safely."""


@dataclass
class Payload:
    """One raw response, stored unchanged in Bronze."""
    name: str                 # file name inside the run folder, e.g. "location=Pune/forecast.json"
    body: bytes
    url: str                  # request URL with any secret removed
    content_type: str = "application/json"
    record_count: int | None = None   # number of records the shape check found (articles, rows, days)

    @property
    def sha256(self) -> str:
        return hashlib.sha256(self.body).hexdigest()


@dataclass
class FetchResult:
    source: str
    provenance: str           # "real_public" for every adapter in this package
    payloads: list[Payload] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    schema_version: str = "1"
    licence: str = ""


class SourceAdapter(Protocol):
    name: str

    def fetch(self, client: "HttpClient", run_date: str) -> FetchResult: ...


class Clock:
    """Wall clock and sleep, replaceable in tests."""
    def now(self) -> float:
        return time.monotonic()

    def sleep(self, seconds: float) -> None:
        time.sleep(seconds)


class HttpClient:
    """GET with timeout, retries with exponential backoff, Retry-After, a minimum gap between
    requests per host (rate limiting) and an overall deadline.

    `deadline_s` is the time budget from construction. In Lambda pass the remaining time minus a
    safety margin, so the function never gets killed half way through writing to S3.
    """

    def __init__(self, timeout_s: float = 20.0, retries: int = 3, backoff_s: float = 2.0,
                 min_interval_s: dict[str, float] | None = None, deadline_s: float | None = None,
                 opener: Callable[..., Any] | None = None, clock: Clock | None = None):
        self.timeout_s, self.retries, self.backoff_s = timeout_s, retries, backoff_s
        self.min_interval_s = min_interval_s or {}
        self.clock = clock or Clock()
        self._start = self.clock.now()
        self.deadline_s = deadline_s
        self._last_call: dict[str, float] = {}
        self._open = opener or urllib.request.urlopen
        self.calls = 0

    def remaining(self) -> float | None:
        if self.deadline_s is None:
            return None
        return self.deadline_s - (self.clock.now() - self._start)

    def _wait_turn(self, host: str) -> None:
        gap = self.min_interval_s.get(host, 0.0)
        last = self._last_call.get(host)
        if gap and last is not None:
            wait = gap - (self.clock.now() - last)
            if wait > 0:
                self._check_budget(wait)
                self.clock.sleep(wait)

    def _check_budget(self, needed: float) -> None:
        left = self.remaining()
        if left is not None and left < needed + self.timeout_s:
            raise DeadlineExceeded(f"only {left:.1f}s left, need about {needed + self.timeout_s:.1f}s")

    def get(self, url: str, params: dict | None = None, headers: dict | None = None) -> tuple[bytes, str]:
        if params:
            url = f"{url}?{urllib.parse.urlencode(params, doseq=True, safe=':,')}"
        host = urllib.parse.urlparse(url).netloc
        req_headers = {"User-Agent": USER_AGENT, "Accept": "application/json", **(headers or {})}
        last_error: Exception | None = None
        for attempt in range(self.retries + 1):
            self._check_budget(0)
            self._wait_turn(host)
            self._last_call[host] = self.clock.now()
            self.calls += 1
            try:
                req = urllib.request.Request(url, headers=req_headers, method="GET")
                with self._open(req, timeout=self.timeout_s) as resp:  # noqa: S310 - fixed https hosts
                    body = resp.read()
                    ctype = resp.headers.get("Content-Type", "") if hasattr(resp, "headers") else ""
                    return body, ctype
            except urllib.error.HTTPError as exc:
                last_error = exc
                retry_after = _retry_after(exc)
                if exc.code in (429, 500, 502, 503, 504) and attempt < self.retries:
                    delay = retry_after if retry_after is not None else self.backoff_s * (2 ** attempt)
                    log.warning(json.dumps({"msg": "retrying", "host": host, "status": exc.code, "delay_s": delay}))
                    self._check_budget(delay)
                    self.clock.sleep(delay)
                    continue
                raise SourceError(f"{host} returned HTTP {exc.code}") from exc
            except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
                last_error = exc
                if attempt < self.retries:
                    delay = self.backoff_s * (2 ** attempt)
                    self._check_budget(delay)
                    self.clock.sleep(delay)
                    continue
                raise SourceError(f"{host} unreachable: {exc}") from exc
        raise SourceError(f"{host}: retries exhausted ({last_error})")


def _retry_after(exc: urllib.error.HTTPError) -> float | None:
    try:
        value = exc.headers.get("Retry-After") if exc.headers else None
        return float(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def parse_json(body: bytes, source: str) -> Any:
    """Decode JSON or raise SourceError. Some APIs return an HTML/text error with status 200."""
    try:
        return json.loads(body.decode("utf-8-sig"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        snippet = body[:120].decode("utf-8", "replace").replace("\n", " ")
        raise SourceError(f"{source}: response is not JSON: {snippet!r}") from exc
