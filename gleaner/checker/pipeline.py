"""Fetch one video's input and judge it. No database access.

Both ``tdd-gl checker shadow`` and the service workers use these functions,
so a shadow run sees exactly what the service would.
"""

import json
import random
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional

from ..lab.acquire import build_input, input_sha256
from ..lab.providers import OK, PROVIDERS, RETRYABLE, STOP_PROVIDER, Transport, http_transport
from ..service import ApiError
from ..service.base import TRANSIENT_CODES, TRANSIENT_HTTP
from .config import FLAGS, CheckerSpec

# Upstream signals that the platform is limiting requests.
RATE_LIMIT_HTTP = {412, 429}
RATE_LIMIT_CODES = {-412, -352}
# Video details codes by which the platform refuses this one video to us
# (-403: access restricted). Trying again does not help.
REFUSED_VIEW_CODES = {-403}


# Delay before the next try after the platform rate-limits a job's fetch for the
# 1st, 2nd, ... time. One more rate limit after the last records fetch_failed.
RATE_LIMIT_DELAYS = (300, 1800, 7200, 6 * 3600, 24 * 3600)
RATE_LIMIT_JITTER = 0.1  # +/- this share of the delay, so jobs limited together spread out


def rate_limit_delay(count: int, retry_after: Optional[float] = None, rand=random.random) -> float:
    base = RATE_LIMIT_DELAYS[count - 1] * (1 - RATE_LIMIT_JITTER + 2 * RATE_LIMIT_JITTER * rand())
    return max(base, retry_after or 0.0)


class ProviderStop(Exception):
    """The model provider refused for a reason retrying will not fix."""


@dataclass
class Snapshot:
    aid: int
    status: str  # ok, unavailable, failed
    view_outcome: str
    tags_outcome: Optional[str] = None
    view_code: Optional[int] = None
    tags_code: Optional[int] = None
    attempts: int = 0
    worker_ids: List[str] = field(default_factory=list)
    input_text: Optional[str] = None
    error: Optional[str] = None
    transient: bool = False  # a later try may succeed
    rate_limited: Optional[str] = None  # the endpoint the platform rate-limited, if any
    retry_after: Optional[float] = None  # seconds the platform asked to wait, if it said
    refused: bool = False  # the platform refused this video (see REFUSED_VIEW_CODES)

    @property
    def input_sha256(self) -> Optional[str]:
        return input_sha256(self.input_text) if self.input_text is not None else None


@dataclass
class Judgment:
    status: str
    probabilities: Dict[str, float] = field(default_factory=dict)
    returned_model: Optional[str] = None
    usage: Optional[dict] = None
    input_tokens: Optional[int] = None
    cost_usd: Optional[float] = None
    latency_ms: Optional[int] = None
    attempts: int = 0
    raw_response: Optional[dict] = None
    error: Optional[str] = None


def _rate_limited(error: ApiError) -> bool:
    return error.http_status in RATE_LIMIT_HTTP or error.api_code in RATE_LIMIT_CODES


def _transient_fetch(error: ApiError) -> bool:
    """True when the shared client would retry this failure.

    The client already exhausted those retries. Other errors, such as HTTP 404
    or Bilibili code -400, end the job instead of waiting out the fetch schedule.
    """
    if error.reason in ("timeout", "transport_error"):
        return True
    if error.reason == "http_error":
        return error.http_status in TRANSIENT_HTTP
    if error.reason == "api_error":
        return error.api_code in TRANSIENT_CODES
    return False


class AttemptLog:
    """Receives the attempt records the shared client reports.

    Build one ``BilibiliService`` per thread with ``on_attempt=log`` and pass
    the same log here; it is reset at the start of every fetch.
    """

    def __init__(self, forward: Optional[Callable] = None):
        self.records = []
        self._forward = forward

    def __call__(self, record, body):
        self.records.append(record)
        if self._forward:
            self._forward(record, body)


def fetch_snapshot(service, log: AttemptLog, aid: int, on_call: Callable[[str, bool], None] = lambda e, l: None
                   ) -> Snapshot:
    """Request view and tags through the shared Bilibili client.

    A call the platform still rate-limits after the client's own retries gives
    a failed snapshot with ``rate_limited`` set to the endpoint; the caller
    puts the job back for later. ``on_call(endpoint, limited)`` is told the
    result of each logical call, so callers can watch the rate-limit ratio.
    """
    log.records = []

    def finish(snapshot):
        snapshot.attempts = len(log.records)
        snapshot.worker_ids = sorted({r["worker_id"] for r in log.records})
        return snapshot

    try:
        view = service.video_view(aid)
    except ApiError as exc:
        on_call("video_view", _rate_limited(exc))
        if _rate_limited(exc):
            return finish(Snapshot(aid, "failed", "rate_limited", view_code=exc.api_code, error=str(exc),
                                   rate_limited="video_view", retry_after=exc.retry_after))
        if exc.reason == "unavailable":
            return finish(Snapshot(aid, "unavailable", "unavailable", view_code=exc.api_code))
        if exc.api_code in REFUSED_VIEW_CODES:
            return finish(Snapshot(aid, "failed", exc.reason, view_code=exc.api_code, error=str(exc),
                                   refused=True))
        return finish(Snapshot(aid, "failed", exc.reason, view_code=exc.api_code,
                               error=str(exc), transient=_transient_fetch(exc)))
    on_call("video_view", False)
    try:
        tags = service.video_tags(aid)
    except ApiError as exc:
        on_call("video_tags", _rate_limited(exc))
        if _rate_limited(exc):
            return finish(Snapshot(aid, "failed", "ok", "rate_limited", view_code=0, tags_code=exc.api_code,
                                   error=str(exc), rate_limited="video_tags", retry_after=exc.retry_after))
        return finish(Snapshot(aid, "failed", "ok", exc.reason, view_code=0, tags_code=exc.api_code,
                               error=str(exc), transient=_transient_fetch(exc)))
    on_call("video_tags", False)
    title, desc = view.get("title"), view.get("desc")
    names = [t.get("tag_name") if isinstance(t, dict) else None for t in tags]
    if not isinstance(title, str) or not isinstance(desc, str) or not all(isinstance(n, str) for n in names):
        return finish(Snapshot(aid, "failed", "ok", "ok", 0, 0, error="unexpected field types"))
    return finish(Snapshot(aid, "ok", "ok", "ok", 0, 0, input_text=build_input(title, desc, names)))


def judge(spec: CheckerSpec, api_key: Optional[str], input_text: str,
          transport: Transport = http_transport, sleep=time.sleep,
          retry_delay: float = 2.0, on_call: Callable[[], None] = lambda: None) -> Judgment:
    """Ask the provider the two questions; retry transient failures.

    Raises ``ProviderStop`` for authentication, billing and configuration
    errors: every later call would fail the same way. ``on_call`` is called
    before every HTTP attempt, retries included.
    """
    provider = PROVIDERS[spec.provider]
    body = json.dumps(provider.build_request(spec.model, input_text, spec.questions),
                      ensure_ascii=False).encode("utf-8")
    headers = provider.headers(api_key)
    names = list(FLAGS)
    parsed, data, elapsed = None, None, 0
    for attempt in range(1, spec.max_attempts + 1):
        on_call()
        started = time.monotonic()
        result = transport(provider.url, headers, body, spec.timeout)
        elapsed = int((time.monotonic() - started) * 1000)
        parsed = provider.parse(result, names)
        if parsed.status in STOP_PROVIDER:
            raise ProviderStop(f"{parsed.status}: {parsed.error_class}")
        if parsed.status not in RETRYABLE or attempt == spec.max_attempts:
            break
        sleep(retry_delay * attempt)
    try:
        data = json.loads(result.body) if result.body else None
    except ValueError:
        data = None
    cost = None
    if parsed.input_tokens is not None:
        cost = parsed.input_tokens * provider.default_input_price / 1_000_000
    error = None if parsed.status == OK else f"{parsed.error_class}: {parsed.error_detail or ''}"[:2000]
    return Judgment(parsed.status, parsed.probabilities if parsed.status == OK else {},
                    parsed.returned_model, parsed.usage, parsed.input_tokens, cost, elapsed,
                    attempt, data if isinstance(data, dict) else None, error)
