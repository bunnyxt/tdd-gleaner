"""One bounded GET per attempt. Keep private transport data out of reports."""

import json
import logging
import random
import socket
import time
import uuid
from http.client import HTTPException, HTTPSConnection, IncompleteRead
from pathlib import Path
from urllib.parse import urlencode, urlsplit

from ..util import sha256_bytes, utc_now
from ._settings import policies, workers

LIMIT = 4 * 1024 * 1024
LOG = logging.getLogger("gleaner.service")
TRANSIENT_HTTP = {408, 412, 429, 500, 502, 503, 504}
TRANSIENT_CODES = {-352, -412, -500, -502, -503, -504}
# A Retry-After up to this many seconds is waited out before the next attempt;
# a longer one ends the call, and ApiError.retry_after tells the caller.
MAX_INLINE_RETRY_AFTER = 30
# Expected HTTP status, outcome, retry. Oversized error responses keep their original status.
WORKER_ERRORS = {
    "invalid_request": (400, "invalid_request", False),
    "response_too_large": (None, "too_large", False),
    "timeout": (504, "timeout", True),
    "upstream_error": (502, "transport_error", True),
}


class ApiError(Exception):
    """Final failure of a logical call. No request URL or upstream text."""

    def __init__(self, record):
        self.call_id = record["call_id"]
        self.endpoint = record["endpoint"]
        self.attempts = record["attempt"]
        self.reason = record["outcome"]
        self.detail = record.get("detail")
        self.http_status = record["http_status"]
        self.api_code = record["api_code"]
        self.retry_after = record.get("retry_after")  # seconds, when the upstream said how long to wait
        super().__init__(f"{self.endpoint} {self.call_id} failed after {self.attempts} "
                         f"attempt(s): {self.reason} (HTTP {self.http_status}, code {self.api_code})")


class InvalidResponse(ValueError):
    """Only fixed validation codes may be passed here."""


def send(url, headers, timeout):
    """Bypass environment proxies and redirect handlers. Never retry implicitly."""
    target = urlsplit(url)
    connection = HTTPSConnection(target.netloc, timeout=timeout)
    try:
        path = target.path + ("?" + target.query if target.query else "")
        connection.request("GET", path, headers=headers)
        response = connection.getresponse()
        try:
            body = response.read(LIMIT + 1)
            # A bounded read can return a valid JSON prefix after a premature EOF.
            if len(body) <= LIMIT and response.length:
                raise IncompleteRead(body, response.length)
            return response.status, body, response.getheader("X-Gleaner-Error"), response.getheader("Retry-After")
        except (OSError, HTTPException):
            if response.status >= 400:
                return response.status, b"", None, response.getheader("Retry-After")
            raise
        finally:
            response.close()
    finally:
        connection.close()


def _retry_after(value):
    """Seconds from a Retry-After header given in seconds; None otherwise."""
    if not isinstance(value, str) or not value.strip().isdigit():
        return None
    return float(min(int(value.strip()), 7 * 24 * 3600))


def _reject_constant(_):
    raise ValueError("invalid JSON number")


def _decode(body):
    try:
        return json.loads(body.decode("utf-8"), parse_constant=_reject_constant)
    except (ValueError, RecursionError):
        return None


def _log_attempt(record, body):
    LOG.info("%s", json.dumps(record, sort_keys=True))


class BaseService:
    """Shared HTTP behavior for synchronous API services."""

    base_url = None
    paths = {}
    enveloped = False
    unavailable_codes = {}

    @classmethod
    def from_file(cls, path, **options):
        try:
            config = json.loads(Path(path).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            raise ValueError("cannot read service configuration") from None
        return cls(config, **options)

    def __init__(self, config=None, *, transport=send, on_attempt=_log_attempt, sleep=time.sleep):
        if config is None:
            config = {}
        if not isinstance(config, dict):
            raise ValueError("expected a service configuration object")
        if self.base_url and "workers" in config:
            raise ValueError("this service uses a direct connection")
        self._pool = [] if self.base_url else workers(config.get("workers"))
        self._rules = policies(config, self.paths)
        self._send = transport
        self._report = on_attempt
        self._sleep = sleep
        self._last_finish = None
        for name, rule in self._rules.items():
            LOG.info("%s workers=%d user_agents=%d max_attempts=%d",
                     name, len(self._pool), rule.agent_count, rule.max_attempts)

    def _attempt(self, record, url, agent, timeout, validate):
        try:
            # Custom transports may return just (status, body).
            status, body, *extra = self._send(url, {"User-Agent": agent, "Accept": "application/json"}, timeout)
        except (TimeoutError, socket.timeout):
            return "timeout", True, None, None
        except (OSError, HTTPException):
            return "transport_error", True, None, None
        record["http_status"] = status
        retry_after = _retry_after(extra[1] if len(extra) > 1 else None)
        if retry_after is not None:
            record["retry_after"] = retry_after
        if self._pool and status >= 400 and not body and extra:
            marker = extra[0]
            failure = WORKER_ERRORS.get(marker)
            if failure and failure[0] in (None, status):
                _, outcome, retry = failure
                record["detail"] = "worker_" + marker
                return outcome, retry, None, None
        record["truncated"] = len(body) > LIMIT
        body = body[:LIMIT]
        record["sha256"] = sha256_bytes(body)
        payload = None if record["truncated"] else _decode(body)
        code = payload.get("code") if self.enveloped and isinstance(payload, dict) else None
        if type(code) is int:
            record["api_code"] = code
        if status != 200:
            return "http_error", status in TRANSIENT_HTTP, None, body
        if record["truncated"]:
            return "too_large", False, None, body
        if payload is None or (self.enveloped and type(code) is not int):
            return "invalid_response", False, None, body
        data = payload.get("data") if self.enveloped else payload
        if self.enveloped and (payload.get("v_voucher") or isinstance(data, dict) and data.get("v_voucher")):
            return "verification_required", False, None, body
        if code:
            if code in self.unavailable_codes.get(record["endpoint"], ()):
                return "unavailable", False, None, body
            return "api_error", code in TRANSIENT_CODES, None, body
        try:
            validate(data)
        except InvalidResponse as exc:
            record["detail"] = str(exc)
            return "invalid_response", False, None, body
        return "ok", False, data, body

    def _get(self, endpoint, query, validate, *, path=None):
        rule = self._rules[endpoint]
        target = (path or self.paths[endpoint]) + ("?" + urlencode(query) if query else "")
        call_id = uuid.uuid4().hex
        asked = 0.0  # the wait the upstream asked for before this call's next attempt
        for number in range(1, rule.max_attempts + 1):
            if self._last_finish is not None:
                wait = max(rule.pace if number == 1 else rule.delay * (number - 1), asked)
                remaining = wait - (time.monotonic() - self._last_finish)
                if remaining > 0:
                    self._sleep(remaining)
            worker_id, base = "direct", self.base_url
            if self._pool:
                weights = [worker[2] for worker in self._pool]
                worker_id, base, _ = random.choices(self._pool, weights=weights)[0]
            agent = next(rule.agents)
            record = dict(call_id=call_id, endpoint=endpoint, attempt=number,
                          worker_id=worker_id, ua_id=sha256_bytes(agent.encode())[:12],
                          started_at=utc_now(), http_status=None, api_code=None)
            outcome, transient, data, body = self._attempt(record, base + target, agent, rule.timeout, validate)
            self._last_finish = time.monotonic()
            asked = record.get("retry_after") or 0.0
            # A long wait is not spent blocking here: the error carries it to the caller.
            retry = transient and number < rule.max_attempts and asked <= MAX_INLINE_RETRY_AFTER
            record.update(finished_at=utc_now(), outcome=outcome, retry=retry)
            self._report(record.copy(), body)
            if outcome == "ok":
                return data
            if not retry:
                raise ApiError(record)
