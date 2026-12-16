"""`tdd-gl checker start`: API, workers and emitter in one process.

The process keeps no business state. Jobs, decisions and the outbox live in
the database, so a restart continues where the last process stopped.
"""

import json
import logging
import threading
import time
from collections import deque
from typing import Dict, Optional

from psycopg import sql
from psycopg_pool import ConnectionPool

from ..service import BilibiliService
from . import store
from .config import Config
from .pipeline import AttemptLog, BudgetExhausted, ProviderStop, RateLimited, fetch_snapshot, judge
from .proxy import ProxyUnavailable

LOG = logging.getLogger("gleaner.checker")


def make_pool(config: Config, size: int) -> ConnectionPool:
    schema = config.schema

    def configure(conn):
        conn.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema)))
        conn.commit()

    return ConnectionPool(config.dsn or "", min_size=1, max_size=size, configure=configure,
                          kwargs={"autocommit": True}, open=True)


# This many rate-limited video_tags calls in a row, with no success between
# them, pause all workers as a video_view rate limit does.
TAGS_LIMITED_IN_A_ROW = 20


class Guards:
    """Process-wide pauses: rate limits, budget, provider stops and failure rate. Restart to clear."""

    def __init__(self, config: Config, emit: bool):
        self.config = config
        self.lock = threading.Lock()
        self.reasons: Dict[str, str] = {}  # pause reason key -> detail
        self.emit = emit
        self.rate_until = 0.0
        self.rate_backoff = 0.0
        self.proxy_until = 0.0
        self.proxy_backoff = 0.0
        self.model_calls = 0
        self.cost_usd = 0.0
        self.window = deque(maxlen=config.failure_window)
        self.tags_limited_in_a_row = 0
        self.tags_limited_total = 0

    def pause(self, key: str, detail: str) -> None:
        with self.lock:
            if key not in self.reasons:
                LOG.warning("workers paused: %s (%s)", key, detail)
            self.reasons[key] = detail

    def can_work(self) -> bool:
        with self.lock:
            now = time.monotonic()
            return not self.reasons and now >= self.rate_until and now >= self.proxy_until

    def rate_limited(self) -> None:
        with self.lock:
            self.rate_backoff = min(max(30.0, self.rate_backoff * 2), 600.0)
            self.rate_until = time.monotonic() + self.rate_backoff
            LOG.warning("rate limited by the platform; pausing %.0f s", self.rate_backoff)

    def rate_ok(self) -> None:
        with self.lock:
            self.rate_backoff = 0.0

    def tags_fetched(self, limited: bool) -> None:
        """Count rate-limited video_tags calls. Each one only fails its video,
        but a long unbroken run means tags are blocked outright, so pause as for
        a video_view limit instead of failing every video in the queue."""
        with self.lock:
            if not limited:
                self.tags_limited_in_a_row = 0
                return
            self.tags_limited_total += 1
            self.tags_limited_in_a_row += 1
            if self.tags_limited_in_a_row < TAGS_LIMITED_IN_A_ROW:
                return
            self.tags_limited_in_a_row = 0
        LOG.warning("video_tags rate limited %d times in a row", TAGS_LIMITED_IN_A_ROW)
        self.rate_limited()

    def proxy_unavailable(self, detail: str) -> None:
        """The model proxy is down: wait and try again, with backoff. The refused
        attempt never reached the provider, so it does not count as a call."""
        with self.lock:
            self.model_calls = max(0, self.model_calls - 1)
            self.proxy_backoff = min(max(30.0, self.proxy_backoff * 2), 600.0)
            self.proxy_until = time.monotonic() + self.proxy_backoff
            LOG.warning("model proxy unavailable (%s); pausing %.0f s", detail, self.proxy_backoff)

    def proxy_ok(self) -> None:
        with self.lock:
            self.proxy_backoff = 0.0

    def before_model_call(self) -> bool:
        with self.lock:
            cap = self.config.max_model_calls
            if cap is not None and self.model_calls >= cap:
                self.reasons.setdefault("budget", f"model call cap {cap} reached")
                return False
            if self.config.max_cost_usd is not None and self.cost_usd >= self.config.max_cost_usd:
                self.reasons.setdefault("budget", f"cost cap ${self.config.max_cost_usd} reached")
                return False
            self.model_calls += 1
            return True

    def after(self, cost: Optional[float], failed: bool) -> None:
        with self.lock:
            self.cost_usd += cost or 0.0
            self.window.append(failed)
            if len(self.window) == self.window.maxlen:
                rate = sum(self.window) / len(self.window)
                if rate > self.config.max_failure_rate:
                    self.reasons.setdefault("failure_rate", f"{rate:.1%} of the last {len(self.window)} jobs failed")

    def snapshot(self) -> dict:
        with self.lock:
            return {"paused": dict(self.reasons), "emit": self.emit,
                    "rate_limited_for_s": max(0.0, round(self.rate_until - time.monotonic(), 1)),
                    "model_proxy_down_for_s": max(0.0, round(self.proxy_until - time.monotonic(), 1)),
                    "tags_rate_limited": self.tags_limited_total,
                    "model_calls": self.model_calls, "cost_usd": round(self.cost_usd, 6),
                    "recent_failure_rate": round(sum(self.window) / len(self.window), 4) if self.window else None}


class Runtime:
    def __init__(self, config: Config, api_key: Optional[str], emit: bool, threads: Optional[int] = None,
                 service_config: Optional[dict] = None, transport=None):
        self.config = config
        self.api_key = api_key
        self.threads = threads or config.threads
        self.pool = make_pool(config, self.threads + 4)
        with self.pool.connection() as conn:
            self.ctx = store.ensure_reference(conn, config)
        if service_config is None:
            service_config = json.loads(config.bilibili.read_text(encoding="utf-8"))
        self.service_config = service_config
        if transport is None and config.checker.model_proxy:
            from .proxy import socks_transport
            transport = socks_transport(config.checker.model_proxy)
        self.transport = transport  # None means a direct connection
        self.guards = Guards(config, emit)
        self.stop = threading.Event()
        self.threads_started = []

    # -- workers --------------------------------------------------------

    def work_once(self, service, log) -> bool:
        """Process one job. Returns False when there was nothing to do."""
        with self.pool.connection() as conn:
            claim = store.claim(conn, self.config.lease_seconds)
        if claim is None:
            return False
        try:
            snapshot = fetch_snapshot(service, log, claim.aid)
        except RateLimited:
            self.guards.rate_limited()
            with self.pool.connection() as conn:
                store.release(conn, claim, 30)
            return True
        self.guards.rate_ok()
        if snapshot.view_outcome == "ok":
            self.guards.tags_fetched(snapshot.tags_rate_limited)
        judgment = None
        if snapshot.status == "ok":
            kwargs = {"transport": self.transport} if self.transport else {}
            try:
                # Every HTTP attempt, retries included, counts against the call cap.
                judgment = judge(self.config.checker, self.api_key, snapshot.input_text,
                                 allow_call=self.guards.before_model_call, **kwargs)
            except ProxyUnavailable as exc:
                # Not the video's fault: put the job back without using a try, and wait.
                self.guards.proxy_unavailable(str(exc))
                with self.pool.connection() as conn:
                    store.release(conn, claim, 30)
                return True
            except (ProviderStop, BudgetExhausted) as exc:
                if isinstance(exc, ProviderStop):
                    self.guards.pause("provider", str(exc))
                with self.pool.connection() as conn:
                    store.release(conn, claim, 0)
                return True
            self.guards.proxy_ok()
        # A rate-limited tags call fails only its video and is counted on its own,
        # so a busy platform does not trip the failure-rate stop.
        failed = (snapshot.status == "failed" and not snapshot.tags_rate_limited) or (
            judgment is not None and judgment.status != "ok")
        self.guards.after(judgment.cost_usd if judgment else None, failed)
        with self.pool.connection() as conn:
            result = store.complete(conn, self.ctx, claim, snapshot, judgment)
        LOG.info("job %s aid %s: %s (snapshot %s, judgment %s)", claim.job_id, claim.aid, result,
                 snapshot.status, judgment.status if judgment else None)
        return True

    def worker_loop(self) -> None:
        log = AttemptLog(forward=lambda record, body: LOG.debug("%s", json.dumps(record, sort_keys=True)))
        service = BilibiliService(self.service_config, on_attempt=log)
        while not self.stop.is_set():
            if not self.guards.can_work():
                self.stop.wait(1.0)
                continue
            try:
                busy = self.work_once(service, log)
            except Exception:  # keep the thread alive; the lease brings the job back
                LOG.exception("worker error")
                busy = False
            if not busy:
                self.stop.wait(1.0)

    # -- emitter --------------------------------------------------------

    def emitter_loop(self) -> None:
        """Hold the emitter lock on one connection and drain the outbox.

        The advisory lock belongs to the connection. If the connection breaks,
        the lock is gone with it: leave, take a fresh connection and compete for
        the lock again.
        """
        while not self.stop.is_set():
            try:
                self._emit_on_one_connection()
            except Exception:
                LOG.exception("emitter connection lost; reconnecting")
                self.stop.wait(5.0)

    def _emit_on_one_connection(self) -> None:
        with self.pool.connection() as conn:
            while not conn.execute("SELECT pg_try_advisory_lock(%s)", (store.EMITTER_LOCK,)).fetchone()[0]:
                if self.stop.wait(5.0):
                    return
            try:
                while not self.stop.is_set():
                    sent = store.emit_some(conn, self.ctx) if self.guards.emit else 0
                    if sent:
                        LOG.info("emitted %d messages", sent)
                    else:
                        self.stop.wait(1.0)
            finally:
                if not conn.closed:
                    conn.execute("SELECT pg_advisory_unlock(%s)", (store.EMITTER_LOCK,))

    # -- lifecycle ------------------------------------------------------

    def start(self) -> None:
        targets = [self.worker_loop] * self.threads + [self.emitter_loop]
        for index, target in enumerate(targets):
            thread = threading.Thread(target=target, name=f"checker-{index}", daemon=True)
            thread.start()
            self.threads_started.append(thread)

    def shutdown(self) -> None:
        self.stop.set()
        for thread in self.threads_started:
            thread.join(timeout=30)
        close = getattr(self.transport, "close", None)
        if close:
            close()  # kept model connections
        self.pool.close()
