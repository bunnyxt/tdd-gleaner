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
from .pipeline import AttemptLog, ProviderStop, fetch_snapshot, judge
from .proxy import ProxyUnavailable

LOG = logging.getLogger("gleaner.checker")


def make_pool(config: Config) -> ConnectionPool:
    schema = config.schema

    def configure(conn):
        conn.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema)))
        conn.commit()

    return ConnectionPool(config.dsn or "", min_size=1, max_size=config.pool_max_size,
                          max_idle=config.pool_max_idle_seconds, configure=configure,
                          kwargs={"autocommit": True}, open=True)


# Global pause: over the last RATE_WINDOW logical calls to one endpoint, more
# than RATE_PAUSE_RATIO were rate limited. A single limited video only waits.
RATE_WINDOW = 100
RATE_PAUSE_RATIO = 0.8
# Total time to stop: within systemd's default TimeoutStopSec (90 s) and the
# unit's 60 s, leaving room to release jobs and close connections.
SHUTDOWN_GRACE_SECONDS = 30.0  # workers finish the job in hand
RELEASE_SECONDS = 5.0  # then unfinished jobs go back to the queue
POOL_CLOSE_SECONDS = 5.0
RATE_ENDPOINTS = ("video_view", "video_tags")


class Guards:
    """Process-wide pauses: rate limits, provider stops and failure rate. Restart to clear."""

    def __init__(self, config: Config, emit: bool):
        self.config = config
        self.lock = threading.Lock()
        self.reasons: Dict[str, str] = {}  # pause reason key -> detail
        self.emit = emit
        self.rate_until = 0.0  # workers wait until then; the latest pause of any endpoint
        self.rate_backoff = {e: 0.0 for e in RATE_ENDPOINTS}  # each endpoint backs off on its own
        self.proxy_until = 0.0
        self.proxy_backoff = 0.0
        self.model_calls = 0
        self.cost_usd = 0.0
        self.window = deque(maxlen=config.failure_window)
        self.rate_windows = {e: deque(maxlen=RATE_WINDOW) for e in RATE_ENDPOINTS}
        self.rate_limited_calls = {e: 0 for e in RATE_ENDPOINTS}
        self.refused_fetches = 0

    def pause(self, key: str, detail: str) -> None:
        with self.lock:
            if key not in self.reasons:
                LOG.warning("workers paused: %s (%s)", key, detail)
            self.reasons[key] = detail

    def can_work(self) -> bool:
        with self.lock:
            now = time.monotonic()
            return not self.reasons and now >= self.rate_until and now >= self.proxy_until

    def fetch_call(self, endpoint: str, limited: bool) -> None:
        """Record one logical Bilibili call. Pause all workers only when most
        recent calls to the endpoint were rate limited, with backoff."""
        with self.lock:
            window = self.rate_windows[endpoint]
            window.append(limited)
            if limited:
                self.rate_limited_calls[endpoint] += 1
            if len(window) < window.maxlen:
                return
            ratio = sum(window) / len(window)
            if ratio <= RATE_PAUSE_RATIO:
                self.rate_backoff[endpoint] = 0.0  # this endpoint is healthy again
                return
            window.clear()  # judge the next pause on fresh calls
            backoff = self.rate_backoff[endpoint] = min(max(30.0, self.rate_backoff[endpoint] * 2), 600.0)
            self.rate_until = max(self.rate_until, time.monotonic() + backoff)
            LOG.warning("%s rate limited on %.0f%% of the last %d calls; pausing %.0f s",
                        endpoint, ratio * 100, RATE_WINDOW, backoff)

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

    def model_call(self) -> None:
        """Count one HTTP attempt to the model provider, retries included."""
        with self.lock:
            self.model_calls += 1

    def refused(self) -> None:
        """Count one video the platform refused. It says nothing about the
        checker's health, so it stays out of the failure-rate window."""
        with self.lock:
            self.refused_fetches += 1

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
                    "rate_limits": {e: {"limited_calls": self.rate_limited_calls[e],
                                        "recent_ratio": round(sum(w) / len(w), 4) if w else None,
                                        "recent_calls": len(w), "backoff_s": self.rate_backoff[e]}
                                    for e, w in self.rate_windows.items()},
                    "refused_fetches": self.refused_fetches,
                    "model_calls": self.model_calls, "cost_usd": round(self.cost_usd, 6),
                    "recent_failure_rate": round(sum(self.window) / len(self.window), 4) if self.window else None}


class Runtime:
    def __init__(self, config: Config, api_key: Optional[str], emit: bool, threads: Optional[int] = None,
                 service_config: Optional[dict] = None, transport=None):
        self.config = config
        self.api_key = api_key
        self.threads = threads or config.threads
        self.pool = make_pool(config)
        self.claim_lock = threading.Lock()
        self.next_poll = 0.0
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
        self.active_lock = threading.Lock()
        # Claims held by workers right now, by claim token: after a lease expires,
        # two workers can hold the same job under different tokens.
        self.active: Dict[str, "store.Claim"] = {}

    # -- workers --------------------------------------------------------

    def work_once(self, service, log, *, poll=False) -> bool:
        """Process one job. Returns False when there was nothing to do."""
        # Share the empty-queue interval. Only claiming is serialized, never
        # the upstream calls, lease renewals, completions or API requests.
        with self.claim_lock:
            if poll and (self.stop.is_set() or time.monotonic() < self.next_poll or not self.guards.can_work()):
                return False
            try:
                with self.pool.connection() as conn:
                    claim = store.claim(conn, self.config.lease_seconds)
            except Exception:
                self.next_poll = time.monotonic() + 1
                raise
            if claim is None:
                self.next_poll = time.monotonic() + 1
                return False
        with self.active_lock:
            self.active[claim.token] = claim
        stop_renew = threading.Event()
        renewer = threading.Thread(target=self._renew_lease, args=(claim, stop_renew),
                                   name="checker-lease", daemon=True)
        renewer.start()
        try:
            return self._process(claim, service, log)
        finally:
            stop_renew.set()
            renewer.join(timeout=5)
            with self.active_lock:
                self.active.pop(claim.token, None)

    def _renew_lease(self, claim, stop: threading.Event) -> None:
        """Keep the claim while this worker is still fetching or judging.

        Default Bilibili and model timeouts can outlast the default lease. Without
        renewal another worker would reclaim the job and count another try.
        """
        interval = max(1.0, self.config.lease_seconds / 3)
        while not stop.wait(interval):
            try:
                with self.pool.connection() as conn:
                    if not store.renew(conn, claim, self.config.lease_seconds):
                        return
            except Exception:
                LOG.exception("could not renew job %s lease", claim.job_id)

    def _process(self, claim, service, log) -> bool:
        snapshot = fetch_snapshot(service, log, claim.aid, on_call=self.guards.fetch_call)
        judgment = None
        if snapshot.status == "ok":
            kwargs = {"transport": self.transport} if self.transport else {}
            try:
                checker, _ = self.ctx.checker_for(claim.policy_id)
                judgment = judge(checker, self.api_key, snapshot.input_text,
                                 on_call=self.guards.model_call, **kwargs)
            except ProxyUnavailable as exc:
                # Not the video's fault: put the job back without using a try, and wait.
                self.guards.proxy_unavailable(str(exc))
                with self.pool.connection() as conn:
                    store.release(conn, claim, 30)
                return True
            except ProviderStop as exc:
                self.guards.pause("provider", str(exc))
                with self.pool.connection() as conn:
                    store.release(conn, claim, 0)
                return True
            self.guards.proxy_ok()
        # A rate-limited fetch only delays its video, and a refused one fails
        # only that video: each is counted on its own, so neither trips the
        # failure-rate stop.
        if snapshot.refused:
            self.guards.refused()
        elif not snapshot.rate_limited:
            failed = snapshot.status == "failed" or (judgment is not None and judgment.status != "ok")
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
                busy = self.work_once(service, log, poll=True)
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
        if not self.guards.emit:
            # Holding the lock without sending would stop every other process from emitting.
            self.stop.wait()
            return
        with self.pool.connection() as conn:
            while not conn.execute("SELECT pg_try_advisory_lock(%s)", (store.EMITTER_LOCK,)).fetchone()[0]:
                if self.stop.wait(5.0):
                    return
            try:
                while not self.stop.is_set():
                    sent = store.emit_some(conn, self.ctx)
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

    def shutdown(self, grace: float = SHUTDOWN_GRACE_SECONDS, release_s: float = RELEASE_SECONDS) -> None:
        """Stop in at most about ``grace + release_s + POOL_CLOSE_SECONDS``.

        Workers finish the job in hand if they can. A call to Bilibili or the
        model cannot be interrupted, so jobs still in hand at the deadline are
        put back without using a try, in one bounded statement; the next process
        takes them at once. If that fails or times out, their leases bring them
        back later. A worker still in a call is abandoned with the process and
        its result is dropped; kept model connections are then left for the
        operating system to close, since closing one mid-read can block.
        """
        self.stop.set()
        deadline = time.monotonic() + grace
        for thread in self.threads_started:
            thread.join(timeout=max(0.0, deadline - time.monotonic()))
        stragglers = [t.name for t in self.threads_started if t.is_alive()]
        with self.active_lock:
            unfinished = list(self.active.values())
        if unfinished:
            deadline = time.monotonic() + release_s
            try:
                with self.pool.connection(timeout=release_s) as conn:
                    left_ms = max(100, int((deadline - time.monotonic()) * 1000))
                    released = store.release_unfinished(conn, unfinished, left_ms)
                LOG.info("released %d of %d unfinished jobs", released, len(unfinished))
            except Exception as exc:
                LOG.warning("could not release %d unfinished jobs (%s); their leases will expire",
                            len(unfinished), exc)
        close = getattr(self.transport, "close", None)
        if stragglers:
            # Closing a connection a worker is still reading from can block
            # with no timeout; the operating system closes it at exit.
            LOG.warning("abandoning %d threads still busy: %s", len(stragglers), ", ".join(stragglers))
        elif close:
            close()  # kept model connections
        self.pool.close(timeout=POOL_CLOSE_SECONDS)
