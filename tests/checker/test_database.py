import json
import threading
import urllib.request
import uuid
from dataclasses import replace

from gleaner.checker.pipeline import fetch_snapshot
from gleaner.lab.providers import HttpResult
from tests.checker.database import TEST_DSN, DatabaseCase
from tests.checker.fixtures import api_error, model_transport


class DatabaseTest(DatabaseCase):
    def test_new_candidates_include_once_and_coalesce(self):
        self.video(11, 0.9, 0.9)
        self.video(12, 0.9, 0.1)
        status, first = self.submit("fetcher-a:1", [11, 12])
        self.assertEqual((status, first["queued"]), (202, 2))
        status, second = self.submit("fetcher-b:1", [11], source="other")
        self.assertEqual(second["coalesced"], 1)
        self.drain()
        self.assertEqual(self.service.calls, 4)  # one fetch per video despite two requests
        self.assertEqual(self.q("SELECT count(*) FROM judgment")[0][0], 2)
        self.assertEqual(self.emit(), 1)
        self.assertEqual(self.messages(), [(11, "include")])
        # A later suggestion reuses the decision; the request is still kept.
        status, third = self.submit("fetcher-c:1", [11, 12])
        self.assertEqual(third["reused"], 2)
        self.drain()
        self.assertEqual(self.service.calls, 4)
        self.assertEqual(self.q("SELECT count(*) FROM request_item WHERE aid = 11")[0][0], 3)

    def test_request_key_is_idempotent(self):
        self.video(21, 0.9, 0.9)
        status, a = self.submit("k", [21])
        status2, b = self.submit("k", [21])
        self.assertEqual((status, status2, a), (202, 200, b))
        from gleaner.checker.store import Conflict
        with self.assertRaises(Conflict):
            self.submit("k", [21, 22])
        with self.assertRaises(Conflict):
            self.submit("k", [21], tag="other")
        self.assertEqual(self.q("SELECT count(*) FROM job")[0][0], 1)

    def test_stock_stop_once_then_force_include(self):
        for aid, voice, work in ((41, 0.05, 0.9), (42, 0.9, 0.9), (43, 0.5, 0.01)):
            self.video(aid, voice, work)
        self.submit("stock:1", [41, 42, 43], mode="stock")
        self.drain()
        self.emit()
        self.assertEqual(self.messages(), [(41, "untrack"), (43, "untrack")])
        _, again = self.submit("stock:2", [41, 42, 43], mode="stock")
        self.assertEqual(again["skipped"], 3)  # judged once
        # An administrator restores 41.
        self.videos[41] = api_error("video_view", "timeout")  # a failed fetch does not block force_include
        _, forced = self.submit("admin:1", [41], override="force_include", source="admin")
        self.assertEqual(forced["queued"], 1)
        self.drain()
        self.emit()
        self.assertEqual(self.messages()[-1], (41, "include"))
        self.assertEqual(self.q("SELECT override FROM video_state WHERE aid = 41")[0][0], "force_include")

    def test_force_include_on_uncollected_video(self):
        self.video(51, 0.0, 0.0)
        _, result = self.submit("admin:2", [51], override="force_include")
        self.drain()
        self.emit()
        self.assertEqual(self.messages(), [(51, "include")])
        judged = self.q("SELECT j.status FROM judgment j JOIN snapshot s ON s.id = j.snapshot_id WHERE s.aid = 51")
        self.assertEqual(judged, [("ok",)])  # still fetched and judged, for the record

    def test_emit_needs_only_insert_on_the_message_table(self):
        # The production role owns the checker schema and may only INSERT these
        # columns into the message table: no SELECT, so no RETURNING.
        role = f"{self.schema}_role"
        self.admin.execute(f"CREATE ROLE {role} NOLOGIN")
        try:
            self.admin.execute(f"ALTER SCHEMA {self.schema} OWNER TO {role}")
            for (table,) in self.admin.execute(
                    "SELECT tablename FROM pg_tables WHERE schemaname = %s", (self.schema,)).fetchall():
                self.admin.execute(f"ALTER TABLE {self.schema}.{table} OWNER TO {role}")
            self.admin.execute(f"GRANT USAGE ON SCHEMA {self.fx} TO {role}")
            self.admin.execute(f"GRANT INSERT (aid, action, decision_id) ON {self.fx}.tdd_video_track_message TO {role}")
            self.video(71, 0.9, 0.9)
            self.submit("k", [71])
            self.drain()
            from gleaner.checker import store
            with self.runtime.pool.connection() as conn:
                conn.execute(f"SET ROLE {role}")
                try:
                    self.assertEqual(store.emit_some(conn, self.runtime.ctx), 1)
                finally:
                    conn.execute("RESET ROLE")
            self.assertEqual(self.messages(), [(71, "include")])
        finally:
            self.admin.execute(f"DROP SCHEMA {self.schema} CASCADE")
            self.admin.execute(f"DROP OWNED BY {role}")
            self.admin.execute(f"DROP ROLE {role}")

    def test_permanent_fetch_errors_fail_once(self):
        self.videos[64] = api_error("video_view", "http_error", 404)
        self.videos[69] = api_error("video_view", "api_error", api_code=-400)
        self.submit("k", [64, 69])
        self.drain()
        self.assertEqual(self.q("SELECT aid, status, tries FROM job ORDER BY aid"),
                         [(64, "done", 1), (69, "done", 1)])
        self.assertEqual(self.q("SELECT aid, reason FROM decision ORDER BY aid"),
                         [(64, "fetch_failed"), (69, "fetch_failed")])

    def test_a_slow_job_keeps_its_lease(self):
        import time
        from gleaner.checker import store

        self.video(70, 0.9, 0.9)
        original = self.service.video_view

        def slow(aid):
            time.sleep(14)  # longer than the 10-second lease
            return original(aid)

        self.service.video_view = slow
        self.config.lease_seconds = 10
        self.submit("k", [70])
        worker = threading.Thread(target=self.runtime.work_once, args=(self.service, self.log))
        worker.start()
        self.wait_for(lambda: self.q("SELECT status FROM job WHERE aid = 70") == [("running",)])
        time.sleep(11)  # past the original lease, while the fetch is still running
        self.assertEqual(self.q("SELECT status, tries FROM job WHERE aid = 70"), [("running", 1)])
        with self.runtime.pool.connection() as conn:
            self.assertIsNone(store.claim(conn, 10))
        worker.join(10)
        self.assertEqual(self.job_row(70)[:2], ("done", 1))
        self.assertEqual(self.q("SELECT reason FROM decision WHERE aid = 70"), [("policy_include",)])

    def test_unavailable_and_transient_fetch_recovery(self):
        self.videos[61] = api_error("video_view", "unavailable", api_code=-404)
        self.videos[62] = api_error("video_view", "http_error", 502)
        self.submit("k", [61, 62])
        for attempt, delay in enumerate((60, 120, 300, 1800, 7200, 43200, 86400), 1):
            self.drain()
            self.assertEqual(self.q("SELECT status, tries, extract(epoch FROM not_before - updated_at)"
                                    " FROM job WHERE aid = 62"), [("pending", attempt, delay)])
            self.assertEqual(self.q("SELECT aid, reason FROM decision"), [(61, "unavailable")])
            self.assertEqual(self.emit(), 0)
            self.make_ready(62)
        self.video(62, 0.9, 0.9)
        self.drain()
        self.assertEqual(self.job_row(62)[:2], ("done", 8))
        self.assertEqual(self.q("SELECT count(*) FROM snapshot WHERE aid = 62"), [(8,)])
        self.emit()
        self.assertEqual(self.messages(), [(62, "include")])

    def test_refused_video_fails_once_outside_the_failure_window(self):
        self.videos[64] = api_error("video_view", "api_error", api_code=-403)
        self.submit("stock:1", [64], mode="stock")
        self.drain()
        self.assertEqual(self.job_row(64)[:2], ("done", 1))  # not retried
        self.assertEqual(self.q("SELECT reason FROM decision WHERE aid = 64"), [("fetch_failed",)])
        self.assertEqual(self.q("SELECT stock_judged_at FROM video_state WHERE aid = 64"), [(None,)])
        guards = self.runtime.guards.snapshot()
        self.assertEqual((guards["recent_failure_rate"], guards["refused_fetches"]), (None, 1))

    @staticmethod
    def store_stats(conn):
        from gleaner.checker.store.views import stats
        return stats(conn)

    def job_row(self, aid):
        return self.q("SELECT status, tries, rate_limits, not_before - now() FROM job WHERE aid = %s"
                      " ORDER BY id DESC LIMIT 1", aid)[0]

    def make_ready(self, aid):
        self.admin.execute(f"UPDATE {self.schema}.job SET not_before = now() WHERE aid = %s AND status = 'pending'",
                           (aid,))

    def test_transient_wait_preserves_stock_and_yields_to_override(self):
        self.videos[71] = self.videos[72] = api_error("video_view", "timeout")
        self.submit("stock:1", [71], mode="stock")
        self.submit("fetcher:1", [72])
        for _ in range(6):
            self.drain()
            self.make_ready(71)
            self.make_ready(72)
        self.drain()
        self.assertEqual(self.q("SELECT kind, status, tries FROM job ORDER BY aid"),
                         [("stock", "pending", 7), ("new", "pending", 7)])
        self.assertEqual(self.q("SELECT stock_judged_at FROM video_state WHERE aid = 71"), [(None,)])
        self.assertEqual(self.submit("second-source", [72])[1]["coalesced"], 1)
        self.assertFalse(self.runtime.work_once(self.service, self.log))
        self.submit("admin:1", [72], override="force_include")
        self.drain()
        self.emit()
        self.assertEqual(self.messages(), [(72, "include")])
        self.assertEqual(self.job_row(71)[:2], ("pending", 7))

    def test_model_failures_use_the_shared_try_count_and_shorter_schedule(self):
        self.videos[73] = api_error("video_view", "http_error", 502)
        self.submit("fetcher:1", [73])
        self.drain()
        self.video(73, 0.9, 0.9)
        self.config.checker = replace(self.config.checker, max_attempts=1)
        self.runtime.transport = lambda *args: HttpResult(502, b"busy", {})
        for attempt in (2, 3, 4):
            self.make_ready(73)
            self.drain()
            self.assertEqual(self.q("SELECT tries, extract(epoch FROM not_before - updated_at)"
                                    " FROM job WHERE aid = 73"), [(attempt, 60 * attempt)])
        self.make_ready(73)
        self.drain()
        self.assertEqual(self.job_row(73)[:2], ("done", 5))
        self.assertEqual(self.q("SELECT action, reason FROM decision WHERE aid = 73"), [("none", "judge_failed")])

    def test_rate_limited_job_waits_then_finishes(self):
        self.video(65, 0.01, 0.01)
        self.service.tags[65] = api_error("video_tags", "http_error", 412)
        self.submit("stock:1", [65], mode="stock")
        self.drain()
        status, tries, limits, wait = self.job_row(65)
        self.assertEqual((status, tries, limits), ("pending", 0, 1))  # no try used
        self.assertTrue(269 <= wait.total_seconds() <= 330)
        self.assertEqual(self.q("SELECT count(*) FROM decision WHERE aid = 65"), [(0,)])
        self.assertEqual(self.q("SELECT tags_outcome FROM snapshot WHERE aid = 65"), [("rate_limited",)])
        guards = self.runtime.guards.snapshot()
        self.assertEqual((guards["recent_failure_rate"], guards["rate_limited_for_s"]), (None, 0.0))
        self.assertEqual(guards["rate_limits"]["video_tags"]["limited_calls"], 1)
        with self.runtime.pool.connection() as conn:
            self.assertEqual(self.store_stats(conn)["rate_limited_jobs"],
                             {"waiting": 1, "succeeded_after_wait": 0, "exhausted": 0})
        del self.service.tags[65]
        self.make_ready(65)
        self.drain()
        self.emit()
        self.assertEqual(self.messages(), [(65, "untrack")])
        self.assertEqual(self.q("SELECT stock_judged_at IS NOT NULL FROM video_state WHERE aid = 65"), [(True,)])
        with self.runtime.pool.connection() as conn:
            self.assertEqual(self.store_stats(conn)["rate_limited_jobs"],
                             {"waiting": 0, "succeeded_after_wait": 1, "exhausted": 0})

    def test_rate_limits_exhaust_after_the_last_wait(self):
        self.video(66, 0.9, 0.9)
        self.videos[66] = api_error("video_view", "http_error", 412)
        self.submit("fetcher:1", [66])
        for count, delay in enumerate((300, 1800, 7200, 21600, 86400), 1):
            self.drain()
            status, _, limits, wait = self.job_row(66)
            self.assertEqual((status, limits), ("pending", count))
            self.assertTrue(delay * 0.9 - 2 <= wait.total_seconds() <= delay * 1.1)
            self.make_ready(66)
        self.drain()
        self.assertEqual(self.job_row(66)[:3], ("done", 1, 6))  # only the final claim used a try
        self.assertEqual(self.q("SELECT action, reason FROM decision WHERE aid = 66"), [("none", "fetch_failed")])
        with self.runtime.pool.connection() as conn:
            self.assertEqual(self.store_stats(conn)["rate_limited_jobs"]["exhausted"], 1)
        self.video(66, 0.9, 0.9)  # reachable again: a new request starts over
        _, again = self.submit("fetcher:2", [66])
        self.assertEqual(again["queued"], 1)
        self.drain()
        self.emit()
        self.assertEqual(self.messages(), [(66, "include")])

    def test_override_wakes_a_job_waiting_out_rate_limits(self):
        self.videos[68] = api_error("video_view", "http_error", 412)
        self.submit("evocalrank:1", [68])
        for _ in range(4):
            self.drain()
            self.make_ready(68)
        self.drain()  # rate limit 5: waits about a day
        self.assertEqual(self.job_row(68)[2], 5)
        self.assertGreater(self.job_row(68)[3].total_seconds(), 20 * 3600)
        _, forced = self.submit("admin:1", [68], override="force_include")
        self.assertEqual(forced["coalesced"], 1)
        self.drain()
        self.emit()
        self.assertEqual(self.q("SELECT reason FROM decision WHERE aid = 68"), [("force_include",)])
        self.assertEqual(self.messages(), [(68, "include")])

    def test_override_does_not_wait_for_rate_limits(self):
        self.videos[67] = api_error("video_view", "http_error", 412)
        self.submit("admin:1", [67], override="force_include")
        self.drain()
        self.emit()
        self.assertEqual(self.q("SELECT reason FROM decision WHERE aid = 67"), [("force_include",)])
        self.assertEqual(self.messages(), [(67, "include")])

    def test_failed_decisions_are_not_reused(self):
        self.video(63, 0.9, 0.9)
        self.service.tags[63] = api_error("video_tags", "transport_error", 502)
        self.submit("fetcher-a:1", [63])
        for _ in range(7):
            self.drain()
            self.make_ready(63)
        self.drain()
        self.assertEqual(self.job_row(63)[:2], ("done", 8))
        self.assertEqual(self.q("SELECT action, reason FROM decision WHERE aid = 63"), [("none", "fetch_failed")])
        self.assertEqual(self.emit(), 0)
        del self.service.tags[63]  # the video can be fetched now
        _, again = self.submit("fetcher-b:1", [63])
        self.assertEqual((again["queued"], again["reused"]), (1, 0))
        self.drain()
        self.emit()
        self.assertEqual(self.messages(), [(63, "include")])
        _, third = self.submit("fetcher-c:1", [63])
        self.assertEqual(third["reused"], 1)  # a content verdict is reused

    def test_override_blocks_reuses_the_override_decision(self):
        from gleaner.checker import store
        from gleaner.checker.pipeline import Judgment, Snapshot

        self.video(101, 0.01, 0.01)
        self.submit("stock:1", [101], mode="stock")
        with self.runtime.pool.connection() as conn:
            held = store.claim(conn, 300)
        self.submit("admin:1", [101], override="force_include")
        self.drain()
        snapshot = Snapshot(101, "ok", "ok", "ok", 0, 0, input_text='{"title":"v101"}')
        judgment = Judgment("ok", {"uses_voicebank": 0.01, "is_vocal_work": 0.01})
        with self.runtime.pool.connection() as conn:
            self.assertEqual(store.complete(conn, self.runtime.ctx, held, snapshot, judgment), "done")
        self.assertEqual(self.q("SELECT action, reason FROM decision ORDER BY id"),
                         [("include", "force_include"), ("none", "override_blocks")])
        _, again = self.submit("fetcher:2", [101])
        self.assertEqual((again["queued"], again["reused"]), (0, 1))
        self.assertEqual(self.q(
            "SELECT d.action, d.reason FROM request_item i JOIN decision d ON d.id = i.decision_id"
            " JOIN request r ON r.id = i.request_id WHERE r.request_key = 'fetcher:2'"),
            [("include", "force_include")])

    def test_concurrent_decision_change_is_read_after_the_lock(self):
        import time
        import psycopg

        cases = (
            ("force_include", "include", "override_blocks", "none", "reused", ("include", "force_include")),
            ("force_exclude", "untrack", "override_blocks", "none", "reused", ("untrack", "force_exclude")),
            ("policy_include", "include", "fetch_failed", "none", "queued", None),
            ("policy_include", "include", "unavailable", "none", "queued", None),
        )
        for index, (before_reason, before_action, after_reason, after_action, disposition, reused) in enumerate(cases):
            aid = 300 + index
            self.admin.execute(f"SET search_path TO {self.schema}")
            self.admin.execute("INSERT INTO video_state (aid) VALUES (%s)", (aid,))
            before = self.admin.execute(
                "INSERT INTO decision (aid, action, reason) VALUES (%s, %s, %s) RETURNING id",
                (aid, before_action, before_reason)).fetchone()[0]
            self.admin.execute(
                "UPDATE video_state SET last_action = %s, last_decision_id = %s, last_change_decision_id = %s"
                " WHERE aid = %s",
                (before_action if before_action in ("include", "untrack") else None, before, before, aid))
            holder = psycopg.connect(TEST_DSN, autocommit=False)
            self.addCleanup(holder.close)
            holder.execute(f"SET search_path TO {self.schema}")
            holder.execute("SELECT aid FROM video_state WHERE aid = %s FOR UPDATE", (aid,))
            outcome = {}

            def submit_later(aid=aid, key=f"concurrent:{index}"):
                try:
                    outcome["result"] = self.submit(key, [aid])
                except Exception as exc:
                    outcome["error"] = exc

            worker = threading.Thread(target=submit_later)
            worker.start()
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                waiting = self.admin.execute(
                    "SELECT count(*) FROM pg_stat_activity"
                    " WHERE application_name = %s AND wait_event_type = 'Lock'",
                    (self.schema,)).fetchone()[0]
                if waiting:
                    break
                time.sleep(0.05)
            else:
                holder.rollback()
                worker.join(5)
                self.fail("submission did not wait for the video lock")
            after = holder.execute(
                "INSERT INTO decision (aid, action, reason) VALUES (%s, %s, %s) RETURNING id",
                (aid, after_action, after_reason)).fetchone()[0]
            holder.execute("UPDATE video_state SET last_decision_id = %s WHERE aid = %s", (after, aid))
            holder.commit()
            worker.join(5)
            self.assertNotIn("error", outcome)
            status, result = outcome["result"]
            self.assertEqual(status, 202)
            self.assertEqual(result[disposition], 1, after_reason)
            item = self.q(
                "SELECT i.disposition, d.action, d.reason FROM request_item i"
                " JOIN request r ON r.id = i.request_id"
                " LEFT JOIN decision d ON d.id = i.decision_id WHERE r.request_key = %s",
                f"concurrent:{index}")
            if reused is None:
                self.assertEqual(item, [("queued", None, None)])
            else:
                self.assertEqual(item, [("reused", *reused)])

    def test_new_and_stock_each_apply_their_policy(self):
        self.video(64, 0.01, 0.02)  # rejected as new, stopped as stock
        _, new = self.submit("fetcher:1", [64])
        _, stock = self.submit("stock:1", [64], mode="stock")
        self.assertEqual((new["queued"], stock["queued"], stock["coalesced"]), (1, 1, 0))
        _, again = self.submit("fetcher:2", [64])
        self.assertEqual(again["coalesced"], 1)  # same purpose shares the job
        self.drain()
        self.emit()
        self.assertEqual(sorted(self.q("SELECT reason FROM decision WHERE aid = 64")),
                         [("policy_reject",), ("policy_stop",)])
        self.assertEqual(self.messages(), [(64, "untrack")])
        self.assertIsNotNone(self.q("SELECT stock_judged_at FROM video_state WHERE aid = 64")[0][0])

    def test_job_keeps_the_policy_it_was_queued_with(self):
        self.video(65, 0.2, 0.2)  # passes 0.15, fails the configured 0.25
        self.submit("k", [65])
        self.q("INSERT INTO policy (name, rule, rule_sha256) VALUES ('include-old-0.15',"
               " '{\"type\": \"include\", \"uses_voicebank\": 0.15, \"is_vocal_work\": 0.15}', 'old') RETURNING id")
        self.q("UPDATE job SET policy_id = (SELECT id FROM policy WHERE name = 'include-old-0.15') WHERE aid = 65 RETURNING id")
        self.drain()
        self.assertEqual(self.q("SELECT d.reason, p.name FROM decision d JOIN policy p ON p.id = d.policy_id"),
                         [("policy_include", "include-old-0.15")])

    def test_emitter_reconnects_after_losing_its_connection(self):
        def emitter_pid():
            row, = self.admin.execute(
                "SELECT DISTINCT pid FROM pg_locks JOIN pg_stat_activity USING (pid) "
                "WHERE locktype = 'advisory' AND granted AND application_name = %s",
                (self.schema,)).fetchall()
            return row[0]

        self.video(66, 0.9, 0.9)
        self.video(67, 0.9, 0.9)
        self.submit("k1", [66])
        self.drain()
        thread = threading.Thread(target=self.runtime.emitter_loop, daemon=True)
        thread.start()
        try:
            self.wait_for(lambda: len(self.messages()) == 1)
            pid = emitter_pid()
            self.admin.execute("SELECT pg_terminate_backend(%s)", (pid,))
            self.submit("k2", [67])
            self.drain()
            self.wait_for(lambda: len(self.messages()) == 2, timeout=20)
            new_pid = emitter_pid()
            self.assertNotEqual(pid, new_pid)  # the lock was taken again on a new connection
        finally:
            self.runtime.stop.set()
            thread.join(10)
        self.assertEqual(self.messages(), [(66, "include"), (67, "include")])

    def wait_for(self, check, timeout=10):
        import time
        deadline = time.monotonic() + timeout
        while not check():
            if time.monotonic() > deadline:
                self.fail("timed out")
            time.sleep(0.2)

    def test_override_then_new_jobs_are_claimed_before_stock(self):
        from gleaner.checker import store
        self.submit("stock", [81, 82], mode="stock")
        self.submit("new", [83])
        self.submit("force", [84], override="force_include")
        with self.runtime.pool.connection() as conn:
            order = [store.claim(conn, 60).aid for _ in range(4)]
        self.assertEqual(order, [84, 83, 81, 82])

    def test_shutdown_releases_a_job_stuck_in_a_call(self):
        import time
        self.video(91, 0.9, 0.9)
        self.submit("k", [91])
        entered, unblock = threading.Event(), threading.Event()

        def stuck(*args):
            entered.set()
            unblock.wait(10)
            raise OSError("cut off")

        closed = threading.Event()

        def close():  # closing a connection mid-read can block with no timeout
            closed.set()
            unblock.wait(10)

        stuck.close = close
        self.runtime.transport = stuck

        def work():
            try:
                self.runtime.work_once(self.service, self.log)
            except Exception:
                pass  # the pool is closed under it, as when the process exits

        thread = threading.Thread(target=work, daemon=True)
        thread.start()
        self.runtime.threads_started.append(thread)
        self.assertTrue(entered.wait(10))
        started = time.monotonic()
        self.runtime.shutdown(grace=0.5)
        self.assertLess(time.monotonic() - started, 5)
        self.assertFalse(closed.is_set())
        self.assertEqual(self.q("SELECT status, tries, claim_token, not_before <= now() FROM job"),
                         [("pending", 0, None, True)])
        unblock.set()
        thread.join(10)

    def test_clean_shutdown_closes_model_connections(self):
        closed = []
        transport = lambda *a: model_transport(self.probabilities)(*a)
        transport.close = lambda: closed.append(1)
        self.runtime.transport = transport
        self.runtime.shutdown(grace=0.5)
        self.assertEqual(closed, [1])

    def test_shutdown_keeps_the_newer_claim_of_a_reclaimed_job(self):
        from gleaner.checker import store
        self.video(92, 0.9, 0.9)
        self.submit("k", [92])
        gates = {}

        def hold(claim, service, log):
            gate = gates.setdefault(threading.current_thread().name, (threading.Event(), threading.Event()))
            gate[0].set()
            gate[1].wait(10)
            return True

        self.runtime._process = hold
        a = threading.Thread(target=self.runtime.work_once, args=(self.service, self.log), name="a", daemon=True)
        a.start()
        self.wait_for(lambda: "a" in gates and gates["a"][0].is_set())
        self.admin.execute(f"UPDATE {self.schema}.job SET lease_until = now() - interval '1 second'")
        b = threading.Thread(target=self.runtime.work_once, args=(self.service, self.log), name="b", daemon=True)
        b.start()
        self.wait_for(lambda: "b" in gates and gates["b"][0].is_set())
        gates["a"][1].set()  # the stale worker finishes first
        a.join(10)
        self.assertEqual(len(self.runtime.active), 1)
        self.runtime.threads_started.append(b)
        self.runtime.shutdown(grace=0.2)
        self.assertEqual(self.q("SELECT status, tries FROM job"), [("pending", 1)])
        gates["b"][1].set()
        b.join(10)

    def test_release_is_bounded_and_skips_lost_claims(self):
        import time
        from gleaner.checker import store
        self.video(93, 0.9, 0.9)
        self.video(94, 0.9, 0.9)
        self.submit("k", [93, 94])
        with self.runtime.pool.connection() as conn:
            first, second = store.claim(conn, 60), store.claim(conn, 60)
            lost = store.Claim(second.job_id, second.aid, str(uuid.uuid4()), second.tries)
            self.assertEqual(store.release_unfinished(conn, [first, lost], 1000), 1)
            import psycopg
            locker = psycopg.connect(TEST_DSN)  # holds the row lock in an open transaction
            try:
                locker.execute(f"SELECT 1 FROM {self.schema}.job WHERE id = %s FOR UPDATE", (second.job_id,))
                started = time.monotonic()
                with self.assertRaises(Exception):
                    store.release_unfinished(conn, [second], 200)
                self.assertLess(time.monotonic() - started, 3)
            finally:
                locker.close()
        self.assertEqual(self.q("SELECT aid, status FROM job ORDER BY aid"), [(93, "pending"), (94, "running")])

    def test_lost_lease_keeps_archive_only(self):
        from gleaner.checker import store
        self.video(71, 0.9, 0.9)
        self.submit("k", [71])
        with self.runtime.pool.connection() as conn:
            stale = store.claim(conn, 60)
            conn.execute("UPDATE job SET lease_until = now() - interval '1 second'")
            fresh = store.claim(conn, 60)
            snap = fetch_snapshot(self.service, self.log, 71)
            self.assertEqual(store.complete(conn, self.runtime.ctx, stale, snap, None), "lost")
            self.assertEqual(store.complete(conn, self.runtime.ctx, fresh, snap, None), "done")
        self.assertEqual(self.q("SELECT count(*) FROM decision")[0][0], 1)

    def test_proxy_outage_pauses_without_using_tries(self):
        from gleaner.checker.proxy import ProxyUnavailable

        def down(url, headers, body, timeout):
            raise ProxyUnavailable("ConnectionRefusedError")

        self.video(82, 0.9, 0.9)
        self.submit("k", [82])
        self.runtime.transport = down
        self.assertTrue(self.runtime.work_once(self.service, self.log))
        self.assertFalse(self.runtime.guards.can_work())  # everyone waits for the proxy
        self.assertEqual(self.q("SELECT status, tries FROM job")[0], ("pending", 0))
        self.assertEqual(self.q("SELECT count(*) FROM decision")[0][0], 0)
        self.assertEqual(self.runtime.guards.model_calls, 0)  # the refused attempt is not a call
        # The proxy comes back: the job is judged normally.
        self.runtime.transport = lambda *a: model_transport(self.probabilities)(*a)
        self.runtime.guards.proxy_until = 0.0
        self.q("UPDATE job SET not_before = now() RETURNING id")
        self.drain()
        self.assertEqual(self.q("SELECT reason FROM decision WHERE aid = 82"), [("policy_include",)])
        self.assertEqual(self.runtime.guards.proxy_backoff, 0.0)

    def test_one_rate_limited_video_does_not_pause_workers(self):
        self.videos[81] = api_error("video_view", "http_error", 412)
        self.video(82, 0.9, 0.9)
        self.submit("k", [81, 82])
        self.drain()
        self.assertTrue(self.runtime.guards.can_work())
        self.assertEqual(self.q("SELECT aid, status, tries, rate_limits FROM job ORDER BY aid"),
                         [(81, "pending", 0, 1), (82, "done", 1, 0)])

    def test_http_api(self):
        from gleaner.checker.api import make_server
        server = make_server(self.runtime, "127.0.0.1", 0)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        base = f"http://127.0.0.1:{server.server_address[1]}"
        try:
            self.video(91, 0.9, 0.9)
            body = json.dumps({"request_key": "http:1", "source": "fetcher", "tag": "trial-1",
                               "items": [{"aid": 91}]}).encode()
            req = urllib.request.Request(base + "/v1/requests", body, {"Content-Type": "application/json"})
            with urllib.request.urlopen(req) as resp:
                self.assertEqual(resp.status, 202)
                request_id = json.load(resp)["request_id"]
            self.drain()
            self.emit()
            with urllib.request.urlopen(f"{base}/v1/requests/{request_id}") as resp:
                view = json.load(resp)
            self.assertEqual(view["items"][0]["action"], "include")
            self.assertEqual(view["tag"], "trial-1")
            with urllib.request.urlopen(f"{base}/v1/videos/91") as resp:
                video = json.load(resp)
            self.assertIsNotNone(video["decisions"][0]["emitted_at"])
            bad = urllib.request.Request(base + "/v1/requests", b"{}", {"Content-Type": "application/json"})
            with self.assertRaises(urllib.error.HTTPError) as caught:
                urllib.request.urlopen(bad)
            self.assertEqual(caught.exception.code, 400)
            caught.exception.close()
            with urllib.request.urlopen(f"{base}/v1/stats") as resp:
                self.assertEqual(json.load(resp)["jobs"], {"done": 1})
            self.assertEqual(self.post_raw(base, body, "-1"), 400)
            self.assertEqual(self.post_raw(base, body, "nope"), 400)
            self.assertEqual(self.q("SELECT count(*) FROM request"), [(1,)])
        finally:
            server.shutdown()
            server.server_close()

    def post_raw(self, base, body, length):
        import socket
        from urllib.parse import urlsplit
        host, port = urlsplit(base).hostname, urlsplit(base).port
        request = (f"POST /v1/requests HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\n"
                   f"Content-Length: {length}\r\nConnection: close\r\n\r\n").encode() + body
        with socket.create_connection((host, port), 5) as sock:
            sock.sendall(request)
            sock.shutdown(socket.SHUT_WR)
            response = sock.recv(4096)
        return int(response.split(b" ", 2)[1])

    def test_no_emit_leaves_the_emitter_lock_free(self):
        from gleaner.checker import store

        self.runtime.guards.emit = False
        thread = threading.Thread(target=self.runtime.emitter_loop, daemon=True)
        thread.start()
        try:
            import time
            time.sleep(0.5)
            other = self.admin.execute("SELECT pg_try_advisory_lock(%s)", (store.EMITTER_LOCK,)).fetchone()[0]
            self.assertTrue(other)
            self.admin.execute("SELECT pg_advisory_unlock(%s)", (store.EMITTER_LOCK,))
        finally:
            self.runtime.stop.set()
            thread.join(5)
