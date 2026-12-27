import json
import signal
import tempfile
import unittest
from datetime import datetime, timezone
from importlib.util import find_spec
from pathlib import Path
from unittest.mock import Mock, patch
from uuid import uuid4

from gleaner.fetcher.cli import execute, parser
from gleaner.fetcher.config import instances
from gleaner.fetcher.execution.runtime import instance_lock
from gleaner.fetcher.scheduling.history import History
from gleaner.fetcher.scheduling.schedule import planned_interval, scheduler_lock
from gleaner.fetcher.scheduling.scheduler import Scheduler, start
from tests.fetcher.database import setup_database
from tests.fetcher.fixtures import archive, search


# A minute aligned to both five- and ten-minute expressions.
BASE = 1700000400


@unittest.skipUnless(find_spec("yaml") and find_spec("croniter"), "requires the fetcher extra")
class SchedulerTest(unittest.TestCase):
    def setUp(self):
        self.db = setup_database(self)
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name) / "runtime"
        self.folder = Path(directory.name) / "bundle"
        self.folder.mkdir()
        (self.folder / "excluded_mids.txt").touch()
        self.mock("gleaner.fetcher.config.BUNDLED", new=self.folder)
        self.configure()
        self.now = BASE
        self.elapsed = 0
        self.wall = self.mock("time.time", side_effect=lambda: self.now)
        self.clock = self.mock("time.monotonic", side_effect=lambda: self.elapsed)
        self.spawn = self.mock("gleaner.fetcher.scheduling.scheduler.Popen")
        self.spawn.side_effect = lambda *a, **k: Mock(pid=self.spawn.call_count, poll=Mock(return_value=None))
        self.kill = self.mock("gleaner.fetcher.scheduling.scheduler.os.killpg")
        self.history = History(self.root)

    def mock(self, target, **kwargs):
        item = patch(target, **kwargs)
        self.addCleanup(item.stop)
        return item.start()

    def configure(self, name="alpha", **changes):
        config = dict(template="recent-keyword", schedule="*/5 * * * *", timeout_seconds=480,
                      params=dict(keyword=f"Example {name}", lookback_hours=[24]))
        config.update(changes)
        (self.folder / f"{name}.yaml").write_text(json.dumps(config))

    def tick(self, scheduler, elapsed):
        self.now = BASE + elapsed
        self.elapsed = elapsed
        scheduler.tick()

    def test_interval_list_dispatch_and_skips_use_the_same_per_mid_phase(self):
        self.configure(template="recent-uploader", schedule={"interval": "5m"}, params={"mids": [1, "002"]})
        cli = parser("tdd-gl")
        listed = execute(self.root, cli.parse_args(["list", "--timezone", "UTC"]))
        plan = sorted((row["next_scheduled_at"], row["instance_id"]) for row in listed)
        first, other = "recent-uploader_2", "recent-uploader_1"
        self.assertEqual(plan, [(BASE + 29, first), (BASE + 236, other)])
        scheduler = Scheduler(self.root, BASE)
        self.assertEqual(sorted(scheduler.upcoming), plan)
        self.tick(scheduler, 28)
        self.spawn.assert_not_called()
        self.tick(scheduler, 31)
        self.assertEqual(set(scheduler.children), {first})
        args = cli.parse_args(self.spawn.call_args.args[0][5:])
        config = self.root / "service.json"
        config.write_text(json.dumps(dict(workers=[dict(id="example", url="https://example.invalid")])))
        with patch.dict("os.environ", self.spawn.call_args.kwargs["env"], GLEANER_BILIBILI_CONFIG=str(config)), \
                patch("gleaner.fetcher.execution.pages.send", return_value=archive(1, 1, (7, BASE))):
            result = execute(self.root, args)
        self.assertEqual((result["interval_seconds"], result["windows"][0]["end"]), (300, BASE + 29))
        self.assertEqual((result["instance_id"], result["locally_queued"]), (first, 1))
        scheduler.children[first].process.poll.return_value = 0
        self.tick(scheduler, 236)
        self.assertEqual(set(scheduler.children), {other})
        self.tick(scheduler, 329)
        self.assertEqual(set(scheduler.children), {first, other})
        scheduler.children[other].process.poll.return_value = 1
        self.tick(scheduler, 539)
        rows = self.history.history(other, BASE, self.now + 1)
        self.assertEqual([(r["scheduled_at"] - BASE, r["status"]) for r in rows],
                         [(536, "skipped"), (236, "failed")])
        self.assertEqual(rows[0]["skip_reason"], "previous_running")
        self.assertEqual(scheduler.upcoming, [(BASE + 836, other)])

    def test_interval_downtime_uses_previous_frequency_across_a_roster_move(self):
        self.configure(template="recent-uploader", schedule={"interval": "5m"}, params={"mid": 2})
        Scheduler(self.root, BASE)
        self.configure(enabled=False)
        self.configure("beta", template="recent-uploader", schedule={"cron": "0 * * * *"}, params={"mids": [2]})
        name = "recent-uploader_2"
        scheduler = Scheduler(self.root, BASE + 630, zone="UTC")
        self.assertEqual(scheduler.upcoming, [(BASE + 2400, name)])
        rows = self.history.history(name, BASE, BASE + 631)
        self.assertEqual([r["scheduled_at"] - BASE for r in rows], [629, 329, 29])
        self.assertTrue(all(r["status"] == "missing" and r["run_id"] is None for r in rows))

    def test_subminute_interval_after_sleep_uses_the_latest_slot(self):
        self.configure(schedule={"interval": "10s"})
        scheduler = Scheduler(self.root, BASE)
        due, _ = scheduler.upcoming[0]
        self.tick(scheduler, due - BASE + 75)
        self.assertEqual(scheduler.children["alpha"].due, due + 70)
        totals = self.history.status("alpha", BASE, self.now + 1)["totals"]
        self.assertEqual((totals["missing"], totals["running"], totals["skipped"]), (7, 1, 0))

    def test_overlapping_slots_skip_only_the_busy_instance_and_never_queue(self):
        self.configure("beta")
        self.configure("disabled", enabled=False)
        scheduler = Scheduler(self.root, BASE)
        self.tick(scheduler, 0)
        self.assertEqual(set(scheduler.children), {"alpha", "beta"})
        self.assertEqual(scheduler.children["alpha"].expires, 480)
        self.assertTrue(self.spawn.call_args.kwargs["start_new_session"])
        command = self.spawn.call_args.args[0]
        self.assertGreater(int(command[command.index("--deadline") + 1]), BASE + 300)
        scheduler.children["beta"].process.poll.return_value = 0
        self.tick(scheduler, 299)
        self.tick(scheduler, 300)
        self.assertEqual(self.spawn.call_count, 3)
        self.assertEqual(self.history.status("alpha", BASE, self.now + 1)["totals"]["skipped"], 0)
        scheduler.children["alpha"].process.poll.return_value = 0
        self.tick(scheduler, 420)
        skip = self.history.history("alpha", BASE, self.now + 1)[0]
        self.assertEqual((skip["status"], skip["scheduled_at"]), ("skipped", BASE + 300))
        self.assertEqual(skip["skip_reason"], "previous_running")
        self.assertEqual(self.spawn.call_count, 3)
        self.tick(scheduler, 600)
        self.assertEqual(scheduler.children["alpha"].due, BASE + 600)
        self.kill.assert_not_called()

    def test_one_late_run_accounts_for_both_waiting_and_running_overlaps(self):
        names = {"alpha"} | {f"recent-keyword_demo-{i}" for i in range(10)}
        for name in names:
            self.configure(name, timeout_seconds=1800)
        scheduler = Scheduler(self.root, BASE, zone="UTC")
        scheduler.tick()
        self.assertEqual(len(scheduler.children), 10)
        waiting, = names.difference(scheduler.children)
        self.tick(scheduler, 90)
        pending, = self.history.history(waiting, BASE, BASE + 91)
        self.assertEqual((pending["status"], pending["run_id"]), ("pending", None))

        self.tick(scheduler, 390)
        next(iter(scheduler.children.values())).process.poll.return_value = 1
        self.tick(scheduler, 420)
        child = scheduler.children[waiting]
        self.assertEqual(child.due, BASE)
        self.tick(scheduler, 630)
        self.db.execute("""
            UPDATE schedule_history SET finished_at=to_timestamp(%s), status='complete',
                requests=1, failed_attempts=0, candidates=0, locally_queued=0, delivery_enabled=false
            WHERE run_id=%s
        """, (BASE + 660, child.run_id))
        child.process.poll.return_value = 0
        self.tick(scheduler, 660)
        rows = self.history.history(waiting, BASE, BASE + 661)
        self.assertEqual([(r["scheduled_at"] - BASE, r["status"]) for r in rows],
                         [(600, "skipped"), (300, "skipped"), (0, "complete")])
        self.assertEqual([r["skip_reason"] for r in rows[:2]], ["previous_running", "previous_pending"])
        for row in rows[:2]:
            self.assertEqual((row["run_id"], row["started_at"], row["finished_at"]), (None, None, None))
        summary = self.history.status(waiting, BASE, BASE + 661)["instances"][waiting]
        self.assertEqual((summary["planned"], summary["skipped"], summary["missing"]), (3, 2, 0))
        self.assertEqual(summary["next_scheduled_at"], BASE + 900)

    def test_restart_preserves_missed_slots_despite_manual_run_and_schedule_change(self):
        Scheduler(self.root, BASE - 1, zone="UTC")
        self.history.start("alpha", uuid4().hex, BASE + 300, None)
        self.configure("alpha", schedule="0 * * * *")
        Scheduler(self.root, BASE + 601, zone="UTC")
        rows = self.history.history("alpha", BASE, BASE + 602)
        scheduled = [row for row in rows if row["scheduled_at"] is not None]
        self.assertEqual([row["scheduled_at"] - BASE for row in scheduled], [600, 300, 0])
        self.assertTrue(all(r["status"] == "missing" and r["run_id"] is None for r in scheduled))
        totals = self.history.status("alpha", BASE, BASE + 602)["totals"]
        self.assertEqual((totals["manual"], totals["missing"], totals["skipped"]), (1, 3, 0))

    def test_restart_at_exact_skipped_slot_never_replays_it(self):
        scheduler = Scheduler(self.root, BASE)
        self.tick(scheduler, 0)
        scheduler.children["alpha"].process.poll.return_value = 1
        self.tick(scheduler, 300)
        self.tick(Scheduler(self.root, BASE + 300), 300)
        self.assertEqual(self.spawn.call_count, 1)
        latest, first = self.history.history("alpha", BASE, BASE + 301)
        self.assertEqual((latest["status"], latest["skip_reason"], latest["run_id"]),
                         ("skipped", "previous_running", None))
        self.assertEqual(first["status"], "failed")

    def test_slot_first_seen_after_a_clock_jump_is_missing_even_at_capacity(self):
        for i in range(9):
            self.configure(f"busy-{i}")
        self.configure("late", schedule="1-59/5 * * * *")
        scheduler = Scheduler(self.root, BASE)
        self.tick(scheduler, 0)
        self.tick(scheduler, 150)
        row, = self.history.history("late", BASE, BASE + 151)
        self.assertEqual((row["scheduled_at"], row["status"]), (BASE + 60, "missing"))
        self.assertEqual(len(scheduler.children), 10)

    def test_sleep_preserves_a_backlog_without_hiding_missed_slots_behind_it(self):
        for i in range(10):
            self.configure(f"busy-{i}")
        self.configure("late", schedule="1-59/5 * * * *")
        scheduler = Scheduler(self.root, BASE)
        self.tick(scheduler, 0)
        self.assertEqual(len(scheduler.children), 10)
        self.tick(scheduler, 150)
        row, = self.history.history("late", BASE, BASE + 151)
        self.assertEqual(row["status"], "missing")
        for child in list(scheduler.children.values())[:2]:
            child.process.poll.return_value = 1
        self.tick(scheduler, 151)
        self.assertEqual(self.spawn.call_count, 11)
        self.assertEqual(scheduler.children["busy-9"].due, BASE)
        self.assertNotIn("late", scheduler.children)

    def test_timeout_escalates_then_allows_the_next_slot(self):
        scheduler = Scheduler(self.root, BASE)
        self.tick(scheduler, 0)
        reserved = self.history.history("alpha", BASE, BASE + 1)[0]["run_id"]
        self.tick(scheduler, 300)
        self.tick(scheduler, 480)
        self.kill.assert_called_once_with(1, signal.SIGTERM)
        self.tick(scheduler, 485)
        self.kill.assert_called_with(1, signal.SIGKILL)
        scheduler.children["alpha"].process.poll.return_value = -9
        self.tick(scheduler, 486)
        self.assertEqual(self.history.show(reserved)["status"], "timed_out")
        self.assertEqual(self.history.history("alpha", BASE, BASE + 487)[0]["skip_reason"], "previous_running")
        self.assertFalse(scheduler.children)
        self.tick(scheduler, 600)
        self.assertEqual(self.spawn.call_count, 2)

    def test_timed_out_run_has_no_published_candidates_or_queue(self):
        scheduler = Scheduler(self.root, BASE)
        self.tick(scheduler, 0)
        child = scheduler.children["alpha"]
        self.tick(scheduler, 480)
        child.process.poll.return_value = -15
        self.tick(scheduler, 481)
        row = self.history.show(child.run_id)
        self.assertEqual(row["status"], "timed_out")
        self.assertIsNone(row["candidates"])
        self.assertFalse(self.db.execute("SELECT 1 FROM delivery").fetchall())

    def test_graceful_stop_does_not_forget_the_next_slot_during_downtime(self):
        Scheduler(self.root, BASE + 1)
        self.history.end_session(BASE + 2)
        self.assertEqual(self.history.history("alpha", BASE, BASE + 601), [])
        Scheduler(self.root, BASE + 601)
        rows = self.history.history("alpha", BASE, BASE + 601)
        self.assertEqual([r["scheduled_at"] - BASE for r in rows], [600, 300])
        self.assertTrue(all(r["status"] == "missing" for r in rows))

    def test_empty_start_does_not_bind_the_root_or_checker(self):
        self.configure(enabled=False)
        with patch.dict("os.environ", GLEANER_CHECKER_URL="https://checker.invalid"), \
                self.assertRaisesRegex(ValueError, "no enabled"):
            Scheduler(self.root, BASE)
        self.assertIsNone(self.db.execute("SELECT 1 FROM delivery_target").fetchone())
        self.configure()
        Scheduler(self.root / "new", BASE + 1)

    def test_disabled_roster_can_drain_pending_checker_requests(self):
        self.configure(enabled=False)
        with patch.dict("os.environ", GLEANER_CHECKER_URL="https://checker.invalid"), \
                patch("gleaner.fetcher.scheduling.scheduler.delivery_worker") as worker, \
                patch("gleaner.fetcher.scheduling.scheduler.has_pending", side_effect=[True, False]):
            self.assertEqual(start(self.root)["instances"], 0)
        worker.assert_called_once_with("https://checker.invalid")
        self.spawn.assert_not_called()

    def test_restart_records_old_cadence_and_replaces_future_slots(self):
        self.configure("removed", schedule="1 * * * *")
        Scheduler(self.root, BASE - 1)
        self.configure("removed", enabled=False)
        self.configure(schedule="*/20 * * * *")
        scheduler = Scheduler(self.root, BASE + 660)
        self.assertEqual(scheduler.upcoming, [(BASE + 1200, "alpha")])
        self.tick(scheduler, 660)
        self.spawn.assert_not_called()
        rows = self.history.history("alpha", BASE, BASE + 661)
        self.assertEqual([r["scheduled_at"] - BASE for r in rows], [600, 300, 0])
        self.assertTrue(all(r["status"] == "missing" for r in rows))
        status = self.history.status(None, BASE, BASE + 661)
        self.assertEqual(status["instances"]["alpha"]["next_scheduled_at"], BASE + 1200)
        self.assertIsNone(status["instances"].get("removed", {}).get("next_scheduled_at"))

    def test_disabling_the_last_instance_removes_old_future_slots(self):
        Scheduler(self.root, BASE + 1)
        self.configure(enabled=False)
        with self.assertRaisesRegex(ValueError, "no enabled"):
            Scheduler(self.root, BASE + 2)
        self.assertFalse(self.history.status(None, BASE, BASE + 3)["instances"])

    def test_same_second_restart_does_not_repeat_a_started_slot(self):
        self.tick(Scheduler(self.root, BASE), 0)
        self.tick(Scheduler(self.root, BASE), 0)
        self.spawn.assert_called_once()
        self.assertEqual(self.history.status(None, BASE, BASE + 1)["totals"]["failed"], 1)

    def test_restart_leaves_a_live_orphan_alone_until_it_releases_the_lock(self):
        self.configure("beta")
        Scheduler(self.root, BASE)
        active, manual = uuid4().hex, uuid4().hex
        self.history.start("alpha", active, BASE, BASE)
        self.history.start("beta", manual, BASE, None)
        with instance_lock(self.root / "locks" / "alpha"), instance_lock(self.root / "locks" / "beta"):
            scheduler = Scheduler(self.root, BASE + 1)
            self.tick(scheduler, 2)
            self.assertEqual(self.history.show(active)["status"], "running")
            self.assertEqual(self.history.show(manual)["status"], "running")
        self.tick(scheduler, 3)
        self.assertEqual(self.history.show(active)["status"], "failed")
        self.assertEqual(self.history.show(manual)["status"], "failed")

    def test_child_uses_reserved_run_even_if_configuration_is_unavailable(self):
        scheduler = Scheduler(self.root, BASE)
        self.tick(scheduler, 0)
        args = parser("tdd-gl").parse_args(self.spawn.call_args.args[0][5:])
        with patch.dict("os.environ", GLEANER_BILIBILI_CONFIG=""):
            result = execute(self.root, args)
        self.assertEqual(result["status"], "failed")
        self.assertIn("GLEANER_BILIBILI_CONFIG", result["error"])
        self.assertEqual(result["run_id"], args.run_id)
        scheduler.children["alpha"].process.poll.return_value = 1
        self.tick(scheduler, 1)
        rows = self.history.history("alpha", BASE, self.now + 1)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["error"], result["error"])
        with self.assertRaisesRegex(ValueError, "reservation"):
            execute(self.root, args)

    def test_sleep_through_bounded_end_accounts_for_all_slots(self):
        self.configure("beta", schedule="1 * * * *")
        self.configure("disabled", enabled=False)
        self.now += 1
        with patch("gleaner.fetcher.scheduling.scheduler.time.sleep",
                   side_effect=lambda _: setattr(self, "now", BASE + 7200)):
            start(self.root, 1)
        self.spawn.assert_not_called()
        status = self.history.status(None, BASE, self.now)
        self.assertEqual(status["totals"]["missing"], 13)
        self.assertEqual(status["instances"]["alpha"]["missing"], 12)
        self.assertEqual(status["instances"]["beta"]["missing"], 1)
        self.assertNotIn("disabled", status["instances"])
        # Restart after the bound. The gap ends at the original session end.
        Scheduler(self.root, self.now)
        self.assertEqual(self.history.status(None, BASE, self.now)["totals"], status["totals"])

    def test_graceful_shutdown_waits_before_signaling_and_forcing_exit(self):
        scheduler = Scheduler(self.root, BASE)
        self.tick(scheduler, 0)
        process = scheduler.children["alpha"].process
        scheduler.stop(signal.SIGTERM, None)

        def wait(_):
            self.elapsed += 1
            if self.elapsed == 30:
                self.kill.assert_not_called()
            if self.elapsed == 36:
                process.poll.return_value = -9

        with patch("gleaner.fetcher.scheduling.scheduler.time.sleep", side_effect=wait):
            scheduler.drain()
        self.assertEqual([call.args[1] for call in self.kill.call_args_list], [signal.SIGTERM, signal.SIGKILL])
        self.assertEqual(self.history.history("alpha", BASE, BASE + 1)[0]["error"], "scheduler shutdown")

    def test_clock_jump_records_misses_and_only_dispatches_the_current_minute(self):
        scheduler = Scheduler(self.root, BASE)
        self.tick(scheduler, 923)
        self.assertEqual(self.spawn.call_count, 1)
        self.assertEqual(scheduler.children["alpha"].due, BASE + 900)
        self.assertEqual(self.history.status("alpha", BASE, BASE + 924)["totals"]["missing"], 3)
        args = parser("tdd-gl").parse_args(self.spawn.call_args.args[0][5:])
        # The current slot can still discover older posts after three missed slots.
        service = self.root / "service.json"
        service.write_text(json.dumps(dict(workers=[dict(id="example", url="https://example.invalid")])))
        replies = [search(1, 3, (1, BASE + 850), (2, BASE + 599)), search(2, 3, (3, BASE + 100))]
        with patch.dict("os.environ", GLEANER_BILIBILI_CONFIG=str(service)), \
                patch("gleaner.fetcher.execution.pages.send", side_effect=replies) as send:
            result = execute(self.root, args)
        self.assertEqual(send.call_count, 2)
        self.assertEqual(result["interval_seconds"], 300)
        self.assertEqual(result["windows"][0]["end"], BASE + 900)
        self.assertEqual(result["locally_queued"], 3)
        self.assertEqual(result["status"], "complete")

    def test_cadence_follows_calendar_slots_even_for_an_off_schedule_invocation(self):
        march = int(datetime(2025, 3, 1, tzinfo=timezone.utc).timestamp())
        for at in (march, march + 3600):
            self.assertEqual(planned_interval("0 0 1 * *", "UTC", at), 28 * 86400)
        self.assertEqual(planned_interval("0 0 1 * *", "UTC", march - 1), 31 * 86400)
        # Noon to noon across the spring clock change.
        due = int(datetime(2025, 3, 9, 16, tzinfo=timezone.utc).timestamp())
        self.assertEqual(planned_interval("0 12 * * *", "America/New_York", due), 23 * 3600)

    def test_live_parameters_and_pinned_schedule(self):
        scheduler = Scheduler(self.root, BASE, zone="UTC")
        self.tick(scheduler, 0)
        args = parser("tdd-gl").parse_args(self.spawn.call_args.args[0][5:])
        self.assertEqual(args.timezone, "UTC")
        original = instances()["alpha"]
        self.configure(params=dict(keyword=original.params["keyword"], lookback_hours=[1, 24]))
        with patch("gleaner.fetcher.cli.run_instance", return_value={"status": "complete"}) as run:
            execute(self.root, args)
            latest = run.call_args.args[1]
            self.assertIsNone(run.call_args.kwargs["window"])
            self.assertNotEqual(original.digest, latest.digest)
            self.assertEqual(latest.params["lookback_hours"], [1, 24])
            self.configure(schedule="*/2 * * * *")
            with self.assertRaisesRegex(ValueError, "restart"):
                execute(self.root, args)
            run.assert_called_once()

    def test_manual_window_for_keyword_and_uploader(self):
        self.configure("beta", template="recent-uploader", params=dict(mids=[1]))
        cli = parser("tdd-gl")
        with patch("gleaner.fetcher.cli.run_instance", return_value={"status": "complete"}) as run:
            for name in ("alpha", "recent-uploader_1"):
                original = instances()[name]
                options = [] if name == "alpha" else ["--pages", "60"]
                execute(self.root, cli.parse_args(["run", name, "--start", "100", "--end", "101"] + options))
                self.assertEqual(run.call_args.kwargs["window"], (100, 101))
                self.assertIsNone(run.call_args.kwargs["interval_seconds"])
                self.assertIsNone(run.call_args.args[2])
                expected = dict(original.params, pages=60) if options else original.params
                self.assertEqual(run.call_args.args[1].params, expected)
                self.assertEqual(instances()[name], original)
            execute(self.root, cli.parse_args(["run", "alpha"]))
            self.assertIsNone(run.call_args.kwargs["window"])
            self.assertEqual(run.call_args.kwargs["interval_seconds"], 300)

    def test_manual_window_rejects_invalid_bounds_and_scheduled_options(self):
        cli = parser("tdd-gl")
        valid = ["--start", "100", "--end", "200"]
        cases = [
            (["--start", "100"], "together"),
            (["--end", "200"], "together"),
            (["--start", "0", "--end", "200"], "positive"),
            (["--start", "-1", "--end", "200"], "positive"),
            (["--start", "200", "--end", "200"], "before"),
            (["--start", "201", "--end", "200"], "before"),
            (["--pages", "2"], "--pages"),
            (valid + ["--pages", "0"], "--pages"),
            (valid + ["--pages", "60"], "--pages"),
            (valid + ["--pages", "2"], "--pages"),
        ]
        for flag in ("--scheduled-at", "--deadline", "--run-id", "--schedule-sha256"):
            cases.append((valid + [flag, "300"], "scheduled"))
        with patch("gleaner.fetcher.cli.run_instance") as run:
            for options, message in cases:
                with self.subTest(options=options), self.assertRaisesRegex(ValueError, message):
                    execute(self.root, cli.parse_args(["run", "alpha"] + options))
            with patch("gleaner.fetcher.cli.instances", return_value={"other": Mock(template="other")}):
                with self.assertRaisesRegex(ValueError, "does not support"):
                    execute(self.root, cli.parse_args(["run", "other"] + valid))
            run.assert_not_called()

    def test_launch_and_early_exit_failures_are_recorded_for_each_reserved_slot(self):
        self.configure("beta")
        self.spawn.side_effect = [OSError("launch failure"), Mock(poll=Mock(return_value=2))]
        scheduler = Scheduler(self.root, BASE)
        self.tick(scheduler, 0)
        self.tick(scheduler, 1)
        rows = self.history.history(None, BASE, BASE + 2)
        self.assertEqual([r["status"] for r in rows], ["failed", "failed"])
        self.assertIn("launch failure", rows[0]["error"])
        self.assertIn("status 2", rows[1]["error"])
        self.tick(Scheduler(self.root, BASE), 1)
        self.assertEqual(self.spawn.call_count, 2)

    def test_scheduler_lock_and_duration_are_enforced(self):
        with scheduler_lock(self.root):
            with self.assertRaisesRegex(ValueError, "already active"):
                start(self.root)
        with self.assertRaisesRegex(ValueError, "positive"):
            start(self.root, hours=0)

    def test_hours_limit_and_stopping_prevent_new_work(self):
        scheduler = Scheduler(self.root, BASE, 1)
        self.tick(scheduler, 3300)
        self.assertEqual(scheduler.children["alpha"].expires, 3600)
        self.assertFalse(scheduler.upcoming)
        self.tick(scheduler, 3600)
        self.assertEqual(self.spawn.call_count, 1)
        scheduler = Scheduler(self.root, BASE + 3600)
        scheduler.stop(signal.SIGTERM, None)
        self.tick(scheduler, 3600)
        self.assertEqual(self.spawn.call_count, 1)
