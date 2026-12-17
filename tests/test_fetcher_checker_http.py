"""Submit sealed Fetcher runs to a loopback Checker with a disposable database."""

import json
import os
import shutil
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.request import urlopen

from gleaner.fetcher.config import Instance
from gleaner.fetcher.delivery import deliver_one
from gleaner.fetcher.execution.runner import run_instance
from gleaner.fetcher.scheduling.history import History
from tests import test_checker
from tests.test_evocalrank import ranking
from tests.test_fetcher_delivery import reply, search


@unittest.skipUnless(test_checker.TEST_DSN and test_checker.HAVE_PSYCOPG,
                     "set GLEANER_CHECKER_TEST_DSN to a disposable PostgreSQL database")
class CheckerHttpTest(unittest.TestCase):
    def setUp(self):
        from gleaner.checker.api import make_server

        self.checker = test_checker.DatabaseTest()
        self.checker.setUp()
        self.addCleanup(self.checker.tearDown)
        self.root = Path(self.checker.tmp.name) / "fetcher"
        server = make_server(self.checker.runtime, "127.0.0.1", 0)
        self.addCleanup(server.server_close)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        self.url = f"http://127.0.0.1:{server.server_port}"
        env = patch.dict(os.environ, GLEANER_CHECKER_URL=self.url, no_proxy="127.0.0.1")
        env.start()
        self.addCleanup(env.stop)

    def deliver(self, root, run):
        history = History(root)
        self.assertTrue(deliver_one(history, self.url))
        receipt, = history.show(run["run_id"])["deliveries"]
        self.assertEqual(receipt["status"], "delivered")
        with urlopen(f"{self.url}/v1/requests/{receipt['request_id']}", timeout=5) as response:
            view = json.load(response)
        self.assertEqual(view["request_key"], receipt["request_key"])
        self.assertEqual(view["result"], receipt["response"])
        self.assertEqual(view["source"], run["instance_id"])
        return view

    def test_keyword_keeps_both_origins_when_checker_reuses_stock_decision(self):
        self.checker.video(41, 0.9, 0.9)
        self.checker.submit("stock:1", [41], mode="stock")
        self.checker.drain()
        instance = Instance("recent-keyword_example", "recent-keyword", True, "* * * * *",
                            dict(keyword="Example", lookback_hours=[24, 1]), "digest")
        end = 1700000400
        run = run_instance(self.root, instance, scheduled=end, interval_seconds=60,
                           config=dict(workers=[dict(id="sample", url="https://worker.invalid")]),
                           transport=Mock(return_value=search(1, 1, (41, end - 30))), sleep=lambda _: None)
        view = self.deliver(self.root, run)
        self.assertEqual((view["mode"], view["override"], view["result"]["reused"]), ("new", None, 1))
        item, = view["items"]
        self.assertEqual((item["aid"], item["reason"]), (41, "policy_keep"))
        self.assertEqual(item["metadata"]["run_id"], run["run_id"])
        self.assertEqual([o["lookback_hours"] for o in item["metadata"]["origins"]], [24, 1])

    def test_replaying_a_ranking_after_a_lost_receipt_applies_the_override_once(self):
        self.checker.video(42, 0.0, 0.0)
        instance = Instance("evocalrank_example", "evocalrank", True, "0 * * * *", dict(issues=[1]), "digest")
        issue = ranking(1, main_rank=[dict(avid="av42")], oth_pickup=[])
        run = run_instance(self.root, instance, config={}, transport=Mock(return_value=reply(issue)))
        # Restart with the state from right before the HTTP request.
        restart = shutil.copytree(self.root, self.root.with_name("restart"))
        first = self.deliver(self.root, run)
        again = self.deliver(restart, run)
        self.assertEqual(first["result"], again["result"])
        self.assertEqual(first["override"], "force_include")
        self.assertEqual(self.checker.q("SELECT aid FROM override_event"), [(42,)])
        self.checker.drain()
        self.checker.emit()
        self.assertEqual(self.checker.messages(), [(42, "include")])
