"""Submit PostgreSQL-backed Fetcher runs to a loopback Checker with a disposable database."""

import json
import os
import threading
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.request import urlopen

from gleaner.fetcher import delivery
from gleaner.fetcher.config import Instance
from gleaner.fetcher.execution.runner import run_instance
from gleaner.fetcher.scheduling.history import History
from tests.checker.database import DatabaseCase
from tests.fetcher.database import setup_database
from tests.fetcher.fixtures import ranking, reply, search


class CheckerHttpTest(DatabaseCase):
    def setUp(self):
        from gleaner.checker.api import make_server

        super().setUp()
        setup_database(self)
        self.root = Path(self.tmp.name) / "fetcher"
        server = make_server(self.runtime, "127.0.0.1", 0)
        self.addCleanup(server.server_close)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        self.url = f"http://127.0.0.1:{server.server_port}"
        env = patch.dict(os.environ, GLEANER_CHECKER_URL=self.url, no_proxy="127.0.0.1")
        env.start()
        self.addCleanup(env.stop)

    def deliver(self, run):
        history = History(self.root)
        self.assertTrue(delivery.deliver_one(self.url))
        receipt, = history.show(run["run_id"])["deliveries"]
        self.assertEqual(receipt["status"], "delivered")
        with urlopen(f"{self.url}/v1/requests/{receipt['request_id']}", timeout=5) as response:
            view = json.load(response)
        self.assertEqual(view["request_key"], receipt["request_key"])
        self.assertEqual(view["result"], receipt["response"])
        self.assertEqual(view["source"], run["instance_id"])
        return view

    def test_keyword_keeps_both_origins_when_checker_reuses_stock_decision(self):
        self.video(41, 0.9, 0.9)
        self.submit("stock:1", [41], mode="stock")
        self.drain()
        instance = Instance("recent-keyword_example", "recent-keyword", True, "* * * * *",
                            dict(keyword="Example", lookback_hours=[24, 1]), "digest")
        end = 1700000400
        run = run_instance(self.root, instance, scheduled=end, interval_seconds=60,
                           config=dict(workers=[dict(id="sample", url="https://worker.invalid")]),
                           transport=Mock(return_value=search(1, 1, (41, end - 30))), sleep=lambda _: None)
        view = self.deliver(run)
        self.assertEqual((view["mode"], view["override"], view["result"]["reused"]), ("new", None, 1))
        item, = view["items"]
        self.assertEqual((item["aid"], item["reason"]), (41, "policy_keep"))
        self.assertEqual(item["metadata"]["run_id"], run["run_id"])
        self.assertEqual([o["lookback_hours"] for o in item["metadata"]["origins"]], [24, 1])

    def test_replaying_a_ranking_after_a_lost_receipt_applies_the_override_once(self):
        self.video(42, 0.0, 0.0)
        instance = Instance("evocalrank_example", "evocalrank", True, "0 * * * *", dict(issues=[1]), "digest")
        issue = ranking(1, main_rank=[dict(avid="av42")], oth_pickup=[])
        run = run_instance(self.root, instance, config={}, transport=Mock(return_value=reply(issue)))
        # Crash after Checker commits the override, before Fetcher commits its receipt.
        with patch.object(delivery, "_record", side_effect=RuntimeError("lost receipt")):
            with self.assertRaisesRegex(RuntimeError, "lost receipt"):
                delivery.deliver_one(self.url)
        self.assertTrue(delivery.has_pending())
        first, = self.q("SELECT result FROM request WHERE source=%s", instance.instance_id)
        again = self.deliver(run)
        self.assertEqual(first[0], again["result"])
        self.assertEqual(again["override"], "force_include")
        self.assertFalse(delivery.has_pending())
        self.assertEqual(self.q("SELECT aid FROM override_event"), [(42,)])
        self.drain()
        self.emit()
        self.assertEqual(self.messages(), [(42, "include")])
