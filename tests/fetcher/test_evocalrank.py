import unittest

from gleaner.fetcher.templates.evocalrank import Evocalrank
from tests.fetcher.database import setup_database
from tests.fetcher.fixtures import ranking
from tests.fetcher.listings import reserve_run


class FakePages:
    def __init__(self, replies):
        self.replies = replies
        self.attempts = []

    def fetch_issue(self, issue):
        data = self.replies[issue]
        self.attempts.append(dict(issue=issue, sent=True, errors=[] if data else ["unavailable"],
                                  discovered_at=len(self.attempts) + 100))
        return data


class EvocalrankTest(unittest.TestCase):
    def test_config_requires_discovery_or_explicit_distinct_issue_numbers(self):
        for issues in (None, [], "1", [1, 1], [True], [0], [-1], [2**31], [1.0], ["1"], [{}]):
            with self.subTest(issues=issues), self.assertRaises(ValueError):
                Evocalrank({"issues": issues})
        for params in (None, {}, {"issues": [1], "extra": True}, {"discover_latest": False},
                       {"discover_latest": 1}, {"discover_latest": "false"},
                       {"discover_latest": True, "issues": None}):
            with self.subTest(params=params), self.assertRaises(ValueError):
                Evocalrank(params)

    def test_discovery_uses_the_sunday_cutoff_and_merges_explicit_issues(self):
        # Sunday 2030-01-06 at 08:00 in UTC+8.
        cutoff = 1893888000
        for offset, expected in [(-1, 908), (0, 909), (86400, 909), (604800, 910)]:
            with self.subTest(offset=offset):
                template = Evocalrank({"discover_latest": True, "issues": [expected, 2]})
                issues = [expected, expected - 1, 2]
                pages = FakePages({i: ranking(i) for i in issues})
                hits, windows = template.fetch(cutoff + offset, pages)
                self.assertEqual([w["issue"] for w in windows], issues)
                self.assertEqual([o["issue"] for o in hits["10"]], issues)
                self.assertEqual([a["issue"] for a in pages.attempts], issues)

    def test_keep_all_appearances_and_original_issue_metadata(self):
        old = ranking(3, legacy=True, collect_start=1, generate_timestamp=2)
        current = ranking(5, **{"history-1-year": [{"avid": "AV10"}]})
        pages = FakePages({3: old, 5: current})
        hits, windows = Evocalrank({"issues": [3, 5]}).fetch(100, pages)
        attempts = pages.attempts
        self.assertEqual(set(hits), {"9007199254740993", "10"})
        self.assertEqual([w["status"] for w in windows], ["complete", "complete"])
        self.assertEqual([w["unique_count"] for w in windows], [2, 2])
        self.assertEqual(attempts[0]["issue_metadata"],
                         dict(version=1.0, pubdate=["example"], collect_start=1, generate_timestamp=2))
        self.assertEqual(hits["9007199254740993"][0], dict(
            source="evocalrank", issue=3, section="main_rank", position=1, rank="A",
            avid="av9007199254740993", pubdate_raw="original", request=1, discovered_at=100))
        self.assertEqual([o["section"] for o in hits["10"]],
                         ["Vocaloid_pick_up", "history-1-year", "oth_pickup"])
        self.assertEqual([o["request"] for o in hits["10"]], [1, 2, 2])
        self.assertIsNone(hits["10"][0]["rank"])

    def test_invalid_headers_and_empty_issues_cannot_be_completed(self):
        for bad in (ranking(2), ranking(1, ranknum=True), ranking(1, pubdate=[" "]),
                    ranking(1, version=9), ranking(1, main_rank=[], oth_pickup=[])):
            with self.subTest(data=bad):
                template = Evocalrank({"issues": [1]})
                pages = FakePages({1: bad})
                hits, windows = template.fetch(100, pages)
                self.assertEqual(hits, {})
                self.assertEqual(windows[0]["status"], "failed")
                self.assertTrue(pages.attempts[0]["errors"])
                self.assertFalse(template.completed)


class EvocalrankStateTest(unittest.TestCase):
    instance_id = "evocalrank_example"

    def setUp(self):
        self.db = setup_database(self)

    def export(self, template, hits):
        with self.db.transaction():
            run_id = reserve_run(self.db, self.instance_id, "weekly")
            return template.export(self.db, self.instance_id, run_id, hits)

    def sample(self, issues, replies):
        template = Evocalrank({"issues": issues})
        template.initialize(self.db, self.instance_id)
        pages = FakePages(replies)
        hits, windows = template.fetch(100, pages)
        return template, hits, windows, pages.attempts

    def test_delayed_issue_remains_eligible_across_rollover(self):
        def discover(end, replies):
            template = Evocalrank({"discover_latest": True})
            template.initialize(self.db, self.instance_id)
            pages = FakePages(replies)
            hits, windows = template.fetch(end, pages)
            new = self.export(template, hits)
            return [(w["issue"], w["status"]) for w in windows], set(new)

        cutoff = 1893888000
        result, new = discover(cutoff, {909: None, 908: ranking(908)})
        self.assertEqual(result, [(909, "failed"), (908, "complete")])
        self.assertEqual(len(new), 2)
        self.assertEqual(discover(cutoff + 1, {909: ranking(908)}), ([(909, "failed")], set()))
        result, new = discover(cutoff + 604800, {910: ranking(910), 909: ranking(909)})
        self.assertEqual(result, [(910, "complete"), (909, "complete")])
        self.assertEqual(new, set())
        self.assertEqual(discover(cutoff + 604801, {}), ([], set()))

    def test_retry_partial_and_failed_issues_without_reexporting_known_aids(self):
        broken = ranking(2, main_rank=[{}, {"avid": "av0"}, {"avid": "av20"}], extra=[])
        del broken["ed"]
        template, hits, windows, attempts = self.sample([1, 2, 3], {1: None, 2: broken, 3: ranking(3)})
        self.assertEqual([w["status"] for w in windows], ["failed", "partial", "complete"])
        self.assertEqual([w["unique_count"] for w in windows], [None, 2, 2])
        self.assertEqual(attempts[1]["unknown_sections"], ["extra"])
        self.assertIn("invalid section ed", attempts[1]["errors"])
        self.assertIn("invalid avid at main_rank/2", attempts[1]["errors"])
        self.assertEqual(hits["20"][0]["position"], 3)
        self.assertEqual(self.export(template, hits), hits)
        self.assertEqual(self.sample([3, 1], {1: None})[2],
                         [dict(issue=1, status="failed", attempts=1, unique_count=None)])
        fixed = ranking(2, main_rank=[{"avid": "av20"}, {"avid": "av21"}])
        template, hits, windows, _ = self.sample([1, 2, 3], {1: ranking(1), 2: fixed})
        self.assertEqual([w["issue"] for w in windows], [1, 2])
        self.assertEqual([o["issue"] for o in hits["10"]], [1, 2])
        self.assertEqual(set(self.export(template, hits)), {"21"})
        self.assertEqual(self.sample([1, 2, 3], {})[1:], ({}, [], []))
        template, hits, _, _ = self.sample([3, 4], {4: ranking(4)})
        self.assertEqual(self.export(template, hits), {})
        self.assertEqual(self.sample([4], {})[1:], ({}, [], []))

    def test_issue_and_export_state_roll_back_together(self):
        template, hits, _, _ = self.sample([1], {1: ranking(1)})
        with self.db.transaction(force_rollback=True):
            self.assertEqual(self.export(template, hits), hits)
        template, again, _, _ = self.sample([1], {1: ranking(1)})
        self.assertEqual(self.export(template, again), hits)

    def test_completed_issues_are_local_to_each_ranking_instance(self):
        template, hits, _, _ = self.sample([1], {1: ranking(1)})
        self.assertEqual(self.export(template, hits), hits)
        self.instance_id = "evocalrank_another"
        template, again, _, _ = self.sample([1], {1: ranking(1)})
        self.assertEqual(self.export(template, again), hits)
