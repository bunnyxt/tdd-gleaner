import unittest

from gleaner.checker import decide as d
from gleaner.checker.config import Policy


NEW = Policy("include-new", "include", {"uses_voicebank": 0.25, "is_vocal_work": 0.25})
STOP = Policy("stock-stop", "stop", {"uses_voicebank": 0.10, "is_vocal_work": 0.05})


class DecideTest(unittest.TestCase):
    def test_new_candidates(self):
        good, bad = {"uses_voicebank": 0.9, "is_vocal_work": 0.3}, {"uses_voicebank": 0.9, "is_vocal_work": 0.2}
        self.assertEqual(d.decide("new", None, d.State(), "ok", "ok", good, NEW), ("include", "policy_include"))
        self.assertEqual(d.decide("new", None, d.State(), "ok", "ok", bad, NEW), ("none", "policy_reject"))
        self.assertEqual(d.decide("new", None, d.State(None, "untrack"), "ok", "ok", good, NEW),
                         ("none", "already_untracked"))
        for value in ("force_include", "force_exclude"):  # the override job decides
            self.assertEqual(d.decide("new", None, d.State(value), "ok", "ok", good, NEW), ("none", "override_blocks"))
        self.assertEqual(d.decide("new", None, d.State(), "unavailable", None, None, NEW), ("none", "unavailable"))
        self.assertEqual(d.decide("new", None, d.State(), "failed", None, None, NEW), ("none", "fetch_failed"))
        self.assertEqual(d.decide("new", None, d.State(), "ok", "timeout", {}, NEW), ("none", "judge_failed"))

    def test_stock_rule_s1(self):
        self.assertEqual(d.decide("stock", None, d.State(), "ok", "ok",
                                  {"uses_voicebank": 0.09, "is_vocal_work": 0.9}, STOP), ("untrack", "policy_stop"))
        self.assertEqual(d.decide("stock", None, d.State(), "ok", "ok",
                                  {"uses_voicebank": 0.5, "is_vocal_work": 0.049}, STOP), ("untrack", "policy_stop"))
        self.assertEqual(d.decide("stock", None, d.State(), "ok", "ok",
                                  {"uses_voicebank": 0.10, "is_vocal_work": 0.05}, STOP), ("none", "policy_keep"))
        for value in ("force_include", "force_exclude"):
            self.assertEqual(d.decide("stock", None, d.State(value), "ok", "ok",
                                      {"uses_voicebank": 0.0, "is_vocal_work": 0.0}, STOP), ("none", "override_blocks"))

    def test_override_ignores_failures(self):
        self.assertEqual(d.decide("override", "force_include", d.State(None, "include"), "failed", None, None, NEW),
                         ("include", "force_include"))
        self.assertEqual(d.decide("override", "force_exclude", d.State(), "ok", "ok", {}, NEW),
                         ("untrack", "force_exclude"))
