"""Check the opt-in new-candidate profile with synthetic videos and local transports."""

import contextlib
import io
import json
import os
import tempfile
import unittest
from unittest.mock import patch

from gleaner.checker import cli
from gleaner.checker.config import ConfigError, load
from gleaner.checker.pipeline import Snapshot, judge
from tests import REPO_ROOT
from tests.checker.database import DatabaseCase
from tests.checker.fixtures import model_transport, write_config


EXAMPLES = REPO_ROOT / "examples" / "checker"
QUESTION_HASH = "fda53410ce7abd1767b20d510617be1982cdf6c2ccaa5b755918c9f4605591f1"


def enable_profile(path):
    data = json.loads(path.read_text())
    data["policies"]["new"] = json.loads((EXAMPLES / "new-q-v8.json").read_text())
    (path.parent / "q-v8.json").write_bytes((EXAMPLES / "q-v8.json").read_bytes())
    path.write_text(json.dumps(data))
    return data


class ProfileTest(unittest.TestCase):
    def test_release_profile(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = write_config(tmp)
            before = load(path)
            self.assertIsNone(before.new_checker)
            enable_profile(path)
            cfg = load(path)
            self.assertEqual(cfg.checker, before.checker)
            self.assertEqual(cfg.policies["stock"], before.policies["stock"])
            self.assertEqual(cfg.new_checker.model, "jev-1.16.0")
            self.assertEqual(cfg.new_checker.questions_sha256, QUESTION_HASH)
            for work, voice, expected in [(0.19, 0.11, True), (0.18, 1, False), (1, 0.10, False)]:
                self.assertEqual(cfg.policies["new"].verdict(
                    {"is_vocal_work": work, "uses_voicebank": voice}), expected)

    def test_inherit_connection_settings_and_reject_invalid_profiles(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = write_config(tmp)
            data = enable_profile(path)
            data["checker"].update(timeout_seconds=7, max_attempts=2, model_proxy="socks5h://localhost:1080")
            path.write_text(json.dumps(data))
            spec = load(path).new_checker
            self.assertEqual((spec.timeout, spec.max_attempts, spec.model_proxy), (7, 2, ("socks5h://localhost:1080",)))
            new = data["policies"]["new"]
            profile = new["checker"]
            for bad in [None, {}, dict(profile, model=""), dict(profile, questions="missing.json"),
                        dict(profile, provider="other")]:
                new["checker"] = bad
                path.write_text(json.dumps(data))
                with self.assertRaises(ConfigError):
                    load(path)
            new["checker"] = data["policies"]["stock"]["checker"] = profile
            path.write_text(json.dumps(data))
            with self.assertRaises(ConfigError):
                load(path)

    def test_shadow_calls_one_checker_and_only_reports_matching_verdicts(self):
        snapshot = Snapshot(5, "ok", "ok", "ok", input_text='{"title":"song"}')
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {"TYPESAFE_API_KEY": "test"}), \
                patch("gleaner.checker.pipeline.fetch_snapshot", return_value=snapshot):
            path = write_config(tmp)
            for split, flags, expected, model in [
                (False, [], {"new", "stock"}, "jev-1.14.0"),
                (True, [], {"new"}, "jev-1.16.0"),
                (True, ["--mode", "stock"], {"stock"}, "jev-1.14.0"),
            ]:
                if split:
                    enable_profile(path)
                output = io.StringIO()
                with contextlib.redirect_stdout(output), patch(
                    "gleaner.checker.pipeline.judge",
                    wraps=lambda *args: judge(*args, transport=model_transport({"song": (0.11, 0.19)})),
                ) as call:
                    self.assertEqual(cli.main(["--config", str(path), "shadow", "5"] + flags), 0)
                call.assert_called_once()
                self.assertEqual(call.call_args.args[0].model, model)
                self.assertEqual(set(json.loads(output.getvalue())["verdicts"]), expected)


class ReleaseDatabaseTest(DatabaseCase):
    def test_switch_preserves_old_queue_stock_and_archived_identity(self):
        from gleaner.checker import store

        self.submit("before", [11])
        enable_profile(self.config.path)
        cfg = load(self.config.path)
        with self.runtime.pool.connection() as conn:
            self.runtime.ctx = store.ensure_reference(conn, cfg)
        self.runtime.config = cfg
        self.submit("after", [12])
        self.submit("review", [13], mode="stock")
        self.submit("manual", [14], override="force_exclude")
        calls = {}

        def transport(url, headers, body, timeout):
            request = json.loads(body)
            title = json.loads(request["state"])["title"]
            calls[title] = (request["model"], {k: v["instructions"] for k, v in request["questions"].items()})
            return model_transport(self.probabilities)(url, headers, body, timeout)

        self.runtime.transport = transport
        for aid in (11, 12, 13, 14):
            self.video(aid, 0.11, 0.19)
        self.drain()
        self.assertEqual(len(calls), 4)
        for aid in (11, 12, 13, 14):
            spec = cfg.new_checker if aid in (12, 14) else cfg.checker
            self.assertEqual(calls[f"v{aid}"], (spec.model, spec.questions))
        self.assertEqual(self.q(
            "SELECT d.aid, c.model, c.questions_sha256, d.reason FROM decision d"
            " JOIN judgment j ON j.id=d.judgment_id JOIN checker c ON c.id=j.checker_id ORDER BY d.aid"),
            [(11, "jev-1.14.0", cfg.checker.questions_sha256, "policy_reject"),
             (12, "jev-1.16.0", QUESTION_HASH, "policy_include"),
             (13, "jev-1.14.0", cfg.checker.questions_sha256, "policy_keep"),
             (14, "jev-1.16.0", QUESTION_HASH, "force_exclude")])
        self.assertEqual(self.submit("again", [11, 12])[1]["reused"], 2)
        self.emit()
        self.assertCountEqual(self.messages(), [(12, "include"), (14, "untrack")])
