"""Offline checks for the shared client. No public endpoint is contacted."""

import json
import unittest
from hashlib import sha256
from http.client import HTTPResponse
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from gleaner.service import ApiError, BilibiliService, EvocalrankService
from gleaner.service.base import LIMIT, send


WORKER = {"id": "alpha", "url": "https://alpha.invalid/"}
OK = (200, b'{"code":0,"data":[]}')


class RequestTests(unittest.TestCase):
    def setUp(self):
        self.records = []
        self.bodies = []
        self.sleep = Mock()
        self.transport = Mock(return_value=OK)

    def service(self, **config):
        def collect(event, body):
            self.records.append(event)
            self.bodies.append(body)

        return BilibiliService({"workers": [WORKER], **config}, transport=self.transport,
                               sleep=self.sleep, on_attempt=collect)

    def test_one_record_per_send_and_one_id_per_call(self):
        self.transport.side_effect = [
            TimeoutError("private"), (412, b'{"code":-412}'), (200, b'{"code":-504}'), OK, OK,
        ]
        client = self.service(user_agents=["Example-A", "Example-A", "Example-B"],
                              delay_seconds=2, timeout_seconds=9)
        self.assertEqual(client.video_tags(21), [])
        self.assertEqual(client.video_tags(22), [])
        self.assertEqual(self.transport.call_count, 5)
        self.assertEqual(self.bodies, [None, b'{"code":-412}', b'{"code":-504}', OK[1], OK[1]])
        self.assertEqual([r["attempt"] for r in self.records], [1, 2, 3, 4, 1])
        self.assertEqual([r["retry"] for r in self.records], [True, True, True, False, False])
        self.assertEqual(len({r["call_id"] for r in self.records[:4]}), 1)
        self.assertNotEqual(self.records[0]["call_id"], self.records[-1]["call_id"])
        self.assertEqual(self.records[1]["http_status"], 412)
        self.assertEqual(self.records[1]["api_code"], -412)
        self.assertEqual(self.records[-1]["sha256"], sha256(OK[1]).hexdigest())
        self.assertTrue(all(r["started_at"] <= r["finished_at"] for r in self.records))
        self.assertGreaterEqual(self.sleep.call_count, 3)
        calls = self.transport.call_args_list
        self.assertTrue(all(call.args[2] == 9 for call in calls))
        agents = [call.args[1]["User-Agent"] for call in calls]
        self.assertEqual(set(agents), {"Example-A", "Example-B"})
        self.assertTrue(all(a != b for a, b in zip(agents, agents[1:])))
        self.assertEqual(len({r["ua_id"] for r in self.records}), 2)
        self.assertNotIn("Example-", json.dumps(self.records))

    def test_pace_spaces_calls_and_delay_spaces_retries(self):
        self.transport.side_effect = [OK, (429, b"busy"), (429, b"busy"), OK]
        client = self.service(pace_seconds=0.5, delay_seconds=3)
        self.assertEqual(client.video_tags(1), [])
        self.assertEqual(client.video_tags(2), [])
        waits = [call.args[0] for call in self.sleep.call_args_list]
        self.assertEqual(len(waits), 3)
        self.assertTrue(waits[0] <= 0.5)  # the second call waits only the pace
        self.assertTrue(2.9 < waits[1] <= 3)  # first retry: delay
        self.assertTrue(5.9 < waits[2] <= 6)  # second retry: twice the delay

    def test_pace_defaults_to_the_delay_and_is_validated(self):
        self.transport.side_effect = [OK, OK]
        client = self.service(delay_seconds=2)
        client.video_tags(1)
        client.video_tags(2)
        self.assertTrue(1.9 < self.sleep.call_args.args[0] <= 2)
        for bad in (-1, float("inf"), "1"):
            with self.subTest(pace=bad), self.assertRaises(ValueError):
                self.service(pace_seconds=bad)

    def test_short_retry_after_is_waited_out_before_the_next_attempt(self):
        self.transport.side_effect = [(429, b"busy", None, "20"), (429, b"busy", None, "soon"), OK]
        self.assertEqual(self.service(delay_seconds=3).video_tags(10), [])
        waits = [call.args[0] for call in self.sleep.call_args_list]
        self.assertEqual(len(waits), 2)
        self.assertTrue(19 < waits[0] <= 20)  # the upstream's 20 s, not the usual 3 s
        self.assertTrue(waits[1] <= 6)  # an unusable value falls back to the usual delay

    def test_long_retry_after_ends_the_call_and_reaches_the_error(self):
        self.transport.side_effect = [(412, b"busy", None, "1200"), OK]
        with self.assertRaises(ApiError) as caught:
            self.service().video_tags(11)
        self.assertEqual((caught.exception.attempts, caught.exception.retry_after), (1, 1200.0))
        self.assertEqual(self.transport.call_count, 1)
        self.sleep.assert_not_called()

    def test_exhaustion_does_not_pause_other_calls(self):
        self.transport.side_effect = [(429, b"busy")] * 4 + [OK]
        client = self.service()
        with self.assertRaises(ApiError) as caught:
            client.video_tags(10)
        error = caught.exception
        self.assertEqual((error.attempts, error.http_status, error.api_code), (4, 429, None))
        self.assertEqual(error.endpoint, "video_tags")
        self.assertEqual(error.call_id, self.records[-1]["call_id"])
        self.assertFalse(self.records[-1]["retry"])
        self.assertEqual(client.video_tags(11), [])

    def test_endpoint_settings_and_worker_pool(self):
        workers = [dict(WORKER, enabled=False), {"id": "beta", "url": "https://beta.invalid", "weight": 2}]
        policy = {"max_attempts": 1, "timeout_seconds": 7, "user_agents": ["Example-only"]}
        self.transport.side_effect = [(502, b""), OK]
        with self.assertLogs("gleaner.service", level="INFO") as logs:
            client = self.service(workers=workers, endpoints={"video_tags": policy})
            with self.assertRaises(ApiError):
                client.video_tags(12)
        self.assertEqual(self.transport.call_count, 1)
        url, headers, timeout = self.transport.call_args.args
        self.assertTrue(url.startswith("https://beta.invalid/x/"))
        self.assertEqual(self.records[0]["worker_id"], "beta")
        self.assertEqual(headers["User-Agent"], "Example-only")
        self.assertNotIn("Authorization", headers)
        self.assertEqual(timeout, 7)
        self.assertNotIn("beta.invalid", str(logs.output))
        self.assertNotIn("Example-only", str(logs.output))
        self.assertEqual(client.video_tags(12), [])

    def test_terminal_and_malformed_responses(self):
        for result, reason in [
            ((200, b'{"code":-404}'), "unavailable"),
            ((200, b'{"code":62002}'), "unavailable"),
            ((200, b'{"code":62012}'), "unavailable"),
            ((200, b'{"code":123}'), "api_error"),
            ((200, b'{"code":true}'), "invalid_response"),
            ((200, b'{"code":0,"data":NaN}'), "invalid_response"),
            ((200, b'[]'), "invalid_response"),
            ((200, b'x' * (LIMIT + 1)), "too_large"),
            ((302, b"redirect"), "http_error"),
        ]:
            with self.subTest(reason=reason):
                self.transport.return_value = result
                with self.assertRaises(ApiError) as caught:
                    self.service().video_view(23)
                self.assertEqual(caught.exception.reason, reason)
                self.assertEqual(caught.exception.attempts, 1)
        self.transport.return_value = (200, b'{"code":-404}')
        with self.assertRaises(ApiError) as caught:
            self.service().video_tags(23)
        self.assertEqual(caught.exception.reason, "api_error")

    def test_worker_error_headers_control_retry_and_preserve_http_status(self):
        for status, marker, reason, retry in [
            (400, "invalid_request", "invalid_request", False),
            (502, "response_too_large", "too_large", False),
            (429, "response_too_large", "too_large", False),
            (504, "timeout", "timeout", True),
            (502, "upstream_error", "transport_error", True),
        ]:
            with self.subTest(status=status, marker=marker), patch("gleaner.service.base.HTTPSConnection") as conn:
                response = conn.return_value.getresponse.return_value
                response.status, response.length = status, 0
                response.read.return_value = b""
                response.getheader.return_value = marker
                self.transport.side_effect = send
                with self.assertRaises(ApiError) as caught:
                    self.service().video_tags(1)
                response.getheader.assert_any_call("X-Gleaner-Error")
                error = caught.exception
                attempts = 4 if retry else 1
                self.assertEqual((error.attempts, conn.call_count), (attempts, attempts))
                self.assertEqual((error.http_status, error.reason, error.detail), (status, reason, "worker_" + marker))
                self.assertEqual(self.records[-attempts]["retry"], retry)
                self.assertFalse(self.records[-1]["retry"])
                self.assertIsNone(self.bodies[-1])

    def test_untrusted_markers_cannot_change_http_handling_or_enter_logs(self):
        for result in [(502, b"", "private-value"), (502, b"", "timeout"),
                       (502, b"upstream body", "response_too_large"), (502, b"", None), (502, b"")]:
            self.transport.side_effect = [result, OK]
            self.assertEqual(self.service().video_tags(1), [])
            self.assertEqual(self.records[-2]["outcome"], "http_error")
            self.assertNotIn("detail", self.records[-2])
        self.assertNotIn("private-value", json.dumps(self.records))
        self.transport.side_effect = [(502, b"", "response_too_large"), (200, b'{"ranknum":1,"rank":{}}')]
        evrank = EvocalrankService(transport=self.transport, sleep=self.sleep)
        self.assertEqual(evrank.get_rank(1)["ranknum"], 1)

    def test_verification_challenge_is_not_a_usable_page_or_a_content_decision(self):
        self.transport.side_effect = [
            (200, b'{"code":0,"v_voucher":"private","data":[]}'),
            (200, b'{"code":0,"data":{"aid":10,"v_voucher":"private"}}'),
            OK,
        ]
        client = self.service()
        for request in (client.video_tags, client.video_view):
            with self.assertRaises(ApiError) as caught:
                request(10)
            self.assertEqual(caught.exception.reason, "verification_required")
        self.assertEqual(client.video_tags(11), [])
        self.assertNotIn("private", json.dumps(self.records))

    def test_weights_apply_to_each_send_and_settings_are_local(self):
        workers = [WORKER, {"id": "beta", "url": "https://beta.invalid", "weight": 3}]
        client = self.service(workers=workers)
        self.transport.side_effect = [(503, b""), OK]
        with patch("gleaner.service.base.random.choices", side_effect=lambda pool, weights: [pool[1]]) as pick:
            self.assertEqual(client.video_tags(100), [])
        self.assertEqual(pick.call_count, 2)
        self.assertEqual(pick.call_args.kwargs["weights"], [1, 3])
        self.assertEqual([r["worker_id"] for r in self.records], ["beta", "beta"])

    def test_no_private_request_or_response_data_in_log_or_exception(self):
        self.transport.side_effect = [OSError("failed https://alpha.invalid/private"),
                                      (403, b"private-response")]
        with self.assertLogs("gleaner.service", level="INFO") as logs:
            client = BilibiliService({"workers": [WORKER], "user_agents": ["private-UA"]},
                                      transport=self.transport, sleep=self.sleep)
            with self.assertRaises(ApiError) as caught:
                client.search_video("private-keyword", 100, 110)
        message = str(logs.output) + str(caught.exception) + str(vars(caught.exception))
        self.assertNotIn("private", message)
        self.assertNotIn("alpha.invalid", message)
        self.assertIn(caught.exception.call_id, message)

    def test_configuration_validated_before_transport(self):
        for config in [
            {"workers": []}, {"workers": [WORKER, WORKER]},
            {"workers": [dict(WORKER, enabled=False)]},
            {"workers": [dict(WORKER, weight=True)]},
            {"workers": [dict(WORKER, url="https://alpha.invalid/path")]},
            {"workers": [dict(WORKER, url="https://user@alpha.invalid")]},
            {"workers": [dict(WORKER, url="http://alpha.invalid")]},
            {"workers": [dict(WORKER, url="https://x..invalid")]},
            {"workers": [dict(WORKER, url="https://" + "x"*64 + ".invalid")]},
            {"user_agents": []}, {"user_agents": None}, {"user_agents": ["a\nb"]}, {"user_agents": "agent"},
            {"endpoints": {"unknown": {}}}, {"endpoints": {"video_tags": {"url": "x"}}},
            {"max_attempts": 0}, {"max_attempts": True}, {"timeout_seconds": float("nan")},
            {"delay_seconds": -1}, {"retries": 3},
        ]:
            with self.subTest(config=config), self.assertRaises(ValueError):
                self.service(**config)
        with self.assertRaises(ValueError):
            BilibiliService()
        with self.assertRaises(ValueError):
            EvocalrankService({"workers": [WORKER]})
        self.transport.assert_not_called()

    def test_private_file_and_default_agent(self):
        with TemporaryDirectory() as home:
            path = Path(home) / "example.json"
            path.write_text(json.dumps({"workers": [WORKER]}))
            client = BilibiliService.from_file(path, transport=self.transport)
            self.assertEqual(client.video_tags(10), [])
            self.assertIn("User-Agent", self.transport.call_args.args[1])

    def test_transport_reads_one_bounded_get_without_redirects(self):
        with patch("gleaner.service.base.HTTPSConnection") as connect:
            connection = connect.return_value
            response = connection.getresponse.return_value
            response.status = 302
            response.length = 0
            response.read.return_value = b""
            self.assertEqual(send("https://alpha.invalid/x/api?q=", {}, 7)[:2], (302, b""))
            connect.assert_called_once_with("alpha.invalid", timeout=7)
            connection.request.assert_called_once_with("GET", "/x/api?q=", headers={})
            response.read.assert_called_once_with(LIMIT + 1)
            connection.close.assert_called_once()

    def test_short_http_body_cannot_turn_into_an_empty_success(self):
        raw = b'HTTP/1.1 200 OK\r\nContent-Length: 80\r\n\r\n{"code":0,"data":[]}'
        sock = Mock()
        sock.makefile.return_value = BytesIO(raw)
        response = HTTPResponse(sock)
        response.begin()
        with patch("gleaner.service.base.HTTPSConnection") as connect:
            connect.return_value.getresponse.return_value = response
            self.transport.side_effect = send
            with self.assertRaises(ApiError) as caught:
                self.service(max_attempts=1).video_tags(100)
        self.assertEqual(caught.exception.reason, "transport_error")
