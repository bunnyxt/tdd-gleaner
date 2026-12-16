import json
import unittest
from unittest.mock import Mock
from urllib.parse import parse_qs, urlsplit

from gleaner.service import ApiError, BilibiliService, EvocalrankService


def reply(data):
    return 200, json.dumps(data).encode()


class ServiceEndpointsTest(unittest.TestCase):
    def setUp(self):
        self.send = Mock()
        self.bili = BilibiliService(
            {"workers": [{"id": "example", "url": "https://worker.invalid"}], "max_attempts": 1},
            transport=self.send, sleep=Mock(),
        )
        self.evrank = EvocalrankService({"max_attempts": 1}, transport=self.send, sleep=Mock())

    def check_bili(self, invoke, data, path, query):
        self.send.reset_mock()
        self.send.return_value = reply({"code": 0, "data": data})
        self.assertEqual(invoke(), data)
        self.send.assert_called_once()
        url = urlsplit(self.send.call_args.args[0])
        self.assertEqual((url.scheme, url.netloc, url.path), ("https", "worker.invalid", path))
        self.assertEqual(parse_qs(url.query, keep_blank_values=True), {k: [v] for k, v in query.items()})

    def test_search_preserves_partial_rows_and_uses_inclusive_wire_bounds(self):
        keyword = "Example + & Ω"
        data = dict(page=2, pagesize=30, numResults=32, numPages=2,
                    result=[{"aid": 10, "pubdate": 50, "extra": 9}, {"title": "Incomplete"}])
        self.check_bili(
            lambda: self.bili.search_video(keyword, 100, 101, page=2), data,
            "/x/web-interface/wbi/search/type",
            dict(keyword=keyword, order="pubdate", search_type="video", page="2", page_size="30",
                 pubtime_begin_s="100", pubtime_end_s="100"),
        )

    def test_empty_search_preserves_absent_result_field(self):
        data = dict(page=1, pagesize=30, numResults=0, numPages=0)
        self.send.return_value = reply({"code": 0, "data": data})
        self.assertEqual(self.bili.search_video("🎶" * 50, 100, 200), data)

    def test_uploader_preserves_sparse_pages_and_blank_keywords(self):
        data = dict(page=dict(num=3, size=30, total=72), archives=[{"aid": 44}], extra=True)
        self.check_bili(
            lambda: self.bili.uploader_archives("44", 3), data, "/x/series/recArchivesByKeywords",
            dict(mid="44", ps="30", pn="3", keywords="", orderby="senddate"),
        )
        for total in (0, 60):
            empty = dict(page=dict(num=1, size=30, total=total), archives=[])
            self.send.return_value = reply({"code": 0, "data": empty})
            self.assertEqual(self.bili.uploader_archives(44), empty)

    def test_view_and_tags_preserve_native_fields(self):
        data = {"aid": 9007199254740993, "owner": {"mid": 11}, "pages": [{"title": "Example"}]}
        query = {"aid": "9007199254740993"}
        self.check_bili(lambda: self.bili.video_view(query["aid"]), data, "/x/web-interface/view", query)
        for tags in ([], [{"tag_name": "Example", "position": 1}, {"extra": True}]):
            self.check_bili(lambda: self.bili.video_tags(data["aid"]), tags, "/x/tag/archive/tags", query)

    def test_evocalrank_uses_its_own_host_and_preserves_unknown_sections(self):
        data = {"ranknum": 12, "main_rank": [{"avid": "av5"}], "custom": {"flag": True}}
        self.send.return_value = reply(data)
        self.assertEqual(self.evrank.get_rank(12), data)
        self.send.assert_called_once()
        self.assertEqual(self.send.call_args.args[0], "https://www.evocalrank.com/data/rank_data/12.json")

    def test_invalid_inputs_do_not_send(self):
        calls = [
            (self.bili.search_video, ("", 1, 2)),
            (self.bili.search_video, ("  ", 1, 2)),
            (self.bili.search_video, (" Example", 1, 2)),
            (self.bili.search_video, ("Example\ufeff", 1, 2)),
            (self.bili.search_video, ("🎶" * 51, 1, 2)),
            (self.bili.search_video, ("Example", 0, 2)),
            (self.bili.search_video, ("Example", True, 2)),
            (self.bili.search_video, ("Example", 4, 4)),
            (self.bili.search_video, ("Example", 5, 4)),
            (self.bili.search_video, ("Example", 1, 2, False)),
            (self.bili.uploader_archives, (1, 0)),
            (self.bili.uploader_archives, ("3&pn=5",)),
            (self.bili.video_view, (True,)),
            (self.bili.video_tags, (0,)),
            (self.evrank.get_rank, ("../5",)),
            (self.evrank.get_rank, (False,)),
        ]
        for method, args in calls:
            with self.subTest(method=method.__name__, args=args), self.assertRaises(ValueError):
                method(*args)
        self.send.assert_not_called()

    def test_invalid_shapes_and_mismatched_ids_fail_explicitly(self):
        search = dict(page=1, pagesize=30, numResults=1, numPages=1)
        archive = dict(num=1, size=30, total=1)
        cases = [
            (self.bili.search_video, ("Example", 1, 2), [
                [], search, dict(search, result=None), dict(search, result=[]), dict(search, page=2, result=[]),
                dict(search, pagesize=False, result=[]), dict(search, numPages=-1, result=[]),
            ]),
            (self.bili.uploader_archives, (1,), [
                {}, {"page": 1}, dict(page=archive), dict(page=archive, archives={}),
                dict(page=archive, archives=None),
                dict(page=dict(archive, num=2), archives=[]), dict(page=dict(archive, total=-1), archives=[]),
            ]),
            (self.bili.video_view, (1,), [[], {}, {"aid": True}, {"aid": 2}]),
            (self.bili.video_tags, (1,), [{}, "invalid"]),
            (self.evrank.get_rank, (1,), [[], {}, {"ranknum": True}, {"ranknum": 2}]),
        ]
        for method, args, bad_payloads in cases:
            for data in bad_payloads:
                with self.subTest(method=method.__name__, data=data):
                    payload = data if method == self.evrank.get_rank else {"code": 0, "data": data}
                    self.send.return_value = reply(payload)
                    with self.assertRaises(ApiError) as caught:
                        method(*args)
                    self.assertEqual(caught.exception.reason, "invalid_response")
