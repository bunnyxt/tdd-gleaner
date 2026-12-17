"""Shared Checker configuration and simulated upstreams."""

import json
from pathlib import Path

from gleaner.lab.providers import HttpResult
from gleaner.service import ApiError


try:
    import psycopg  # noqa: F401  (the checker extra)
    HAVE_PSYCOPG = True
except ImportError:
    HAVE_PSYCOPG = False

QUESTIONS = {"questions": {"uses_voicebank": "Q1?", "is_vocal_work": "Q2?"}}


def api_error(endpoint, outcome, http_status=200, api_code=None):
    return ApiError({"call_id": "x", "endpoint": endpoint, "attempt": 1, "outcome": outcome,
                     "http_status": http_status, "api_code": api_code})


class FakeService:
    """Stands in for BilibiliService. ``videos`` maps aid to title or an ApiError."""

    def __init__(self, videos, log, tags=None):
        self.videos, self.log, self.calls = videos, log, 0
        self.tags = {} if tags is None else tags  # aid -> ApiError raised by video_tags

    def _attempt(self, endpoint):
        self.calls += 1
        self.log({"worker_id": "fake", "endpoint": endpoint}, b"")

    def video_view(self, aid):
        self._attempt("video_view")
        value = self.videos[aid]
        if isinstance(value, ApiError):
            raise value
        return {"aid": aid, "title": value, "desc": "d"}

    def video_tags(self, aid):
        self._attempt("video_tags")
        if aid in self.tags:
            raise self.tags[aid]
        return [{"tag_name": "t"}]


def model_transport(probabilities):
    """Answers with probabilities chosen by the title inside the input."""

    def transport(url, headers, body, timeout):
        request = json.loads(body)
        title = json.loads(request["state"])["title"]
        voice, work = probabilities[title]
        data = {"model": "jev-test", "usage": {"input_tokens": 100},
                "answers": {"uses_voicebank": {"type": "noul", "noul": voice},
                            "is_vocal_work": {"type": "noul", "noul": work}}}
        return HttpResult(200, json.dumps(data).encode(), {})

    return transport


def checker_spec():
    from gleaner.checker.config import CheckerSpec
    return CheckerSpec("test", "jev", "jev-1.14.0", QUESTIONS["questions"], "x", 5.0, 3)


def write_config(directory, **overrides):
    directory = Path(directory)
    (directory / "questions.json").write_text(json.dumps(QUESTIONS))
    (directory / "bilibili.json").write_text(json.dumps({"workers": [{"id": "w", "url": "https://w.invalid"}]}))
    data = {"bilibili": "bilibili.json",
            "checker": {"name": "jev-1.14.0/test", "model": "jev-1.14.0", "questions": "questions.json"},
            "policies": {"new": {"name": "include-new-0.25", "type": "include", "uses_voicebank": 0.25, "is_vocal_work": 0.25},
                         "stock": {"name": "stock-stop-s1", "type": "stop", "uses_voicebank": 0.10, "is_vocal_work": 0.05}},
            "workers": {"threads": 1, "max_tries": 2, "retry_delay_seconds": 0}}
    data.update(overrides)
    (directory / "checker.json").write_text(json.dumps(data))
    return directory / "checker.json"
