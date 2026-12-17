"""Synthetic responses and deterministic time for Lab tests."""

import json

from gleaner.lab import bilibili


def view_body(aid, title="标题", desc="简介", **extra):
    data = {"aid": aid, "title": title, "desc": desc, **extra}
    return json.dumps({"code": 0, "message": "0", "ttl": 1, "data": data}, ensure_ascii=False).encode()


def tags_body(names):
    data = [{"tag_id": i, "tag_name": n} for i, n in enumerate(names)]
    return json.dumps({"code": 0, "message": "0", "ttl": 1, "data": data}, ensure_ascii=False).encode()


class ScriptedTransport:
    """Returns queued responses per (endpoint, aid); records every call."""

    def __init__(self):
        self.queue = {}
        self.calls = []

    def add(self, endpoint, aid, *responses):
        self.queue.setdefault((endpoint, aid), []).extend(responses)

    def __call__(self, endpoint, aid):
        self.calls.append((endpoint, aid))
        items = self.queue.get((endpoint, aid))
        if not items:
            return bilibili.Response(None, None, "no scripted response")
        return items.pop(0)


def ok(body):
    return bilibili.Response(200, body)


class Clock:
    def __init__(self):
        self.n = 0

    def __call__(self):
        self.n += 1
        return f"2026-01-01T00:00:{self.n:02d}.000Z" if self.n < 60 else f"2026-01-01T00:{self.n // 60:02d}:{self.n % 60:02d}.000Z"
