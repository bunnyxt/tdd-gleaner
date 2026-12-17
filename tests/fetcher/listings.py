"""Page fixtures with publication times relative to a fixed window end."""

import json


END = 1700000000
PARAMS = {"keyword": "Example song", "lookback_hours": [24, 12, 1]}


def page(*rows, total=None, number=1, size=3):
    items = [dict(aid=aid, pubdate=END - age) for aid, age in rows]
    count = len(items) if total is None else total
    data = dict(page=number, pagesize=size, numResults=count, numPages=(count + size - 1) // size, result=items)
    return 200, json.dumps(dict(code=0, data=data)).encode()


def archive(*items, page=1, total=None):
    meta = dict(num=page, size=2, total=len(items) if total is None else total)
    return 200, json.dumps(dict(code=0, data=dict(page=meta, archives=items))).encode()


def post(aid, age=10):
    return dict(aid=aid, pubdate=END - age)
