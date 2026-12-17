"""Synthetic search, upload and ranking responses for fixed publication times."""

import json


def reply(data):
    return 200, json.dumps(data).encode()


def search(page, total, *items):
    rows = [dict(aid=aid, pubdate=date) for aid, date in items]
    return reply(dict(code=0, data=dict(page=page, pagesize=2, numResults=total, result=rows)))


def archive(page, total, *items):
    rows = [dict(aid=aid, pubdate=date) for aid, date in items]
    meta = dict(num=page, size=2, total=total)
    return reply(dict(code=0, data=dict(page=meta, archives=rows)))


def ranking(issue, legacy=False, **updates):
    data = dict(ranknum=issue, version=1.0 if legacy else "1.2",
                pubdate=["example"] if legacy else "example",
                main_rank=[dict(avid="av9007199254740993", rank="A", pubdate="original")],
                second_rank=[], pick_up=[], ed=[], op=[], thanks_list=[dict(avid="av2")])
    data["Vocaloid_pick_up" if legacy else "oth_pickup"] = [dict(avid="av10")]
    data.update(updates)
    return data
