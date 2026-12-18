"""Synthetic listings and run reservations for template tests."""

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


def reserve_run(db, instance_id, source_key):
    """Create a fresh manual run for an isolated template export."""
    db.execute("""
        INSERT INTO instance (instance_id, template, source_key) VALUES (%s, %s, %s)
        ON CONFLICT (instance_id) DO NOTHING
    """, (instance_id, instance_id.split("_")[0], source_key))
    row = db.execute("""
        INSERT INTO schedule_history (instance_id, run_id, started_at, status)
        VALUES (%s, gen_random_uuid(), now(), 'running') RETURNING run_id
    """, (instance_id,)).fetchone()
    return row["run_id"].hex
