"""Isolated Fetcher schemas in the same disposable cluster used for Checker tests."""

import os
import unittest
import uuid
from importlib.util import find_spec
from unittest.mock import patch

from gleaner.fetcher.database import connect
from tests import REPO_ROOT


def setup_database(case):
    dsn = os.environ.get("GLEANER_CHECKER_TEST_DSN")
    if not dsn or not find_spec("psycopg"):
        raise unittest.SkipTest("set GLEANER_CHECKER_TEST_DSN to a disposable PostgreSQL database")
    import psycopg
    from psycopg.rows import dict_row

    schema = "discovery_" + uuid.uuid4().hex
    admin = psycopg.connect(dsn, autocommit=True, row_factory=dict_row)
    case.addCleanup(admin.close)
    admin.execute(f"CREATE SCHEMA {schema}")
    case.addCleanup(admin.execute, f"DROP SCHEMA {schema} CASCADE")
    sql = (REPO_ROOT / "gleaner" / "fetcher" / "schema.sql").read_text("utf-8")
    path = "SET LOCAL search_path TO tdd_gleaner_fetcher;"
    assert sql.count(path) == 1
    admin.execute(sql.replace(path, f"SET LOCAL search_path TO {schema};"))
    admin.execute(f"SET search_path TO {schema}")
    env = patch.dict(os.environ, GLEANER_FETCHER_DSN=dsn, GLEANER_FETCHER_SCHEMA=schema,
                     GLEANER_CHECKER_URL="")
    env.start()
    case.addCleanup(env.stop)
    return admin


def candidate_rows(run_id, *, queued=False):
    """Read stored observations in discovery order using the request metadata format."""
    with connect() as db:
        rows = db.execute(
            """SELECT c.aid, c.origins, h.instance_id, i.template
               FROM candidate c JOIN schedule_history h USING (run_id)
               JOIN instance i USING (instance_id)
               WHERE c.run_id = %s AND (NOT %s OR c.locally_queued)
               ORDER BY (origins->0->>'request')::integer, (origins->0->>'position')::integer, aid""",
            (run_id, queued)).fetchall()
    items = []
    for row in rows:
        meta = dict(instance_id=row["instance_id"], template=row["template"], run_id=run_id,
                    origins=row["origins"])
        if row["template"] == "recent-uploader":
            meta["mid"] = row["origins"][0]["mid"]
        item = dict(aid=row["aid"], metadata=meta)
        if row["template"] == "evocalrank":
            item["force_include"] = True
        items.append(item)
    return items
