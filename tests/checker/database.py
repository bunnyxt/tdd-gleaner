"""One isolated pair of schemas per test on a disposable PostgreSQL cluster."""

import os
import tempfile
import unittest
import uuid
from unittest.mock import patch

from gleaner.checker.config import load
from gleaner.checker.pipeline import AttemptLog
from tests import REPO_ROOT
from tests.checker.fixtures import HAVE_PSYCOPG, FakeService, model_transport, write_config


TEST_DSN = os.environ.get("GLEANER_CHECKER_TEST_DSN")


def schema_sql(schema: str) -> str:
    """The checker DDL, with the schema name swapped for a test schema."""
    body = (REPO_ROOT / "gleaner" / "checker" / "schema.sql").read_text("utf-8")
    line = "SET LOCAL search_path TO tdd_gleaner;"
    assert body.count(line) == 1
    return body.replace(line, f"CREATE SCHEMA {schema};\nSET LOCAL search_path TO {schema};")


@unittest.skipUnless(TEST_DSN and HAVE_PSYCOPG, "set GLEANER_CHECKER_TEST_DSN to a disposable PostgreSQL database")
class DatabaseCase(unittest.TestCase):
    def setUp(self):
        import psycopg
        from gleaner.checker.runtime import Runtime

        suffix = uuid.uuid4().hex[:8]
        self.schema, self.fx = f"gl_{suffix}", f"fx_{suffix}"
        self.admin = psycopg.connect(TEST_DSN, autocommit=True)
        self.addCleanup(self.admin.close)
        self.admin.execute(schema_sql(self.schema))
        self.addCleanup(self.admin.execute, f"DROP SCHEMA IF EXISTS {self.schema} CASCADE")
        self.admin.execute(f"CREATE SCHEMA {self.fx}")
        self.addCleanup(self.admin.execute, f"DROP SCHEMA IF EXISTS {self.fx} CASCADE")
        self.admin.execute(
            f"CREATE TABLE {self.fx}.tdd_video_track_message (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,"
            " aid bigint NOT NULL, action text NOT NULL CHECK (action IN ('include', 'untrack')),"
            " created_at timestamptz NOT NULL DEFAULT now(), decision_id bigint)")
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        # Isolate the pool from a configured application DSN and identify its sessions.
        dsn = psycopg.conninfo.make_conninfo(TEST_DSN, application_name=self.schema)
        with patch.dict(os.environ, GLEANER_CHECKER_DSN=dsn):
            self.config = load(write_config(
                self.tmp.name, schema=self.schema, message_table=f"{self.fx}.tdd_video_track_message"))
        self.videos, self.probabilities = {}, {}
        self.runtime = Runtime(self.config, "test-key", emit=True, threads=1,
                               service_config={"workers": [{"id": "w", "url": "https://w.invalid"}]},
                               transport=lambda *a: model_transport(self.probabilities)(*a))
        self.addCleanup(self.runtime.pool.close)
        self.log = AttemptLog()
        self.service = FakeService(self.videos, self.log)

    def video(self, aid, voice, work, title=None):
        title = title or f"v{aid}"
        self.videos[aid] = title
        self.probabilities[title] = (voice, work)

    def submit(self, key, aids, **fields):
        from gleaner.checker import store
        body = {"request_key": key, "source": fields.pop("source", "test"),
                "items": [{"aid": a, "metadata": {"seen": key}} for a in aids], **fields}
        with self.runtime.pool.connection() as conn:
            return store.submit(conn, self.runtime.ctx, store.normalize_request(body))

    def drain(self):
        while self.runtime.work_once(self.service, self.log):
            pass

    def emit(self):
        from gleaner.checker import store
        with self.runtime.pool.connection() as conn:
            return store.emit_some(conn, self.runtime.ctx)

    def messages(self):
        return [tuple(r) for r in self.admin.execute(
            f"SELECT aid, action FROM {self.fx}.tdd_video_track_message ORDER BY id").fetchall()]

    def q(self, sql, *params):
        self.admin.execute(f"SET search_path TO {self.schema}")
        return self.admin.execute(sql, params).fetchall()
