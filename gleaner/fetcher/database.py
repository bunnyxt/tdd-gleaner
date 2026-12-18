"""Connections and stable instance identities for PostgreSQL discovery."""

import os
import re
from contextlib import contextmanager

from ..util import sha256_bytes


@contextmanager
def connect():
    """Use a short transaction scoped to the configured Fetcher schema."""
    dsn = os.environ.get("GLEANER_FETCHER_DSN")
    if not dsn:
        raise ValueError("set GLEANER_FETCHER_DSN to the Fetcher database connection string")
    schema = os.environ.get("GLEANER_FETCHER_SCHEMA", "tdd_gleaner_fetcher")
    if not re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", schema):
        raise ValueError("invalid GLEANER_FETCHER_SCHEMA")
    import psycopg
    from psycopg.rows import dict_row

    with psycopg.connect(dsn, row_factory=dict_row, connect_timeout=10,
                         options=f"-c search_path={schema} -c lock_timeout=3s -c statement_timeout=60s") as db:
        yield db


def _identity(instance):
    if instance.template == "recent-keyword":
        return instance.params["keyword"]
    if instance.template == "recent-uploader":
        return str(int(instance.params["mid"]))
    return instance.template


def bind_instances(db, instances):
    """Keep each ID bound even when its file is moved or its schedule changes."""
    entries = {i.instance_id: (i.template, _identity(i)) for i in instances}
    if not entries:
        return
    db.execute(
        """INSERT INTO instance (instance_id, template, source_key)
           SELECT * FROM unnest(%s::text[], %s::text[], %s::text[]) ORDER BY 1
           ON CONFLICT (instance_id) DO NOTHING""",
        (list(entries), [t for t, _ in entries.values()], [k for _, k in entries.values()]))
    for row in db.execute("SELECT instance_id, template, source_key FROM instance WHERE instance_id = ANY(%s)",
                          (list(entries),)):
        name = row["instance_id"]
        if entries[name] != (row["template"], row["source_key"]):
            raise ValueError(f"{name} already bound to a different template or source")


def bind_instance(db, instance):
    bind_instances(db, [instance])


def bind_runtime(db, root, url, *, initialize=True):
    """Bind one schema to one local lock directory and an optional Checker origin."""
    root_hash = sha256_bytes(os.fsencode(root.resolve()))
    origin = sha256_bytes(url.encode()) if url else None
    if initialize:
        db.execute("""
            INSERT INTO delivery_target (root_sha256, origin_sha256) VALUES (%s, %s)
            ON CONFLICT (singleton) DO NOTHING
        """, (root_hash, origin))
        if origin:
            db.execute("""UPDATE delivery_target SET origin_sha256=%s
                          WHERE root_sha256=%s AND origin_sha256 IS NULL""", (origin, root_hash))
    target = db.execute("SELECT root_sha256, origin_sha256 FROM delivery_target").fetchone()
    if target is None:
        return
    if target["root_sha256"] != root_hash:
        raise ValueError("use the original Fetcher root or a separate Fetcher schema")
    if (initialize or target["origin_sha256"] is not None) and target["origin_sha256"] != origin:
        raise ValueError("set the original GLEANER_CHECKER_URL or use a separate Fetcher schema")
