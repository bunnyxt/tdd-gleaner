"""Database operations for the checker service.

Split by role: ``context`` (reference rows), ``intake`` (requests),
``queue`` (jobs and decisions), ``emit`` (messages) and ``views`` (reads).
Callers use the names re-exported here.

Every function takes a psycopg connection whose ``search_path`` starts with
the checker schema. Table names outside that schema (the message table, the
video table) come from the validated configuration and are qualified.

Lock order, to avoid deadlocks: ``video_state`` rows (ascending aid), then
``job`` rows.
"""

from .context import MAX_ITEMS, Conflict, Context, RequestError, ensure_reference
from .emit import EMITTER_LOCK, emit_some
from .intake import normalize_request, submit
from .queue import Claim, claim, complete, release, release_unfinished, renew
from .views import request_view, stats, status, video_view

__all__ = [
    "EMITTER_LOCK", "MAX_ITEMS", "Claim", "Conflict", "Context", "RequestError",
    "claim", "complete", "emit_some", "ensure_reference", "normalize_request",
    "release", "release_unfinished", "renew", "request_view", "stats", "status", "submit", "video_view",
]
