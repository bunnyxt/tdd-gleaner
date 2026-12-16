"""Copy recorded decisions into the message table, in order."""

from .context import Context


EMITTER_LOCK = 0x676C65616E6572  # "gleaner"


def emit_some(conn, ctx: Context, limit: int = 1000) -> int:
    """Write queued decisions to the message table, in decision order."""
    with conn.transaction():
        rows = conn.execute(
            "SELECT d.id, d.aid, d.action FROM emission_queue q JOIN decision d ON d.id = q.decision_id"
            " ORDER BY q.decision_id LIMIT %s FOR UPDATE OF q SKIP LOCKED", (limit,)).fetchall()
        if not rows:
            return 0
        ids = [r[0] for r in rows]
        # No RETURNING: the checker may only insert into the message table. A message
        # is found from its decision through the message table's decision_id.
        conn.execute(
            f"INSERT INTO {ctx.config.message_table} (aid, action, decision_id)"
            " SELECT a, b, c FROM unnest(%s::bigint[], %s::text[], %s::bigint[]) WITH ORDINALITY AS t(a, b, c, n)"
            " ORDER BY n", ([r[1] for r in rows], [r[2] for r in rows], ids))
        conn.execute("INSERT INTO emission (decision_id) SELECT unnest(%s::bigint[])", (ids,))
        conn.execute("DELETE FROM emission_queue WHERE decision_id = ANY(%s)", (ids,))
        return len(rows)
