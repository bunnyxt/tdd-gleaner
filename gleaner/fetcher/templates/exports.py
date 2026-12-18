"""Optional per-instance export history for templates that deduplicate by aid."""


class ExportedAids:
    def initialize(self, db, instance_id: str):
        """Templates can override this hook to read state before fetching."""

    def export(self, db, instance_id: str, run_id: str, candidates: dict) -> dict:
        """Claim new aids in the same transaction as the run and its deliveries."""
        if not candidates:
            return {}
        # Acquire keys in a stable order, but build requests in discovery order.
        rows = db.execute("""
            INSERT INTO exported_aid (instance_id, aid, first_run_id)
            SELECT %s, aid, %s FROM unnest(%s::bigint[]) AS ids(aid) ORDER BY aid
            ON CONFLICT (instance_id, aid) DO NOTHING
            RETURNING aid
        """, (instance_id, run_id, [int(aid) for aid in candidates]))
        claimed = {str(row["aid"]) for row in rows}
        return {aid: origins for aid, origins in candidates.items() if aid in claimed}
