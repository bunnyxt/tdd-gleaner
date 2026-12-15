"""Optional per-instance export history for templates that deduplicate by aid."""

import sqlite3


class ExportedAids:
    def initialize(self, db: sqlite3.Connection):
        db.execute("""CREATE TABLE IF NOT EXISTS recent_exports (
            aid TEXT PRIMARY KEY NOT NULL,
            run_id TEXT NOT NULL
        )""")

    def select_new(self, db: sqlite3.Connection, candidates: dict) -> dict:
        lookup = "SELECT 1 FROM recent_exports WHERE aid = ?"
        return {aid: origins for aid, origins in candidates.items()
                if db.execute(lookup, (aid,)).fetchone() is None}

    def on_exported(self, db: sqlite3.Connection, run_id: str, new: dict):
        """The runner controls the transaction and may replay a sealed file."""
        db.executemany(
            "INSERT INTO recent_exports (aid, run_id) VALUES (?, ?) ON CONFLICT(aid) DO NOTHING",
            ((aid, run_id) for aid in new),
        )
