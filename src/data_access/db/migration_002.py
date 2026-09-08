"""One-time migration: hand the Model and TrainingRun tables to ezmt.

ezmt owns training history now, under its own table prefix. A rename is enough:
SQLite 3.25+ rewrites REFERENCES clauses in other tables, so Prediction keeps
pointing at the renamed table and its foreign key stays enforced.

Run directly:  python src/data_access/db/migration_002.py
"""

import json
import sqlite3
from pathlib import Path
from typing import Dict

from ezmt.storage import MODEL_TABLE, RUN_TABLE

_PROJECT_ROOT = Path(__file__).resolve().parents[3]
_CONFIG_PATH = _PROJECT_ROOT / "config.json"

RENAMES: Dict[str, str] = {"Model": MODEL_TABLE, "TrainingRun": RUN_TABLE}


def _db_path() -> str:
    """Return the absolute database path from config.json."""
    config = json.loads(_CONFIG_PATH.read_text())
    return str(Path(config["db_folder"]) / config["db_name"])


def _table_exists(connection: sqlite3.Connection, table: str) -> bool:
    """Return True if the table is present."""
    return bool(connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
    ).fetchone())


def rename_training_tables(connection: sqlite3.Connection) -> None:
    """Rename each legacy table to its prefixed name, once.

    Args:
        connection: Open connection to the database.
    """
    for old, new in RENAMES.items():
        if _table_exists(connection, new):
            print(f"  {new} already present - skipping")
            continue
        if not _table_exists(connection, old):
            print(f"  {old} absent - nothing to rename")
            continue
        rows = connection.execute(f"SELECT COUNT(*) FROM {old}").fetchone()[0]
        connection.execute(f"ALTER TABLE {old} RENAME TO {new}")
        print(f"  {old} -> {new} ({rows} rows)")


def main() -> None:
    """Run the migration against the configured database."""
    connection = sqlite3.connect(_db_path())
    try:
        with connection:
            rename_training_tables(connection)
        prediction = connection.execute(
            "SELECT sql FROM sqlite_master WHERE name='Prediction'").fetchone()
        if prediction and MODEL_TABLE in prediction[0]:
            print(f"  Prediction still references {MODEL_TABLE}")
    finally:
        connection.close()


if __name__ == "__main__":
    main()
