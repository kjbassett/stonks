import time
from typing import Optional

import pandas as pd

from src.data_access.base_dao import BaseDAO
from src.data_access.db.async_database import AsyncDatabase

# Model.init2 also runs this, because its own migration adds a foreign key into
# this table and the DAO loader has no ordering guarantee between the two files.
CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS TrainingRun (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    run_name     TEXT    NOT NULL,
    version      TEXT    NOT NULL,
    started_at   INTEGER NOT NULL,
    finished_at  INTEGER,
    pop_size     INTEGER,
    generations  INTEGER,
    notes        TEXT,
    UNIQUE(run_name, version)
)
"""


class TrainingRun(BaseDAO):
    """DAO for one genetic-algorithm run.

    A run produces a whole population per generation, all sharing one name and
    one version, so anything describing the run rather than an organism belongs
    here -- notes above all, which used to sit on every Model row and say the
    same thing on each of them.

    Model rows point back here via training_run_id, which is what makes a
    population recoverable now that only the winning organism's folder survives
    on disk.
    """

    def __init__(self, db: AsyncDatabase) -> None:
        super().__init__(db, "TrainingRun")

    async def init2(self) -> None:
        """Create the TrainingRun table if it is absent."""
        await self.db.execute_query(CREATE_TABLE, query_type="INSERT")
        await super().init2()

    async def start(
        self,
        run_name: str,
        version: str,
        pop_size: Optional[int] = None,
        generations: Optional[int] = None,
        notes: Optional[str] = None,
        started_at: Optional[int] = None,
    ) -> int:
        """Record a run.

        Written once the tuner has finished, not before it starts: the version
        string is stamped by ModelTuner when run() begins and there is no way to
        read it earlier. A run killed partway therefore leaves no row at all --
        its organisms live only in the folders on disk. finished_at is set
        separately by finish(), so a row with NULL there means the caller
        crashed between recording the population and stamping completion.

        Args:
            run_name: The organism name every organism in the run shares.
            version: The run's version string (ezmt stamps a timestamp).
            pop_size: Organisms per generation.
            generations: Generations requested.
            notes: Free-text note describing what the run is testing.
            started_at: Unix seconds; defaults to now.

        Returns:
            The row's id.
        """
        row = {
            "run_name": run_name,
            "version": version,
            "started_at": int(time.time()) if started_at is None else int(started_at),
            "pop_size": pop_size,
            "generations": generations,
            "notes": notes,
        }
        await self.insert(row, on_conflict=None)
        return await self.get_id(run_name, version)

    async def finish(self, run_id: int, finished_at: Optional[int] = None) -> None:
        """Stamp a run as complete.

        Args:
            run_id: The run's id.
            finished_at: Unix seconds; defaults to now.
        """
        await self.db.execute_query(
            "UPDATE TrainingRun SET finished_at = ? WHERE id = ?",
            (int(time.time()) if finished_at is None else int(finished_at), run_id),
            query_type="UPDATE",
        )

    async def get_id(self, run_name: str, version: str) -> Optional[int]:
        """Look up a run's id.

        Args:
            run_name: The run's organism name.
            version: Exact version string, or "latest" for the most recent run
                under that name.

        Returns:
            The row's id, or None if there is no such run.
        """
        if version == "latest":
            # id DESC breaks ties when two runs start within the same second --
            # AUTOINCREMENT makes it a reliable insertion order where
            # started_at alone is not.
            query = """
                SELECT id FROM TrainingRun WHERE run_name = ?
                ORDER BY started_at DESC, id DESC LIMIT 1
            """
            params = (run_name,)
        else:
            query = "SELECT id FROM TrainingRun WHERE run_name = ? AND version = ?"
            params = (run_name, version)
        result = await self.db.execute_query(query, params, return_type="DataFrame")
        return int(result.iloc[0]["id"]) if not result.empty else None

    async def get_history(self, run_name: str) -> pd.DataFrame:
        """Every run logged under run_name, oldest first.

        Args:
            run_name: The run's organism name.

        Returns:
            DataFrame of TrainingRun rows.
        """
        return await self.db.execute_query(
            "SELECT * FROM TrainingRun WHERE run_name = ? ORDER BY started_at",
            (run_name,),
            return_type="DataFrame",
        )
