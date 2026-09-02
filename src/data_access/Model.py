import json
import logging
import time
from typing import Optional

import pandas as pd

from src.data_access.base_dao import BaseDAO
from src.data_access.db.async_database import AsyncDatabase
from src.data_access.TrainingRun import CREATE_TABLE as _CREATE_TRAINING_RUN

_log = logging.getLogger("data_access.Model")

# A run writes one row per organism per generation, all sharing one name and one
# version, so the old UNIQUE(organism_name, organism_version) would reject every
# organism after the first. Position within the run completes the key. Rows
# migrated from before the run history existed keep NULL for both and stay
# unique on the original pair.
_CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS Model (
    id                   INTEGER PRIMARY KEY AUTOINCREMENT,
    training_run_id      INTEGER REFERENCES TrainingRun(id),
    organism_name        TEXT NOT NULL,
    organism_version     TEXT NOT NULL,
    generation           INTEGER,
    organism_index       INTEGER,
    is_winner            INTEGER NOT NULL DEFAULT 0,
    created_at           INTEGER NOT NULL,
    score                REAL,
    fitness              REAL,
    parameters           TEXT,
    dna_summary          TEXT,
    data_quality_metrics TEXT,
    model_performance    TEXT,
    UNIQUE(organism_name, organism_version, generation, organism_index)
)
"""

# The rebuild. SQLite cannot add a foreign key to an existing table, and it
# cannot drop the old UNIQUE constraint either, so the table is recreated and
# copied. Written as separate statements because execute_query commits each one.
_MIGRATION_STAGING = "Model_migrating"

_CREATE_STAGING = _CREATE_TABLE.replace(
    "CREATE TABLE IF NOT EXISTS Model", f"CREATE TABLE {_MIGRATION_STAGING}"
)

# One run per legacy row: every row the old code wrote was a run's winner, and
# (organism_name, organism_version) was unique, so each is exactly one run.
# finished_at takes created_at because the row was written when the run ended.
# OR IGNORE rather than ON CONFLICT DO NOTHING: SQLite will not parse a bare
# DO NOTHING after a SELECT, because it cannot tell the conflict target from the
# select's own clauses.
_MIGRATE_RUNS = """
INSERT OR IGNORE INTO TrainingRun (run_name, version, started_at, finished_at, notes)
SELECT organism_name, organism_version, created_at, created_at, notes FROM Model
"""

_MIGRATE_MODELS = f"""
INSERT INTO {_MIGRATION_STAGING} (
    id, training_run_id, organism_name, organism_version,
    generation, organism_index, is_winner, created_at, score, fitness,
    parameters, dna_summary, data_quality_metrics, model_performance
)
SELECT
    m.id, tr.id, m.organism_name, m.organism_version,
    NULL, NULL, 1, m.created_at, m.score, m.fitness,
    m.parameters, m.dna_summary, m.data_quality_metrics, m.model_performance
FROM Model m
JOIN TrainingRun tr
  ON tr.run_name = m.organism_name AND tr.version = m.organism_version
"""


class Model(BaseDAO):
    """DAO for the per-organism training log.

    One row per organism per generation of a training run, linked to its run via
    training_run_id and flagged with is_winner on the one the run selected.
    Prediction rows link here via model_id rather than duplicating those strings.

    Anything describing the run rather than the organism -- notes above all --
    lives on TrainingRun, where it is said once instead of once per organism.
    """

    def __init__(self, db: AsyncDatabase) -> None:
        super().__init__(db, "Model")

    async def init2(self) -> None:
        """Create the Model table, migrating an older schema onto it first."""
        # TrainingRun's own DAO also creates this. Doing it here too because the
        # migration below writes into it and the DAO loader gives no ordering
        # guarantee between the two files.
        await self.db.execute_query(_CREATE_TRAINING_RUN, query_type="INSERT")
        if await self.table_exists():
            columns = await self.db.execute_query("PRAGMA table_info(Model)", query_type="SELECT")
            column_names = {row[1] for row in columns}
            if "organism_name" not in column_names:
                await self.db.execute_query("DROP TABLE Model", query_type="DELETE")
            elif "model_performance" not in column_names:
                # Additive: preserves existing rows, just adds the new column.
                await self.db.execute_query(
                    "ALTER TABLE Model ADD COLUMN model_performance TEXT", query_type="INSERT"
                )
            if "training_run_id" not in column_names:
                await self.migrate_to_training_runs()
        await self.db.execute_query(_CREATE_TABLE, query_type="INSERT")
        await super().init2()

    async def migrate_to_training_runs(self) -> None:
        """Rebuild Model around TrainingRun, keeping every existing row.

        Every row predating this is a run's winner -- one row per run is all the
        old code ever wrote -- so each becomes a TrainingRun carrying its notes,
        and its Model row points back at it with is_winner set.

        The copy is verified before the original is dropped. execute_query
        commits each statement, so the rebuild is not one transaction; the row
        count is what stands between a failed copy and losing the table.

        Raises:
            RuntimeError: If the copy did not reproduce every row.
        """
        _log.info("Migrating Model onto TrainingRun")
        await self.db.execute_query(
            f"DROP TABLE IF EXISTS {_MIGRATION_STAGING}", query_type="DELETE"
        )
        await self.db.execute_query(_CREATE_STAGING, query_type="INSERT")
        await self.db.execute_query(_MIGRATE_RUNS, query_type="INSERT")
        await self.db.execute_query(_MIGRATE_MODELS, query_type="INSERT")

        before = await self.db.execute_query("SELECT COUNT(*) FROM Model")
        after = await self.db.execute_query(f"SELECT COUNT(*) FROM {_MIGRATION_STAGING}")
        if before[0][0] != after[0][0]:
            raise RuntimeError(
                f"Model migration would lose rows: {before[0][0]} before, "
                f"{after[0][0]} copied. Leaving both tables in place."
            )

        await self.db.execute_query("DROP TABLE Model", query_type="DELETE")
        await self.db.execute_query(
            f"ALTER TABLE {_MIGRATION_STAGING} RENAME TO Model", query_type="INSERT"
        )
        _log.info("Migrated %s Model rows onto TrainingRun", after[0][0])

    async def log_version(
        self,
        organism_name: str,
        organism_version: str,
        score: Optional[float],
        fitness: Optional[float],
        parameters: Optional[dict],
        dna_summary: Optional[str],
        data_quality_metrics: Optional[dict] = None,
        model_performance: Optional[dict] = None,
        training_run_id: Optional[int] = None,
        generation: Optional[int] = None,
        organism_index: Optional[int] = None,
        is_winner: bool = False,
    ) -> int:
        """Insert one organism's row.

        Args:
            organism_name: Organism name.
            organism_version: Organism version string (never "latest" here — the
                actual resolved version).
            score: Raw score, or None if not computed on this code path.
            fitness: Population-relative fitness, or None if not applicable.
            parameters: organism.parameters at save time.
            dna_summary: dna2str(organism.dna) snapshot.
            data_quality_metrics: data quality checks about the *input data*
                (feature ranges, outliers, loss spikes) — not model performance.
            model_performance: how well the trained *model* performs
                (classification_metrics, final_mse, warmup_mse, final_nll).
            training_run_id: The TrainingRun this organism belongs to.
            generation: 1-based generation, or None outside a tuner run.
            organism_index: Position in that generation's population.
            is_winner: True for the organism the run selected. Everything that
                reads "the model" for a name filters on this.

        Returns:
            The new row's id.
        """
        row = {
            "training_run_id": training_run_id,
            "organism_name": organism_name,
            "organism_version": organism_version,
            "generation": generation,
            "organism_index": organism_index,
            "is_winner": int(is_winner),
            "created_at": int(time.time()),
            "score": score,
            "fitness": fitness,
            "parameters": json.dumps(parameters) if parameters else None,
            "dna_summary": dna_summary,
            "data_quality_metrics": json.dumps(data_quality_metrics) if data_quality_metrics else None,
            "model_performance": json.dumps(model_performance) if model_performance else None,
        }
        await self.insert(row, on_conflict=None)
        result = await self.db.execute_query(
            """
            SELECT id FROM Model
            WHERE organism_name = ? AND organism_version = ?
              AND generation IS ? AND organism_index IS ?
            """,
            (organism_name, organism_version, generation, organism_index),
            return_type="DataFrame",
        )
        return int(result.iloc[0]["id"])

    async def get_id(self, organism_name: str, organism_version: str) -> Optional[int]:
        """Look up a winning organism's Model row id.

        Only winners, because a run now writes a row per organism per
        generation: without the filter this would return whichever organism
        happened to be written last, which is a loser in every population of
        more than one.

        Args:
            organism_name: Organism name.
            organism_version: Exact version string, or "latest" to resolve the
                most recently created winner for organism_name.

        Returns:
            The row's id, or None if not found.
        """
        if organism_version == "latest":
            # id DESC breaks ties when two versions are logged within the same
            # created_at second — id is AUTOINCREMENT, so it's a reliable
            # insertion-order tiebreaker where created_at alone isn't.
            query = """
                SELECT id FROM Model WHERE organism_name = ? AND is_winner = 1
                ORDER BY created_at DESC, id DESC LIMIT 1
            """
            params = (organism_name,)
        else:
            query = """
                SELECT id FROM Model
                WHERE organism_name = ? AND organism_version = ? AND is_winner = 1
            """
            params = (organism_name, organism_version)
        result = await self.db.execute_query(query, params, return_type="DataFrame")
        return int(result.iloc[0]["id"]) if not result.empty else None

    async def get_history(self, organism_name: str) -> pd.DataFrame:
        """Return the winning organism of each run for organism_name, oldest first.

        Winners only: this answers "how has this model changed over time", and a
        whole population per generation would bury that. Use get_population for
        one run's organisms.

        Args:
            organism_name: Organism name.

        Returns:
            DataFrame of Model rows.
        """
        return await self.db.execute_query(
            """
            SELECT * FROM Model WHERE organism_name = ? AND is_winner = 1
            ORDER BY created_at
            """,
            (organism_name,),
            return_type="DataFrame",
        )

    async def get_population(self, training_run_id: int) -> pd.DataFrame:
        """Every organism of every generation of one run.

        This is the record the on-disk folders used to be. Losing organisms are
        pruned from disk once a run finishes, so their scores survive only here.

        Args:
            training_run_id: The run's id.

        Returns:
            DataFrame of Model rows, in generation and population order.
        """
        return await self.db.execute_query(
            """
            SELECT * FROM Model WHERE training_run_id = ?
            ORDER BY generation, organism_index
            """,
            (training_run_id,),
            return_type="DataFrame",
        )
