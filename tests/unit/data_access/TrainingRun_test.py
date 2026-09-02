"""The Model/TrainingRun split: a run's population, and the migration onto it.

A run writes one Model row per organism per generation, all sharing one name and
one version. Everything here exists because that broke assumptions the old
one-row-per-run schema could take for granted.
"""

import os
import tempfile
import unittest

from src.data_access.db.async_database import AsyncDatabase
from src.data_access.Model import Model
from src.data_access.TrainingRun import TrainingRun

# The schema as it stood before runs were recorded: one row per run, notes on
# the row, a parameter diff against the previous row, and unique on the pair
# that a population now shares.
_LEGACY_MODEL = """
CREATE TABLE Model (
    id                   INTEGER PRIMARY KEY AUTOINCREMENT,
    organism_name        TEXT NOT NULL,
    organism_version     TEXT NOT NULL,
    created_at           INTEGER NOT NULL,
    score                REAL,
    fitness              REAL,
    parameters           TEXT,
    parameter_diff       TEXT,
    dna_summary          TEXT,
    data_quality_metrics TEXT,
    model_performance    TEXT,
    notes                TEXT,
    UNIQUE(organism_name, organism_version)
)
"""


class _TempDbTestCase(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db = AsyncDatabase(
            os.path.join(self._tmpdir.name, "test.db"), read_pool_size=1)
        self.runs = TrainingRun(self.db)
        self.models = Model(self.db)

    async def asyncTearDown(self):
        await self.db.close()
        self._tmpdir.cleanup()

    async def init_daos(self):
        await self.runs.init2()
        await self.models.init2()

    async def rows(self, query, params=()):
        return await self.db.execute_query(query, params, return_type="DataFrame")

    async def log_population(self, run_id, name="run", version="v1",
                             scores=(0.1, 0.2), winner=1, generation=1):
        """Write one generation of organisms, flagging one as the winner."""
        for index, score in enumerate(scores):
            await self.models.log_version(
                name, version, score=score, fitness=0.5, parameters={"i": index},
                dna_summary=f"dna{index}", training_run_id=run_id,
                generation=generation, organism_index=index,
                is_winner=(index == winner),
            )


class TestTrainingRun(_TempDbTestCase):

    async def asyncSetUp(self):
        await super().asyncSetUp()
        await self.init_daos()

    async def test_a_run_is_recorded_before_it_finishes(self):
        # Arrange - written up front so a run that is killed halfway still
        # leaves a record of what was attempted.
        run_id = await self.runs.start("run", "v1", pop_size=8, generations=2)
        # Act
        row = (await self.rows(
            "SELECT * FROM TrainingRun WHERE id = ?", (run_id,))).iloc[0]
        # Assert
        self.assertIsNone(row["finished_at"])
        self.assertEqual(row["pop_size"], 8)

    async def test_finishing_stamps_the_run(self):
        run_id = await self.runs.start("run", "v1")
        # Act
        await self.runs.finish(run_id, finished_at=1234)
        # Assert
        row = (await self.rows(
            "SELECT * FROM TrainingRun WHERE id = ?", (run_id,))).iloc[0]
        self.assertEqual(row["finished_at"], 1234)

    async def test_notes_live_here_rather_than_on_every_organism(self):
        # Arrange - the note describes the run. On Model it was repeated once
        # per row, and a population repeats it eight times a generation.
        run_id = await self.runs.start("run", "v1", notes="testing lag 2")
        await self.log_population(run_id)
        # Assert
        self.assertNotIn("notes", self.models.columns)
        row = (await self.rows(
            "SELECT notes FROM TrainingRun WHERE id = ?", (run_id,))).iloc[0]
        self.assertEqual(row["notes"], "testing lag 2")

    async def test_latest_resolves_the_most_recent_run(self):
        await self.runs.start("run", "v1", started_at=100)
        second = await self.runs.start("run", "v2", started_at=200)
        self.assertEqual(await self.runs.get_id("run", "latest"), second)

    async def test_an_unknown_run_has_no_id(self):
        self.assertIsNone(await self.runs.get_id("nope", "v1"))

    async def test_history_is_oldest_first(self):
        await self.runs.start("run", "v2", started_at=200)
        await self.runs.start("run", "v1", started_at=100)
        history = await self.runs.get_history("run")
        self.assertEqual(list(history["version"]), ["v1", "v2"])


class TestModelPerOrganism(_TempDbTestCase):

    async def asyncSetUp(self):
        await super().asyncSetUp()
        await self.init_daos()
        self.run_id = await self.runs.start("run", "v1")

    async def test_a_whole_population_fits_under_one_name_and_version(self):
        # Arrange - UNIQUE(organism_name, organism_version) would have rejected
        # every organism after the first.
        await self.log_population(self.run_id, scores=(0.1, 0.2, 0.3, 0.4))
        # Assert
        rows = await self.rows("SELECT * FROM Model")
        self.assertEqual(len(rows), 4)

    async def test_the_same_position_cannot_be_written_twice(self):
        # Arrange - generation and index complete the key; without them a
        # re-run would silently double the population.
        await self.log_population(self.run_id, scores=(0.1,), winner=0)
        # Act / Assert
        with self.assertRaises(Exception):
            await self.log_population(self.run_id, scores=(0.9,), winner=0)

    async def test_only_the_winner_answers_to_the_name(self):
        # Arrange - predict.py and rebalance.py both resolve a model by name.
        # Without the filter they would get whichever organism was written last,
        # which is a loser in every population of more than one.
        await self.log_population(self.run_id, scores=(0.1, 0.9, 0.2), winner=1)
        # Act
        model_id = await self.models.get_id("run", "latest")
        # Assert
        row = (await self.rows(
            "SELECT * FROM Model WHERE id = ?", (model_id,))).iloc[0]
        self.assertEqual(row["organism_index"], 1)

    async def test_an_exact_version_also_resolves_the_winner(self):
        await self.log_population(self.run_id, scores=(0.1, 0.9), winner=1)
        model_id = await self.models.get_id("run", "v1")
        row = (await self.rows(
            "SELECT * FROM Model WHERE id = ?", (model_id,))).iloc[0]
        self.assertEqual(row["is_winner"], 1)

    async def test_history_is_one_row_per_run_not_per_organism(self):
        # Arrange - the question it answers is how the model changed over time,
        # which a whole population per generation would bury.
        await self.log_population(self.run_id, scores=(0.1, 0.9, 0.2), winner=1)
        # Act
        history = await self.models.get_history("run")
        # Assert
        self.assertEqual(len(history), 1)

    async def test_the_population_survives_its_folders(self):
        # Arrange - the losing organisms' folders are pruned when a run ends.
        # These rows are all that is left of them.
        await self.log_population(self.run_id, scores=(0.1, 0.2), generation=1)
        await self.log_population(self.run_id, scores=(0.3, 0.4), generation=2,
                                  winner=0)
        # Act
        population = await self.models.get_population(self.run_id)
        # Assert
        self.assertEqual(len(population), 4)
        self.assertEqual(list(population["generation"]), [1, 1, 2, 2])
        self.assertEqual(list(population["organism_index"]), [0, 1, 0, 1])

    async def test_an_organism_outside_a_run_is_still_loggable(self):
        # Arrange - run_short_genetic_algorithm and the backfill both write a
        # single organism with no generation of its own.
        row_id = await self.models.log_version(
            "solo", "v9", score=0.5, fitness=None, parameters={"a": 1},
            dna_summary="dna", training_run_id=self.run_id, is_winner=True,
        )
        # Assert
        row = (await self.rows(
            "SELECT * FROM Model WHERE id = ?", (row_id,))).iloc[0]
        self.assertIsNone(row["generation"])
        self.assertEqual(row["is_winner"], 1)


class TestMigration(_TempDbTestCase):
    """The one destructive step, over runs that cost days of compute."""

    async def legacy_rows(self, rows):
        """Stand up the pre-migration schema and fill it."""
        await self.db.execute_query(_LEGACY_MODEL, query_type="INSERT")
        for name, version, created_at, notes in rows:
            await self.db.execute_query(
                """
                INSERT INTO Model
                    (organism_name, organism_version, created_at, score, notes)
                VALUES (?, ?, ?, ?, ?)
                """,
                (name, version, created_at, 0.5, notes),
                query_type="INSERT",
            )

    async def migrate(self, rows=(("run", "v1", 100, "first note"),
                                  ("run", "v2", 200, None),
                                  ("other", "v1", 300, "second note"))):
        await self.legacy_rows(rows)
        await self.init_daos()

    async def test_every_row_survives(self):
        # Arrange / Act
        await self.migrate()
        # Assert
        self.assertEqual(len(await self.rows("SELECT * FROM Model")), 3)

    async def test_every_note_lands_on_a_run(self):
        # Arrange - the notes are why this migrates rather than drops.
        await self.migrate()
        # Act
        notes = await self.rows(
            "SELECT notes FROM TrainingRun WHERE notes IS NOT NULL ORDER BY notes")
        # Assert
        self.assertEqual(list(notes["notes"]), ["first note", "second note"])

    async def test_every_row_points_at_its_own_run(self):
        # Arrange - each legacy row was one run's winner, and the pair it was
        # keyed on was unique, so each becomes exactly one run.
        await self.migrate()
        # Act
        rows = await self.rows("""
            SELECT m.organism_name, m.organism_version, t.run_name, t.version
            FROM Model m JOIN TrainingRun t ON t.id = m.training_run_id
        """)
        # Assert
        self.assertEqual(len(rows), 3)
        self.assertTrue((rows["organism_name"] == rows["run_name"]).all())
        self.assertTrue((rows["organism_version"] == rows["version"]).all())

    async def test_migrated_rows_are_all_winners(self):
        # Arrange - one row per run is all the old code ever wrote, and get_id
        # filters on the flag, so a migrated row without it would vanish.
        await self.migrate()
        # Assert
        rows = await self.rows("SELECT is_winner FROM Model")
        self.assertEqual(set(rows["is_winner"]), {1})
        self.assertIsNotNone(await self.models.get_id("run", "latest"))

    async def test_the_dropped_columns_are_gone(self):
        # Arrange - parameter_diff was computed against the previous row, which
        # stops meaning anything once a run writes sixteen of them.
        await self.migrate()
        # Assert
        self.assertNotIn("parameter_diff", self.models.columns)
        self.assertNotIn("notes", self.models.columns)

    async def test_running_it_twice_changes_nothing(self):
        # Arrange - init2 runs on every startup. A second pass that re-ran the
        # migration would duplicate every TrainingRun row.
        await self.migrate()
        before = await self.rows("SELECT * FROM TrainingRun")
        # Act
        await Model(self.db).init2()
        # Assert
        after = await self.rows("SELECT * FROM TrainingRun")
        self.assertEqual(len(before), len(after))

    async def test_an_empty_legacy_table_migrates_cleanly(self):
        # Arrange - nothing to copy is not the same as a failed copy.
        await self.migrate(rows=())
        # Assert
        self.assertIn("training_run_id", self.models.columns)
        self.assertEqual(len(await self.rows("SELECT * FROM Model")), 0)

    async def test_a_fresh_database_needs_no_migration(self):
        await self.init_daos()
        self.assertIn("training_run_id", self.models.columns)


if __name__ == "__main__":
    unittest.main()
