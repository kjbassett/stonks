"""Unit tests for src/prediction/genetic_algorithm.py."""

import os
import shutil
import tempfile
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

from ezmt.hyperparameters import ContinuousRange
from ezmt.model_tuner import ModelTuner
from ezmt.organism import copies_arguments, dna2str
from src.prediction.genetic_algorithm import (
    POPULATION_SIZE,
    create_model_space,
    run_genetic_algorithm,
    save_figure,
)

# The gene that first builds a model. Organisms share a single DNA prefix up to
# this point, so it is the boundary where the population branches.
MODEL_GENE_NAME = "create/load_model"

# State keys holding whole datasets or models. Pickling any of these into a
# subprocess copies them; sharing them by reference does not.
LARGE_STATE_KEYS = frozenset(
    {
        "structured_data",
        "train_data",
        "test_data",
        "train_dataset",
        "test_dataset",
        "validation_dataset",
        "embedding_lookup",
        "raw_price_data",
        "predictions",
        "validation_predictions",
        "model",
    }
)

# Minimum organisms for natural_selection's 50% survival rate to be meaningful.
MIN_VIABLE_POPULATION = 4


def _train_branch(gene: dict) -> dict:
    """Return a gene's training branch, whether nested under 'train' or inline."""
    if gene.get("train"):
        return gene["train"]
    return gene if "func" in gene else {}


def _copies_arguments(branch: dict) -> bool:
    """Return whether running this gene would copy its arguments.

    Delegates to ezmt rather than reimplementing run_gene's dispatch rule, so
    this stays correct if the library changes how genes are routed.
    """
    return copies_arguments(
        branch["func"], branch.get("run_in_parent_process", False), has_pool=True
    )


def _large_arguments(branch: dict) -> set:
    """Return the large state keys this gene receives as args or kwargs."""
    values = list(branch.get("args") or []) + list((branch.get("kwargs") or {}).values())
    return {v for v in values if isinstance(v, str) and v in LARGE_STATE_KEYS}


def _model_gene_index(model_space: list) -> int:
    for i, gene in enumerate(model_space):
        if gene["name"] == MODEL_GENE_NAME:
            return i
    raise AssertionError(f"{MODEL_GENE_NAME} gene not found in model space")


class TestOrganismBranchingMemory(unittest.TestCase):
    """Population size must not multiply dataset memory.

    ezmt caches per-gene results keyed on the DNA prefix, so organisms sharing a
    prefix share one computation and one state. experience_population then copies
    that state shallowly, meaning branches share the same DataFrame and Dataset
    objects by reference. That only holds while genes run in the parent process:
    a gene dispatched to the ProcessPoolExecutor has its arguments pickled, which
    gives every branch its own physical copy.
    """

    def test_genes_after_the_branch_point_never_pickle_large_objects(self):
        # Arrange
        model_space, _, _ = create_model_space(0, 0)
        branch_index = _model_gene_index(model_space)

        # Act
        offenders = {}
        for gene in model_space[branch_index:]:
            branch = _train_branch(gene)
            if not branch:
                continue
            large = _large_arguments(branch)
            if large and _copies_arguments(branch):
                offenders[gene["name"]] = sorted(large)

        # Assert
        self.assertEqual(
            offenders,
            {},
            "These genes run after organisms branch and would be pickled into a "
            "subprocess, copying their arguments once per organism. Mark them "
            "run_in_parent_process, or make them async so ezmt awaits them "
            "directly.",
        )

    def test_genes_that_do_pickle_all_run_before_the_branch_point(self):
        # Arrange - pooled genes are acceptable only where the population still
        # shares one DNA prefix, so the copy happens once rather than per organism.
        model_space, _, _ = create_model_space(0, 0)
        branch_index = _model_gene_index(model_space)

        # Act
        pooled_indices = [
            i
            for i, gene in enumerate(model_space)
            if (branch := _train_branch(gene))
            and _large_arguments(branch)
            and _copies_arguments(branch)
        ]

        # Assert
        self.assertTrue(all(i < branch_index for i in pooled_indices))


class TestPopulationBranching(unittest.TestCase):
    """Where the population forks decides how often the data pipeline runs.

    Built through a real ModelTuner rather than a hand-rolled stand-in, because
    the substitution of hyperparameters into the cache key happens inside ezmt
    and is exactly the part worth checking.
    """

    def _branch_counts(self) -> list:
        model_space, hyperparam_space, save_load_funcs = create_model_space(0, 0)
        tuner = ModelTuner(
            model_space,
            hyperparam_space,
            save_load_funcs,
            None,
            "target",
            generations=1,
            pop_size=POPULATION_SIZE,
            goal="max",
        )
        tuner.populate_init("branching_probe")
        return [
            len({dna2str(o.dna[: i + 1], o.parameters) for o in tuner.population})
            for i in range(len(tuner.model_space))
        ]

    def test_data_pipeline_runs_once_for_the_whole_population(self):
        # Arrange - genes before the model gene are the expensive shared ones.
        # They must render identically across organisms, which is why every
        # hyperparameter they consume is pinned to a single discrete value.
        model_space, _, _ = create_model_space(0, 0)
        branch_index = _model_gene_index(model_space)

        # Act
        counts = self._branch_counts()

        # Assert
        self.assertEqual(counts[:branch_index], [1] * branch_index)

    def test_population_forks_once_it_reaches_the_model(self):
        # Arrange - if this collapses to 1, organisms share one cached result and
        # only the first ever trains, so the search silently does nothing.
        model_space, _, _ = create_model_space(0, 0)
        branch_index = _model_gene_index(model_space)

        # Act
        counts = self._branch_counts()

        # Assert
        self.assertGreater(counts[branch_index], 1)


class TestSearchSpace(unittest.TestCase):
    """The DNA prefix cache depends on early genes having discrete values."""

    def _first_use_by_hyperparameter(self, model_space: list, names: set) -> dict:
        first_use = {}
        for i, gene in enumerate(model_space):
            branch = _train_branch(gene)
            if not branch:
                continue
            values = list(branch.get("args") or []) + list(
                (branch.get("kwargs") or {}).values()
            )
            for value in values:
                if isinstance(value, str) and value in names and value not in first_use:
                    first_use[value] = i
        return first_use

    def test_no_continuous_hyperparameter_is_consumed_before_the_model_gene(self):
        # Arrange - ezmt keys its per-gene cache on dna2str(), which stringifies
        # raw float values, and ContinuousRange.sample() is unrounded. A
        # continuous gene consumed early gives every organism a unique cache key
        # and forces the whole data pipeline to re-run per organism.
        model_space, hyperparam_space, _ = create_model_space(0, 0)
        branch_index = _model_gene_index(model_space)
        continuous = {
            name
            for name, hp in hyperparam_space.items()
            if isinstance(hp, ContinuousRange)
        }

        # Act
        first_use = self._first_use_by_hyperparameter(model_space, continuous)
        too_early = {n: i for n, i in first_use.items() if i < branch_index}

        # Assert
        self.assertEqual(too_early, {})

    def test_every_subnet_depth_allows_zero(self):
        # Arrange - without 0 in the range, "no subnet" cannot compete and the
        # search cannot answer whether the subnetworks are worth their parameters.
        _, hyperparam_space, _ = create_model_space(0, 0)
        subnet_depth_genes = [
            "numeric_subnet_n_layers",
            "text_subnet_n_layers",
            "y_subnet_n_layers",
            "uncertainty_subnet_n_layers",
        ]
        # Act / Assert
        for name in subnet_depth_genes:
            with self.subTest(gene=name):
                self.assertIn(0, hyperparam_space[name].options)


class TestModelTunerConfiguration(unittest.IsolatedAsyncioTestCase):
    async def _captured_tuner_kwargs(self) -> dict:
        tuner = MagicMock()
        tuner.run = AsyncMock(return_value=MagicMock(fitness=0.5))
        with patch(
            "src.prediction.genetic_algorithm.ModelTuner", return_value=tuner
        ) as tuner_cls, patch(
            "src.prediction.genetic_algorithm.log_organism_version", new=AsyncMock()
        ):
            await run_genetic_algorithm("test_run")
        _, kwargs = tuner_cls.call_args
        return kwargs

    async def test_tuner_maximises_because_the_score_is_a_return(self):
        # Arrange - train_trading_policy returns per-day compound return, so
        # higher is better. Under goal="min" ezmt gives fitness 1.0 to the lowest
        # score and the search evolves toward the worst traders, silently.
        # Act
        kwargs = await self._captured_tuner_kwargs()
        # Assert
        self.assertEqual(kwargs["goal"], "max")

    async def test_population_is_large_enough_for_natural_selection(self):
        # Arrange - natural_selection keeps 50% of the population and
        # select_and_reproduce samples parents from those survivors; at
        # pop_size=1 that yields zero survivors and raises.
        # Act
        kwargs = await self._captured_tuner_kwargs()
        # Assert
        self.assertGreaterEqual(kwargs["pop_size"], MIN_VIABLE_POPULATION)

    async def test_generations_is_passed_explicitly(self):
        # Arrange - this previously asserted more than one generation, on the
        # assumption that selection was worth its runtime. Measurement showed
        # otherwise: the best score peaked at generation 2 then declined, and the
        # spread between organisms was no larger than the run-to-run variation of
        # an identical genome, so selection was acting on noise. What still needs
        # guarding is that the value is passed rather than left to ezmt's default,
        # which is how the goal inversion went unnoticed.
        # Act
        kwargs = await self._captured_tuner_kwargs()
        # Assert
        self.assertIn("generations", kwargs)
        self.assertGreaterEqual(kwargs["generations"], 1)


class TestSaveFigure(unittest.TestCase):
    """save_figure has to survive being handed back its own output.

    Sequential runs spill the state to disk where the population forks, which is
    after the plotting genes, so a figure becomes a file name there. There is no
    matching load function -- a PNG cannot be reloaded as a Figure -- so it stays
    a string on resume, and save_figure sees a string when the organism finally
    saves. That is the last step of a run that has already done all the work.
    """

    def setUp(self):
        self.folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.folder, ignore_errors=True)

    def _figure(self):
        fig, ax = plt.subplots()
        ax.plot([0, 1], [0, 1])
        self.addCleanup(plt.close, fig)
        return fig

    def test_a_figure_is_written_to_the_folder(self):
        # Arrange / Act
        path = save_figure(self.folder, "chart", self._figure())
        # Assert
        self.assertTrue(os.path.exists(path))
        self.assertTrue(path.endswith("chart.png"))

    def test_a_path_is_copied_into_the_new_folder(self):
        # Arrange - this is exactly what a resumed organism hands back.
        original = save_figure(self.folder, "chart", self._figure())
        destination = os.path.join(self.folder, "elsewhere")
        # Act
        path = save_figure(destination, "chart", original)
        # Assert
        self.assertTrue(os.path.exists(path))
        self.assertEqual(
            os.path.getsize(path), os.path.getsize(original),
            "the copy must be the same image, not an empty file",
        )

    def test_saving_to_the_same_folder_twice_is_a_no_op(self):
        # Arrange - copying a file onto itself raises SameFileError.
        original = save_figure(self.folder, "chart", self._figure())
        # Act
        path = save_figure(self.folder, "chart", original)
        # Assert
        self.assertEqual(path, original)
        self.assertTrue(os.path.exists(path))

    def test_a_destination_folder_that_does_not_exist_yet_is_created(self):
        # Arrange - the organism's folder is made lazily at save time.
        original = save_figure(self.folder, "chart", self._figure())
        destination = os.path.join(self.folder, "not", "made", "yet")
        # Act
        path = save_figure(destination, "chart", original)
        # Assert
        self.assertTrue(os.path.exists(path))

    def test_a_missing_source_file_raises_rather_than_failing_silently(self):
        # Arrange - a path pointing at nothing means the state is corrupt, and
        # a quietly-empty PNG would hide that until someone opened it.
        with self.assertRaises(OSError):
            save_figure(self.folder, "chart", os.path.join(self.folder, "gone.png"))


if __name__ == "__main__":
    unittest.main()
