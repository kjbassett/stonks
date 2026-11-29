"""Unit tests for src/prediction/genetic_algorithm.py."""

import json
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
import pandas as pd

from src.prediction.genetic_algorithm import (
    POPULATION_SIZE,
    attach_winner_metrics,
    build_single_organism_summary,
    create_model_space,
    run_genetic_algorithm,
    save_figure,
)


def a_run_summary(scores=((0.1, -0.2), (0.3, 0.05)), best=(2, 0)):
    """A ModelTuner.run summary over the given per-generation scores.

    Args:
        scores: One tuple of organism scores per generation.
        best: (generation, organism_index) of the winner.

    Returns:
        A summary shaped like the one ModelTuner.run returns.
    """
    detail = [
        {
            "generation": n + 1,
            "organisms": [
                {
                    "generation": n + 1,
                    "organism_index": i,
                    "score": score,
                    "fitness": 0.5,
                    "dna": f"gene({i})",
                    "parameters": {"mode": i},
                    "folder": f"{n + 1}/{i}",
                }
                for i, score in enumerate(generation)
            ],
        }
        for n, generation in enumerate(scores)
    ]
    generation, index = best
    winner = detail[generation - 1]["organisms"][index]
    return {
        "run_name": "test_run",
        "version": "2026-09-01_00-00-00",
        "started_at": 1000,
        "finished_at": 2000,
        "pop_size": len(scores[0]),
        "generations": len(scores),
        "goal": "max",
        "best": {
            "generation": generation,
            "organism_index": index,
            "score": winner["score"],
            "folder": winner["folder"],
        },
        "generations_detail": detail,
        # Merged in by ModelTuner once it has recorded the run.
        "training_run_id": 7,
        "winner_model_id": 11,
    }

# The gene that first builds a model.
MODEL_GENE_NAME = "create/load_model"

# The gene that runs a tuned strategy. With the network pinned it is the only
# gene consuming a hyperparameter that varies, so it is where the population
# forks into one branch per organism.
TRADING_GENE_NAME = "trading_policy"

# Runs the naive baseline every strategy is compared against.
BENCHMARK_GENE_NAME = "naive_benchmark"

# Distinct data pipelines the search may cost. Each is a full DataCompiler
# query -- measured at ~250s on a 180-day window -- plus its own preprocessing
# and its own spill to disk, so this is the binding constraint on how wide the
# early genes can be opened. Raised from 32 for the news feature genes: organisms
# already rarely shared a pipeline, so cost per organism is unchanged.
MAX_DATA_PIPELINES = 32 * 144


def _data_pipeline_combinations(model_space, hyperparam_space) -> int:
    """How many distinct data pipelines the open early genes can produce.

    Every hyperparameter consumed before the model gene is part of the DNA
    prefix, so each combination of them is a separate rebuild.

    Args:
        model_space: The gene list.
        hyperparam_space: The hyperparameter definitions.

    Returns:
        The product of the option counts of every gene consumed before the model.
    """
    model_index = _gene_index(model_space, MODEL_GENE_NAME)
    total = 1
    for name, index in _first_use_of_each(model_space, set(hyperparam_space)).items():
        if index >= model_index:
            continue
        options = getattr(hyperparam_space[name], "options", None)
        total *= len(options) if options else 1
    return total


def _first_use_of_each(model_space, names) -> dict:
    """Gene index where each named hyperparameter is first consumed."""
    first_use = {}
    for index, gene in enumerate(model_space):
        for branch in (gene.get("train"), gene.get("inference")):
            if not branch:
                continue
            used = list(branch.get("args") or []) + list(
                (branch.get("kwargs") or {}).values())
            for value in used:
                if isinstance(value, str) and value in names:
                    first_use.setdefault(value, index)
    return first_use


def _target_offsets() -> int:
    """How many values target_offset can take, read from the configuration.

    Derived rather than hard-coded: the count is a property of the search space
    and pinning target_offset for a run should not be a test failure. What the
    tests care about is that the data pipeline forks exactly this many ways and
    no more.
    """
    _, hyperparam_space, _ = create_model_space(0, 0)
    return len(hyperparam_space["target_offset"].options)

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


def _gene_index(model_space: list, name: str) -> int:
    for i, gene in enumerate(model_space):
        if gene["name"] == name:
            return i
    raise AssertionError(f"{name} gene not found in model space")


def _model_gene_index(model_space: list) -> int:
    return _gene_index(model_space, MODEL_GENE_NAME)


class TestOrganismBranchingMemory(unittest.TestCase):
    """Population size must not multiply dataset memory.

    ezmt caches per-gene results keyed on the DNA prefix, so organisms sharing a
    prefix share one computation and one state. experience_population then copies
    that state shallowly, meaning branches share the same DataFrame and Dataset
    objects by reference. That only holds while genes run in the parent process:
    a gene dispatched to the ProcessPoolExecutor has its arguments pickled, which
    gives every branch its own physical copy.

    These assume a process pool, via has_pool=True below. The GA now runs
    sequentially, where there is no pool and nothing is pickled at all, so what
    they describe is the concurrent path -- still reachable, since sequential
    defaults to off in ezmt. They stay because that path must not silently rot,
    but they are not what the production run does.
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
    """Where the population forks decides what the run costs.

    ezmt shares a gene's result between organisms whose DNA renders identically
    up to it, so the fork points are what turn a population into work. With the
    network pinned there are exactly two: target_offset at the very first gene,
    and the trading genes at the very last.

    Built through a real ModelTuner rather than a hand-rolled stand-in, because
    the substitution of hyperparameters into the cache key happens inside ezmt
    and is exactly the part worth checking.
    """

    def _branch_counts(self, pop_size: int = 60) -> list:
        # A bigger population than the run uses: these assertions are about what
        # the configuration permits, and a small sample could miss a value of
        # target_offset by chance and look more shared than it is.
        model_space, hyperparam_space, save_load_funcs = create_model_space(0, 0)
        tuner = ModelTuner(
            model_space,
            hyperparam_space,
            save_load_funcs,
            None,
            "target",
            generations=1,
            pop_size=pop_size,
            goal="max",
        )
        tuner.populate_init("branching_probe")
        return [
            len({dna2str(o.dna[: i + 1], o.parameters) for o in tuner.population})
            for i in range(len(tuner.model_space))
        ]

    def test_the_data_pipeline_never_branches_more_than_the_genes_allow(self):
        # Arrange - every gene from load_data through create_datasets is
        # expensive, and each distinct combination of the hyperparameters they
        # consume is a full rebuild: its own ~250s query, its own preprocessing,
        # its own spill to disk. Four of them are deliberately open now, so what
        # is guarded is no longer "one branch" but "no more branches than those
        # four can produce". A fifth opening quietly would multiply the run.
        model_space, hyperparam_space, _ = create_model_space(0, 0)
        model_index = _gene_index(model_space, MODEL_GENE_NAME)
        ceiling = _data_pipeline_combinations(model_space, hyperparam_space)

        # Act
        counts = self._branch_counts()

        # Assert
        for index, count in enumerate(counts[:model_index]):
            with self.subTest(gene=model_space[index]["name"]):
                self.assertLessEqual(
                    count, ceiling,
                    "More branches than the open data genes can produce, so "
                    "something is forking the pipeline unintentionally.",
                )

    def test_every_organism_gets_its_own_backtest(self):
        # Arrange - if the trading gene collapsed to fewer branches than the
        # population, organisms would share a cached backtest and the strategy
        # search would silently do nothing. It no longer forks *further* than
        # the model gene, because the network genes are open enough that every
        # organism already has a unique model -- which is also why this run
        # costs one training per organism.
        model_space, _, _ = create_model_space(0, 0)
        trading_index = _gene_index(model_space, TRADING_GENE_NAME)
        pop_size = 40

        # Act
        counts = self._branch_counts(pop_size=pop_size)

        # Assert
        self.assertEqual(counts[trading_index], pop_size)

    def test_the_network_forks_but_stays_bounded_by_the_population(self):
        # Arrange - the network genes are open again because the feature set
        # changed under them: 48 own-company lag columns became 12, plus 30
        # market and industry columns. Each distinct network shape costs a
        # training, so this asserts the count is a search rather than a
        # per-organism explosion. Discrete options are what bound it -- a
        # ContinuousRange here would make every organism unique.
        model_space, _, _ = create_model_space(0, 0)
        model_index = _gene_index(model_space, MODEL_GENE_NAME)
        pop_size = 60

        # Act
        counts = self._branch_counts(pop_size=pop_size)

        # Assert
        self.assertGreater(
            counts[model_index], _target_offsets(),
            "The network genes are open, so the model gene should fork beyond "
            "one branch per target_offset.",
        )
        self.assertLessEqual(counts[model_index], pop_size)

    def test_no_gene_forks_more_than_the_population(self):
        # Arrange - a branch count above pop_size would mean the cache key is
        # being computed from something that is not the DNA.
        counts = self._branch_counts(pop_size=40)
        for index, count in enumerate(counts):
            with self.subTest(gene=index):
                self.assertLessEqual(count, 40)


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

    def test_no_continuous_hyperparameter_is_consumed_before_the_trading_gene(self):
        # Arrange - ezmt keys its per-gene cache on dna2str(), which stringifies
        # raw float values, and ContinuousRange.sample() is unrounded. A
        # continuous gene consumed early gives every organism a unique cache key
        # and forces the whole data pipeline to re-run per organism. The trading
        # gene is last, so a continuous value there costs nothing beyond the
        # backtest it was meant to fork.
        model_space, hyperparam_space, _ = create_model_space(0, 0)
        trading_index = _gene_index(model_space, TRADING_GENE_NAME)
        continuous = {
            name
            for name, hp in hyperparam_space.items()
            if isinstance(hp, ContinuousRange)
        }

        # Act
        first_use = self._first_use_by_hyperparameter(model_space, continuous)
        too_early = {n: i for n, i in first_use.items() if i < trading_index}

        # Assert
        self.assertEqual(too_early, {})

    def test_every_data_pipeline_gene_is_discrete(self):
        # Arrange - ezmt keys its result cache on dna2str(), which stringifies
        # a raw float, and ContinuousRange.sample() returns an unrounded
        # uniform. A continuous gene consumed before the model therefore gives
        # every organism a distinct cache key and defeats the cache entirely,
        # so each one re-runs the whole data pipeline and holds its own copy.
        model_space, hyperparam_space, _ = create_model_space(0, 0)
        model_index = _gene_index(model_space, MODEL_GENE_NAME)
        early = self._first_use_by_hyperparameter(
            model_space, set(hyperparam_space)
        )

        # Act / Assert
        for name, index in sorted(early.items()):
            if index >= model_index:
                continue
            with self.subTest(gene=name):
                self.assertIsNotNone(
                    getattr(hyperparam_space[name], "options", None),
                    f"{name} is consumed at gene {index}, before the model, "
                    "so it must be discrete",
                )

    def test_the_data_pipelines_stay_affordable(self):
        # Arrange - these multiply. The original commented-out ranges give
        # 49 x 3 x 3 x 2 = 882 pipelines, at which point almost every organism
        # has its own and ezmt's prefix cache -- which only pays when organisms
        # share a prefix -- does nothing.
        model_space, hyperparam_space, _ = create_model_space(0, 0)
        # Act
        combinations = _data_pipeline_combinations(model_space, hyperparam_space)
        # Assert
        self.assertLessEqual(
            combinations, MAX_DATA_PIPELINES,
            f"{combinations} distinct data pipelines; each is a full query and "
            "preprocessing pass.",
        )

    def test_no_hyperparameter_is_shadowed_by_a_state_key(self):
        # Arrange - ezmt resolves a gene's argument from state first and only
        # then from hyperparameters, with no warning when both exist. A gene
        # named like an earlier gene's output would silently receive that
        # output -- a DataFrame where a float was meant -- and the search would
        # be tuning a parameter that never reaches the function.
        model_space, hyperparam_space, _ = create_model_space(0, 0)
        state_keys = set()
        for gene in model_space:
            for mode in ("train", "inference"):
                branch = gene.get(mode)
                if branch:
                    state_keys.update(branch.get("outputs") or [])

        # Act
        shadowed = state_keys & set(hyperparam_space)

        # Assert
        self.assertEqual(
            shadowed, set(),
            "These hyperparameter names are also gene outputs, so the gene "
            "consuming them would be handed the output instead of the "
            "hyperparameter, silently.",
        )

    def test_close_is_never_clipped(self):
        # Arrange - clipping is irreversible, and "close" is the price the
        # backtest trades at. NON_FEATURE_COLS keeps it out of x_cols so the
        # network never sees it, which means winsorising it buys nothing and
        # costs correctness: it capped BRK.A at the pooled p99 of ~$852 while
        # raw_price_data, snapshotted in load_data before this gene, kept the
        # real $760,782. The engine bought at one and marked at the other,
        # turning $543 into $485,000 and scoring 38811 per day.
        #
        # scale_data is deliberately not checked: unscale_data reverses it.
        model_space, _, _ = create_model_space(0, 0)
        gene = model_space[_gene_index(model_space, "clip_values")]

        # Act / Assert
        for mode in ("train", "inference"):
            with self.subTest(mode=mode):
                ignored = gene[mode]["kwargs"]["ignore_cols"]
                self.assertIn("close", ignored)

    def test_the_price_column_is_not_a_model_feature(self):
        # Arrange - the reasoning above only holds while close stays metadata.
        # If it ever became a feature, excluding it from clipping would start
        # feeding the network unwinsorised prices spanning six orders of
        # magnitude, and this test should fail rather than let that pass.
        from src.prediction.dataset import NON_FEATURE_COLS as non_features

        # Act / Assert
        self.assertIn("close", non_features)

    def test_the_trading_genes_actually_vary(self):
        # Arrange - pinning is the default posture of this search space now, so
        # it is worth stating which genes are deliberately not pinned. If these
        # collapsed to one option the run would backtest one strategy twelve
        # times and report it as a search.
        _, hyperparam_space, _ = create_model_space(0, 0)
        # target_offset is not in this list: it is pinned for runs that are
        # asking a different question, and the search still means something
        # without it. The trading genes are the ones whose collapse would make
        # the run backtest a single strategy and report it as a search.
        varying = ["selection_rule", "weighting_rule"]
        # Act / Assert
        for name in varying:
            with self.subTest(gene=name):
                self.assertGreater(len(hyperparam_space[name].options), 1)

    def test_something_still_forks_the_population(self):
        # Arrange - the underlying concern behind pinning: if every gene were
        # pinned, every organism would be identical, one result would be cached
        # and reused, and the run would report a search it never performed.
        _, hyperparam_space, _ = create_model_space(0, 0)

        # Act
        open_genes = [
            name for name, hp in hyperparam_space.items()
            if getattr(hp, "options", None) is None or len(hp.options) > 1
        ]

        # Assert
        self.assertGreater(len(open_genes), 1, "nothing varies, so nothing is searched")


class TestModelTunerConfiguration(unittest.IsolatedAsyncioTestCase):
    async def _captured_tuner_kwargs(self) -> dict:
        tuner = MagicMock()
        tuner.run = AsyncMock(
            return_value=(MagicMock(fitness=0.5), a_run_summary()))
        with patch(
            "src.prediction.genetic_algorithm.ModelTuner", return_value=tuner
        ) as tuner_cls, patch(
            "src.prediction.genetic_algorithm.attach_winner_metrics", new=AsyncMock()
        ), patch(
            "src.prediction.genetic_algorithm.dao_manager"
        ) as daos:
            daos.training_store = MagicMock(database_path="db")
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

    async def test_the_tuner_runs_sequentially(self):
        # Arrange - target_offset is open, so the population forks into three
        # data pipelines and three trained models. Concurrently that is roughly
        # three times a single pipeline's memory, against 18 GB free; the run
        # would die partway through with everything it had computed still in RAM.
        # Act
        kwargs = await self._captured_tuner_kwargs()
        # Assert
        self.assertTrue(kwargs["sequential"])

    async def test_losing_organisms_are_kept(self):
        # Arrange - the point of this run is comparing three target_offsets and
        # twelve strategies, so the losers' scores and equity charts are the
        # output. Keeping only the winner would throw the answer away.
        # Act
        kwargs = await self._captured_tuner_kwargs()
        # Assert
        self.assertEqual(kwargs["save_organisms"], "all")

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


class TestRecordingTheRun(unittest.IsolatedAsyncioTestCase):
    """ezmt writes the population; stonks hands it a path and adds the metrics.

    The rows themselves are ezmt's storage_unit_test. What is stonks' is the
    wiring: pointing the tuner at the right database, and attaching metrics only
    the hydrated winner has.
    """

    def setUp(self):
        self.store = MagicMock(database_path="C:/db/stonks.sqlite",
                               update_model_metrics=AsyncMock())
        self.attached = AsyncMock()

    async def _run(self, summary=None, winner=None, **kwargs):
        summary = summary or a_run_summary()
        tuner = MagicMock()
        tuner.run = AsyncMock(
            return_value=(winner or MagicMock(fitness=0.5), summary))
        with patch("src.prediction.genetic_algorithm.ModelTuner",
                   return_value=tuner) as tuner_cls, \
             patch("src.prediction.genetic_algorithm.attach_winner_metrics",
                   self.attached), \
             patch("src.prediction.genetic_algorithm.dao_manager") as daos:
            daos.training_store = self.store
            run_id = await run_genetic_algorithm("test_run", notes="a note",
                                                 **kwargs)
        self.tuner_kwargs = tuner_cls.call_args.kwargs
        return run_id, summary

    async def test_the_tuner_writes_to_the_hosts_database(self):
        # Arrange - pointed at the same file so Prediction's foreign key to
        # ezmt_Model stays enforced.
        await self._run()
        # Assert
        self.assertEqual(self.tuner_kwargs["database_path"],
                         self.store.database_path)

    async def test_the_note_reaches_the_tuner(self):
        # Arrange - it describes the run, and ezmt stores it on the run row.
        await self._run()
        self.assertEqual(self.tuner_kwargs["notes"], "a note")

    async def test_the_winners_metrics_are_attached_afterwards(self):
        # Arrange - only the winner is loaded back with its knowledge.
        _run_id, summary = await self._run()
        args, _kwargs = self.attached.await_args
        self.assertEqual(args[1], summary["winner_model_id"])

    async def test_it_returns_the_training_run_id(self):
        run_id, summary = await self._run()
        self.assertEqual(run_id, summary["training_run_id"])


class TestAttachWinnerMetrics(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        self.store = MagicMock(update_model_metrics=AsyncMock())

    async def attach(self, knowledge):
        model = MagicMock(knowledge=knowledge)
        with patch("src.prediction.genetic_algorithm.dao_manager") as daos:
            daos.training_store = self.store
            await attach_winner_metrics(model, 42)
        return self.store.update_model_metrics.await_args

    async def test_classification_metrics_move_to_performance(self):
        # Arrange - data_quality_metrics describes the input data; how well the
        # model classified is about the model.
        args, _ = await self.attach(
            {"data_quality_report": {"classification_metrics": {"precision": 0.5},
                                     "outliers": 3}})
        # Assert
        self.assertEqual(args[1], {"outliers": 3})
        self.assertEqual(args[2]["classification_metrics"], {"precision": 0.5})

    async def test_the_survivor_metrics_are_carried_through(self):
        # Arrange - the gap against whole-validation is what selection is worth.
        args, _ = await self.attach(
            {"selected_classification_metrics": {"precision": 0.42}})
        self.assertEqual(args[2]["selected_classification_metrics"],
                         {"precision": 0.42})

    async def test_the_final_error_is_computed_from_the_predictions(self):
        frame = pd.DataFrame({"target": [1.0, 2.0], "prediction": [0.0, 0.0]})
        args, _ = await self.attach({"predictions": frame})
        self.assertAlmostEqual(args[2]["final_mse"], 2.5)

    async def test_no_predictions_leaves_the_error_unknown(self):
        # Arrange - edge case: an organism that never produced any.
        args, _ = await self.attach({})
        self.assertIsNone(args[2]["final_mse"])

    async def test_an_empty_prediction_frame_leaves_it_unknown(self):
        args, _ = await self.attach(
            {"predictions": pd.DataFrame(columns=["target", "prediction"])})
        self.assertIsNone(args[2]["final_mse"])

    async def test_an_organism_with_no_knowledge_at_all_is_handled(self):
        # Arrange - invalid input: knowledge is None rather than a dict.
        args, _ = await self.attach(None)
        self.assertIsNone(args[1])


class TestSingleOrganismSummary(unittest.TestCase):
    """Organisms trained outside the tuner record through the same path."""

    def model(self, folder="H:/organisms/run/2026-01-01_00-00-00"):
        # dna2str walks real gene dicts, so a bare string would not render.
        dna = [{"name": "step", "train": {"args": [], "kwargs": {}}}]
        return MagicMock(score=0.5, parameters={"a": 1}, dna=dna,
                         folder=folder, **{"name": "run"})

    def test_the_version_comes_from_the_saved_folder(self):
        summary = build_single_organism_summary(self.model())
        self.assertEqual(summary["version"], "2026-01-01_00-00-00")

    def test_it_describes_a_population_of_one(self):
        summary = build_single_organism_summary(self.model())
        self.assertEqual(summary["pop_size"], 1)
        self.assertEqual(len(summary["generations_detail"][0]["organisms"]), 1)

    def test_the_only_organism_is_the_winner(self):
        summary = build_single_organism_summary(self.model())
        organism = summary["generations_detail"][0]["organisms"][0]
        self.assertEqual(
            (summary["best"]["generation"], summary["best"]["organism_index"]),
            (organism["generation"], organism["organism_index"]))

    def test_fitness_is_unknown_without_a_population(self):
        # Arrange - there is nothing to be relatively fit against, so None
        # rather than the object's stale default of 0.
        summary = build_single_organism_summary(self.model())
        self.assertIsNone(
            summary["generations_detail"][0]["organisms"][0]["fitness"])

    def test_a_supplied_fitness_is_kept(self):
        summary = build_single_organism_summary(self.model(), fitness=0.75)
        self.assertEqual(
            summary["generations_detail"][0]["organisms"][0]["fitness"], 0.75)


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


class TestTrainingSchedule(unittest.TestCase):
    """Patience is counted in validation passes, not epochs.

    At 250 batches between passes, a patience of 20 covered 5,000 batches --
    a fifth of one epoch over 25,035. Every organism early-stopped inside its
    first epoch, and MAX_EPOCHS=20 was unreachable: it needs 500,000 batches
    against a patience that expired at 9,250.
    """

    # Batches in one epoch, observed across two real runs. It moves with the
    # data -- 25,035 and 23,989 -- so the larger is used and the assertions
    # below are about covering an epoch, not about hitting an exact count.
    OBSERVED_EPOCH_BATCHES = 25035

    def test_patience_spans_at_least_one_epoch(self):
        # Arrange - a model should have to stop improving across a whole pass
        # over the data, not a fraction of one.
        from src.prediction.genetic_algorithm import BATCHES_BEFORE_VALIDATION

        _, hyperparam_space, _ = create_model_space(0, 0)
        patience = hyperparam_space["patience"].options[0]

        # Act
        span = patience * BATCHES_BEFORE_VALIDATION

        # Assert
        self.assertGreaterEqual(span, self.OBSERVED_EPOCH_BATCHES)

    def test_warmup_patience_is_shorter_than_the_main_phase(self):
        # Arrange - warm-up exists to get the mean roughly right before the
        # variance head starts learning; it should not consume the budget.
        _, hyperparam_space, _ = create_model_space(0, 0)
        self.assertLess(
            hyperparam_space["warmup_patience"].options[0],
            hyperparam_space["patience"].options[0],
        )

    def test_the_validation_signal_is_quieter_than_the_gaps_it_judges(self):
        # Arrange - the stopping decision reads differences between successive
        # smoothed losses. A real run showed those differences wandering by a
        # few percent while the sampling error was 1.4%, so noise was being
        # read as "no improvement".
        import math

        from src.prediction.genetic_algorithm import VAL_BATCHES

        # Act - standard error of a mean over VAL_BATCHES * batch_size samples.
        _, hyperparam_space, _ = create_model_space(0, 0)
        batch_size = hyperparam_space["batch_size"].options[0]
        noise = math.sqrt(2 / (VAL_BATCHES * batch_size))

        # Assert
        self.assertLess(noise, 0.01, "validation noise above 1% makes early "
                                     "stopping a coin flip on small gaps")

    def test_max_epochs_is_reachable_within_the_patience_budget(self):
        # Arrange - MAX_EPOCHS=20 was decorative: patience expired at a third of
        # epoch 1, so the cap never bound. It should be the thing that ends
        # training when the model keeps improving.
        from src.prediction.genetic_algorithm import (
            BATCHES_BEFORE_VALIDATION,
            MAX_EPOCHS,
        )

        _, hyperparam_space, _ = create_model_space(0, 0)
        patience = hyperparam_space["patience"].options[0]

        # Act - epochs a model reaches if it improves just often enough to keep
        # resetting patience once per patience window.
        reachable = (patience * BATCHES_BEFORE_VALIDATION) / self.OBSERVED_EPOCH_BATCHES

        # Assert - at least one full epoch per patience window, so a steadily
        # improving model can walk to MAX_EPOCHS instead of stopping in epoch 1.
        self.assertGreaterEqual(reachable, 1.0)
        self.assertGreater(MAX_EPOCHS, 1)


if __name__ == "__main__":
    unittest.main()


class TestModelSpaceIsSerializable(unittest.TestCase):
    """ezmt writes the DNA to disk as JSON after an organism finishes.

    A callable in a step's kwargs raises there, which costs the whole run --
    a pause hook passed this way killed one 5.5 hours in, after training and
    backtesting had already succeeded.
    """

    def kwargs_of(self, model_space):
        """Every step's kwargs, train and inference alike."""
        return [step[phase]["kwargs"]
                for step in model_space
                for phase in ("train", "inference")
                if step.get(phase) and "kwargs" in step[phase]]

    def test_every_step_kwarg_survives_a_round_trip_to_json(self):
        # Arrange
        model_space, _hyperparams, _funcs = create_model_space(0, 0)
        # Act / Assert
        for kwargs in self.kwargs_of(model_space):
            json.dumps(kwargs)

    def test_a_callable_would_be_caught(self):
        # Arrange - the defect itself, to prove the check has teeth.
        with self.assertRaises(TypeError):
            json.dumps({"pause_check": lambda: None})
