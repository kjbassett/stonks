import logging
import os
import shutil
import time
import matplotlib.pyplot as plt
from ezmt.hyperparameters import (
    ContinuousRange,
    DiscreteNonOrdinal,
    DiscreteOrdinal,
)
from ezmt.model_tuner import ModelTuner
from src.data_access.DataCompiler import (
    RISK_ADJUSTED_OFFSETS,
    TARGET_RETURN,
    TARGET_TYPES,
)
from ezmt.organism import dna2str
from typing import TYPE_CHECKING, Tuple, Union

if TYPE_CHECKING:
    from ezmt.organism import Organism

_log = logging.getLogger("prediction.genetic_algorithm")

from stonks.src.plot import plot_equity_curves, plot_training
from src.data_access.dao_manager import dao_manager
from src.prediction.dataset import NON_FEATURE_COLS, create_datasets
from src.prediction.nn_model import (
    EARLY_STOPPING_METRICS,
    create_model,
    infer,
    load_model,
    train_model,
)
from src.ml_diagnostics.checks import run_data_quality_checks
from src.prediction.pipeline_components import (
    keep_rows_with_news,
    clip_values,
    drop_near_zero,
    filter_out_missing_data,
    split_data,
    scale_data,
    one_hot_encode,
    impute,
    get_num_x_columns,
    get_text_input_dim,
    unscale_data,
    load_data,
    save_torch_state,
    load_torch_state,
    save_embedding_lookup,
    load_embedding_lookup,
)
from src.trading.trading_engine import (
    apply_trading_policy,
    run_naive_benchmark,
    train_trading_policy,
)
from webrock.decorator import plugin

# Chronological split. The holdout (1 - TRAIN_FRACTION) is divided again: the
# first EARLY_STOPPING_SHARE_OF_HOLDOUT becomes the test set that drives early
# stopping, and the remainder becomes the validation set, which is never seen
# during training or model selection.
#
# Weighted toward validation on purpose. Evaluating a threshold strategy needs
# many independent periods, and with a ~24-bar target sampled hourly, adjacent
# observations overlap almost entirely - a validation set of 35 hour buckets is
# worth only about 1.5 independent periods. These fractions put 30% of the data
# in validation (about six weeks of a 180-day window) and 10% in early stopping.
TRAIN_FRACTION = 0.60
EARLY_STOPPING_SHARE_OF_HOLDOUT = 1.0 / 4.0

# Organisms per generation. With the network pinned, organisms fork only at the
# last gene, so each extra one costs a single backtest against predictions that
# are already computed — not a model, not a data pipeline. 12 buys wider coverage
# of the trading search space for minutes rather than hours. natural_selection
# also needs at least 4 members for its 50% survival rate to mean anything.
POPULATION_SIZE = 12
# Generations of selection and reproduction. Back to 2 now that it is affordable:
# ezmt keeps its cached DNA prefixes between generations when the fold does not
# change, so generation 2 resumes every branch from disk and costs 12 backtests
# rather than 3 more trainings. It was set to 1 when a generation meant retraining
# the whole population and selection was demonstrably acting on noise.
GENERATIONS = 2
# Maximum epochs for the main (NLL) training phase; early stopping usually ends it sooner.
MAX_EPOCHS = 20
# Train batches between validation passes.
#
# Raised from 250. Patience is counted in validation passes, not epochs, so at
# 250 a patience of 20 covered 5,000 batches -- 20% of one epoch over 25,035
# batches. Every organism early-stopped inside its first epoch, seeing roughly
# 590,000 of 1.6M training rows once, and MAX_EPOCHS=20 was never reachable:
# it would need 500,000 batches against a patience that expired at 9,250.
BATCHES_BEFORE_VALIDATION = 1000
# Batches sampled per validation pass. The test loader is shuffled when this is
# set, so each pass sees a fresh random subset and the reported loss carries a
# sampling error of roughly sqrt(2/N). At batch_size 64 that is ~2.5% for 50
# batches and ~1.4% for 150 — worth the extra forward passes because this value
# drives both best-checkpoint selection and early stopping, and noise there means
# selecting checkpoints that are only randomly better.
VAL_BATCHES = 500


def _parse_log_states(value: str) -> Union[bool, int, list]:
    """Parse a string form value into the type accepted by resolve_log_states.

    Args:
        value: "true"/"all" to log all states, "false"/"none"/empty to log
            none, a single integer string, or comma-separated integers.

    Returns:
        True, False, a single int, or a list of ints.
    """
    stripped = value.strip().lower()
    if stripped in ("true", "all"):
        return True
    if stripped in ("false", "none", ""):
        return False
    parts = [p.strip() for p in stripped.split(",") if p.strip()]
    if len(parts) == 1:
        return int(parts[0])
    return [int(p) for p in parts]


@plugin()
async def run_genetic_algorithm(
    run_name: str,
    min_timestamp: int = 0,
    max_timestamp: int = 0,
    log_states: str = "false",
    organisms_dir: str = "H:/organisms",
    notes: str = None,
    save_organisms: str = "all",
    pop_size: int = POPULATION_SIZE,
    generations: int = GENERATIONS,
    cleanup_temp: bool = False,
) -> int:
    """Search the model space with the genetic algorithm and record the run.

    Args:
        run_name: Name the organisms are saved under.
        min_timestamp: Earliest bar; negative is relative to now.
        max_timestamp: Latest bar; negative is relative to now, 0 is now.
        log_states: "true", "false", or comma-separated gene indices to log.
        organisms_dir: Root folder for saved organisms.
        notes: Free text stored with the run.
        save_organisms: "all", "best" or "none".
        pop_size: Organisms per generation.
        generations: Generations to run.
        cleanup_temp: Delete the sequential-run temp folder afterwards.

    Returns:
        The TrainingRun row id.
    """
    # define possible choices for all hyperparameters
    model_space, hyperparam_space, save_load_funcs = create_model_space(
        max_timestamp, min_timestamp
    )
    # Run genetic algorithm to tune hyperparameters.
    # goal="max" is required, not cosmetic: the score comes from
    # train_trading_policy, which returns per-day compound return, so higher is
    # better. Under ezmt's default goal="min", score_fitness assigns fitness 1.0
    # to the *lowest* score, and both natural_selection and the final
    # max(population) rank by fitness — so the search would evolve toward the
    # worst-performing organisms.
    mt = ModelTuner(
        model_space,
        hyperparam_space,
        save_load_funcs,
        None,
        "target",
        generations=generations,
        pop_size=pop_size,
        goal="max",
        directory=organisms_dir,
        # target_offset is open, so the population forks into three data
        # pipelines and three trained models. Those will not fit in memory
        # together; sequential mode runs one organism at a time and spills the
        # prefix they share to disk. It also drops the process pool, so the
        # mid-pipeline genes stop pickling the whole state into a subprocess.
        sequential=True,
        temp_directory=f"{organisms_dir}/.ezmt_tmp",
        # This run exists to compare three target_offsets and twelve strategies,
        # so the losing organisms' scores and equity charts are the output, not
        # debris.
        save_organisms=save_organisms,
        cleanup_temp=cleanup_temp,
        # ezmt writes the run and every organism itself; only the winner's
        # metrics come from here, since it is the one still hydrated.
        database_path=dao_manager.training_store.database_path,
        notes=notes,
    )
    model, summary = await mt.run(run_name, log_states=_parse_log_states(log_states))
    await attach_winner_metrics(model, summary["winner_model_id"])
    _log.info(
        "Logged training run %s (%s): %s organisms, winner scored %s",
        run_name, summary["version"],
        sum(len(g["organisms"]) for g in summary["generations_detail"]),
        summary["best"]["score"],
    )
    return summary["training_run_id"]


@plugin()
async def run_short_genetic_algorithm(
    source_name: str,
    source_version: str = "latest",
    start_after_gene_index: str | int | None = None,
    new_name: str | None = None,
    new_version: str | None = None,
    log_states: str = "false",
    recreate_dna: bool = False,
    min_timestamp: int = 0,
    max_timestamp: int = 0,
    organisms_dir: str = "H:/organisms",
    notes: str = None,
) -> None:
    """Retrain one saved organism, optionally from a gene onward or with new DNA.

    Args:
        source_name: Saved organism's name.
        source_version: Its version, or "latest".
        start_after_gene_index: Resume from the state saved after this gene.
        new_name: Name for the retrained copy. None keeps the source's.
        new_version: Version for the copy. None generates one.
        log_states: "true", "false", or comma-separated gene indices to log.
        recreate_dna: Draw fresh DNA and hyperparameters from the model space.
        min_timestamp: Earliest bar; negative is relative to now.
        max_timestamp: Latest bar; negative is relative to now, 0 is now.
        organisms_dir: Root folder for saved organisms.
        notes: Free text stored with the run.
    """
    from ezmt.organism import Organism
    if isinstance(start_after_gene_index, str) and start_after_gene_index.isnumeric():
        start_after_gene_index = int(start_after_gene_index)

    model = Organism.load(source_name, source_version, gene_index=start_after_gene_index, directory=organisms_dir)
    model.new_version(name=new_name, version=new_version)
    if recreate_dna:
        from ezmt.model_tuner import choose_dna, validate_config, choose_hyperparams

        model_space, hyperparam_space, _ = create_model_space(
            max_timestamp, min_timestamp
        )
        model_space = validate_config(model_space, hyperparam_space)
        dna = choose_dna(model_space)
        hyperparams = choose_hyperparams(hyperparam_space)
        model.dna = dna
        model.parameters = hyperparams
    result = await model.run(
        mode="train",
        log_states=_parse_log_states(log_states),
        result_name="score",
        update_knowledge=True,
    )
    # model.run() only returns the score; it never updates model.score itself
    # (that only happens via ModelTuner.score_fitness, which this path bypasses).
    # Setting it here makes model.score authoritative from this point on, correct
    # regardless of when/whether the organism is saved.
    model.score = result
    model.save()
    # A run of one, but still a run, so its notes and score have somewhere to
    # live. No ModelTuner here, so there is no population to compute a relative
    # fitness against.
    await record_single_organism(model, notes)
    _log.info("GA run complete: %s", result)


@plugin()
async def backfill_model_version(
    name: str, version: str, organisms_dir: str = "H:/organisms", notes: str = None
) -> int:
    """Retroactively record an on-disk organism version.

    For versions saved before runs were recorded, or otherwise missing their
    row: loads dna, parameters and knowledge from the saved folder.

    Args:
        name: Organism name.
        version: Exact organism version folder name (not "latest").
        organisms_dir: Root organisms folder.
        notes: Optional free-text note; defaults to a note explaining the backfill.

    Returns:
        The new Model row's id.
    """
    from ezmt.organism import Organism

    model = Organism.load(name, version, directory=organisms_dir)
    # load() always resets score/fitness to 0 regardless of the saved version's
    # real history — that's not recoverable from disk, so store it as unknown
    # (None) rather than the misleading fixed 0.
    model.score = None
    if notes is None:
        notes = "Backfilled from on-disk organism data; predates run recording."
    return await record_single_organism(model, notes)


def build_single_organism_summary(model: "Organism", fitness: float | None = None) -> dict:
    """Shape one organism as a run summary, so it records like any other.

    run_short_genetic_algorithm and the backfill train a single organism outside
    the tuner. Building the same structure lets them reuse the store rather than
    writing a second insert path.

    Args:
        model: The organism, already saved so its folder names the version.
        fitness: Population-relative fitness, or None when there is no
            population to compare against.

    Returns:
        A summary matching ModelTuner.run's.
    """
    now = int(time.time())
    organism = {
        "generation": 1,
        "organism_index": 0,
        "score": model.score,
        "fitness": fitness,
        "dna": dna2str(model.dna, model.parameters),
        "parameters": model.parameters,
        "folder": "1/0",
    }
    return {
        "run_name": model.name,
        "version": model.folder.rsplit("/", 1)[-1],
        "started_at": now,
        "finished_at": now,
        "pop_size": 1,
        "generations": 1,
        "goal": "max",
        "best": {k: organism[k] for k in
                 ("generation", "organism_index", "score", "folder")},
        "generations_detail": [{"generation": 1, "organisms": [organism]}],
    }


async def record_single_organism(model: "Organism", notes: str = None) -> int:
    """Save a one-organism run and attach its metrics.

    Args:
        model: The organism, already saved.
        notes: Free text describing the run.

    Returns:
        The organism's row id.
    """
    ids = await dao_manager.training_store.save_run(
        build_single_organism_summary(model), notes
    )
    await attach_winner_metrics(model, ids["winner_model_id"])
    return ids["winner_model_id"]


async def attach_winner_metrics(model: "Organism", model_id: int) -> None:
    """Store the winning organism's data quality and performance metrics.

    Separate from recording the population because only the winner is loaded
    back with its knowledge; the losers' folders are already pruned.

    Args:
        model: The hydrated winning organism.
        model_id: Its row id.
    """
    knowledge = model.knowledge or {}
    # data_quality_metrics describes the *input data* -- feature ranges,
    # outliers, loss spikes. classification_metrics is about the model, so it
    # moves to model_performance.
    data_quality_metrics = dict(knowledge.get("data_quality_report") or {})
    classification_metrics = data_quality_metrics.pop("classification_metrics", None)

    predictions = knowledge.get("predictions")
    final_mse = (
        float(((predictions["target"] - predictions["prediction"]) ** 2).mean())
        if predictions is not None and not predictions.empty
        else None
    )
    await dao_manager.training_store.update_model_metrics(
        model_id,
        data_quality_metrics or None,
        {
            "classification_metrics": classification_metrics,
            # The same measure over only the predictions the strategy allocated
            # weight to. The gap between the two is what selection is worth.
            "selected_classification_metrics": knowledge.get(
                "selected_classification_metrics"
            ),
            "final_mse": final_mse,
            "warmup_mse": knowledge.get("warmup_mse"),
            "final_nll": knowledge.get("val_loss"),
        },
    )


def save_figure(folder: str, key: str, fig: Union[plt.Figure, str]) -> str:
    """Write a figure into an organism's folder, or copy one already written.

    Must accept a path as well as a Figure. Sequential runs spill the state to
    disk at the point the population forks, which is after the plotting genes,
    so a figure becomes a file name there. save_figure has no matching load, so
    it stays a string on resume -- and calling .savefig on it when the organism
    finally saves would crash the run at its very last step.

    Args:
        folder: Destination folder.
        key: State key the figure is stored under.
        fig: A matplotlib Figure, or the path to one already saved.

    Returns:
        The path the figure now lives at.
    """
    path = f"{folder}/{key}.png"
    if isinstance(fig, str):
        # Already saved by an earlier call, which returns a full path.
        if os.path.abspath(fig) != os.path.abspath(path):
            os.makedirs(folder, exist_ok=True)
            shutil.copyfile(fig, path)
        return path
    fig.savefig(path, bbox_inches="tight")
    plt.close(fig)
    return path


def create_model_space(max_timestamp: int, min_timestamp: int) -> Tuple[list, dict, dict]:
    """The pipeline the GA searches: genes, hyperparameter ranges and save/load functions.

    Args:
        max_timestamp: Latest bar; negative is relative to now, 0 is now.
        min_timestamp: Earliest bar; negative is relative to now.

    Returns:
        (model_space, hyperparam_space, save_load_funcs) for ModelTuner.
    """
    hyperparam_space = {
        # Everything from create/load_model onward forks after the data
        # pipeline, so opening these costs no extra preprocessing -- the run
        # is pop_size trainings whether they are open or pinned.
        # Not below 64: validation noise is sqrt(2/(VAL_BATCHES*batch_size)),
        # and 32 puts it at 1.1%, above the gaps early stopping judges.
        "batch_size": DiscreteOrdinal([64, 128]),  # neural net batch size
        "embedding_model_name": DiscreteOrdinal(["all-MiniLM-L6-v2"]),  # sentence-transformer model for news
        # for price_change_offset...
        # when aggregation is minutes, seconds ahead of current row for calculating percent changes
        # when aggregation is hours, rows ahead of current row for calculating percent changes
        # TODO fix this ^ nonsense. Go to rows only because it skips over closed market hours
        # Cut from 24/12 to 3/3. Within-bar rank correlation against the target
        # is concentrated at the short end: Newey-West t of -5.29 at lag 2
        # against -1.80 at lag 12 and -0.80 at lag 24. The deep lookbacks were
        # contributing mostly noise, and each one costs four columns.
        # Reopened, but narrowly. Every gene consumed by load_data multiplies
        # the number of distinct data pipelines the run must build, each with
        # its own ~250s query and its own spill to disk. The original
        # range(24, 73) x [5, 10, 15] x three offsets x two target types is 882
        # pipelines, at which point almost every organism has its own and ezmt's
        # prefix cache -- which only pays when organisms share a prefix -- does
        # nothing. These four lists give 2 x 2 x 3 x 2 = 24.
        "max_window": DiscreteOrdinal(
            [3, 12]  # range(24, 73)
        ),  # maximum row behind current row to see trends
        "num_windows": DiscreteOrdinal(
            [3, 6]  # [5, 10, 15]
        ),  # number of points in time behind current row to compare for trends
        # At least 1: require_news needs a news column.
        "num_news": DiscreteOrdinal(
            [1, 2, 3]
        ),  # number of news articles previous to the current row to include
        # News feature groups, each switchable so a run shows which ones help.
        "include_news_source": DiscreteOrdinal([False, True]),
        "include_news_attention": DiscreteOrdinal([False, True]),
        "include_event_types": DiscreteOrdinal([False, True]),
        "include_sentiment_aggregates": DiscreteOrdinal([False, True]),
        "news_feature_window": DiscreteOrdinal([6 * 60 * 60, 24 * 60 * 60, 72 * 60 * 60]),
        # PINNED-EARLY GENE. Train only on bars with an article inside
        # news_history_threshold. At 24h that is 43% of watchlist bars; across
        # all companies it was 2.8%, which is why news never registered. Pinned
        # to True for one run to see if the network can use news at all.
        "require_news": DiscreteOrdinal(
            [True]  # [False, True]
        ),
        # PINNED-EARLY GENE. Consumed by load_data, the very first gene, so its
        # value is part of every organism's DNA prefix. ezmt keys its result cache
        # on dna2str(), which stringifies the raw float, and ContinuousRange.sample()
        # returns an unrounded random.uniform() — so even a 1e-8-wide range gives
        # every organism a distinct key and defeats the cache entirely, making each
        # organism re-run the whole data pipeline and hold its own copy of the state.
        # Any gene consumed before create/load_model must be DiscreteOrdinal.
        "news_history_threshold": DiscreteOrdinal(
            [24 * 60 * 60]  # [5 * 24 * 60 * 60]
        ),  # The oldest a news article could be
        # The one early gene deliberately left open, and the reason the tuner runs
        # sequentially. The network is trained on this horizon but the engine
        # rebalances hourly, and the prediction only ranks the next bar
        # (Spearman +0.019, t=2.13; noise by bar 3) — so the horizon it is trained
        # on may simply be the wrong one. Forking here means three data pipelines
        # and three trained models, which will not fit in memory at once.
        # Now counted in session bars rather than wall-clock hours, so these
        # mean: the next bar you could actually trade, about this time tomorrow,
        # and three trading days out. The old 24 was 24 wall-clock hours, which
        # spanned an overnight gap and reached into Monday from a Friday.
        #
        # These must stay a subset of RISK_ADJUSTED_OFFSETS: a risk-adjusted
        # target divides by the volatility of returns over the same number of
        # bars, and CompanyBarMetrics stores one column per supported offset.
        # 1 is dropped: measured at a median of -0.006225 over ten organisms
        # against +0.000222 at 7 and +0.000679 at 21. Rebalancing every bar pays
        # the spread too often to survive it.
        "target_offset": DiscreteOrdinal(
            [7, 21]  # 1 loses money after costs
        ),
        # Pinned to the raw return. Searched once over 48 organisms and the
        # two were a tie on medians (0.000329 against 0.000248) with the winner
        # on "return", so the fork is no longer worth doubling the pipelines --
        # that budget buys network and loss-shaping genes instead. Reopen by
        # restoring list(TARGET_TYPES).
        "target_type": DiscreteNonOrdinal([TARGET_RETURN]),
        "include_close_ratio": DiscreteOrdinal(
            [True]  # [True, False]
        ),  # include ratio of current close to past close
        "include_cv_close_ratio": DiscreteOrdinal(
            [True]  # [True, False]
        ),  # include coef var of close data from past to current
        "include_avg_volume_ratio": DiscreteOrdinal(
            [True]  # [True, False]
        ),  # include avg volume from past to current
        "include_cv_volume_ratio": DiscreteOrdinal(
            [True]  # [True, False]
        ),  # include coef car of volume from past to current
        "max_one_hot_categories": DiscreteOrdinal(
            [20]
        ),  # maximum number of categories/columns will be created per original column when one-hot encoding
        # --- Network genes, all pinned to the best organism found by the
        # architecture search (H:/organisms/holdout_180d/2026-08-22_12-22-38).
        # Searching network shape is finished: between-organism spread was no
        # larger than the run-to-run variation of an identical genome, so the
        # remaining uncertainty is in how predictions become trades, not in the
        # network. Pinning these puts the whole search budget on the trading genes
        # and lets organisms sharing a target_offset share one trained model.
        # Reopened. These were pinned when the feature set was 48 own-company
        # lag columns; this run cuts that to 12 and adds 30 market and industry
        # columns, so the network shape that won under the old inputs is not
        # obviously right for these. Opening them costs nothing extra: every one
        # of these is consumed at or after the model gene, so the data pipeline
        # stays a single shared branch and the number of trainings is capped by
        # pop_size however many genes are open.
        # Discrete, not ContinuousRange, even though these are consumed at or
        # after the model gene rather than in the data pipeline. ezmt keys its
        # cache on dna2str(), which stringifies the raw float, so a continuous
        # value here gives every organism a unique model DNA and no two ever
        # share a trained model -- pop_size trainings instead of a handful.
        # Discrete options let organisms that draw the same shape share one.
        "n_hidden_layers": DiscreteOrdinal([2, 3, 4, 6]),
        "hidden_dim": DiscreteOrdinal([250, 500, 750]),
        "dropout_rate": DiscreteOrdinal([0.0, 0.05, 0.1, 0.15]),
        "learning_rate": DiscreteOrdinal([3e-4, 1e-3, 3e-3]),
        # PINNED-EARLY GENE (filter_out_missing_data) — see news_history_threshold.
        # Zero: a row with any null at all is dropped rather than filled.
        #
        # Measured on the 180-day frame, 1.45% of rows carry a null and they
        # account for 0.0345% of cells -- 51,780 of 150 million. Almost all of
        # them are the first bars of a company's series, where a lag ratio has
        # nothing to look back at, so the value is not missing, it does not
        # exist. Filling it invents data; dropping the row states the truth.
        #
        # It also removes MissForest from the run. impute already skips a frame
        # with no nulls, so at this threshold it returns immediately instead of
        # fitting random forests across 2.83M rows to reconstruct fifty thousand
        # cells -- about 20 of the 32 hours generation 1 was going to cost.
        "missing_data_%_threshold": DiscreteOrdinal(
            [0]  # [0.05, 0.1, 0.2]
        ),  # threshold of % of missing data to remove pt.
        # 30 passes of BATCHES_BEFORE_VALIDATION is a little over one epoch, so
        # a model has to stop improving across a whole pass over the data before
        # training ends, rather than across a fifth of one. Sized with margin
        # because epoch length moves with the data: 25,035 batches this run,
        # 23,989 the last.
        # Not below 30: patience counts validation passes, so 30 x
        # BATCHES_BEFORE_VALIDATION is the first value spanning a full epoch.
        # Anything shorter and every organism stops inside epoch 1 again.
        "patience": DiscreteOrdinal(
            [30, 45, 60]
        ),
        # PINNED-EARLY GENES (drop_near_zero) — see news_history_threshold.
        "max_drop_prob": DiscreteOrdinal(
            [0.0]  # [0.0, 0.3, 0.6]
        ),  # probability of dropping a target=0 row (decays to 0 by zero_width); 0 = disabled
        "zero_width": DiscreteOrdinal(
            [0.01]  # [0.001, 0.05]
        ),  # |target| distance at which drop probability reaches 0
        # 1.0 leaves the loss symmetric, matching the defaults in nn_model. Widen
        # these to re-enable the asymmetric quadrant weighting.
        "negative_pair_weight": DiscreteOrdinal(
            [0.5, 1.0]
        ),  # loss weight when both target and prediction are negative (0 = ignore magnitude)
        # Opened deliberately. The last run's traded predictions were right
        # 41.8% of the time against 47.8% across the whole validation set, so
        # the selection layer is picking losers -- and this is the only gene
        # that penalises exactly that: predicting up when the move is down.
        "false_positive_weight": DiscreteOrdinal(
            [1.0, 1.5, 2.0]
        ),  # loss weight when target is negative but prediction is positive (buying a loser)
        # --- Pre-trunk subnetworks (0 layers = passthrough) ---
        # Pinned with the rest of the network. The search already answered whether
        # they earn their parameters: only the numeric subnet survived, at 2
        # layers. The three width_mults below sit on 0-layer subnets, so they are
        # inert — kept at their winning values so the DNA string stays readable
        # against the organism this was pinned from.
        "numeric_subnet_n_layers": DiscreteOrdinal([1, 2, 3]),
        "numeric_subnet_width_mult": DiscreteOrdinal([0.5, 1.0, 2.0]),
        # Was pinned to 0 while news reached 2.8% of bars. Every row now has an
        # article (require_news), so 0 is excluded: this run tests the text.
        "text_subnet_n_layers": DiscreteOrdinal([1, 2]),  # [0, 1, 2, 3]
        "text_subnet_width_mult": DiscreteOrdinal([0.3]),
        # --- Post-trunk heads (0 layers = bare nn.Linear) ---
        # Both reopened. The uncertainty head had no capacity at all, which made
        # the two new industry volatility columns unusable for what they are
        # for; a bare Linear cannot combine them with anything.
        "y_subnet_n_layers": DiscreteOrdinal([0, 1, 2]),
        "y_subnet_width_mult": DiscreteOrdinal([0.5, 1.0, 2.0]),
        "uncertainty_subnet_n_layers": DiscreteOrdinal([1, 2]),
        "uncertainty_subnet_width_mult": DiscreteOrdinal([0.5, 1.0, 2.0]),
        # --- Two-phase (mean warm-up) training ---
        "warmup_max_epochs": DiscreteOrdinal(
            [10]  # [0, 3, 5, 8]
        ),  # cap on mean-only warm-up epochs; 0 = today's single-phase training.
        # Warm-up ends adaptively (via warmup_patience) whenever MSE plateaus,
        # not necessarily after running this many epochs.
        "warmup_patience": DiscreteOrdinal([8, 12, 20]),
        # How much the variance head may mute the mean. Gaussian NLL divides the
        # squared mean error by the predicted variance, so inflating it on hard
        # examples is cheaper than predicting them -- and 31 of 32 organisms in
        # the last run ended the NLL phase with a worse mean than the MSE
        # warm-up had already reached. 0 is that behaviour; 1 cancels the
        # division so the mean trains as it would under MSE while the variance
        # head still learns.
        "nll_beta": DiscreteOrdinal([0.0, 0.5, 1.0]),
        # Which validation number picks the checkpoint. nll_beta stops the NLL
        # phase wrecking the mean, but the kept model is still whichever scored
        # best on the selection metric -- so with NLL selection a repaired mean
        # never gets chosen. The two only work together. MSE picks on the mean alone.
        "early_stopping_metric": DiscreteNonOrdinal(list(EARLY_STOPPING_METRICS)),
        # Inverse-density sample weights: upweight the rare large moves, which
        # are the only ones the strategy ever acts on. Implemented all along in
        # _build_targets_and_weights and never once switched on.
        "use_weights": DiscreteOrdinal([False, True]),
        "max_sample_weight": DiscreteOrdinal([5.0, 10.0]),
        # --- Trading genes. All consumed by trading_policy, the last gene, so
        # every organism sharing a target_offset shares one trained model and
        # forks only here: one extra organism costs one extra backtest.
        # ContinuousRange is safe this late for the same reason — an unrounded
        # float in the DNA string only splits the cache at the final gene.
        # Names checked against the state keys these genes see (policy, score,
        # trade_log, predictions, raw_price_data): ezmt resolves an argument from
        # state before hyperparameters, so a collision would silently shadow the
        # gene with a DataFrame.
        "selection_rule": DiscreteNonOrdinal(
            ["positive", "drop_worst", "top_fraction",
             "absolute_threshold", "information_ratio"]
        ),
        "drop_fraction": ContinuousRange(0.0, 0.75),  # for drop_worst
        "keep_fraction": ContinuousRange(0.05, 1.0),  # for top_fraction
        # In the target's own units, so its meaning moves with target_type: a
        # percentage move under "return", a multiple of the company's own
        # volatility under "risk_adjusted". 0.02 was a 2% bar; as sigmas it is
        # a threshold of essentially zero, so the range has to cover both and
        # the useful part differs by branch.
        "min_prediction": ContinuousRange(0.0, 0.5),  # for absolute_threshold
        # Unchanged, because the information ratio is scale-free: it divides the
        # prediction by its own predicted standard deviation, and both are in
        # whatever units the target is, so they cancel.
        "min_ratio": ContinuousRange(0.0, 0.05),  # for information_ratio
        "weighting_rule": DiscreteNonOrdinal(
            ["equal", "proportional", "inverse_variance"]
        ),
        "weighting_aggressiveness": ContinuousRange(0.5, 3.0),  # for proportional
        "max_position_weight": ContinuousRange(0.02, 0.25),
    }
    save_load_funcs = {
        # Without an explicit handler ThePickler pickles each embedding array
        # separately, producing tens of thousands of tiny files per organism.
        "embedding_lookup": {
            "save": save_embedding_lookup,
            "load": load_embedding_lookup,
        },
        "model_state_dict": {"save": save_torch_state, "load": load_torch_state},
        "optimizer_state_dict": {"save": save_torch_state, "load": load_torch_state},
        "scatter_figure": {"save": save_figure},
        "pred_hist_figure": {"save": save_figure},
        "loss_history_figure": {"save": save_figure},
        "trading_figure": {"save": save_figure},
    }
    model_space = [
        {
            "name": "load_data",
            "train": {
                "func": load_data,
                "kwargs": {
                    "min_timestamp": min_timestamp,
                    "max_timestamp": max_timestamp,
                    "max_window": "max_window",
                    "num_windows": "num_windows",
                    "num_news": "num_news",
                    "news_history_threshold": "news_history_threshold",
                    "include_news_source": "include_news_source",
                    "include_news_attention": "include_news_attention",
                    "include_event_types": "include_event_types",
                    "include_sentiment_aggregates": "include_sentiment_aggregates",
                    "news_feature_window": "news_feature_window",
                    "target_offset": "target_offset",
                    "target_type": "target_type",
                    "include_close_ratio": "include_close_ratio",
                    "include_cv_close_ratio": "include_cv_close_ratio",
                    "include_avg_volume_ratio": "include_avg_volume_ratio",
                    "include_cv_volume_ratio": "include_cv_volume_ratio",
                    "embedding_model_name": "embedding_model_name",
                    "include_after_hours": False,
                    # Trained on the universe the strategy can trade. Without
                    # it the model learned mostly from thin names it will never
                    # buy, whose moves are almost all their own noise: the
                    # market explains 5% of an average company's hourly
                    # variance against 24% of the fifty most traded.
                    "restrict_to_watchlist": True,
                    # Stated rather than left to the default so the logged DNA
                    # records whether a run had market context, and pinned
                    # rather than searched: these are consumed by the first
                    # gene, so a DiscreteOrdinal([True, False]) would fork the
                    # DNA prefix and double the number of data pipelines.
                    # experiments/ablate_industry_performance.py answers the
                    # same question in minutes on CPU.
                    "include_market_context": True,
                    "include_industry_context": True,
                },
                "outputs": ["structured_data", "embedding_lookup", "raw_price_data"],
            },
            "inference": {
                "func": load_data,
                "kwargs": {
                    "min_timestamp": -3600 * 24 * 14,
                    "max_window": "max_window",
                    "num_windows": "num_windows",
                    "num_news": "num_news",
                    "news_history_threshold": "news_history_threshold",
                    "include_news_source": "include_news_source",
                    "include_news_attention": "include_news_attention",
                    "include_event_types": "include_event_types",
                    "include_sentiment_aggregates": "include_sentiment_aggregates",
                    "news_feature_window": "news_feature_window",
                    "include_target": False,
                    "include_close_ratio": "include_close_ratio",
                    "include_cv_close_ratio": "include_cv_close_ratio",
                    "include_avg_volume_ratio": "include_avg_volume_ratio",
                    "include_cv_volume_ratio": "include_cv_volume_ratio",
                    "keep_latest_only": True,
                    "embedding_model_name": "embedding_model_name",
                    "include_after_hours": False,
                    # Trained on the universe the strategy can trade. Without
                    # it the model learned mostly from thin names it will never
                    # buy, whose moves are almost all their own noise: the
                    # market explains 5% of an average company's hourly
                    # variance against 24% of the fifty most traded.
                    "restrict_to_watchlist": True,
                    # Stated rather than left to the default so the logged DNA
                    # records whether a run had market context, and pinned
                    # rather than searched: these are consumed by the first
                    # gene, so a DiscreteOrdinal([True, False]) would fork the
                    # DNA prefix and double the number of data pipelines.
                    # experiments/ablate_industry_performance.py answers the
                    # same question in minutes on CPU.
                    "include_market_context": True,
                    "include_industry_context": True,
                },
                "outputs": ["structured_data", "embedding_lookup", "raw_price_data"],
            },
        },
        {
            "name": "keep_rows_with_news",
            "train": {
                "func": keep_rows_with_news,
                "args": ["structured_data"],
                "kwargs": {"is_news_required": "require_news"},
                "outputs": "structured_data",
            },
            # The model never saw a bar without news, so it does not trade one.
            "inference": {
                "func": keep_rows_with_news,
                "args": ["structured_data"],
                "kwargs": {"is_news_required": "require_news"},
                "outputs": "structured_data",
            },
        },
        {
            "name": "drop_near_zero",
            "train": {
                "func": drop_near_zero,
                "args": ["structured_data"],
                "kwargs": {
                    "max_drop_prob": "max_drop_prob",
                    "zero_width": "zero_width",
                },
                "outputs": "structured_data",
            },
            # inference is never target-filtered — no target column to drop by
        },
        {
            "name": "filter_out_missing_data",
            "train": {
                "func": filter_out_missing_data,
                "args": ["structured_data", "missing_data_%_threshold"],
                "kwargs": {
                    # An empty news slot is expected, not missing data.
                    "ignore_cols": ["symbol", "timestamp"],
                    "ignore_col_prefixes": ["news"],
                    "no_tolerance_cols": ["symbol", "timestamp", "target"],
                },
                "outputs": "structured_data",
            },
            "inference": {
                "func": filter_out_missing_data,
                "args": ["structured_data", "missing_data_%_threshold"],
                "kwargs": {
                    "ignore_cols": ["symbol", "timestamp"],
                    "ignore_col_prefixes": ["news"],
                    "no_tolerance_cols": ["symbol", "timestamp"],
                },
                "outputs": "structured_data",
            },
        },
        {
            "name": "split_data",
            "train": {
                "func": split_data,
                "args": ["structured_data"],
                "kwargs": {"split": TRAIN_FRACTION},
                "outputs": ["train_data", "test_data"],
            },
        },
        {
            "name": "clip_values",
            # "close" is excluded because clipping it is irreversible and it is
            # not a model feature. NON_FEATURE_COLS keeps it out of x_cols, so
            # the network never sees it; it is carried only so unscale_data and
            # the trading engine have a price. Winsorising it to the pooled p99
            # capped BRK.A at $852 against its real $760,782, while
            # raw_price_data - snapshotted in load_data before this gene - kept
            # the true value. The backtest then bought at the capped price and
            # marked at the real one, turning $543 into $485,000 on one position.
            # scale_data may still transform it: unscale_data reverses that.
            "train": {
                "func": clip_values,
                "args": ["train_data"],
                "kwargs": {
                    "test_df": "test_data",
                    "ignore_cols": [
                        "symbol", "timestamp", "hour_cos", "hour_sin", "close",
                    ],
                },
                "outputs": ["train_data", "test_data", "column_limits"],
            },
            "inference": {
                "func": clip_values,
                "args": ["structured_data"],
                "kwargs": {
                    "ignore_cols": [
                        "symbol", "timestamp", "hour_cos", "hour_sin", "close",
                    ],
                    "column_limits": "column_limits",
                },
                "outputs": ["structured_data", "_", "column_limits"],
            },
        },
        {
            "name": "scale_data",
            "train": {
                "func": scale_data,
                "args": ["train_data"],
                "kwargs": {
                    "test_df": "test_data",
                    "ignore_cols": [
                        "symbol",
                        "timestamp",
                        "hour_cos",
                        "hour_sin",
                    ],
                },
                "outputs": ["train_data", "test_data", "means", "stds"],
            },
            "inference": {
                "func": scale_data,
                "args": ["structured_data"],
                "kwargs": {
                    "means": "means",
                    "stds": "stds",
                    "ignore_cols": [
                        "symbol",
                        "timestamp",
                        "hour_cos",
                        "hour_sin",
                    ],
                },
                "outputs": ["structured_data", "_", "means", "stds"],
            },
        },
        {
            "name": "impute",
            "train": {
                "func": impute,
                "args": ["train_data"],
                "kwargs": {
                    "test_df": "test_data",
                    "ignore_cols": ["target", "symbol", "timestamp"],
                },
                "outputs": ["train_data", "test_data", "imputer"],
            },
            "inference": {
                "func": impute,
                "args": ["structured_data"],
                "kwargs": {
                    "imputer": "imputer",
                    "ignore_cols": ["symbol", "timestamp"],
                },
                "outputs": ["structured_data", "_", "imputer"],
            },
        },
        {
            "name": "one_hot_encode",
            "train": {
                "func": one_hot_encode,
                "args": ["train_data"],
                "kwargs": {
                    "test_df": "test_data",
                    "ignore_cols": ["target", "symbol", "timestamp"],
                    "max_categories": "max_one_hot_categories",
                },
                "outputs": ["train_data", "test_data", "one_hot_encoder"],
            },
            "inference": {
                "func": one_hot_encode,
                "args": ["structured_data"],
                "kwargs": {
                    "encoder": "one_hot_encoder",
                    "ignore_cols": ["symbol", "timestamp"],
                    "max_categories": "max_one_hot_categories",
                },
                "outputs": ["structured_data", "_", "one_hot_encoder"],
            },
        },
        {
            "name": "create_datasets",
            "train": {
                "func": create_datasets,
                "args": ["train_data", "embedding_lookup"],
                "kwargs": {
                    "test_data": "test_data",
                    "test_split_frac": EARLY_STOPPING_SHARE_OF_HOLDOUT,
                },
                "outputs": ["train_dataset", "test_dataset", "validation_dataset"],
            },
            "inference": {
                "func": create_datasets,
                "args": ["structured_data", "embedding_lookup"],
                "kwargs": {
                    "use_weights": "use_weights",
                    "max_weight": "max_sample_weight",
                },
                "outputs": ["inference_dataset"],
            },
        },
        {
            "name": "get_structured_input_dim",
            "train": {
                "func": get_num_x_columns,
                "args": ["train_data"],
                "kwargs": {
                    # Must match what the datasets actually treat as features,
                    # or the model is built with the wrong input dimension.
                    "ignore_cols": sorted(NON_FEATURE_COLS),
                    "num_news": "num_news",
                    "embedding_lookup": "embedding_lookup",
                },
                "outputs": "structured_input_dim",
            },
        },
        {
            "name": "get_text_input_dim",
            "train": {
                "func": get_text_input_dim,
                "args": ["train_data"],
                "kwargs": {
                    "num_news": "num_news",
                    "embedding_lookup": "embedding_lookup",
                },
                "outputs": ["text_input_dim"],
            },
        },
        {
            "name": "create/load_model",
            "train": {
                "func": create_model,
                "args": [
                    "structured_input_dim",
                    "n_hidden_layers",
                    "hidden_dim",
                    "dropout_rate",
                ],
                "kwargs": {
                    "text_input_dim": "text_input_dim",
                    "numeric_subnet_n_layers": "numeric_subnet_n_layers",
                    "numeric_subnet_width_mult": "numeric_subnet_width_mult",
                    "text_subnet_n_layers": "text_subnet_n_layers",
                    "text_subnet_width_mult": "text_subnet_width_mult",
                    "y_subnet_n_layers": "y_subnet_n_layers",
                    "y_subnet_width_mult": "y_subnet_width_mult",
                    "uncertainty_subnet_n_layers": "uncertainty_subnet_n_layers",
                    "uncertainty_subnet_width_mult": "uncertainty_subnet_width_mult",
                },
                "outputs": ["model"],
                "run_in_parent_process": True,  # model is not pickleable
            },
            "inference": {
                "func": load_model,
                "args": [
                    "model_state_dict",
                    "optimizer_state_dict",
                    "epoch",
                    "structured_input_dim",
                    "n_hidden_layers",
                    "hidden_dim",
                    "dropout_rate",
                ],
                "kwargs": {
                    "text_input_dim": "text_input_dim",
                    "numeric_subnet_n_layers": "numeric_subnet_n_layers",
                    "numeric_subnet_width_mult": "numeric_subnet_width_mult",
                    "text_subnet_n_layers": "text_subnet_n_layers",
                    "text_subnet_width_mult": "text_subnet_width_mult",
                    "y_subnet_n_layers": "y_subnet_n_layers",
                    "y_subnet_width_mult": "y_subnet_width_mult",
                    "uncertainty_subnet_n_layers": "uncertainty_subnet_n_layers",
                    "uncertainty_subnet_width_mult": "uncertainty_subnet_width_mult",
                },
                "outputs": ["model", "optimizer", "epoch"],
            },
        },
        {
            "name": "train/predict",
            "train": {
                "func": train_model,
                "args": [
                    "model",
                    "train_dataset",
                    "test_dataset",
                    "batch_size",
                    MAX_EPOCHS,
                ],
                "kwargs": {
                    "lr": "learning_rate",
                    "patience": "patience",
                    "batches_before_validation": BATCHES_BEFORE_VALIDATION,
                    "val_batches": VAL_BATCHES,
                    "negative_pair_weight": "negative_pair_weight",
                    "false_positive_weight": "false_positive_weight",
                    "warmup_max_epochs": "warmup_max_epochs",
                    "warmup_patience": "warmup_patience",
                    "nll_beta": "nll_beta",
                    "early_stopping_metric": "early_stopping_metric",
                },
                "outputs": [
                    "model_state_dict",
                    "optimizer_state_dict",
                    "epoch",
                    "val_loss",
                    "predictions",
                    "train_loss_history",
                    "val_loss_history",
                    "warmup_mse",
                ],
                "gpu": True,
            },
            "inference": {
                "func": infer,
                "args": ["model", "inference_dataset"],
                "outputs": "predictions",
            },
        },
        {
            "name": "unscale_data",
            "func": unscale_data,
            "args": ["predictions", "means", "stds"],
            "outputs": "predictions",
            "run_in_parent_process": True,  # TODO this step should not have to pickle model and pass to another process
            # TODO Also model shouldn't be pickled in the first place
        },
        {
            "name": "plot_training",
            "train": {
                "func": plot_training,
                "args": ["predictions", "train_loss_history", "val_loss_history"],
                "outputs": ["scatter_figure", "pred_hist_figure", "loss_history_figure"],
                "run_in_parent_process": True,
            },
        },
        {
            "name": "check_data_quality",
            "train": {
                "func": run_data_quality_checks,
                "args": ["train_data", "train_loss_history", "val_loss_history"],
                "kwargs": {
                    "ignore_cols": ["symbol", "timestamp", "target"],
                    "predictions": "predictions",
                },
                "outputs": ["data_quality_report"],
                "run_in_parent_process": True,
            },
            "inference": None,
        },
        {
            "name": "infer_validation",
            "train": {
                "func": infer,
                "args": ["model", "validation_dataset"],
                "outputs": "validation_predictions",
                "run_in_parent_process": True,
            },
        },
        {
            "name": "unscale_validation",
            "train": {
                "func": unscale_data,
                "args": ["validation_predictions", "means", "stds"],
                "outputs": "validation_predictions",
                "run_in_parent_process": True,
            },
        },
        # Placed before trading_policy on purpose: it consumes no trading
        # hyperparameter, so it renders identically for every organism sharing a
        # target_offset and runs once per branch rather than once per organism.
        # That is a property of this configuration, not of the gene — ezmt shares
        # a gene only when every preceding gene renders identically too, which is
        # what test_the_benchmark_runs_once_per_target_offset pins down.
        {
            "name": "naive_benchmark",
            "train": {
                "func": run_naive_benchmark,
                "args": ["validation_predictions", "raw_price_data"],
                "kwargs": {
                    "rebalance_interval_hours": 1,
                    "allow_intraday": False,
                    "stop_loss_pct": 0.1,
                },
                "outputs": ["naive_bar_returns"],
                "run_in_parent_process": True,
            },
        },
        {
            "name": "trading_policy",
            "train": {
                "func": train_trading_policy,
                "args": ["validation_predictions", "raw_price_data"],
                "kwargs": {
                    "rebalance_interval_hours": 1,
                    "allow_intraday":False,
                    "stop_loss_pct": 0.1,
                    "selection_rule": "selection_rule",
                    "drop_fraction": "drop_fraction",
                    "keep_fraction": "keep_fraction",
                    "min_prediction": "min_prediction",
                    "min_ratio": "min_ratio",
                    "weighting_rule": "weighting_rule",
                    "weighting_aggressiveness": "weighting_aggressiveness",
                    "max_position_weight": "max_position_weight",
                },
                "outputs": [
                    "policy", "score", "trade_log", "bar_returns",
                    "selected_classification_metrics",
                ],
                "run_in_parent_process": True,
            },
            "inference": {
                "func": apply_trading_policy,
                "args": ["predictions", "policy"],
                "outputs": ["recommendations"],
                "run_in_parent_process": True,
            },
        },
        {
            "name": "plot_trading",
            "train": {
                "func": plot_equity_curves,
                "args": ["bar_returns", "naive_bar_returns"],
                "outputs": ["trading_figure"],
                "run_in_parent_process": True,
            },
        },
    ]
    return model_space, hyperparam_space, save_load_funcs


# TODO
#  Hyperparams for imputation
#  See DataCompiler for more to-do items
#  pytorch model should not be pickled after training because an inference function creates it
#  log states should save entire model, but use should be able to choose after which steps

