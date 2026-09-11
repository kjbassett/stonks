"""Search the network and loss-shaping genes wide, on the two horizons that pay.

Spends the budget where it is cheap. Everything from create/load_model onward
forks after the data pipeline, so opening those genes costs no extra
preprocessing -- the run is pop_size trainings whether they are open or pinned.
Only load_data genes multiply pipelines, so those are narrowed to what the last
run measured as worth having.

Narrowed:
- target_offset drops 1, which had a median of -0.006225 over ten organisms
  against +0.000222 at 7 and +0.000679 at 21. Rebalancing every bar pays the
  spread too often to survive it.
- target_type pins to the raw return. The two tied on medians (0.000329 against
  0.000248) across 48 organisms and the winner used "return", so the fork is not
  worth doubling the pipelines.

Together those take the data pipelines from 24 to 8.

Opened, all free:
- batch_size, patience, warmup_patience -- the training schedule
- false_positive_weight and negative_pair_weight -- loss shaping
- the network genes were already open

false_positive_weight is the pointed one. The last run's traded predictions were
right 41.8% of the time against 47.8% across the whole validation set, so the
selection layer is picking losers, and this is the only gene that penalises
exactly that: predicting up when the move is down.

Scores are comparable to run 15 only in the loosest sense -- the spread
estimator was corrected between them, so every cost is lower. The naive
benchmark pays the same spread, so its t-statistic is what carries.
"""

import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _HERE)
from _common import use_project_root

use_project_root()

import asyncio
import logging

from src.data_access.dao_manager import dao_manager
from src.prediction.genetic_algorithm import run_genetic_algorithm
from experiments.run_costs_and_honest_clock import require_context

WINDOW_DAYS = 180
POP_SIZE = 32
GENERATIONS = 2
RUN_NAME = "wide_search_180d"

_log = logging.getLogger("run_wide_search")


async def launch() -> None:
    """Run the search. Assumes dao_manager is already initialised.

    Split from main so a caller that has other work to do first -- maintenance,
    say -- can share one process and one connection.
    """
    await require_context(WINDOW_DAYS)
    await run_genetic_algorithm(
        run_name=RUN_NAME,
        min_timestamp=-WINDOW_DAYS * 24 * 60 * 60,
        max_timestamp=0,
        log_states="false",
        organisms_dir="H:/organisms",
        save_organisms="best",
        cleanup_temp=True,
        pop_size=POP_SIZE,
        generations=GENERATIONS,
        notes=(
            f"{WINDOW_DAYS}-day window, 70/10/20 train/test/validation. "
            "SPREAD ESTIMATOR CORRECTED since run 15 (mean not median, "
            "session-boundary pairs dropped), so costs are lower and scores "
            "are not comparable to it -- compare the naive benchmark. "
            "target_offset [7, 21]; 1 dropped for losing money after costs. "
            "target_type pinned to raw return after the two tied. "
            "Network, training-schedule and loss-shaping genes open: "
            "batch_size, patience, warmup_patience, false_positive_weight, "
            "negative_pair_weight, plus the subnet sizes. "
            "NEW: nll_beta [0, 0.5, 1] controls how far the variance head may "
            "mute the mean -- 31 of 32 organisms in run 15 ended the NLL phase "
            "with a worse mean than their MSE warm-up. use_weights and "
            "max_sample_weight are genes for the first time; create_datasets "
            "had been ignoring the setting and weighting always. "
            "8 data pipelines, 32 organisms, 2 generations."
        ),
    )


async def main() -> None:
    """Stand up the DAOs, run the search, and close cleanly."""
    await dao_manager.initialize()
    try:
        await launch()
    finally:
        await dao_manager.db.close()


if __name__ == "__main__":
    asyncio.run(main())
