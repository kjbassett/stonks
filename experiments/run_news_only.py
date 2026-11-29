"""Train only on bars with news, to see whether the network can use it at all.

Same budget as run_wide_search. What changed since that run:
- Checkpoints are selected on the mean's MSE or validation loss; rank
  correlation is gone, because the strategy acts on sign and magnitude.
- require_news pinned to True: every row has an article within
  news_history_threshold. num_news pinned to 1, text_subnet_n_layers [1, 2].
- News is attached in pandas, so num_news no longer costs a day per pipeline.
- Thin bars (<= 5 traded minutes) stay in every LAG/LEAD/rolling sequence and
  leave only as rows. CompanyBarMetrics and IndustryPerformance were rebuilt.

Scores are not comparable to earlier runs: the rows are a different population.
"""

import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _HERE)
from _common import use_project_root

use_project_root()

import asyncio

from src.data_access.dao_manager import dao_manager
from src.prediction.genetic_algorithm import run_genetic_algorithm
from experiments.run_costs_and_honest_clock import require_context

WINDOW_DAYS = 180
POP_SIZE = 16
GENERATIONS = 2
RUN_NAME = "news_only_180d"


async def launch() -> None:
    """Run the search. Assumes dao_manager is already initialised."""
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
            f"{WINDOW_DAYS}-day window, news-only rows (require_news), "
            "num_news [1, 2, 3], news feature groups and window searched, "
            "60/10/30 split, text subnet [1, 2], MSE/val-loss selection. "
            f"{POP_SIZE} organisms, {GENERATIONS} generations."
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
