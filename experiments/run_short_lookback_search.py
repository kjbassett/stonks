"""Search a three-bar lookback, an open network, and the industry context columns.

Three changes from run_strategy_search:

max_window and num_windows drop from 24/12 to 3/3. Within-bar rank correlation
against the target concentrates at the short end -- Newey-West t of -5.29 at
lag 2 against -1.80 at lag 12 and -0.80 at lag 24 -- so the deep lookbacks were
mostly adding columns.

The network genes are open again, because the feature set changed under them:
48 own-company lag columns became 12, plus 30 market and industry columns from
IndustryPerformance. The uncertainty head in particular goes from 0 layers to 1
or 2, since it had no capacity to use the two new volatility columns.

target_offset is pinned to 1. It is wall-clock hours rather than bars, so the
24 both previous runs selected spans an overnight gap and reaches into Monday
from a Friday afternoon -- roughly seven hours of actual trading. 1 is genuinely
the next hourly bar, which is the horizon a three-bar lookback is about.

Training schedule is the change under test. Every organism in every previous
run early-stopped a third of the way into epoch 1, because patience counts
validation passes rather than epochs: at 250 batches a pass, a patience of 20
covered a fifth of an epoch. Patience now spans a full pass over the data and
the validation signal is quieter than the gaps it judges (0.79% against 1.44%).

Cost: pinning target_offset collapses the data pipeline to a single branch, so
this run costs 1 pipeline and 8 trainings. Each training is expected to take
3-5x longer than before, which is the point. Generation 2 resumes from
generation 1's checkpoints and carries the best organism forward without
retraining it.

Only the winning organism is kept, and the temp tree is removed afterwards.

Requires IndustryPerformance to be populated over the same window. Run
update_industry_performance first; the columns join as NULL otherwise, and
filter_out_missing_data will quietly drop the rows rather than fail.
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

WINDOW_DAYS = 180
POP_SIZE = 8
GENERATIONS = 2
RUN_NAME = "trained_schedule_offset1_180d"

_log = logging.getLogger("run_short_lookback_search")


async def main() -> None:
    await dao_manager.initialize()
    try:
        await _warn_if_context_is_missing()
        await run_genetic_algorithm(
            run_name=RUN_NAME,
            min_timestamp=-WINDOW_DAYS * 24 * 60 * 60,
            max_timestamp=0,
            log_states="false",
            organisms_dir="H:/organisms",
            # Only the winner is kept. Saving every organism, plus the temp tree
            # holding each one's full state, was costing hundreds of GB per run
            # for branches whose scores the generation metrics already record.
            save_organisms="best",
            cleanup_temp=True,
            pop_size=POP_SIZE,
            generations=GENERATIONS,
            notes=(
                f"{WINDOW_DAYS}-day window, 70/10/20 train/test/validation. "
                "max_window 3, num_windows 3. Network genes reopened including "
                "the uncertainty head. Market and industry context columns from "
                "IndustryPerformance. target_offset pinned to 1, the next "
                "hourly bar. "
                "Scores are per-day compound return of the realised P&L against "
                "a naive equal-weight benchmark saved alongside."
            ),
        )
    finally:
        await dao_manager.db.close()


async def _warn_if_context_is_missing() -> None:
    """Log loudly if the context table cannot cover the training window.

    A missing row joins as NULL and is then dropped by filter_out_missing_data,
    so an unpopulated table costs training rows rather than raising.
    """
    rows = await dao_manager.db.execute_query(
        "SELECT MIN(date), MAX(date), COUNT(*) FROM IndustryPerformance",
        query_type="SELECT",
    )
    first, last, count = rows[0]
    if not count:
        _log.error("IndustryPerformance is empty. Run update_industry_performance "
                   "first or every context column will be NULL.")
        return
    _log.info("IndustryPerformance: %s rows, %s to %s", f"{count:,}", first, last)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    asyncio.run(main())
