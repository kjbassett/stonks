"""Search trading strategy across three prediction horizons.

The architecture search is finished, so every network gene is pinned and the
budget goes to the trading rules instead. target_offset is the one early gene
left open: the network is trained on a 24-bar target but the prediction only
ranks the next bar, and the engine rebalances hourly, so the horizon it trains
on may simply be the wrong one.

Cost, traced against the configured search space: the data pipeline and training
run three times, once per target_offset; the naive benchmark runs three times;
each of the twelve organisms costs one backtest. Generation 2 resumes all three
branches from the checkpoints generation 1 wrote, so it costs twelve more
backtests rather than three more trainings.

180 days rather than 60: sequential mode holds one pipeline at a time, and 60
days leaves the 20% validation split too thin to say anything about a strategy.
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
RUN_NAME = "strategy_search_180d"

_log = logging.getLogger("run_strategy_search")


async def main() -> None:
    await dao_manager.initialize()
    try:
        await run_genetic_algorithm(
            run_name=RUN_NAME,
            min_timestamp=-WINDOW_DAYS * 24 * 60 * 60,
            max_timestamp=0,
            log_states="false",
            organisms_dir="H:/organisms",
            save_organisms="all",
            notes=(
                f"{WINDOW_DAYS}-day window, 70/10/20 train/test/validation. "
                "Network genes pinned to holdout_180d/2026-08-22_12-22-38; "
                "target_offset searched over 1, 3 and 24; eight trading genes "
                "searched. Sequential execution with a disk-backed prefix cache. "
                "Scores are per-day compound return of the realised hourly P&L, "
                "against a naive equal-weight benchmark saved alongside."
            ),
        )
    finally:
        await dao_manager.db.close()


if __name__ == "__main__":
    asyncio.run(main())
