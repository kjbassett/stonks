"""Train a population and save the best organism, for later threshold testing.

180-day window with the holdout weighted toward validation, so the saved
organism's validation_predictions span enough independent periods to evaluate a
threshold strategy. The previous 60-day run produced only 35 hour buckets, worth
about 1.5 independent periods against a ~24-bar target.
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
RUN_NAME = "holdout_180d"

_log = logging.getLogger("run_training")


async def main() -> None:
    await dao_manager.initialize()
    try:
        await run_genetic_algorithm(
            run_name=RUN_NAME,
            min_timestamp=-WINDOW_DAYS * 24 * 60 * 60,
            max_timestamp=0,
            log_states="false",
            organisms_dir="H:/organisms",
            notes=(
                f"{WINDOW_DAYS}-day window, 70/10/20 train/test/validation. "
                "Validation share doubled so threshold strategies can be "
                "evaluated over enough independent periods. Single generation: "
                "selection was measured to act on noise. Feature set uses "
                "scale-free bar shape instead of raw price levels."
            ),
        )
    finally:
        await dao_manager.db.close()


if __name__ == "__main__":
    asyncio.run(main())
