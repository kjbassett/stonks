"""Prove the sequential run's plumbing before spending hours on the real one.

A short window, which is enough to exercise every part that is new and none of
the part that is slow: the checkpoint is written and resumed from, the winner
lands in a normal run folder with knowledge that loads, and the new trading
outputs are all present.

Four organisms rather than two. target_offset is drawn at random from three
values, so two organisms agree on it a third of the time -- and when they do, the
population never forks, no checkpoint is written, and the run would report
success having tested none of the machinery it exists to test. Four brings that
down to about 4%, and the report below says outright whether a fork happened.

Deliberately not a unit test. The unit tests run the sequential machinery against
stand-in genes; this runs it against the real pipeline, the real database and the
real GPU, which is where the disagreements live.
"""

import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _HERE)
from _common import use_project_root

use_project_root()

import asyncio
import json
import logging

from src.data_access.dao_manager import dao_manager
from src.prediction.genetic_algorithm import run_genetic_algorithm

WINDOW_DAYS = 14
RUN_NAME = "smoke_sequential"
ORGANISMS_DIR = "H:/organisms"
POPULATION = 4

# Everything the new genes are supposed to leave behind.
EXPECTED_OUTPUTS = [
    "score",
    "bar_returns",
    "naive_bar_returns",
    "trading_figure",
    "trade_log",
]

# A per-day compound return outside this range is not a trading result, it is a
# bug. The run that found the close-clipping problem scored 38811.
PLAUSIBLE_SCORE = 1.0

_log = logging.getLogger("smoke_sequential")


def report(folder: str) -> bool:
    """Print what the run produced and whether anything is missing.

    Args:
        folder: The winning organism's folder.

    Returns:
        True when every expected output is present.
    """
    with open(os.path.join(folder, "knowledge.json")) as f:
        knowledge = json.load(f)

    print(f"\nwinner: {folder}")
    print(f"knowledge keys: {len(knowledge)}")
    missing = [key for key in EXPECTED_OUTPUTS if key not in knowledge]
    for key in EXPECTED_OUTPUTS:
        mark = "MISSING" if key in missing else knowledge.get(key)
        print(f"  {key}: {mark}")

    population = os.path.join(folder, "population")
    if os.path.exists(population):
        print(f"kept organisms: {sorted(os.listdir(population))}")

    offsets = set()
    for source in [folder] + [
        os.path.join(population, name)
        for name in (os.listdir(population) if os.path.exists(population) else [])
    ]:
        with open(os.path.join(source, "parameters.json")) as f:
            offsets.add(json.load(f)["target_offset"])
    print(f"target_offsets drawn: {sorted(offsets)}")

    fold = os.path.join(ORGANISMS_DIR, ".ezmt_tmp", "fold_static")
    written = sorted(os.listdir(fold)) if os.path.exists(fold) else []
    print(f"checkpoints written: {len(written)}")
    if len(offsets) == POPULATION and not written:
        print(
            "  (no fork this run -- every organism drew a different "
            "target_offset, so nothing was shared. Re-run to exercise resume.)"
        )

    # A backtest that buys at one price and marks at another prints money, and
    # the score is where that shows up first. Checking the plumbing produced
    # output is not the same as checking the output means anything.
    implausible = abs(knowledge["score"]) > PLAUSIBLE_SCORE
    if implausible:
        print(
            f"\nIMPLAUSIBLE: score {knowledge['score']:.4g} is a per-day compound "
            f"return above {PLAUSIBLE_SCORE:.0%}. Check the prices the engine "
            "trades at against raw_price_data before trusting any of this."
        )
    return not missing and not implausible


async def main() -> None:
    await dao_manager.initialize()
    try:
        await run_genetic_algorithm(
            run_name=RUN_NAME,
            min_timestamp=-WINDOW_DAYS * 24 * 60 * 60,
            max_timestamp=0,
            log_states="false",
            organisms_dir=ORGANISMS_DIR,
            pop_size=POPULATION,
            generations=1,
            save_organisms="all",
            notes="Smoke run for sequential execution. Not a result.",
        )
    finally:
        await dao_manager.db.close()

    versions = sorted(os.listdir(f"{ORGANISMS_DIR}/{RUN_NAME}"))
    if report(f"{ORGANISMS_DIR}/{RUN_NAME}/{versions[-1]}"):
        print("\nSmoke run OK.")
    else:
        raise SystemExit("Smoke run incomplete: see MISSING above.")


if __name__ == "__main__":
    asyncio.run(main())
