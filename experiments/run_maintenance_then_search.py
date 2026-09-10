"""Bring the data up to date, then search, in one process.

Chained rather than run as two commands because maintenance takes hours and the
search cannot start until the backup has released the database. One process
means a session ending does not strand the second half.

The search still refuses to start if maintenance left either precomputed table
short of the window -- require_context checks that independently of whether the
maintenance steps reported success.
"""

import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _HERE)
from _common import use_project_root

use_project_root()

import asyncio
import logging

from experiments.run_wide_search import launch
from src.data_access.dao_manager import dao_manager
from src.utils.maintenance import run_maintenance

_log = logging.getLogger("run_maintenance_then_search")


async def main() -> None:
    """Run maintenance, report it, then search."""
    await dao_manager.initialize()
    try:
        results = await run_maintenance()
        for label, outcome in results.items():
            print(f"{label:22s} {outcome}", flush=True)
        failed = [label for label, outcome in results.items()
                  if outcome.startswith("failed")]
        if failed:
            # Not fatal on its own: the steps the search depends on are checked
            # directly by require_context, which raises if they fell short.
            _log.warning("Maintenance steps failed: %s", ", ".join(failed))
        await launch()
    finally:
        await dao_manager.db.close()


if __name__ == "__main__":
    asyncio.run(main())
