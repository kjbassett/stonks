"""Database upkeep, individually and as one ordered run."""

import logging
import time
from functools import partial
from typing import Awaitable, Callable, Dict, List, Tuple

from src.data_access.dao_manager import dao_manager
from src.utils.market_calendar import earliest_market_time
from webrock.decorator import plugin

from src.utils.pause import is_stop_requested, wait_while_paused

_log = logging.getLogger("utils.maintenance")

DEFAULT_BACKUP_PATH = "H:/databases"


@plugin()
async def clean_data() -> None:
    """Delete rows older than the retention cutoff from every DAO that supports it."""
    await dao_manager.clean_data(earliest_market_time())


@plugin(backup_path={"ui_element": "textbox", "default": DEFAULT_BACKUP_PATH})
async def backup_db(backup_path: str = DEFAULT_BACKUP_PATH) -> None:
    """Back up the database to a timestamped file in backup_path.

    Args:
        backup_path: Directory to write the backup into.
    """
    await dao_manager.db.backup(backup_path)


@plugin()
async def recreate_indices() -> None:
    """Drop and rebuild every user-defined index."""
    await dao_manager.db.recreate_all_indices()


@plugin()
async def optimize_db() -> str:
    """Checkpoint the WAL, VACUUM if fragmented, and run PRAGMA optimize."""
    return await dao_manager.db.optimize()


@plugin()
async def analyze_db() -> None:
    """Rebuild planner statistics for every table.

    PRAGMA optimize, which optimize_db runs, only analyses tables already
    touched on that connection -- so most tables have never had statistics. A
    12.8M row table without them once turned a 300s query into hours.
    """
    await dao_manager.db.execute_query("ANALYZE", query_type="INSERT")


def _ordered_steps(backup_path: str) -> List[Tuple[str, Callable[[], Awaitable]]]:
    """Every maintenance step, in the order they have to run.

    Imported here rather than at module scope: webrock scans this file for
    plugins at start-up, and the data sources pull in API clients.

    Args:
        backup_path: Directory the backup step writes into.

    Returns:
        (label, zero-argument coroutine function) pairs.
    """
    from src.aggregations.update_company_bar_metrics import update_company_bar_metrics
    from src.aggregations.update_industry_performance import update_industry_performance
    from src.aggregations.update_missing_aggregations import update_hourly_aggregations
    from src.data_sources.corporate_actions import sync_split_adjustments
    from src.data_sources.market import fill_missing as fill_missing_trading_data
    from src.data_sources.news import fill_missing as fill_missing_news
    from src.data_sources.news_embeddings import compute_news_embeddings
    from src.data_sources.watchlist import compute_watchlist
    from src.utils.market_calendar import update_market_calendar

    return [
        # Session boundaries first: every derived table below reads them.
        ("market calendar", update_market_calendar),
        # Before the fills, so a split's stale prices are cleared rather than
        # refetched around.
        ("split adjustments", sync_split_adjustments),
        # Before the fills too, so expired rows are not filled and then deleted.
        ("clean old data", clean_data),
        ("fill trading data", fill_missing_trading_data),
        ("fill news", fill_missing_news),
        ("news embeddings", compute_news_embeddings),
        # Reads TradingData; the two derived tables below read its output.
        ("hourly aggregations", update_hourly_aggregations),
        # Reads the aggregations, and decides both what gets streamed and what
        # the model trains on, so it has to be rebuilt before either.
        ("watchlist", compute_watchlist),
        ("industry performance", update_industry_performance),
        ("company bar metrics", update_company_bar_metrics),
        ("analyze", analyze_db),
        ("optimize", optimize_db),
        # Last: it closes and reopens the connection, and the backup should
        # contain everything above.
        ("backup", partial(backup_db, backup_path)),
    ]


async def run_maintenance(backup_path: str = DEFAULT_BACKUP_PATH) -> Dict[str, str]:
    """Run every maintenance step in order.

    A failing step is logged and recorded, and the run continues: every step is
    idempotent, and stopping would skip the backup.

    Args:
        backup_path: Directory the backup step writes into.

    Returns:
        Step label to "ok in Ns" or "failed: <error>".
    """
    results: Dict[str, str] = {}
    for label, step in _ordered_steps(backup_path):
        await wait_while_paused()
        if is_stop_requested():
            _log.warning("Stop requested; skipping the remaining steps.")
            results[label] = "skipped: stop requested"
            break
        started = time.monotonic()
        try:
            await step()
        except Exception as error:  # noqa: BLE001 - one bad step must not skip the backup
            _log.exception("Maintenance step %r failed", label)
            results[label] = f"failed: {error}"
            continue
        results[label] = f"ok in {time.monotonic() - started:.0f}s"
        _log.info("Maintenance step %r %s", label, results[label])
    return results


@plugin(backup_path={"ui_element": "textbox", "default": DEFAULT_BACKUP_PATH})
async def run_all_maintenance(backup_path: str = DEFAULT_BACKUP_PATH) -> Dict[str, str]:
    """Run the full maintenance sequence.

    Args:
        backup_path: Directory the backup step writes into.

    Returns:
        Step label to outcome.
    """
    return await run_maintenance(backup_path)


async def _main() -> None:
    """Stand up the DAOs, run maintenance, and close cleanly."""
    await dao_manager.initialize()
    try:
        for label, outcome in (await run_maintenance()).items():
            print(f"{label:22s} {outcome}")
    finally:
        await dao_manager.db.close()


if __name__ == "__main__":
    import asyncio

    asyncio.run(_main())
