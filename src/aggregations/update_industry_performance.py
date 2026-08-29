"""Maintain the precomputed market and industry return table.

Must run *after* update_hourly_aggregations, since it reads
TradingDataAggregation. A bar built from a half-populated hour is silently wrong
rather than missing: the average is simply taken over fewer companies, and
nothing downstream can tell the difference.
"""

import logging
from datetime import datetime
from typing import TYPE_CHECKING

from webrock.decorator import plugin
from webrock.pause import wait_if_paused

from src.utils.market_calendar import earliest_market_time

if TYPE_CHECKING:
    from src.data_access.IndustryPerformance import IndustryPerformance

_log = logging.getLogger("aggregations.industry_performance")

UPDATE_PERFORMANCE_PLUGIN_ID = (
    "src.aggregations.update_industry_performance.update_industry_performance"
)


@plugin()
async def update_industry_performance(
    hours_per_query: int = 720,
    lookback_hours: int = 0,
) -> None:
    """Recompute market and industry returns for every hourly bar in range.

    Chunked by time only, never by company: the whole point is a cross-sectional
    aggregate, so a bar has to see all of its members at once.

    Args:
        hours_per_query: Size of each time window in hours. Larger is fewer
            queries but a longer transaction; 720 (30 days) measured at ~2s.
        lookback_hours: Only rebuild this many hours back from now. 0 = all time.
    """
    # Deferred import: aggregations/ loads before data_access/, so dao_manager
    # has no DAOs yet at import time.
    from src.data_access.dao_manager import dao_manager

    performance = dao_manager.get_dao("IndustryPerformance")
    window = 3600 * hours_per_query

    now = int(datetime.now().timestamp())
    earliest = (
        max(earliest_market_time(), now - lookback_hours * 3600)
        if lookback_hours
        else earliest_market_time()
    )

    starts = list(range(earliest, now, window))
    _log.info(
        "Rebuilding industry performance over %d window(s) of %dh", len(starts), hours_per_query
    )
    for i, start in enumerate(starts, 1):
        await wait_if_paused(UPDATE_PERFORMANCE_PLUGIN_ID)
        await _process_window(performance, start, start + window, i, len(starts))

    _log.info("Industry performance updated")


async def _process_window(
    performance: "IndustryPerformance", start: int, end: int, index: int, total: int
) -> None:
    """Rebuild one time window, logging how long it took.

    Windows read further back than they write, so each one recomputes bars an
    earlier window already covered. The write is an upsert, so that overlap
    costs time and changes nothing.

    Args:
        performance: IndustryPerformance DAO.
        start: Unix timestamp for the start of the window (inclusive).
        end: Unix timestamp for the end of the window (inclusive).
        index: 1-based index of this window.
        total: Total number of windows.
    """
    t0 = datetime.now().timestamp()
    await performance.update_missing_performance(start, end)
    _log.info(
        "[%d/%d] Rebuilt %s to %s in %.1fs",
        index,
        total,
        datetime.fromtimestamp(start).date(),
        datetime.fromtimestamp(end).date(),
        datetime.now().timestamp() - t0,
    )
