"""Maintain the precomputed market and industry return table.

Must run *after* update_hourly_aggregations, since it reads
TradingDataAggregation. A bar built from a half-populated hour is silently wrong
rather than missing: the average is simply taken over fewer companies, and
nothing downstream can tell the difference.
"""

import logging

from webrock.decorator import plugin

from src.aggregations.windowed_rebuild import rebuild_in_windows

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
    await rebuild_in_windows(
        performance.update_missing_performance,
        UPDATE_PERFORMANCE_PLUGIN_ID,
        "industry performance",
        hours_per_query,
        lookback_hours,
    )
