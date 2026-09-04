"""Maintain the precomputed per-company liquidity and volatility table.

Must run *after* update_hourly_aggregations, since it reads
TradingDataAggregation. Unlike IndustryPerformance it does not care whether an
hour is fully populated across companies -- every value is computed from one
company's own bars -- but it does need enough of that company's history behind
the window for its rolling windows to fill, which the DAO reads for itself.
"""

import logging

from webrock.decorator import plugin

from src.aggregations.windowed_rebuild import rebuild_in_windows

_log = logging.getLogger("aggregations.company_bar_metrics")

UPDATE_METRICS_PLUGIN_ID = (
    "src.aggregations.update_company_bar_metrics.update_company_bar_metrics"
)


@plugin()
async def update_company_bar_metrics(
    hours_per_query: int = 720,
    lookback_hours: int = 0,
) -> None:
    """Recompute spread, volatility and volume context for every session bar.

    Args:
        hours_per_query: Size of each time window in hours. Larger is fewer
            queries but a longer transaction and more memory, since each window
            is computed in pandas.
        lookback_hours: Only rebuild this many hours back from now. 0 = all time.
    """
    # Deferred import: aggregations/ loads before data_access/, so dao_manager
    # has no DAOs yet at import time.
    from src.data_access.dao_manager import dao_manager

    metrics = dao_manager.get_dao("CompanyBarMetrics")
    await rebuild_in_windows(
        metrics.update_missing_metrics,
        UPDATE_METRICS_PLUGIN_ID,
        "company bar metrics",
        hours_per_query,
        lookback_hours,
    )
