"""Rebuild a precomputed table in time windows.

Both derived tables -- IndustryPerformance and CompanyBarMetrics -- are filled
the same way: walk from the retention cutoff to now in fixed windows, recompute
each, and let the upsert absorb the overlap. Only the callable in the middle
differs, so the loop lives here rather than twice.
"""

import logging
from datetime import datetime
from typing import Awaitable, Callable

from webrock.pause import wait_if_paused

from src.utils.market_calendar import earliest_market_time

_log = logging.getLogger("aggregations.windowed_rebuild")

SECONDS_PER_HOUR = 3600


async def rebuild_in_windows(
    rebuild: Callable[[int, int], Awaitable],
    plugin_id: str,
    label: str,
    hours_per_query: int,
    lookback_hours: int = 0,
) -> None:
    """Call ``rebuild`` over consecutive time windows covering the retained range.

    Chunked by time only, never by company: an aggregate has to see all of its
    members at once, and a rolling window has to see its own history.

    Windows read further back than they write, so each recomputes bars an
    earlier window already covered. The writes are upserts, so that overlap
    costs time and changes nothing.

    Args:
        rebuild: Async callable taking (start, end) unix timestamps.
        plugin_id: Plugin id to check for a pause request between windows.
        label: Human name for the table, used in the log lines.
        hours_per_query: Size of each window in hours. Larger is fewer queries
            but a longer transaction.
        lookback_hours: Only rebuild this many hours back from now. 0 = all time.
    """
    window = SECONDS_PER_HOUR * hours_per_query
    now = int(datetime.now().timestamp())
    earliest = (
        max(earliest_market_time(), now - lookback_hours * SECONDS_PER_HOUR)
        if lookback_hours
        else earliest_market_time()
    )

    starts = list(range(earliest, now, window))
    _log.info("Rebuilding %s over %d window(s) of %dh",
              label, len(starts), hours_per_query)
    for index, start in enumerate(starts, 1):
        await wait_if_paused(plugin_id)
        await _rebuild_one_window(
            rebuild, label, start, start + window, index, len(starts)
        )
    _log.info("%s updated", label)


async def _rebuild_one_window(
    rebuild: Callable[[int, int], Awaitable],
    label: str,
    start: int,
    end: int,
    index: int,
    total: int,
) -> None:
    """Rebuild one window, logging how long it took.

    Args:
        rebuild: Async callable taking (start, end) unix timestamps.
        label: Human name for the table.
        start: Unix timestamp for the start of the window (inclusive).
        end: Unix timestamp for the end of the window (inclusive).
        index: 1-based index of this window.
        total: Total number of windows.
    """
    started = datetime.now().timestamp()
    await rebuild(start, end)
    _log.info(
        "[%d/%d] %s: rebuilt %s to %s in %.1fs",
        index, total, label,
        datetime.fromtimestamp(start).date(),
        datetime.fromtimestamp(end).date(),
        datetime.now().timestamp() - started,
    )
