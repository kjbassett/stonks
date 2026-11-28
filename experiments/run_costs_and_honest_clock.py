"""Search a risk-adjusted target against a raw one, with trading costs charged.

Four changes from run_short_lookback_search, and the run exists to find out
whether any of them helps.

**Fills are no longer free.** paper_broker filled at the close with no slippage
model, and both fee settings are zero, so every previous score assumed free,
instant, infinitely liquid hourly rebalancing. A buy now lifts the offer and a
sell hits the bid, half a Corwin-Schultz spread either side. Median estimated
spread across the universe is 12.8 bp against a median hourly move of 120 bp.

**The clock is tradeable.** Bars exist for UTC hours 8-23 while the session is
14-20, and the target join had no session filter -- so about one training row in
seven was learning to predict a thin after-hours print. Every window function now
walks session bars only, and target_offset counts bars rather than wall-clock
hours: 1 is the next tradeable bar, 7 is about this time tomorrow, 21 is three
days. The old 24 was 24 wall-clock hours, which reached into Monday from a
Friday.

**The target can be risk-adjusted.** Per-name hourly volatility spans 6.3x
between the 10th and 90th percentile, so a pointwise loss on raw returns is ~40x
more sensitive to the jumpiest names -- and since volatility clusters hour to
hour while direction does not, the cheapest way to cut that loss is to predict
magnitude rather than direction. target_type is searched so the comparison lands
on identical folds inside one run.

**Four new features** from OHLCV already stored: Amihud illiquidity, signed
volume, Parkinson and Garman-Klass volatility, plus the spread estimate, the
volume-against-its-own-hour ratio and the overnight gap from CompanyBarMetrics.

**Cost.** Every gene load_data consumes is part of the DNA prefix, so each
distinct combination is a full rebuild: its own ~250s query, its own
preprocessing, its own spill to disk. max_window [3, 12] x num_windows [3, 6] x
target_offset [1, 7, 21] x target_type [return, risk_adjusted] is 24 pipelines.
A population of 24 samples roughly 15 of them. Expect this to run far longer
than the 8-organism single-pipeline runs before it.

**The score is not comparable to earlier runs.** Charging spread lowers every
score, so a lower number here does not mean anything regressed. run_naive_
benchmark goes through the same backtest_policy and pays the same spread, so
whether the strategy beats naive, and by what t-statistic, is what carries
across.

Requires both IndustryPerformance and CompanyBarMetrics populated over the same
window. Run update_industry_performance and update_company_bar_metrics first;
the columns join as NULL otherwise.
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
POP_SIZE = 24
GENERATIONS = 2
RUN_NAME = "costs_and_honest_clock_180d"

_log = logging.getLogger("run_costs_and_honest_clock")


# Fraction of the window's *available* trading days each precomputed table must
# cover. Measured against the days TradingDataAggregation actually holds rather
# than against a calendar estimate: market data typically lags the clock by a
# week or more, so a calendar denominator marks a complete backfill as
# incomplete. Not 1.0 because the newest bars are always slightly ahead of the
# last aggregation run.
MIN_CONTEXT_COVERAGE = 0.95


async def require_context(window_days: int) -> None:
    """Fail before training if either precomputed table misses the window.

    Checking non-emptiness is not enough, and this nearly went unnoticed: a
    backfill that stopped a year short leaves the table full and the window
    empty. IndustryPerformance joining as NULL costs some columns, which
    filter_out_missing_data absorbs quietly. CompanyBarMetrics is worse -- a
    risk-adjusted target divides by a column from it, so a missing row makes the
    target NULL, the magnitude filter drops the row, and an uncovered window
    yields *zero* training rows.

    Args:
        window_days: Days of history the run trains on.

    Raises:
        RuntimeError: If either table covers less than MIN_CONTEXT_COVERAGE of
            the window.
    """
    start = f"-{window_days} days"
    available = await _distinct_dates("TradingDataAggregation", start)
    if not available:
        raise RuntimeError(f"No trading data at all in the last {window_days} days")
    _log.info("%d trading days of market data in the window", available)

    for table in ("IndustryPerformance", "CompanyBarMetrics"):
        covered = await _distinct_dates(table, start)
        coverage = covered / available
        if coverage < MIN_CONTEXT_COVERAGE:
            raise RuntimeError(
                f"{table} covers {covered} of the {available} trading days that "
                f"have market data in the last {window_days} ({coverage:.0%}). "
                f"Run its update plugin over the window before training."
            )
        _log.info("%s covers %d of %d trading days (%.0f%%)", table, covered,
                  available, coverage * 100)


async def _distinct_dates(table: str, start: str) -> int:
    """Count distinct market days a table holds since a SQLite date modifier.

    Only MarketCalendar days count. Dates are UTC, so a Friday's after-hours
    bars land on Saturday and holiday-eve bars on the holiday; the session-only
    context tables can never cover those, and counting them failed a fully
    covered window at 94%.

    Args:
        table: Table name; must have a ``date`` column.
        start: A DATE() modifier such as "-180 days".

    Returns:
        The number of distinct dates.
    """
    rows = await dao_manager.db.execute_query(
        f"SELECT COUNT(DISTINCT date) FROM {table} WHERE date >= DATE('now', ?)"
        " AND date IN (SELECT date FROM MarketCalendar)",
        (start,), query_type="SELECT")
    return rows[0][0] if rows else 0


async def main() -> None:
    await dao_manager.initialize()
    try:
        await require_context(WINDOW_DAYS)
        await run_genetic_algorithm(
            run_name=RUN_NAME,
            min_timestamp=-WINDOW_DAYS * 24 * 60 * 60,
            max_timestamp=0,
            log_states="false",
            organisms_dir="H:/organisms",
            save_organisms="best",
            cleanup_temp=True,
            pop_size=POP_SIZE,
            generations=GENERATIONS,
            notes=(
                f"{WINDOW_DAYS}-day window, 70/10/20 train/test/validation. "
                "FILLS NOW PAY THE SPREAD (Corwin-Schultz, half either side), so "
                "scores are NOT comparable to any run before this one -- compare "
                "against the naive benchmark, which pays the same. "
                "target_offset counts SESSION BARS, not wall-clock hours: 1, 7, "
                "21. Lag features and the target both walk session bars only, so "
                "no row learns an after-hours print. "
                "target_type searched over raw return and risk-adjusted (return "
                "divided by the company's own trailing volatility at the same "
                "horizon). New features: Amihud illiquidity, signed volume, "
                "Parkinson and Garman-Klass volatility, spread estimate, volume "
                "against its own hour-of-day median, overnight gap. "
                "max_window [3, 12], num_windows [3, 6] -- 24 distinct data "
                "pipelines."
            ),
        )
    finally:
        await dao_manager.db.close()


if __name__ == "__main__":
    asyncio.run(main())
