"""Per-company, per-bar liquidity and volatility, precomputed.

Three things the training query needs and cannot cheaply derive inline.

A **spread estimate**, because the backtest fills at the close for free. Schwab
charges $0 commission on listed stock, so the fee side is nearly right, but the
bid-ask spread is a real cost that appears on no fee schedule. Estimated from
high/low rather than quotes, which are not stored.

A **volatility scale**, because the target is a raw return and per-name hourly
volatility spans 6.3x between the 10th and 90th percentile. Squared error is
then ~40x more sensitive to the jumpiest names, and since volatility clusters
hour to hour while direction does not, the cheapest way to cut that loss is to
predict magnitude rather than direction. Dividing the target by this turns it
into a move measured in the stock's own sigmas.

**Context for volume and overnight moves**, which need a window over history.

Precomputed rather than derived per run for the reason IndustryPerformance is:
these are identical for every organism in a population, so computing them inline
would repeat the same scan on every branch of every run.

Everything here is backward-looking. A value attached to bar t is computable
from bars at or before t, and nothing reads forward -- which is worth stating
because the textbook form of the spread estimator does read forward, and using
it unchanged would leak the future into the training set.
"""

import logging
import math
from typing import Tuple

import numpy as np
import pandas as pd

from src.data_access.base_dao import BaseDAO
from src.data_access.db.async_database import AsyncDatabase
from src.data_access.DataCompiler import (
    RISK_ADJUSTED_OFFSETS,
    SESSION_BARS_CTE,
    SESSION_BARS_TABLE,
)

_log = logging.getLogger("data_access.company_bar_metrics")

# Bar offsets volatility is stored for. Imported rather than declared, so the
# columns written here and the divisors the training query asks for cannot drift
# apart: a mismatched denominator is wrong by a silent constant factor rather
# than by an error.
RETURN_STD_OFFSETS = RISK_ADJUSTED_OFFSETS

# Observations in the trailing volatility window, and the fewest that will
# produce a value. 50 session bars is about seven trading days.
RETURN_STD_WINDOW = 50
RETURN_STD_MIN_OBSERVATIONS = 20

# Smallest volatility that may be divided by. An unfloored divisor on a quiet
# name turns a normal move into an enormous target and poisons the loss.
MIN_RETURN_STD = 1e-4

# Bars averaged into one spread estimate. Corwin-Schultz is unbiased only in
# expectation, so a single pair is mostly noise -- about a third come out
# negative. 140 session bars is roughly a trading month, the horizon the authors
# average over.
SPREAD_AVERAGE_BARS = 140
SPREAD_MIN_OBSERVATIONS = 20

# Same-hour observations behind the volume norm. Grouped by hour, so these are
# trading days.
VOLUME_MEDIAN_DAYS = 20

# Corwin-Schultz denominator, 3 - 2*sqrt(2).
_CS_DENOMINATOR = 3.0 - 2.0 * math.sqrt(2.0)

# Extra history read before a requested window so the deepest rolling window can
# fill. The widest need is RETURN_STD_WINDOW observations of 21-bar returns,
# about 71 session bars or ten trading days; the medians want twenty. Sixty
# calendar days covers both with room for thinly-traded names and holidays.
LOOKBACK_BUFFER_SECONDS = 60 * 24 * 3600

# Days of metrics invalidated either side of a corporate action, matching
# IndustryPerformance. Prices here are unadjusted, so a split corrupts every
# window spanning its date.
SPLIT_CLEAR_DAYS_BEFORE = 2
SPLIT_CLEAR_DAYS_AFTER = 10


def return_std_column_names() -> list:
    """Every volatility column the table stores, in schema order."""
    return [f"return_std_{k}bar" for k in RETURN_STD_OFFSETS]


def value_column_names() -> list:
    """Every non-key column the table stores."""
    return (["spread_pct_est", "volume_to_hour_of_day_median_ratio",
             "overnight_gap_pct"] + return_std_column_names())


# date and hour mirror TradingDataAggregation's declarations exactly, for the
# reason IndustryPerformance documents: a TEXT-ordered index cannot serve an
# integer comparison, and the planner drops to a scan per outer row.
_CREATE_TABLE = f"""
CREATE TABLE IF NOT EXISTS CompanyBarMetrics (
    company_id      INTEGER NOT NULL,
    date            DATE    NOT NULL,
    hour            INTEGER NOT NULL,
    spread_pct_est  REAL,
    volume_to_hour_of_day_median_ratio REAL,
    overnight_gap_pct REAL,
    {", ".join(f"return_std_{k}bar REAL" for k in RETURN_STD_OFFSETS)},
    PRIMARY KEY (company_id, date, hour)
)
"""

# Session bars only, and drawn through the same CTE the training query uses.
# Imported rather than restated: if the two definitions of "a tradeable bar"
# ever drifted apart, the target and its own volatility divisor would be
# measured over different sequences and nothing would report an error.
_READ_BARS = f"""
WITH {SESSION_BARS_CTE}
SELECT t.company_id, t.date, t.hour, t.end,
       t.high, t.low, t.close, t.avg_volume, t.row_count
FROM {SESSION_BARS_TABLE} t
JOIN Company c ON t.company_id = c.id
LEFT JOIN Exchange e ON c.primary_exchange = e.market_id
LEFT JOIN TickerType tt ON c.ticker_type_id = tt.id
WHERE c.enabled = 1
  AND e.active IS NOT 0
  AND tt.enabled IS NOT 0
  AND t.row_count > 5
  AND t.close > 0
  AND t.high >= t.low
  AND t.end >= ?
  AND t.end <= ?
ORDER BY t.company_id, t.end
"""


def corwin_schultz_spread(
    high: pd.Series, low: pd.Series, date: pd.Series
) -> pd.Series:
    """Estimate the proportional bid-ask spread from consecutive bar ranges.

    One bar's range holds one bar of volatility plus the spread; two bars hold
    twice the volatility and the same spread. Solving those identifies the
    spread without a quote, and because it uses the ratio of the two windows the
    bar length cancels -- the formula is the same for minute or hour bars.

    Bar t is paired with t-1, not t+1 as published, so nothing reads forward.
    Estimates are returned raw: they are averaged before flooring, because the
    estimator is unbiased only in the mean.

    Args:
        high: Bar highs, ordered oldest first within one company.
        low: Bar lows, aligned with ``high``.
        date: Trading date per bar, to drop pairs spanning a session.

    Returns:
        Proportional spread per bar, negatives included. NaN on the first bar of
        each trading day and wherever a price is non-positive.
    """
    previous_high, previous_low = high.shift(1), low.shift(1)
    with np.errstate(divide="ignore", invalid="ignore"):
        beta = (np.log(previous_high / previous_low) ** 2
                + np.log(high / low) ** 2)
        two_bar_high = np.maximum(high, previous_high)
        two_bar_low = np.minimum(low, previous_low)
        gamma = np.log(two_bar_high / two_bar_low) ** 2
        alpha = ((np.sqrt(2.0 * beta) - np.sqrt(beta)) / _CS_DENOMINATOR
                 - np.sqrt(gamma / _CS_DENOMINATOR))
        spread = 2.0 * (np.exp(alpha) - 1.0) / (1.0 + np.exp(alpha))
    # A pair spanning a session carries the overnight gap in its two-bar range,
    # which inflates gamma and drags the estimate down: measured at 1.2bp
    # against 7.7bp within-day on AAPL. The authors adjust for it; dropping it
    # is the same correction with less machinery.
    is_first_bar_of_day = date != date.shift(1)
    return pd.Series(spread, index=high.index).where(~is_first_bar_of_day)


def trailing_return_std(close: pd.Series, offset: int) -> pd.Series:
    """Standard deviation of past ``offset``-bar returns.

    The return at bar t compares close[t] to close[t-offset], so it is known at
    t and may be included in t's own window.

    Args:
        close: Bar closes, ordered oldest first within one company.
        offset: Bars between the two closes being compared.

    Returns:
        Rolling standard deviation, floored at MIN_RETURN_STD. NaN until
        RETURN_STD_MIN_OBSERVATIONS returns are available.
    """
    past_return = close / close.shift(offset) - 1.0
    rolling = past_return.rolling(
        RETURN_STD_WINDOW, min_periods=RETURN_STD_MIN_OBSERVATIONS
    ).std()
    return rolling.clip(lower=MIN_RETURN_STD)


def overnight_gap(frame: pd.DataFrame) -> pd.Series:
    """Return from the previous trading day's last close to this bar.

    Defined only on the first session bar of each day; NaN elsewhere. That first
    bar absorbs everything that happened while the market was shut, which is a
    different quantity from an ordinary hourly move and worth its own column
    rather than being buried inside one.

    Args:
        frame: One company's session bars, ordered oldest first, with date and
            close columns.

    Returns:
        The gap per bar, NaN on every bar but the day's first.
    """
    previous_close = frame["close"].shift(1)
    is_new_day = frame["date"] != frame["date"].shift(1)
    gap = frame["close"] / previous_close - 1.0
    return gap.where(is_new_day)


def volume_to_hour_of_day_median(frame: pd.DataFrame) -> pd.Series:
    """This bar's volume against what this company usually trades at this hour.

    Volume has a severe intraday shape -- the open and the close dwarf midday --
    so raw volume mostly encodes the time of day. Dividing by the same hour's own
    history leaves what is actually unusual.

    The window is shifted by one so a bar is never part of its own norm.

    Args:
        frame: One company's session bars, ordered oldest first, with hour,
            avg_volume and row_count columns.

    Returns:
        Ratio of bar volume to the trailing same-hour median.
    """
    volume = frame["avg_volume"] * frame["row_count"]
    median = volume.groupby(frame["hour"]).transform(
        lambda s: s.shift(1).rolling(VOLUME_MEDIAN_DAYS, min_periods=5).median()
    )
    return volume / median.replace(0.0, np.nan)


def compute_metrics(bars: pd.DataFrame) -> pd.DataFrame:
    """Derive every stored metric for one company's ordered session bars.

    Args:
        bars: One company's session bars, oldest first.

    Returns:
        A frame of the key columns plus every value column.
    """
    out = bars[["company_id", "date", "hour"]].copy()
    raw_spread = corwin_schultz_spread(bars["high"], bars["low"], bars["date"])
    # Mean, then floor. The estimator recovers the spread in expectation, so
    # averaging is what the derivation entitles you to; a median of this
    # left-skewed distribution read ~3x high (AAPL 7.2bp against 2.2bp).
    out["spread_pct_est"] = raw_spread.rolling(
        SPREAD_AVERAGE_BARS, min_periods=SPREAD_MIN_OBSERVATIONS
    ).mean().clip(lower=0.0)
    out["volume_to_hour_of_day_median_ratio"] = volume_to_hour_of_day_median(bars)
    out["overnight_gap_pct"] = overnight_gap(bars)
    for offset in RETURN_STD_OFFSETS:
        out[f"return_std_{offset}bar"] = trailing_return_std(bars["close"], offset)
    return out


class CompanyBarMetrics(BaseDAO):
    """DAO for the per-company, per-bar liquidity and volatility table.

    One row per (company_id, date, hour), joined onto the training query by the
    same key. Computed in pandas rather than SQL because the values need rolling
    standard deviations and medians, neither of which SQLite provides.
    """

    def __init__(self, db: AsyncDatabase) -> None:
        super().__init__(db, "CompanyBarMetrics")

    async def init2(self) -> None:
        """Create the table if absent, adding any newly declared columns."""
        await self.db.execute_query(_CREATE_TABLE, query_type="INSERT")
        columns = await self.db.execute_query(
            "PRAGMA table_info(CompanyBarMetrics)", query_type="SELECT"
        )
        existing = {row[1] for row in columns}
        for name in value_column_names():
            if name not in existing:
                # Additive, so adding an offset to RETURN_STD_OFFSETS keeps the
                # rows already computed. They hold NULL until a rebuild covers
                # them.
                await self.db.execute_query(
                    f"ALTER TABLE CompanyBarMetrics ADD COLUMN {name} REAL",
                    query_type="INSERT",
                )
        await super().init2()

    async def update_missing_metrics(self, start: int, end: int) -> int:
        """Recompute metrics for every session bar in a time window.

        Idempotent: re-running over the same window rewrites the same values.
        Reads LOOKBACK_BUFFER_SECONDS of extra history before ``start`` so the
        rolling windows can fill, then writes only bars at or after ``start``.

        Args:
            start: Unix timestamp for the start of the window (inclusive).
            end: Unix timestamp for the end of the window (inclusive).

        Returns:
            Number of rows written.
        """
        # query_type is stated because AsyncDatabase decides a query is a read
        # by looking for a leading SELECT, and this one leads with WITH. Without
        # it the call returns a rowcount instead of the rows.
        bars = await self.db.execute_query(
            _READ_BARS, (start - LOOKBACK_BUFFER_SECONDS, end),
            return_type="DataFrame", query_type="SELECT",
        )
        if bars.empty:
            _log.info("No session bars between %s and %s", start, end)
            return 0
        metrics = self.build_metrics(bars, start)
        if metrics.empty:
            return 0
        await self.insert(metrics, on_conflict="UPDATE")
        _log.info("Wrote %s CompanyBarMetrics rows", len(metrics))
        return len(metrics)

    @staticmethod
    def build_metrics(bars: pd.DataFrame, start: int) -> pd.DataFrame:
        """Compute metrics per company and keep only the requested window.

        Args:
            bars: Session bars including the lookback buffer, ordered by
                company and time.
            start: Unix timestamp; buffer rows before this are dropped after
                the rolling windows have used them.

        Returns:
            One row per bar at or after ``start``.
        """
        computed = [
            compute_metrics(company_bars)
            for _company_id, company_bars in bars.groupby("company_id", sort=False)
        ]
        metrics = pd.concat(computed, ignore_index=False)
        # The buffer exists only to fill the rolling windows; its rows belong to
        # an earlier call's window and rewriting them here would be wasted work.
        return metrics[bars["end"] >= start].reset_index(drop=True)

    async def clear_bars_near(self, execution_date: str) -> None:
        """Delete metrics around a corporate action so they get rebuilt.

        Args:
            execution_date: ISO date of the split, as recorded on StockSplit.
        """
        query = f"""
        DELETE FROM {self.table_name}
        WHERE date >= DATE(?, '-{SPLIT_CLEAR_DAYS_BEFORE} days')
          AND date <= DATE(?, '+{SPLIT_CLEAR_DAYS_AFTER} days')
        """
        await self.db.execute_query(
            query, (execution_date, execution_date), query_type="DELETE"
        )
        _log.info("Cleared company bar metrics around %s", execution_date)

    async def clean_data(self, min_timestamp: int) -> None:
        """Delete bars older than the retention cutoff.

        Picked up automatically by DAOManager.clean_data. Keyed on a date string
        rather than a unix timestamp, so the cutoff is converted.

        Args:
            min_timestamp: Unix timestamp; bars before this date are removed.
        """
        query = f"DELETE FROM {self.table_name} WHERE date < DATE(?, 'unixepoch')"
        await self.db.execute_query(query, (min_timestamp,), query_type="DELETE")
