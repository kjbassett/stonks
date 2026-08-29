"""Precomputed cross-sectional performance of the market and of each industry office.

Every feature the model sees is own-company, so it cannot tell a stock that rose
because its sector rose from one that rose on its own. At an hourly horizon most
of a return is market plus industry, and the alpha worth predicting is what is
left. That residual needs a market and an industry return to divide by.

Precomputed rather than derived inside the training query for two reasons. The
aggregate is identical for every company in a bar and for every organism in a
population, so computing it per run would repeat the same 22M-row scan on every
branch. And a table built once over the whole market cannot disagree between
training, which passes no symbol filter, and inference, which does.
"""

import logging
from typing import List, Tuple

from src.data_access.base_dao import BaseDAO
from src.data_access.db.async_database import AsyncDatabase

_log = logging.getLogger("data_access.industry_performance")

# Deepest lookback stored, in bars. Covers the pinned max_window of 24 with room
# to spare; raising it is an additive ALTER TABLE, handled in init2.
MAX_LAG = 24

# Members whose absolute log return exceeds this are excluded from the average
# rather than clipped into it. Prices here are unadjusted, so a reverse split
# appears as a single-bar return of tens of thousands of percent -- RCON prints
# +21,794% in this data. That is not a return, and ln(218.9) = 5.39 across ~3,700
# members would move the mean by ~0.15% against real values inside ±0.5%.
MAX_LOG_RETURN = 0.5

# Largest gap allowed between a bar and the one it is differenced against. An
# illiquid company can go weeks without printing, and close/prev_close across
# that gap is a month's return wearing an hour's label -- it belongs in neither
# the market average nor an industry's. It also makes the result depend on how
# far back the query happened to read, since a distant previous bar falls inside
# one read window and outside another, which is how this was found.
#
# Normal gaps: 1h within a session, ~17.5h overnight, ~65h over a weekend, ~89h
# over a long weekend. Five days clears all of them.
MAX_BAR_GAP_SECONDS = 5 * 24 * 3600

# Scope discriminators. The whole market is stored as the all-industry roll-up so
# both live in one table with one primary key.
SCOPE_MARKET = "market"
SCOPE_OFFICE = "office"
MARKET_SCOPE_ID = 0

# Extra history read before the requested window, so the deepest lag has a full
# frame at the window's first bar. Without it the leading bars of every window
# would have nothing to look back at.
#
# Deliberately generous. The frame counts rows in a scope's own partition, not
# calendar time, so a thinly-traded industry that only prints a few bars a day
# reaches much further back for its 24 than the market roll-up does. There is no
# buffer that guarantees coverage for every scope, which is why the COUNT guard
# in build_update_query emits NULL rather than a partial sum -- the buffer makes
# full frames common, the guard makes short ones honest.
LAG_BUFFER_SECONDS = 30 * 24 * 3600

_LAGS = range(1, MAX_LAG + 1)

# date and hour mirror TradingDataAggregation's declarations exactly. hour is
# INTEGER there despite being written by strftime('%H', ...) -- INTEGER affinity
# converts '09' to 9 on the way in. Declaring TEXT here would still produce
# correct results, because SQLite applies numeric affinity when comparing, but a
# TEXT-ordered index cannot serve an integer comparison: the planner falls back
# to an automatic index and a scan per outer row. Measured on a 30-day window,
# that is 324s against 7.6s.
_CREATE_TABLE = f"""
CREATE TABLE IF NOT EXISTS IndustryPerformance (
    date            DATE    NOT NULL,
    hour            INTEGER NOT NULL,
    scope           TEXT    NOT NULL,
    scope_id        INTEGER NOT NULL,
    n_companies     INTEGER NOT NULL,
    mean_log_return REAL,
    breadth         REAL,
    {", ".join(f"ret_lag_{k} REAL" for k in _LAGS)},
    PRIMARY KEY (date, hour, scope, scope_id)
)
"""


class IndustryPerformance(BaseDAO):
    """DAO for the per-bar market and industry return table.

    One row per (date, hour, scope). ``scope='market'`` is the roll-up across
    every enabled company; ``scope='office'`` rows are keyed by IndustryOffice id.
    """

    def __init__(self, db: AsyncDatabase) -> None:
        super().__init__(db, "IndustryPerformance")

    async def init2(self) -> None:
        """Create the table if absent, adding any lag columns a smaller MAX_LAG missed."""
        await self.db.execute_query(_CREATE_TABLE, query_type="INSERT")
        columns = await self.db.execute_query(
            "PRAGMA table_info(IndustryPerformance)", query_type="SELECT"
        )
        existing = {row[1] for row in columns}
        for k in _LAGS:
            if f"ret_lag_{k}" not in existing:
                # Additive, so raising MAX_LAG keeps the rows already computed.
                await self.db.execute_query(
                    f"ALTER TABLE IndustryPerformance ADD COLUMN ret_lag_{k} REAL",
                    query_type="INSERT",
                )
        await super().init2()

    async def update_missing_performance(self, start: int, end: int) -> None:
        """Recompute market and industry returns for every bar in a time window.

        Idempotent: re-running over the same window rewrites the same values.
        Reads LAG_BUFFER_SECONDS of extra history before ``start`` so the deepest
        lag has a full frame at the first written bar, then writes only bars at
        or after ``start``.

        Args:
            start: Unix timestamp for the start of the window (inclusive).
            end: Unix timestamp for the end of the window (inclusive).
        """
        query, params = build_update_query(start, end)
        await self.db.execute_query(query, params, query_type="INSERT")

    async def clean_data(self, min_timestamp: int) -> None:
        """Delete bars older than the retention cutoff.

        Picked up automatically by DAOManager.clean_data, which calls this on
        every DAO that defines it. Unlike the other tables this one is keyed on a
        date string rather than a unix timestamp, so the cutoff is converted.

        Args:
            min_timestamp: Unix timestamp; bars before this date are removed.
        """
        query = f"DELETE FROM {self.table_name} WHERE date < DATE(?, 'unixepoch')"
        _log.debug("Delete query: %s", query)
        await self.db.execute_query(query, (min_timestamp,), query_type="DELETE")


def build_bar_returns_cte() -> str:
    """Return the CTE giving every company's log return for one bar.

    Grouped downstream by (date, hour), never by ``end``: each company's bar ends
    whenever that company last traded within the hour, so ``end`` is not a shared
    clock. Grouping on it yields 1-7 companies per group -- an average of one
    company against itself -- where (date, hour) yields ~3,700.

    Returns:
        The BarReturns CTE body, without the enclosing WITH.
    """
    return f"""
    ConsecutiveBars AS (
        SELECT
            t.date,
            t.hour,
            t.end,
            t.close,
            i.office_id,
            LAG(t.close, 1) OVER (
                PARTITION BY t.company_id ORDER BY t.end
            ) AS prev_close,
            LAG(t.end, 1) OVER (
                PARTITION BY t.company_id ORDER BY t.end
            ) AS prev_end
        FROM TradingDataAggregation t
        JOIN Company c ON t.company_id = c.id
        JOIN Industry i ON c.industry_id = i.id
        LEFT JOIN Exchange e ON c.primary_exchange = e.market_id
        LEFT JOIN TickerType tt ON c.ticker_type_id = tt.id
        WHERE t.interval = 'hour'
            AND c.enabled = 1
            AND e.active IS NOT 0
            AND tt.enabled IS NOT 0
            AND t.row_count > 5
            AND t.close > 0
            AND t.end >= ?
            AND t.end <= ?
    ),
    BarReturns AS (
        SELECT
            date,
            hour,
            office_id,
            LN(close / prev_close) AS log_return
        FROM ConsecutiveBars
        WHERE prev_close > 0
            AND end - prev_end <= {MAX_BAR_GAP_SECONDS}
    )"""


def build_update_query(start: int, end: int) -> Tuple[str, tuple]:
    """Build the UPSERT that fills IndustryPerformance for one window.

    Args:
        start: Unix timestamp for the start of the window (inclusive).
        end: Unix timestamp for the end of the window (inclusive).

    Returns:
        (query, params) ready for execute_query.
    """
    # Chained on the aggregated series -- a few thousand rows -- not on the 22M
    # source rows. Storing the ratios means the training-time join is a primary
    # key lookup against a plain table, with no CTE for SQLite to materialise.
    #
    # The COUNT guard is what keeps a short frame honest. SUM over
    # "ROWS BETWEEN k-1 PRECEDING" happily returns a partial sum when fewer than
    # k rows exist, which would be a shorter-horizon return wearing a longer
    # horizon's name -- and it looks entirely plausible. That happens at the
    # start of history and, because the frame counts rows in the scope's own
    # partition rather than calendar time, for any thinly-traded industry whose
    # 24 bars reach further back than the buffer. NULL is the honest answer;
    # filter_out_missing_data already knows what to do with it.
    frame = (
        "PARTITION BY scope, scope_id ORDER BY date, hour "
        "ROWS BETWEEN {k_minus_one} PRECEDING AND CURRENT ROW"
    )
    lag_columns = ", ".join(
        f"""CASE WHEN COUNT(*) OVER ({frame.format(k_minus_one=k - 1)}) = {k}
                 THEN EXP(SUM(mean_log_return) OVER (
                     {frame.format(k_minus_one=k - 1)}
                 ))
            END AS ret_lag_{k}"""
        for k in _LAGS
    )
    # Excluded, not clipped: a reverse split is not a return, so it should not
    # contribute a capped value either.
    usable = f"log_return IS NOT NULL AND ABS(log_return) <= {MAX_LOG_RETURN}"
    updates = ", ".join(
        f"{col} = excluded.{col}"
        for col in ["n_companies", "mean_log_return", "breadth"]
        + [f"ret_lag_{k}" for k in _LAGS]
    )
    query = f"""
    WITH {build_bar_returns_cte()},
    Scoped AS (
        SELECT
            date, hour, '{SCOPE_MARKET}' AS scope, {MARKET_SCOPE_ID} AS scope_id,
            COUNT(*) AS n_companies,
            AVG(log_return) AS mean_log_return,
            AVG(CASE WHEN log_return > 0 THEN 1.0 ELSE 0.0 END) AS breadth
        FROM BarReturns WHERE {usable}
        GROUP BY date, hour
        UNION ALL
        SELECT
            date, hour, '{SCOPE_OFFICE}', office_id,
            COUNT(*),
            AVG(log_return),
            AVG(CASE WHEN log_return > 0 THEN 1.0 ELSE 0.0 END)
        FROM BarReturns WHERE {usable}
        GROUP BY date, hour, office_id
    ),
    WithLags AS (
        SELECT
            date, hour, scope, scope_id, n_companies, mean_log_return, breadth,
            {lag_columns}
        FROM Scoped
    )
    INSERT INTO IndustryPerformance (
        date, hour, scope, scope_id, n_companies, mean_log_return, breadth,
        {", ".join(f"ret_lag_{k}" for k in _LAGS)}
    )
    SELECT
        date, hour, scope, scope_id, n_companies, mean_log_return, breadth,
        {", ".join(f"ret_lag_{k}" for k in _LAGS)}
    FROM WithLags
    -- Discards the buffer bars, which exist only to give the first real bar a
    -- full window frame. Filtering here rather than in Scoped is required: WHERE
    -- is applied before window functions, so filtering earlier would shrink the
    -- frames it is meant to fill.
    WHERE date >= DATE(?, 'unixepoch')
    ON CONFLICT (date, hour, scope, scope_id) DO UPDATE SET {updates}
    """
    # Three placeholders: BarReturns is declared once and referenced twice, so
    # its two bounds bind once, plus the write-window floor.
    return query, (start - LAG_BUFFER_SECONDS, end, start)
