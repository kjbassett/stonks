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

Each ret_lag_k is the cross-sectional average of close[t]/close[t-k] -- the same
buy-and-hold k-bar return the model's own close_ratio_lag_k features measure, so
own / market is a matched comparison. Lags are computed independently of one
another rather than chained from 1-bar returns: chaining gives an index
rebalanced every bar, which is a different quantity, and it makes every row
depend on where the query started.
"""

import logging
import math
from typing import Tuple

from src.data_access.base_dao import BaseDAO
from src.data_access.DataCompiler import MAX_THIN_BAR_MINUTES
from src.data_access.db.async_database import AsyncDatabase

_log = logging.getLogger("data_access.industry_performance")

# Deepest lookback stored, in bars. Covers the pinned max_window of 24 with room
# to spare; raising it is an additive ALTER TABLE, handled in init2.
MAX_LAG = 24

# Members whose one-bar absolute log return exceeds this are excluded from the
# average rather than clipped into it. Prices here are unadjusted, so a reverse
# split appears as a single-bar return of tens of thousands of percent -- RCON
# prints +21,794% in this data. That is not a return, and ln(218.9) = 5.39
# across ~3,700 members would move the mean by ~0.15% against real values inside
# ±0.5%.
MAX_LOG_RETURN = 0.5

# The cap grows with the square root of the lookback, because that is how
# volatility accumulates. Scaling it linearly instead allows e^(0.5*24), a ratio
# of 162,000x, which let a single microcap move the 24-bar industry average by
# more than 11 -- found by comparing this definition against the chained one.
def lag_log_return_cap(k: int) -> float:
    """Largest absolute log return a member may contribute at lookback ``k``."""
    return MAX_LOG_RETURN * math.sqrt(k)


# Largest span allowed between the two bars being differenced. An illiquid
# company can go weeks without printing, and close/prev_close across that gap is
# a month's return wearing an hour's label. It also made the result depend on how
# far back the query read, since a distant earlier bar falls inside one read
# window and outside another.
#
# k bars normally span about 5 hours each once overnights and weekends are
# amortised, so the allowance is a fixed slack for a long weekend plus a
# generous per-bar term.
# A within-hour coefficient of variation above this is a corporate action or a
# bad print, not volatility -- cv_close is a standard deviation over one hour's
# minute bars divided by their mean, so 1.0 already means the price moved as
# much as its own average.
#
# Zero is excluded at the low end because TradingDataAggregation writes 0 rather
# than NULL when avg_close is zero. That is a fallback, not a measurement of a
# perfectly flat hour, and averaging it in drags the scope's volatility down.
MAX_MEMBER_CV = 1.0

MAX_BAR_GAP_SECONDS = 5 * 24 * 3600
MAX_SPAN_PER_BAR_SECONDS = 12 * 3600


def lag_span_cap(k: int) -> int:
    """Largest wall-clock span allowed between a bar and its ``k``th predecessor."""
    return MAX_BAR_GAP_SECONDS + k * MAX_SPAN_PER_BAR_SECONDS


# Scope discriminators. The whole market is stored as the all-industry roll-up so
# both live in one table with one primary key.
SCOPE_MARKET = "market"
SCOPE_OFFICE = "office"
MARKET_SCOPE_ID = 0

# Extra history read before the requested window, so the deepest lag can reach
# its predecessor. Without it the leading bars of every window have nothing to
# look back at. Generous because the lookback counts a company's own bars, not
# calendar time, and a thinly-traded name reaches much further back for its 24.
LAG_BUFFER_SECONDS = 30 * 24 * 3600

# Days of context invalidated on either side of a corporate action. A ratio is
# scale-invariant, so an unadjusted split only corrupts bars whose lookback
# window spans the split date -- the pre-split period is internally consistent
# and so is the post-split one. MAX_LAG bars is about 3.5 trading days, so a
# window of a few days each side covers every lag that straddles the event.
SPLIT_CLEAR_DAYS_BEFORE = 2
SPLIT_CLEAR_DAYS_AFTER = 10

_LAGS = range(1, MAX_LAG + 1)


def lag_column_names() -> list:
    """Every per-lag column the table stores, in schema order."""
    return [f"avg_close_ratio_lag_{k}" for k in _LAGS]


def value_column_names() -> list:
    """Every non-key column the table stores."""
    return (["n_members", "share_members_up", "avg_member_cv_close", "member_return_cv"]
            + lag_column_names())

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
    n_members     INTEGER NOT NULL,
    share_members_up         REAL,
    {", ".join(f"avg_close_ratio_lag_{k} REAL" for k in _LAGS)},
    avg_member_cv_close   REAL,
    member_return_cv REAL,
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
        """Create the table if absent, migrating a stale schema and filling gaps."""
        if await self.table_exists():
            columns = await self.db.execute_query(
                "PRAGMA table_info(IndustryPerformance)", query_type="SELECT"
            )
            names = {row[1] for row in columns}
            # An earlier schema named these ret_lag_N / n_companies / breadth /
            # mean_cv_close / return_dispersion. Renaming column by column would
            # leave the old ones behind holding the only populated data, so the
            # table is dropped instead. Nothing is lost that a rebuild cannot
            # reproduce -- every row is derived from TradingDataAggregation.
            if names and "avg_close_ratio_lag_1" not in names:
                _log.info("Dropping pre-rename IndustryPerformance schema")
                await self.db.execute_query(
                    "DROP TABLE IndustryPerformance", query_type="DELETE"
                )

        await self.db.execute_query(_CREATE_TABLE, query_type="INSERT")
        columns = await self.db.execute_query(
            "PRAGMA table_info(IndustryPerformance)", query_type="SELECT"
        )
        existing = {row[1] for row in columns}
        for name in value_column_names():
            if name not in existing:
                # Additive, so raising MAX_LAG or adding a new per-lag statistic
                # keeps the rows already computed. They hold NULL for the new
                # column until the next rebuild covers them.
                await self.db.execute_query(
                    f"ALTER TABLE IndustryPerformance ADD COLUMN {name} REAL",
                    query_type="INSERT",
                )
        await super().init2()

    async def update_missing_performance(self, start: int, end: int) -> None:
        """Recompute market and industry returns for every bar in a time window.

        Idempotent: re-running over the same window rewrites the same values.
        Reads LAG_BUFFER_SECONDS of extra history before ``start`` so the deepest
        lag can reach its predecessor, then writes only bars at or after ``start``.

        Args:
            start: Unix timestamp for the start of the window (inclusive).
            end: Unix timestamp for the end of the window (inclusive).
        """
        query, params = build_update_query(start, end)
        await self.db.execute_query(query, params, query_type="INSERT")

    async def clear_bars_near(self, execution_date: str) -> None:
        """Delete context rows around a corporate action so they get rebuilt.

        Every scope is cleared, not just the affected company's industry: the
        market roll-up averages that company too, so its row is equally stale.
        The window is small enough that clearing all eleven scopes is cheaper
        than looking up which one to spare.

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
        _log.info("Cleared industry performance around %s", execution_date)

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


def build_member_returns_cte() -> str:
    """Return the CTE giving every company's k-bar return, for every k.

    One LAG per lookback against the company's own ordered bars, so each lag is
    independent: nothing chains, and no row depends on any other row's value.

    Grouped downstream by (date, hour), never by ``end``: each company's bar ends
    whenever that company last traded within the hour, so ``end`` is not a shared
    clock. Grouping on it yields 1-7 companies per group -- an average of one
    company against itself -- where (date, hour) yields ~3,700.

    Returns:
        The MemberReturns CTE body, without the enclosing WITH.
    """
    columns = []
    for k in _LAGS:
        ratio = f"(t.close / LAG(t.close, {k}) OVER w)"
        columns.append(
            f"""CASE
                WHEN LAG(t.close, {k}) OVER w > 0
                 AND t.end - LAG(t.end, {k}) OVER w <= {lag_span_cap(k)}
                 AND ABS(LN({ratio})) <= {lag_log_return_cap(k):.6f}
                THEN {ratio}
            END AS ret_{k}"""
        )
    return f"""
    MemberReturns AS (
        SELECT
            t.date,
            t.hour,
            i.office_id,
            t.cv_close,
            t.row_count,
            {", ".join(columns)}
        FROM TradingDataAggregation t
        JOIN Company c ON t.company_id = c.id
        JOIN Industry i ON c.industry_id = i.id
        LEFT JOIN Exchange e ON c.primary_exchange = e.market_id
        LEFT JOIN TickerType tt ON c.ticker_type_id = tt.id
        WHERE t.interval = 'hour'
            AND c.enabled = 1
            AND e.active IS NOT 0
            AND tt.enabled IS NOT 0
            AND t.close > 0
            AND t.end >= ?
            AND t.end <= ?
        WINDOW w AS (PARTITION BY t.company_id ORDER BY t.end)
    )"""


def build_update_query(start: int, end: int) -> Tuple[str, tuple]:
    """Build the UPSERT that fills IndustryPerformance for one window.

    Args:
        start: Unix timestamp for the start of the window (inclusive).
        end: Unix timestamp for the end of the window (inclusive).

    Returns:
        (query, params) ready for execute_query.
    """
    averages = ", ".join(f"AVG(ret_{k}) AS avg_close_ratio_lag_{k}" for k in _LAGS)
    # Mean of the members' own within-hour coefficient of variation: how
    # volatile this scope's companies were inside the bar. A volatility signal
    # for the uncertainty head rather than a directional one. cv_close is
    # already computed per company per hour by TradingDataAggregation, so this
    # is one more average over rows the query is reading anyway.
    dispersion = (
        f"AVG(CASE WHEN cv_close > 0 AND cv_close <= {MAX_MEMBER_CV}"
        " THEN cv_close END) AS avg_member_cv_close, "
        # Cross-sectional: how far the members' returns spread around their own
        # mean. Divided by that mean so it is scale-free like cv_close. The
        # SQRT is guarded because AVG(x*x) - AVG(x)^2 with x near 1 loses about
        # five digits to cancellation and can round slightly negative, which
        # would make SQRT return NULL -- the same failure TradingDataAggregation
        # documents for its own cv columns.
        "(CASE WHEN AVG(ret_1) > 0 THEN "
        "SQRT(MAX(0.0, AVG(ret_1 * ret_1) - AVG(ret_1) * AVG(ret_1))) / AVG(ret_1)"
        " END) AS member_return_cv"
    )
    # COUNT over ret_1 rather than * so n_members is the number of members that
    # actually contributed a return, which is what MIN_GROUP_SIZE needs to see.
    aggregates = (
        f"COUNT(ret_1) AS n_members, "
        f"AVG(CASE WHEN ret_1 > 1 THEN 1.0 ELSE 0.0 END) AS share_members_up, "
        f"{dispersion}, {averages}"
    )
    updates = ", ".join(f"{col} = excluded.{col}" for col in value_column_names())
    query = f"""
    WITH {build_member_returns_cte()},
    -- Thin bars leave the averages here, after the LAGs, so a member's lag
    -- steps onto its previous bar rather than over it.
    ActiveMembers AS (
        SELECT * FROM MemberReturns WHERE row_count > {MAX_THIN_BAR_MINUTES}
    ),
    Scoped AS (
        SELECT
            date, hour, '{SCOPE_MARKET}' AS scope, {MARKET_SCOPE_ID} AS scope_id,
            {aggregates}
        FROM ActiveMembers
        GROUP BY date, hour
        UNION ALL
        SELECT
            date, hour, '{SCOPE_OFFICE}', office_id,
            {aggregates}
        FROM ActiveMembers
        GROUP BY date, hour, office_id
    )
    INSERT INTO IndustryPerformance (
        date, hour, scope, scope_id, {", ".join(value_column_names())}
    )
    SELECT
        date, hour, scope, scope_id, {", ".join(value_column_names())}
    FROM Scoped
    -- Discards the buffer bars, which exist only so the deepest lag can reach
    -- its predecessor at the first real bar.
    WHERE date >= DATE(?, 'unixepoch')
    ON CONFLICT (date, hour, scope, scope_id) DO UPDATE SET {updates}
    """
    # Three placeholders: MemberReturns is declared once, so its two bounds bind
    # once, plus the write-window floor.
    return query, (start - LAG_BUFFER_SECONDS, end, start)
