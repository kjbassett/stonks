import logging
import math
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

from src.data_access.base_dao import BaseDAO
from src.data_access.db.async_database import AsyncDatabase
from src.data_access.news_features import (
    ARTICLE_ORDER,
    NewsFeatureOptions,
    add_article_columns,
    article_novelty,
    history_needed,
    slot_columns,
    window_features,
)
from src.data_access.NewsEmbedding import NewsEmbedding

_log = logging.getLogger("data_access.data_compiler")

# A bar where high == low has no range, so "where in the range did it close"
# is undefined - close sits at both extremes. 0.5 is the neutral midpoint.
# Filling it matters more than it looks: these are only ~0.04% of bars, but
# leaving them NULL puts one NaN in a 73-column row, which is under
# filter_out_missing_data's 10% row threshold and so survives into impute,
# where MissForest fits random forests across millions of rows to guess a
# value that is definitionally arbitrary.
FLAT_BAR_CLOSE_LOCATION = 0.5

# Bars with this few traded minutes or fewer are not training rows. Applied in
# construct_full_query, after the window functions, so the bars around a thin
# one still lag and lead through it instead of skipping it.
MAX_THIN_BAR_MINUTES = 5

# The row sequence every window function runs over when after-hours bars are
# excluded. Bars exist for UTC hours 8-23 while the regular session is 14-20, so
# more than half of them are outside it. Filtering here rather than in the outer
# query means LAG and LEAD step from one tradeable bar to the next: "k bars back"
# and "k bars forward" count the same thing, and neither can land on a thin
# after-hours print the strategy could never trade at.
SESSION_BARS_CTE = """session_bars AS (
    SELECT tda.*
    FROM TradingDataAggregation tda
    JOIN MarketCalendar mc ON mc.date = tda.date
    WHERE tda.interval = 'hour'
      AND tda.end > mc.open_ts
      AND tda.end <= mc.close_ts
)"""
SESSION_BARS_TABLE = "session_bars"

# Alias for the precomputed per-company metrics, referenced both by the feature
# columns and by the risk-adjusted target's divisor.
COMPANY_METRICS_ALIAS = "cbm"

# Target definitions. "return" is the raw percentage move. "risk_adjusted"
# divides it by the standard deviation of that company's own past k-bar returns,
# so the model predicts a move in multiples of the stock's own volatility rather
# than in percent -- deliberately not called "normalized" or "scaled", because
# scale_data separately standardises whatever this produces and the two would
# read as the same operation.
TARGET_RETURN = "return"
TARGET_RISK_ADJUSTED = "risk_adjusted"
TARGET_TYPES = (TARGET_RETURN, TARGET_RISK_ADJUSTED)

# Target offsets a risk-adjusted target can be built for. CompanyBarMetrics
# stores one volatility column per entry, and the divisor must describe the same
# horizon the target looks ahead over. Declared here rather than there because
# CompanyBarMetrics already imports this module for the session-bar definition,
# and the reverse would be a cycle.
RISK_ADJUSTED_OFFSETS = (1, 7, 21)

# Garman-Klass constant: 2*ln(2) - 1.
# A bar that no market closure preceded has a gap of zero, not a missing one.
NO_OVERNIGHT_GAP = 0.0

GARMAN_KLASS_COEFFICIENT = 2.0 * math.log(2.0) - 1.0
# Parkinson's estimator divides by 4*ln(2).
PARKINSON_DENOMINATOR = 4.0 * math.log(2.0)


class DataCompiler(BaseDAO):
    def __init__(self, db: AsyncDatabase):
        super().__init__(db, "TradingData")

    async def get_data(
        self,
        aggregation_interval: str = "minute",
        min_timestamp: int = 0,
        max_timestamp: int = 0,
        max_window: int = 0,
        num_windows: int = 0,
        num_news: int = 0,
        news_history_threshold: int = 24 * 60 * 60,
        include_target: bool = True,
        target_offset: int | str = "next_close",
        include_close_ratio: bool = True,
        include_cv_close_ratio: bool = True,
        include_avg_volume_ratio: bool = True,
        include_cv_volume_ratio: bool = True,
        keep_latest_only: bool = False,
        print_query: bool = False,
        symbols: Optional[List[str]] = None,
        include_after_hours: bool = True,
        include_market_context: bool = True,
        include_industry_context: bool = True,
        target_type: str = TARGET_RETURN,
        news_features: NewsFeatureOptions = NewsFeatureOptions(),
    ) -> pd.DataFrame:
        """Compile one row per company bar, with features, target and optional news.

        Args:
            aggregation_interval: "hour" or "minute".
            min_timestamp: Earliest bar end; negative is relative to now, 0 is unbounded.
            max_timestamp: Latest bar end; negative is relative to now, 0 is unbounded.
            max_window: Longest lookback, in bars, for the ratio features. 0 = none.
            num_windows: How many lookbacks between 1 and max_window.
            num_news: Most recent articles attached to each row. 0 = none.
            news_history_threshold: How far back, in seconds, an article may be.
            include_target: Add the target column (training) or not (inference).
            target_offset: Bars ahead for the target, or "next_close".
            include_close_ratio: Add close / trailing average close features.
            include_cv_close_ratio: Add close-volatility ratio features.
            include_avg_volume_ratio: Add volume / trailing average volume features.
            include_cv_volume_ratio: Add volume-volatility ratio features.
            keep_latest_only: Only each company's latest bar (inference).
            print_query: Log the SQL at debug level.
            symbols: Only these symbols. None = every enabled company.
            include_after_hours: Keep bars outside the regular session.
            include_market_context: Join market-wide returns.
            include_industry_context: Join industry returns.
            target_type: TARGET_RETURN or TARGET_RISK_ADJUSTED.
            news_features: Extra news feature groups, when num_news > 0.

        Returns:
            The compiled rows.
        """
        query, params = construct_query(
            aggregation_interval,
            min_timestamp,
            max_timestamp,
            max_window,
            num_windows,
            include_target,
            target_offset,
            include_close_ratio,
            include_cv_close_ratio,
            include_avg_volume_ratio,
            include_cv_volume_ratio,
            keep_latest_only=keep_latest_only,
            symbols=symbols if isinstance(symbols, list) else None,
            include_after_hours=include_after_hours,
            include_market_context=include_market_context,
            include_industry_context=include_industry_context,
            target_type=target_type,
        )
        if print_query:
            _log.debug("Query: %s", query)
        data = await self.db.execute_query(
            query, params, query_type="SELECT", return_type="DataFrame"
        )
        for col in data.columns:
            if col[:2] == "rn":
                data = data.drop(columns=[col])
        if num_news > 0:
            data = await self._attach_news(data, num_news, news_history_threshold, news_features)
        _log.debug("Data dtypes: %s", data.dtypes.to_dict())
        return data

    async def _attach_news(
        self,
        data: pd.DataFrame,
        num_news: int,
        news_history_threshold: int,
        options: NewsFeatureOptions,
    ) -> pd.DataFrame:
        news = pd.DataFrame(columns=NEWS_QUERY_COLUMNS)
        if not data.empty:
            query, params = construct_news_query(
                data["symbol"].unique().tolist(),
                int(data["timestamp"].min()) - max(news_history_threshold, history_needed(options)),
                int(data["timestamp"].max()),
            )
            news = await self.db.execute_query(
                query, params, query_type="SELECT", return_type="DataFrame"
            )
        news = add_article_columns(news).sort_values(ARTICLE_ORDER).reset_index(drop=True)
        if options.include_attention:
            embeddings = await NewsEmbedding(self.db).get_embeddings(
                news["news_id"].unique().tolist(), options.embedding_model_name
            )
            news["novelty"] = article_novelty(news, embeddings)
        data = attach_news_columns(
            data, news, num_news, news_history_threshold, slot_columns(options)
        )
        return data.assign(**window_features(data, news, options))


# Rows whose target exceeds this absolute return are dropped rather than kept
# and winsorised. The target is an n-bar forward return over unadjusted prices,
# so a reverse split lands in it the same way it lands in a bar return -- RCON
# prints +21,794% in a single bar in this data. clip_values would pull such a
# row back to the 99th percentile and keep it, which still lets a corporate
# action act as a training example. 1.0 is a 100% move over the target horizon:
# well outside anything a model should be fitting, and rare enough that the
# count is worth logging as a data-quality signal.
MAX_ABS_TARGET = 1.0

# The same guard for a risk-adjusted target, where the units are the company's
# own sigmas rather than percent. Reusing 1.0 would cap the target at one
# standard deviation and throw away roughly a quarter of every window --
# precisely the largest moves, which are the ones worth predicting. Measured on
# three liquid names over eight days: 102 rows kept as a raw return, 79 as a
# risk-adjusted one, with the distribution visibly flat against the bound.
#
# 10 sigmas plays the role 100% plays above: far outside anything a model should
# fit, while still admitting the real tails.
MAX_ABS_TARGET_SIGMAS = 10.0


def max_abs_target(target_type: str) -> float:
    """Largest target magnitude kept, in whatever units the target is in.

    Args:
        target_type: TARGET_RETURN or TARGET_RISK_ADJUSTED.

    Returns:
        The cap for that definition.
    """
    return (MAX_ABS_TARGET_SIGMAS if target_type == TARGET_RISK_ADJUSTED
            else MAX_ABS_TARGET)


def construct_query(
    aggregation_interval: str,
    min_timestamp: int = 0,
    max_timestamp: int = 0,
    max_window: int = 0,
    num_windows: int = 0,
    include_target: bool = True,
    target_offset: int | str = "next_close",
    include_close_ratio: bool = True,
    include_cv_close_ratio: bool = True,
    include_avg_volume_ratio: bool = True,
    include_cv_volume_ratio: bool = True,
    keep_latest_only: bool = False,
    symbols: Optional[List[str]] = None,
    include_after_hours: bool = True,
    include_market_context: bool = True,
    include_industry_context: bool = True,
    target_type: str = TARGET_RETURN,
) -> tuple[str, tuple]:
    """Build the training query; arguments as in DataCompiler.get_data.

    Returns:
        (query, params).
    """
    inner_query, params = construct_inner_query(
        aggregation_interval,
        min_timestamp,
        max_timestamp,
        max_window,
        num_windows,
        include_target,
        target_offset,
        include_close_ratio,
        include_cv_close_ratio,
        include_avg_volume_ratio,
        include_cv_volume_ratio,
        symbols=symbols,
        include_after_hours=include_after_hours,
        include_market_context=include_market_context,
        include_industry_context=include_industry_context,
        target_type=target_type,
    )
    query = construct_full_query(
        inner_query,
        keep_latest_only,
        include_target,
        target_offset,
        include_after_hours,
        max_window=max_window,
        num_windows=num_windows,
        include_market_context=include_market_context,
        include_industry_context=include_industry_context,
        target_type=target_type,
        has_row_count=aggregation_interval != "minute",
    )
    return query, params


def construct_inner_query(
    aggregation_interval: str,
    min_timestamp: int = 0,
    max_timestamp: int = 0,
    max_window: int = 0,
    num_windows: int = 0,
    include_target: bool = True,
    target_offset: int | str = "next_close",
    include_close_ratio: bool = True,
    include_cv_close_ratio: bool = True,
    include_avg_volume_ratio: bool = True,
    include_cv_volume_ratio: bool = True,
    symbols: Optional[List[str]] = None,
    include_after_hours: bool = True,
    include_market_context: bool = True,
    include_industry_context: bool = True,
    target_type: str = TARGET_RETURN,
) -> tuple[str, tuple]:
    """Build the per-bar query: bars, joins and every windowed column, unfiltered.

    Row filters belong to construct_full_query, which wraps this; see there for
    why. Arguments as in DataCompiler.get_data.

    Returns:
        (query, params).
    """
    ctes = []  # common table expressions
    columns = ["c.symbol"]
    joins = [
        "JOIN Company c ON t.company_id = c.id",
        "LEFT JOIN Exchange e ON c.primary_exchange = e.market_id",
        "LEFT JOIN TickerType tt ON c.ticker_type_id = tt.id",
    ]
    filters = ["c.enabled = 1", "e.active IS NOT 0", "tt.enabled IS NOT 0"]

    if aggregation_interval == "minute":
        table = "TradingData"
        _log.warning("Minute aggregations are untested")
        start_col = end_col = "t.timestamp"
        columns += [
            start_col,
            "t.vw_average",
            "i.name AS industry",
            "io.name AS industry_office",
        ]
    else:
        # Every window function below partitions over this table, so restricting
        # it to session bars is what puts the target and the lag features on one
        # clock.
        if include_after_hours:
            table = "TradingDataAggregation"
        else:
            table = SESSION_BARS_TABLE
            ctes.append(SESSION_BARS_CTE)
        start_col = "t.start"
        end_col = "t.end"
        columns += [
            f"{end_col} AS timestamp",  # bar end — when all bar features are available
            # Raw price levels are deliberately not selected as features. They
            # are standardised against statistics pooled across every company,
            # so a level encodes how expensive a company is rather than anything
            # directional, and scaling open/high/low/close independently
            # destroys the within-bar relationships that carry the information.
            # The scale-free bar shape below replaces them. `close` is still
            # selected because downstream code needs it as metadata (dataset
            # meta, raw_price_data, unscale_data) — it is excluded from model
            # features by NON_FEATURE_COLS in dataset.py.
            "t.close",
            "CAST(t.high - t.low AS REAL) / NULLIF(t.close, 0) as range_pct",
            "CAST(t.close - t.open AS REAL) / NULLIF(t.close, 0) as body_pct",
            f"COALESCE(CAST(t.close - t.low AS REAL) / NULLIF(t.high - t.low, 0), "
            f"{FLAT_BAR_CLOSE_LOCATION}) as close_location",
            "CAST(t.high - MAX(t.open, t.close) AS REAL) / NULLIF(t.close, 0) as upper_wick_pct",
            "t.cv_close",
            "t.price_change",
            "t.avg_volume",
            "t.cv_volume",
            "t.row_count",
            "i.name AS industry",
            "io.name AS industry_office",
        ]
        columns += construct_bar_shape_columns()
    joins += [
        "JOIN Industry i ON c.industry_id = i.id",
        "JOIN IndustryOffice io ON i.office_id = io.id",
    ]

    # Precomputed per-company spread, volatility and volume context. Joined
    # before the target is built, because the risk-adjusted target divides by a
    # column this brings in.
    metrics_columns, metrics_joins = construct_company_metrics_columns(
        aggregation_interval, target_offset
    )
    columns += metrics_columns
    joins += metrics_joins

    # target column
    if include_target:
        target_cols, target_joins, target_filters = construct_target_column(
            aggregation_interval, target_offset, target_type
        )
        columns += target_cols
        joins += target_joins
        filters += target_filters

    # market timing columns
    timing_columns, timing_joins = construct_market_timing_columns(aggregation_interval)
    columns += timing_columns
    joins += timing_joins

    # hour, day of week, and month of year
    columns += construct_dt_columns(aggregation_interval)

    # Precomputed market and industry returns for this bar. Joined rather
    # than aggregated here: the cross-sectional average is identical for every
    # company in a bar and for every organism in a population, so computing it
    # inline would repeat a 22M-row scan on every branch of every run.
    context_columns, context_joins = construct_industry_performance_columns(
        aggregation_interval,
        max_window,
        num_windows,
        include_market_context=include_market_context,
        include_industry_context=include_industry_context,
    )
    columns += context_columns
    joins += context_joins

    # Add statistics for each window
    columns += construct_calculated_columns(
        aggregation_interval,
        max_window,
        num_windows,
        include_close_ratio,
        include_cv_close_ratio,
        include_avg_volume_ratio,
        include_cv_volume_ratio,
    )

    # Add filters
    if min_timestamp != 0:
        filters.append(f"{end_col} >= {min_timestamp}")
    if max_timestamp > 0:
        filters.append(f"{end_col} <= {max_timestamp}")
    if aggregation_interval != "minute":
        filters.append(f"t.interval = '{aggregation_interval}'")

    params: tuple = ()
    if symbols:
        placeholders = ",".join("?" * len(symbols))
        filters.append(f"c.symbol IN ({placeholders})")
        params = params + tuple(symbols)

    # format query parts
    ctes = "WITH " + ",\n".join(ctes) + "\n" if ctes else ""
    columns = ",\n".join(columns)
    joins = "\n".join(joins)
    filters = f"WHERE {' AND '.join(filters)}" if filters else " "

    # Construct the query
    query = f"""
{ctes}
SELECT {columns}
FROM {table} t
{joins}
{filters}
ORDER BY {end_col}
"""

    return query, params


def construct_bar_shape_columns() -> list:
    """Single-bar liquidity and volatility estimators, from OHLCV already stored.

    All scale-free, like the range/body/wick columns beside them, so they encode
    how a bar behaved rather than how expensive the company is. None needs a
    window, so they cost nothing but arithmetic on rows the query already reads.

    Returns:
        SELECT expressions, one per estimator.
    """
    # Dollar volume: avg_volume is a per-minute mean, so the hour's total is
    # that times the number of minute bars behind it.
    dollar_volume = "(t.close * t.avg_volume * t.row_count)"
    log_high_low = "LN(NULLIF(CAST(t.high AS REAL) / NULLIF(t.low, 0), 0))"
    log_close_open = "LN(NULLIF(CAST(t.close AS REAL) / NULLIF(t.open, 0), 0))"
    return [
        # Amihud: how much the price moved per dollar traded. High means a small
        # trade shifts the price, which is what illiquidity is.
        f"ABS(CAST(t.close - t.open AS REAL) / NULLIF(t.close, 0))"
        f" / NULLIF({dollar_volume}, 0) AS amihud_illiquidity",
        # Where the close sat in the bar's range, rescaled to [-1, 1]. A proxy
        # for whether buyers or sellers were pressing during the hour.
        "COALESCE(CAST(2 * t.close - t.high - t.low AS REAL)"
        " / NULLIF(t.high - t.low, 0), 0) AS signed_volume_pct",
        # Parkinson: volatility from the high-low range, which uses far more of
        # the bar than a close-to-close estimate does.
        f"SQRT(({log_high_low} * {log_high_low}) / {PARKINSON_DENOMINATOR})"
        f" AS parkinson_volatility",
        # Garman-Klass: adds the open-to-close move, so it separates a bar that
        # ranged widely and closed flat from one that trended.
        f"SQRT(ABS(0.5 * {log_high_low} * {log_high_low}"
        f" - {GARMAN_KLASS_COEFFICIENT} * {log_close_open} * {log_close_open}))"
        f" AS garman_klass_volatility",
    ]


def construct_company_metrics_columns(
    aggregation_interval: str, target_offset: int | str
) -> Tuple[List[str], List[str]]:
    """Join the precomputed per-company spread, volatility and volume context.

    Args:
        aggregation_interval: Only 'hour' has a metrics table.
        target_offset: Bars ahead the target looks, which selects the matching
            volatility column.

    Returns:
        (columns, joins) for the inner query.
    """
    if aggregation_interval != "hour":
        return [], []
    alias = COMPANY_METRICS_ALIAS
    columns = [
        # Carried through to raw_price_data, where the paper broker charges it
        # per fill. Also a feature: how costly a name is to trade is information
        # about the name.
        f"{alias}.spread_pct_est",
        f"{alias}.volume_to_hour_of_day_median_ratio",
        # Defined only on the first bar of a trading day, so it is NULL on the
        # other five or six -- 84% of rows. Those are not missing measurements:
        # no market closure happened before a midday bar, and the gap really is
        # zero. Left NULL it would put one NaN in almost every row, land under
        # filter_out_missing_data's threshold, and reach impute, where MissForest
        # would fit forests across millions of rows to guess a value that is
        # definitionally absent. This is the same trap FLAT_BAR_CLOSE_LOCATION
        # documents for close_location.
        f"COALESCE({alias}.overnight_gap_pct, {NO_OVERNIGHT_GAP})"
        f" AS overnight_gap_pct",
    ]
    # The divisor the risk-adjusted target uses, kept as a feature in its own
    # right. It reads only past bars, so it is not a leak -- and the model
    # knowing how volatile a name has been is exactly the context that lets it
    # interpret a move expressed in sigmas.
    if target_offset in RISK_ADJUSTED_OFFSETS:
        columns.append(return_std_column(target_offset))
    joins = [
        f"LEFT JOIN CompanyBarMetrics {alias}"
        f" ON {alias}.company_id = t.company_id"
        f" AND {alias}.date = t.date"
        f" AND {alias}.hour = t.hour"
    ]
    return columns, joins


def return_std_column(offset: int) -> str:
    """Qualified name of the volatility column matching a target offset.

    Args:
        offset: Bars ahead the target looks.

    Returns:
        The aliased column reference.
    """
    return f"{COMPANY_METRICS_ALIAS}.return_std_{offset}bar"


def construct_target_column(
    aggregation_interval: str, offset: int | str, target_type: str = TARGET_RETURN
) -> Tuple[List[str], List[str], List[str]]:
    """Build the target expression for one aggregation interval and horizon.

    Args:
        aggregation_interval: Only 'hour' is supported.
        offset: Bars ahead to look, or "next_close".
        target_type: TARGET_RETURN for a raw percentage move, or
            TARGET_RISK_ADJUSTED to divide it by the company's own trailing
            volatility over the same horizon.

    Returns:
        (columns, joins, filters) for the inner query. Exactly one column is
        ever named ``target`` -- emitting both definitions would leave the
        unselected one in the feature matrix as a near-perfect proxy for the
        answer, and NON_FEATURE_COLS would not catch it.

    Raises:
        ValueError: On an unsupported offset or target_type.
        NotImplementedError: For minute aggregations.
    """
    if target_type not in TARGET_TYPES:
        raise ValueError(f"target_type must be one of {TARGET_TYPES}")
    if target_type == TARGET_RISK_ADJUSTED and offset not in RISK_ADJUSTED_OFFSETS:
        # Refused rather than quietly falling back to a raw return: the two
        # differ by a factor of the company's own volatility, so a silent
        # fallback would put some organisms on a different target scale than
        # others while every log said they shared one.
        raise ValueError(
            f"No stored volatility for offset {offset}; a risk-adjusted target "
            f"needs one of {RISK_ADJUSTED_OFFSETS}"
        )
    if aggregation_interval == "minute":
        raise NotImplementedError(
            "construct_target_column not implemented for minute aggregations"
        )

    elif aggregation_interval == "hour":
        if offset == "next_close":
            columns = ["CAST((tt.close - t.close) / t.close AS REAL) as target"]
            # join on close of next market day according to market calendar table
            joins = [
                """
LEFT JOIN TradingDataAggregation tt
    ON t.company_id = tt.company_id
    AND t.interval = tt.interval
    AND (
        SELECT mc.last_market_hour
        FROM MarketCalendar mc
        WHERE mc.close_ts > t.end + 3600 -- next closing timestamp, but final hour should look at next day
        ORDER BY mc.close_ts
        LIMIT 1
    ) = tt.hour
    AND date(datetime((
        SELECT mc.close_ts
        FROM MarketCalendar mc
        WHERE mc.close_ts > t.end
        ORDER BY mc.close_ts
        LIMIT 1
    ), 'unixepoch')) = tt.date
                """
            ]
            filters = ["tt.interval = 'hour'"]
        elif isinstance(offset, int):
            # Bars ahead, not wall-clock hours. The range join this replaces
            # matched on t2.end within +/-10% of offset hours, which could not
            # span the overnight gap: at offset 1 the last bar of a day matched
            # either nothing or a thin after-hours print. Counting rows over the
            # session sequence makes offset 1 mean "the next bar you could
            # actually trade", crossing to the next morning at the day boundary,
            # and 7 mean "about this time tomorrow" without reaching into Monday
            # from a Friday the way 24 wall-clock hours did.
            future_close = (
                f"LEAD(t.close, {offset}) OVER "
                f"(PARTITION BY t.company_id ORDER BY t.end)"
            )
            move = (f"CAST({future_close} - t.close AS REAL)"
                    f" / NULLIF(t.close, 0)")
            if target_type == TARGET_RISK_ADJUSTED:
                # In multiples of this company's own recent volatility rather
                # than in percent. The divisor is measured over the same number
                # of bars the target looks ahead, so numerator and denominator
                # describe the same horizon; a mismatched one is wrong by a
                # silent constant per offset rather than by an error.
                move = f"({move}) / NULLIF({return_std_column(offset)}, 0)"
            columns = [f"{move} as target"]
            joins = []
            filters = []
        else:
            raise ValueError('target offset must be int or "next_close"')

        return columns, joins, filters


def construct_market_timing_columns(aggregation_interval: str) -> Tuple[List[str], List[str]]:
    """Seconds to the next close and an after-hours flag, from MarketCalendar.

    Returns:
        (columns, joins) for the inner query.

    Raises:
        NotImplementedError: For minute aggregations.
    """
    if aggregation_interval == "minute":
        raise NotImplementedError(
            "construct_market_timing_columns not implemented for minute aggregations"
        )
    # Uses MarketCalendar (pandas_market_calendars-derived, real UTC open/close
    # timestamps per trading day) instead of a hardcoded UTC offset — correct
    # across DST transitions and market holidays/half-days, unlike the '-5 hours'
    # CASE expression this replaces.
    joins = ["LEFT JOIN MarketCalendar mkt_cal ON mkt_cal.date = t.date"]
    columns = [
        """
        (
            SELECT mc2.close_ts FROM MarketCalendar mc2
            WHERE mc2.close_ts > t.end
            ORDER BY mc2.close_ts LIMIT 1
        ) - t.end AS seconds_to_next_close
        """,
        """
        CASE
            WHEN mkt_cal.date IS NULL THEN NULL
            WHEN t.end > mkt_cal.open_ts AND t.end <= mkt_cal.close_ts THEN 0
            ELSE 1
        END AS is_after_hours
        """,
    ]
    return columns, joins


def construct_dt_columns(aggregation_interval: str) -> List[str]:
    """Day-of-week and month columns for the inner query."""
    columns = []
    weekday_str = """
    WHEN '0' THEN 'Sunday'
    WHEN '1' THEN 'Monday'
    WHEN '2' THEN 'Tuesday'
    WHEN '3' THEN 'Wednesday'
    WHEN '4' THEN 'Thursday'
    WHEN '5' THEN 'Friday'
    WHEN '6' THEN 'Saturday'
    END AS day_of_week
    """
    month_str = """
    WHEN '01' THEN 'January'
    WHEN '02' THEN 'February'
    WHEN '03' THEN 'March'
    WHEN '04' THEN 'April'
    WHEN '05' THEN 'May'
    WHEN '06' THEN 'June'
    WHEN '07' THEN 'July'
    WHEN '08' THEN 'August'
    WHEN '09' THEN 'September'
    WHEN '10' THEN 'October'
    WHEN '11' THEN 'November'
    WHEN '12' THEN 'December'
    END AS month_name"""

    # Add hour and weekday name, if hourly, we already have date and hour in TradingDataAggregation
    if aggregation_interval == "minute":
        columns.append(
            "CAST(strftime('%H', datetime(t.timestamp, 'unixepoch')) AS INTEGER) AS hour"
        )
        columns.append(
            f"CASE strftime('%w', datetime(t.timestamp, 'unixepoch')) {weekday_str}"
        )
        columns.append(
            f"CASE strftime('%m', datetime(t.timestamp, 'unixepoch')) {month_str}"
        )
        # TODO need cos & sin for minute agg
    elif aggregation_interval == "hour":
        columns.append("t.hour")
        columns.append("COS(2 * PI() * t.hour / 24) as hour_cos")
        columns.append("SIN(2 * PI() * t.hour / 24) as hour_sin")
        columns.append(f"CASE strftime('%w', t.date) {weekday_str}")
        columns.append(f"CASE strftime('%m', t.date) {month_str}")

    return columns


NEWS_QUERY_COLUMNS = [
    "symbol", "news_id", "sentiment", "news_timestamp", "source", "event_type", "n_companies",
]
SENTIMENT_SCORES = {"positive": 1.0, "negative": -1.0}
# Neutral, unscored and absent articles all read as 0, as the old SQL CASE did.
NEUTRAL_SENTIMENT = 0.0


def construct_news_query(
    symbols: List[str], min_timestamp: int, max_timestamp: int
) -> tuple[str, tuple]:
    """Build the query for every article linked to these companies in a window.

    Fetched once and attached in pandas: joined in SQL, the ranked-news CTE had
    no usable index and was rescanned per bar, which kept num_news pinned at 0.

    Args:
        symbols: Companies whose articles to fetch.
        min_timestamp: Earliest article timestamp, already widened by the news
            history threshold so the first bars can see older articles.
        max_timestamp: Latest article timestamp.

    Returns:
        (query, params) selecting NEWS_QUERY_COLUMNS.
    """
    placeholders = ",".join("?" * len(symbols))
    query = f"""
SELECT c.symbol, n.id AS news_id, ncl.sentiment, n.timestamp AS news_timestamp,
       n.source, n.event_type, links.n_companies
FROM NewsCompanyLink ncl
JOIN News n ON n.id = ncl.news_id
JOIN Company c ON c.id = ncl.company_id
JOIN (SELECT news_id, COUNT(*) AS n_companies FROM NewsCompanyLink GROUP BY news_id) links
  ON links.news_id = n.id
WHERE c.symbol IN ({placeholders}) AND n.timestamp BETWEEN ? AND ?
"""
    return query, (*symbols, min_timestamp, max_timestamp)


def attach_news_columns(
    bars: pd.DataFrame,
    news: pd.DataFrame,
    num_news: int,
    news_history_threshold: int,
    article_columns: Optional[Dict[str, object]] = None,
) -> pd.DataFrame:
    """Add news{i}_id, news{i}_sentiment and news{i}_age for each bar's newest articles.

    Article i is the i-th newest published at or before the bar's timestamp and
    no more than news_history_threshold seconds before it.

    Args:
        bars: Frame with symbol and timestamp columns.
        news: Frame with symbol, news_id, sentiment, news_timestamp and any article_columns.
        num_news: How many articles to attach per bar.
        news_history_threshold: Oldest an article may be, in seconds.
        article_columns: More news columns to attach per slot as news{i}_<name>,
            mapped to the value used when the slot is empty.

    Returns:
        bars with the slot columns added, in its original row order.
    """
    # news_id breaks timestamp ties, so the slot order never depends on row order.
    news = news.sort_values(["symbol", "news_timestamp", "news_id"]).reset_index(drop=True)
    newest_rows = _find_newest_news_rows(bars, news)
    bar_symbols = bars["symbol"].to_numpy()
    bar_timestamps = bars["timestamp"].to_numpy(dtype=float)
    columns = {}
    for slot in range(1, num_news + 1):
        rows = newest_rows - (slot - 1)
        is_found = ~np.isnan(rows) & (rows >= 0)
        safe_rows = np.where(is_found, rows, 0).astype(int)
        picked = news.iloc[safe_rows] if len(news) else news.reindex(range(len(bars)))
        age = bar_timestamps - picked["news_timestamp"].to_numpy(dtype=float)
        is_found &= (picked["symbol"].to_numpy() == bar_symbols) & (age <= news_history_threshold)
        columns[f"news{slot}_id"] = np.where(is_found, picked["news_id"].to_numpy(), None)
        sentiment = picked["sentiment"].map(SENTIMENT_SCORES).fillna(NEUTRAL_SENTIMENT)
        columns[f"news{slot}_sentiment"] = np.where(is_found, sentiment.to_numpy(), NEUTRAL_SENTIMENT)
        columns[f"news{slot}_age"] = np.where(is_found, age, np.nan)
        for name, empty_value in (article_columns or {}).items():
            columns[f"news{slot}_{name}"] = np.where(is_found, picked[name].to_numpy(), empty_value)
    return bars.assign(**columns)


def _find_newest_news_rows(bars: pd.DataFrame, news: pd.DataFrame) -> np.ndarray:
    """Return, per bar, the row in news of its newest article so far (NaN if none).

    news must be sorted by symbol then timestamp, so a symbol's older articles
    sit in the rows just above its newest.
    """
    lookup = news[["symbol", "news_timestamp"]].assign(news_row=np.arange(len(news), dtype=float))
    lookup["news_timestamp"] = lookup["news_timestamp"].astype("int64")
    left = bars[["symbol", "timestamp"]].assign(bar_order=np.arange(len(bars)))
    left["timestamp"] = left["timestamp"].astype("int64")
    matched = pd.merge_asof(
        left.sort_values("timestamp", kind="stable"),
        lookup.sort_values("news_timestamp", kind="stable"),
        left_on="timestamp", right_on="news_timestamp",
        by="symbol", direction="backward",
    )
    return matched.sort_values("bar_order")["news_row"].to_numpy(dtype=float)


# Below this many contributing members a scope's average is describing a handful
# of companies rather than a market or an industry. 370 industries average 8.8
# members with 212 under five, which is why scopes are rolled up to the office
# level -- but thin pre- and post-market bars can still fall short, and a NULL
# the missing-data filter can act on beats a two-company average.
MIN_CONTEXT_GROUP_SIZE = 5


def construct_industry_performance_columns(
    aggregation_interval: str,
    max_window: int,
    num_windows: int,
    include_market_context: bool = True,
    include_industry_context: bool = True,
) -> Tuple[List[str], List[str]]:
    """Return (columns, joins) exposing precomputed market and industry returns.

    Two direct joins against IndustryPerformance, whose primary key
    (date, hour, scope, scope_id) serves them without a CTE. That matters: a CTE
    here forces SQLite to materialise the table and build an automatic index on
    the wrong key, which measured 324s against 7.6s on a 30-day window.

    The residual columns -- own return divided by the market's or the
    industry's -- are NOT emitted here. They are pure arithmetic over
    close_ratio_lag_k and the columns below, and SQLite cannot reference a
    SELECT alias within the same SELECT, so computing them here would mean
    repeating each LAG expression. construct_full_query adds them in the
    wrapping SELECT instead, where the aliases are already in scope: 24 fewer
    window functions, measured at +8% over the baseline query rather than +14%.

    Args:
        aggregation_interval: "hour" or "minute".
        max_window: Deepest lookback in bars.
        num_windows: Number of lookback windows.
        include_market_context: Emit the all-industry roll-up columns.
        include_industry_context: Emit the per-industry-office columns.

    Returns:
        (columns, joins) to splice into the inner query.
    """
    if aggregation_interval != "hour":
        return [], []

    columns, joins = [], []
    offsets = context_windows(max_window, num_windows)

    if include_market_context:
        joins.append(_context_join("mkt", "market", "0"))
        columns += _scope_columns("mkt", "market", offsets)
        columns.append(f"{_group_guard('mkt')} THEN mkt.share_members_up END AS market_share_members_up")

    if include_industry_context:
        joins.append(_context_join("ip", "office", "i.office_id"))
        columns += _scope_columns("ip", "industry", offsets)

    return columns, joins


def _group_guard(alias: str) -> str:
    """Return the CASE prefix that nulls a scope with too few contributing members."""
    return f"CASE WHEN {alias}.n_members >= {MIN_CONTEXT_GROUP_SIZE}"


def _context_join(alias: str, scope: str, scope_id: str) -> str:
    """Return one LEFT JOIN against IndustryPerformance for a single scope.

    Keyed on all four primary key columns so the join uses the index. A CTE here
    instead makes SQLite materialise the table and index the wrong key, which
    measured 324s against 7.6s on a 30-day window.

    Args:
        alias: Table alias to use in the join.
        scope: Scope discriminator, "market" or "office".
        scope_id: SQL expression for the scope id to match.

    Returns:
        A single LEFT JOIN clause.
    """
    return (
        f"LEFT JOIN IndustryPerformance {alias}"
        f" ON {alias}.date = t.date AND {alias}.hour = t.hour"
        f" AND {alias}.scope = '{scope}' AND {alias}.scope_id = {scope_id}"
    )


def _scope_columns(alias: str, prefix: str, offsets: List[int]) -> List[str]:
    """Return the ratio and dispersion columns per lookback for a single scope.

    Emits one ratio per lookback plus two volatility columns, which measure
    different things and move independently. avg_member_cv_close is the members' own
    within-hour choppiness, averaged. member_return_cv is how far their returns
    spread around each other, so it says how much of the move was idiosyncratic
    rather than shared. Both feed the uncertainty head rather than the direction,
    and for industry scopes both vary within a bar, so unlike the market ratios
    they can also affect rank.

    Args:
        alias: Table alias the columns read from.
        prefix: Column-name prefix, "market" or "industry".
        offsets: Lookback offsets in bars.

    Returns:
        One ratio column per offset, plus two volatility columns.
    """
    columns = [
        f"{_group_guard(alias)} THEN {alias}.avg_close_ratio_lag_{offset} END"
        f" AS {prefix}_avg_close_ratio_lag_{offset}"
        for offset in offsets
    ]
    columns.append(
        f"{_group_guard(alias)} THEN {alias}.avg_member_cv_close END AS {prefix}_avg_member_cv_close"
    )
    columns.append(
        f"{_group_guard(alias)} THEN {alias}.member_return_cv END"
        f" AS {prefix}_member_return_cv"
    )
    return columns


def context_windows(max_window: int, num_windows: int) -> List[int]:
    """Return the lookback offsets, matching construct_calculated_columns exactly.

    The residual only means anything when its numerator and denominator cover
    the same span, so these have to be the same offsets the own-company lag
    ratios use.

    Args:
        max_window: Deepest lookback in bars.
        num_windows: Number of lookback windows.

    Returns:
        List of integer offsets, excluding the zero-offset current bar.
    """
    if max_window == 0 or num_windows == 0:
        return []
    windows = np.linspace(0, max_window, num_windows + 1, dtype=int)
    return list(dict.fromkeys(windows))[1:]


def construct_context_residual_columns(
    max_window: int,
    num_windows: int,
    include_market_context: bool = False,
    include_industry_context: bool = False,
) -> List[str]:
    """Return own/market and own/industry residual columns. Off by default.

    These were emitted on the theory that a network handed own and market
    separately would have to learn division, which it approximates badly. That
    reasoning does not survive the numbers. All three quantities are ratios near
    1, and for a = 1 + alpha, b = 1 + beta with small alpha and beta,
    a / b = 1 + alpha - beta + O(alpha*beta), so the residual is very nearly
    own - market + 1. Measured on real data, corr(rel, own - market + 1) is
    0.99996 to 0.99999 at every lookback: a linear combination of two columns
    already present, which one linear layer reproduces for free.

    Keeping them multiplied the standardized condition number of the ratio
    block by roughly seven (71 -> 484) for no information gained. Standardization
    handles the scale of these columns well -- it improves conditioning about
    300-fold -- but it is an affine map, so it cannot remove a linear dependence.

    Left in place, defaulted off, because the argument for them would come back
    if the underlying columns ever stopped being ratios near 1.

    Args:
        max_window: Deepest lookback in bars.
        num_windows: Number of lookback windows.
        include_market_context: Emit market-relative residuals.
        include_industry_context: Emit industry-relative residuals.

    Returns:
        List of SQL column expressions referencing inner-query aliases.
    """
    columns = []
    for offset in context_windows(max_window, num_windows):
        own = f"close_ratio_lag_{offset}"
        if include_market_context:
            columns.append(
                f"{own} / NULLIF(market_avg_close_ratio_lag_{offset}, 0)"
                f" AS rel_market_avg_close_ratio_lag_{offset}"
            )
        if include_industry_context:
            columns.append(
                f"{own} / NULLIF(industry_avg_close_ratio_lag_{offset}, 0)"
                f" AS rel_industry_avg_close_ratio_lag_{offset}"
            )
    return columns


def construct_calculated_columns(
    aggregation_interval: str,
    max_window: int,
    num_windows: int,
    include_close_ratio: bool = True,
    include_cv_close_ratio: bool = True,
    include_avg_volume_ratio: bool = True,
    include_cv_volume_ratio: bool = True,
) -> List[str]:
    """Ratio features of each bar against its trailing windows.

    Arguments as in DataCompiler.get_data.

    Returns:
        Column expressions; empty when max_window or num_windows is 0.
    """
    # guard clause
    if max_window == 0 or num_windows == 0:
        return []

    # determine settings
    # choose timestamp column
    if aggregation_interval == "minute":
        ts_col = "t.timestamp"
        if include_cv_close_ratio:
            _log.warning("CV calculation not supported for minute data — disabling include_cv_close_ratio")
            include_cv_close_ratio = False
    elif aggregation_interval == "hour":
        ts_col = "t.end"
    else:
        raise ValueError("Unsupported aggregation interval")

    # iterate through this and create all relative (ratio) columns
    flag_columns = {
        "close": include_close_ratio,
        "cv_close": include_cv_close_ratio,
        "avg_volume": include_avg_volume_ratio,
        "cv_volume": include_cv_volume_ratio,
    }
    # create each relative column for each window
    windows = np.linspace(0, max_window, num_windows + 1, dtype=int)
    # ensure we don't have duplicate window sizes. dtype=int could cause duplicates
    windows = list(dict.fromkeys(windows))
    # first window is always 0, which is just the current row
    windows = windows[1:]

    # Minimum lagged value for cv columns before treating the ratio as NULL.
    # cv_close can suffer catastrophic cancellation (sqrt(a²-a²) ≈ 1e-8 instead
    # of 0.0), producing ratios in the hundreds of thousands.  A floor of 1e-4
    # (well above float noise, well below the typical cv value of 0.001–0.01)
    # converts those pathological rows to NULL so the missing-data filter drops
    # them rather than letting them corrupt z-score normalization.
    _cv_ratio_floor = {
        "cv_close": 1e-4,
        "cv_volume": 1e-2,
    }

    # create columns which are comparisons between current data and past data
    calc_columns = []
    for offset in windows:
        for col, include in flag_columns.items():
            if not include:
                continue
            lag = (
                f"LAG(t.{col}, {offset}) OVER "
                f"(PARTITION BY t.company_id ORDER BY {ts_col})"
            )
            floor = _cv_ratio_floor.get(col, 0.0)
            if floor > 0.0:
                expr = f"(CASE WHEN {lag} < {floor} THEN NULL ELSE t.{col} / {lag} END)"
            else:
                expr = f"(t.{col} / {lag})"
            calc_columns.append(f"{expr} AS {col}_ratio_lag_{offset}")
    return calc_columns


def construct_full_query(
    inner_query: str,
    keep_latest_only: bool,
    include_target: bool,
    target_offset: int | str,
    include_after_hours: bool = True,
    max_window: int = 0,
    num_windows: int = 0,
    include_market_context: bool = False,
    include_industry_context: bool = False,
    include_market_residuals: bool = False,
    include_industry_residuals: bool = False,
    target_type: str = TARGET_RETURN,
    has_row_count: bool = True,
) -> str:
    """Wrap the inner query with the row filters and the final projection.

    Args:
        inner_query: From construct_inner_query.
        keep_latest_only: Only each company's latest bar.
        include_target: Drop rows with no target, and bound its magnitude.
        target_offset: As in DataCompiler.get_data.
        include_after_hours: Keep bars outside the regular session.
        max_window: As in DataCompiler.get_data; sets which lags must exist.
        num_windows: As in DataCompiler.get_data.
        include_market_context: Require the market context columns.
        include_industry_context: Require the industry context columns.
        include_market_residuals: Add returns net of the market.
        include_industry_residuals: Add returns net of the industry.
        target_type: TARGET_RETURN or TARGET_RISK_ADJUSTED.
        has_row_count: The bars carry row_count, so thin bars can be dropped.

    Returns:
        The query.
    """
    # Row filters live here, not in construct_inner_query: the inner query's
    # window functions need their whole row sequence intact, and a WHERE there
    # would truncate it.
    #
    # is_after_hours is belt and braces. When include_after_hours is False the
    # inner query already draws from SESSION_BARS_CTE, so every row satisfies
    # it anyway. Keeping it costs nothing and states the intent here.
    conditions = []
    if has_row_count:
        conditions.append(f"row_count > {MAX_THIN_BAR_MINUTES}")
    if not include_after_hours:
        conditions.append("is_after_hours = 0")
    if include_target:
        # Belongs here for the same reason: target is computed by the inner
        # query's window function, and pushing a filter on it inward would
        # remove rows the neighbouring rows' LAG features still need. It also
        # drops the tail of each company's series, where LEAD has no row to
        # reach and returns NULL.
        conditions.append(f"ABS(target) <= {max_abs_target(target_type)}")

    # own / market and own / industry: the part of a move that was not the
    # market or the industry doing it. Computed here rather than in the inner
    # query because SQLite cannot reference a SELECT alias within the same
    # SELECT -- doing it there would mean repeating every LAG expression, which
    # measured +14% against the baseline query where this is +8%.
    residuals = construct_context_residual_columns(
        max_window,
        num_windows,
        include_market_context=include_market_residuals,
        include_industry_context=include_industry_residuals,
    )
    projection = "*" if not residuals else "*, " + ", ".join(residuals)

    if not keep_latest_only:
        if conditions:
            return (
                f"SELECT {projection} FROM ({inner_query})"
                f" WHERE {' AND '.join(conditions)}"
            )
        if residuals:
            return f"SELECT {projection} FROM ({inner_query})"
        return inner_query

    where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
    query = f"""
    SELECT {projection}
    FROM (
        SELECT *,
               ROW_NUMBER() OVER (
                   PARTITION BY symbol
                   ORDER BY timestamp DESC
               ) AS rn_latest_only
        FROM ({inner_query})
        {where_clause}
    )
    WHERE rn_latest_only = 1
    """
    return query


# TODO
#  Verify hour is correct (and day of week and month with same fix if needed). Just put timestamp into data and convert it online.

"""
Developer notes
You can include the following data:
data from current hour
data from current hour standardized relative to current company
data from n hours ago
data from n hours ago standardized relative to current company
data from n hours ago compared to current hour
data from n hours ago compared to next offset

You probably want data from now for the model to be able to compare the business to others. vertical
Then the past data should be relative to itself currently. horizontal
Current is always the "control group" (=1) relative to past to maintain comparability.
"""
