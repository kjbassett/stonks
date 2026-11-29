import unittest

import sqlite3

import numpy as np
import pandas as pd

from src.data_access.news_features import (
    NO_CATEGORY, NewsFeatureOptions, add_article_columns, slot_columns,
)
from src.data_access.DataCompiler import (
    COMPANY_METRICS_ALIAS,
    MAX_ABS_TARGET,
    MAX_ABS_TARGET_SIGMAS,
    MAX_THIN_BAR_MINUTES,
    MIN_CONTEXT_GROUP_SIZE,
    RISK_ADJUSTED_OFFSETS,
    SESSION_BARS_TABLE,
    TARGET_RETURN,
    TARGET_RISK_ADJUSTED,
    construct_bar_shape_columns,
    construct_company_metrics_columns,
    max_abs_target,
    construct_calculated_columns,
    construct_full_query,
    construct_context_residual_columns,
    construct_industry_performance_columns,
    NEWS_QUERY_COLUMNS,
    attach_news_columns,
    construct_news_query,
    construct_query,
    construct_target_column,
    context_windows,
)

HOUR = 3600
# Sessions run 14:00-16:00 in this fixture: a bar counts when its end falls in
# (open_ts, close_ts], so hours 14, 15 and 16 are in and 12, 13, 17, 18 are out.
FIXTURE_OPEN_HOUR = 13
FIXTURE_CLOSE_HOUR = 16
FIXTURE_SESSION_HOURS = (14, 15, 16)
FIXTURE_OUTSIDE_HOURS = (12, 13, 17, 18)
# Deliberately absurd, so a leak into a target or a lag ratio is unmistakable.
AFTER_HOURS_CLOSE = 999.0


class TestConstructCalculatedColumns(unittest.TestCase):
    def _get_col_names(self, cols):
        return [c.split(" AS ")[-1] for c in cols]

    def _get_expr(self, cols, alias):
        for c in cols:
            if c.endswith(f"AS {alias}"):
                return c
        return None

    # --- happy path ---

    def test_returns_expected_column_count_all_enabled(self):
        cols = construct_calculated_columns(
            "hour", max_window=4, num_windows=2,
            include_close_ratio=True,
            include_cv_close_ratio=True,
            include_avg_volume_ratio=True,
            include_cv_volume_ratio=True,
        )
        # 2 windows × 4 columns = 8
        self.assertEqual(len(cols), 8)

    def test_cv_close_uses_case_when_floor(self):
        cols = construct_calculated_columns(
            "hour", max_window=2, num_windows=1,
            include_cv_close_ratio=True,
        )
        expr = self._get_expr(cols, "cv_close_ratio_lag_2")
        self.assertIsNotNone(expr)
        self.assertIn("CASE WHEN", expr)
        self.assertIn("0.0001", expr)
        self.assertIn("NULL", expr)

    def test_cv_volume_uses_case_when_floor(self):
        cols = construct_calculated_columns(
            "hour", max_window=2, num_windows=1,
            include_cv_volume_ratio=True,
        )
        expr = self._get_expr(cols, "cv_volume_ratio_lag_2")
        self.assertIsNotNone(expr)
        self.assertIn("CASE WHEN", expr)
        self.assertIn("0.01", expr)

    def test_close_ratio_uses_plain_division(self):
        cols = construct_calculated_columns(
            "hour", max_window=2, num_windows=1,
            include_close_ratio=True,
            include_cv_close_ratio=False,
            include_avg_volume_ratio=False,
            include_cv_volume_ratio=False,
        )
        self.assertEqual(len(cols), 1)
        expr = cols[0]
        self.assertNotIn("CASE WHEN", expr)
        self.assertIn("close_ratio_lag_2", expr)

    # --- include flag behaviour ---

    def test_disabled_cv_close_ratio_excluded(self):
        cols = construct_calculated_columns(
            "hour", max_window=2, num_windows=1,
            include_close_ratio=False,
            include_cv_close_ratio=False,
            include_avg_volume_ratio=False,
            include_cv_volume_ratio=False,
        )
        self.assertEqual(cols, [])

    def test_only_close_ratio_included(self):
        cols = construct_calculated_columns(
            "hour", max_window=4, num_windows=2,
            include_close_ratio=True,
            include_cv_close_ratio=False,
            include_avg_volume_ratio=False,
            include_cv_volume_ratio=False,
        )
        names = self._get_col_names(cols)
        self.assertTrue(all("close_ratio_lag" in n for n in names))
        self.assertFalse(any("cv_" in n for n in names))
        self.assertFalse(any("volume" in n for n in names))

    # --- edge cases ---

    def test_zero_max_window_returns_empty(self):
        cols = construct_calculated_columns("hour", max_window=0, num_windows=5)
        self.assertEqual(cols, [])

    def test_zero_num_windows_returns_empty(self):
        cols = construct_calculated_columns("hour", max_window=10, num_windows=0)
        self.assertEqual(cols, [])

    def test_cv_close_disabled_for_minute_aggregation(self):
        cols = construct_calculated_columns(
            "minute", max_window=2, num_windows=1,
            include_cv_close_ratio=True,
        )
        names = self._get_col_names(cols)
        self.assertFalse(any("cv_close" in n for n in names))

    # --- invalid input ---

    def test_unsupported_aggregation_raises(self):
        with self.assertRaises(ValueError):
            construct_calculated_columns("daily", max_window=2, num_windows=1)

    def test_lag_window_partitioned_by_company_id(self):
        cols = construct_calculated_columns(
            "hour", max_window=2, num_windows=1,
            include_close_ratio=True,
            include_cv_close_ratio=False,
            include_avg_volume_ratio=False,
            include_cv_volume_ratio=False,
        )
        self.assertIn("PARTITION BY t.company_id", cols[0])


class TestConstructNewsQuery(unittest.TestCase):
    def test_binds_symbols_then_the_time_window(self):
        # Act
        query, params = construct_news_query(["AAPL", "MSFT"], 100, 200)

        # Assert
        self.assertIn("c.symbol IN (?,?)", query)
        self.assertEqual(params, ("AAPL", "MSFT", 100, 200))

    def test_values_are_never_interpolated(self):
        # Act - edge: a hostile symbol must stay a bound parameter
        query, params = construct_news_query(["X'); DROP TABLE News;--"], 0, 1)

        # Assert
        self.assertNotIn("DROP", query)
        self.assertIn("X'); DROP TABLE News;--", params)

    def test_selects_the_columns_attach_expects(self):
        # Arrange
        connection = sqlite3.connect(":memory:")
        connection.executescript("""
            CREATE TABLE Company (id INTEGER, symbol TEXT);
            CREATE TABLE News (id TEXT, timestamp INTEGER, source TEXT, event_type TEXT);
            CREATE TABLE NewsCompanyLink (company_id INTEGER, news_id TEXT, sentiment TEXT);
            INSERT INTO Company VALUES (1, 'AAPL'), (2, 'MSFT');
            INSERT INTO News VALUES ('a', 150, 'Zacks', 'dividend'), ('b', 150, NULL, NULL),
                                    ('late', 999, NULL, NULL);
            INSERT INTO NewsCompanyLink VALUES (1, 'a', 'positive'), (2, 'b', 'negative'),
                                               (1, 'late', 'positive');
        """)
        query, params = construct_news_query(["AAPL"], 100, 200)

        # Act
        news = pd.read_sql(query, connection, params=params)

        # Assert - only AAPL's in-window article
        self.assertEqual(list(news.columns), NEWS_QUERY_COLUMNS)
        self.assertEqual(news["news_id"].tolist(), ["a"])

    def test_counts_every_company_an_article_mentions(self):
        # Arrange - 'a' is linked to both companies, though only AAPL is asked for.
        connection = sqlite3.connect(":memory:")
        connection.executescript("""
            CREATE TABLE Company (id INTEGER, symbol TEXT);
            CREATE TABLE News (id TEXT, timestamp INTEGER, source TEXT, event_type TEXT);
            CREATE TABLE NewsCompanyLink (company_id INTEGER, news_id TEXT, sentiment TEXT);
            INSERT INTO Company VALUES (1, 'AAPL'), (2, 'MSFT');
            INSERT INTO News VALUES ('a', 150, 'Zacks', 'dividend');
            INSERT INTO NewsCompanyLink VALUES (1, 'a', NULL), (2, 'a', NULL);
        """)
        query, params = construct_news_query(["AAPL"], 100, 200)
        # Act
        news = pd.read_sql(query, connection, params=params)
        # Assert
        self.assertEqual(news[["source", "event_type", "n_companies"]].values.tolist(),
                         [["Zacks", "dividend", 2]])

    def test_an_empty_symbol_list_matches_nothing(self):
        # Arrange - invalid input: no companies to fetch for
        connection = sqlite3.connect(":memory:")
        connection.executescript("""
            CREATE TABLE Company (id INTEGER, symbol TEXT);
            CREATE TABLE News (id TEXT, timestamp INTEGER, source TEXT, event_type TEXT);
            CREATE TABLE NewsCompanyLink (company_id INTEGER, news_id TEXT, sentiment TEXT);
        """)
        query, params = construct_news_query([], 0, 1)

        # Act
        news = pd.read_sql(query, connection, params=params)

        # Assert
        self.assertTrue(news.empty)


class TestAttachNewsColumns(unittest.TestCase):
    """Same rules the SQL join enforced: at or before the bar, within the threshold."""

    THRESHOLD = 100

    def make_news(self, rows: list) -> pd.DataFrame:
        return pd.DataFrame(rows, columns=["symbol", "news_id", "sentiment", "news_timestamp"])

    def test_attaches_the_newest_articles_in_order(self):
        # Arrange
        bars = pd.DataFrame({"symbol": ["AAA"], "timestamp": [1000]})
        news = self.make_news([
            ["AAA", "old", "negative", 920],
            ["AAA", "new", "positive", 990],
        ])

        # Act
        out = attach_news_columns(bars, news, 2, self.THRESHOLD)

        # Assert
        self.assertEqual(out.loc[0, "news1_id"], "new")
        self.assertEqual(out.loc[0, "news1_sentiment"], 1.0)
        self.assertEqual(out.loc[0, "news1_age"], 10)
        self.assertEqual(out.loc[0, "news2_id"], "old")
        self.assertEqual(out.loc[0, "news2_sentiment"], -1.0)

    def test_never_attaches_an_article_published_after_the_bar(self):
        # Arrange - edge: lookahead would make any result meaningless
        bars = pd.DataFrame({"symbol": ["AAA"], "timestamp": [1000]})
        news = self.make_news([["AAA", "future", "positive", 1001]])

        # Act
        out = attach_news_columns(bars, news, 1, self.THRESHOLD)

        # Assert
        self.assertIsNone(out.loc[0, "news1_id"])
        self.assertEqual(out.loc[0, "news1_sentiment"], 0.0)
        self.assertTrue(np.isnan(out.loc[0, "news1_age"]))

    def test_an_article_published_at_the_bar_end_counts(self):
        # Arrange - edge: the SQL used <=
        bars = pd.DataFrame({"symbol": ["AAA"], "timestamp": [1000]})
        news = self.make_news([["AAA", "same", None, 1000]])

        # Act
        out = attach_news_columns(bars, news, 1, self.THRESHOLD)

        # Assert - unscored sentiment reads as neutral
        self.assertEqual(out.loc[0, "news1_id"], "same")
        self.assertEqual(out.loc[0, "news1_sentiment"], 0.0)

    def test_drops_articles_older_than_the_threshold(self):
        # Arrange
        bars = pd.DataFrame({"symbol": ["AAA"], "timestamp": [1000]})
        news = self.make_news([["AAA", "stale", "positive", 1000 - self.THRESHOLD - 1]])

        # Act
        out = attach_news_columns(bars, news, 1, self.THRESHOLD)

        # Assert
        self.assertIsNone(out.loc[0, "news1_id"])

    def test_never_borrows_another_companys_article(self):
        # Arrange - edge: slot 2 must not reach into the previous symbol's rows
        bars = pd.DataFrame({"symbol": ["BBB", "AAA"], "timestamp": [1000, 1000]})
        news = self.make_news([
            ["AAA", "a1", "positive", 990],
            ["BBB", "b1", "negative", 995],
        ])

        # Act
        out = attach_news_columns(bars, news, 2, self.THRESHOLD)

        # Assert - original row order kept
        self.assertEqual(out["news1_id"].tolist(), ["b1", "a1"])
        self.assertEqual(out["news2_id"].tolist(), [None, None])

    def test_no_articles_at_all_yields_empty_slots(self):
        # Arrange
        bars = pd.DataFrame({"symbol": ["AAA", "BBB"], "timestamp": [1000, 2000]})

        # Act
        out = attach_news_columns(bars, self.make_news([]), 1, self.THRESHOLD)

        # Assert
        self.assertEqual(out["news1_id"].tolist(), [None, None])
        self.assertEqual(out["news1_sentiment"].tolist(), [0.0, 0.0])

    def test_no_bars_yields_an_empty_frame_with_the_columns(self):
        # Arrange
        bars = pd.DataFrame({"symbol": pd.Series(dtype=object), "timestamp": pd.Series(dtype="int64")})
        news = self.make_news([["AAA", "a1", "positive", 990]])

        # Act
        out = attach_news_columns(bars, news, 1, self.THRESHOLD)

        # Assert
        self.assertTrue(out.empty)
        self.assertIn("news1_id", out.columns)

    def test_a_bar_missing_its_symbol_column_is_rejected(self):
        # Arrange - invalid input
        bars = pd.DataFrame({"timestamp": [1000]})

        # Act / Assert
        with self.assertRaises(KeyError):
            attach_news_columns(bars, self.make_news([]), 1, self.THRESHOLD)


class TestSlotArticleColumns(unittest.TestCase):
    """Extra per-article columns ride along in each slot."""

    THRESHOLD = 100

    def make_news(self, rows: list) -> pd.DataFrame:
        frame = pd.DataFrame(rows, columns=NEWS_QUERY_COLUMNS)
        return add_article_columns(frame)

    def test_relevance_and_source_are_attached(self):
        # Arrange
        bars = pd.DataFrame({"symbol": ["AAA"], "timestamp": [1000]})
        news = self.make_news([["AAA", "a", None, 990, "Zacks", "dividend", 4]])
        # Act
        out = attach_news_columns(bars, news, 1, self.THRESHOLD,
                                  slot_columns(NewsFeatureOptions(include_source=True)))
        # Assert
        self.assertEqual(out.loc[0, "news1_relevance"], 0.25)
        self.assertEqual(out.loc[0, "news1_source"], "Zacks")

    def test_an_empty_slot_gets_the_defaults(self):
        # Arrange
        bars = pd.DataFrame({"symbol": ["AAA"], "timestamp": [1000]})
        news = self.make_news([["AAA", "a", None, 990, "Zacks", "dividend", 1]])
        # Act
        out = attach_news_columns(bars, news, 2, self.THRESHOLD,
                                  slot_columns(NewsFeatureOptions(include_source=True)))
        # Assert
        self.assertEqual(out.loc[0, "news2_relevance"], 0.0)
        self.assertEqual(out.loc[0, "news2_source"], NO_CATEGORY)

    def test_a_missing_source_reads_as_none(self):
        news = self.make_news([["AAA", "a", None, 990, None, None, 1]])
        self.assertEqual(news.loc[0, "source"], NO_CATEGORY)

    def test_the_event_type_is_attached_and_a_missing_one_reads_as_none(self):
        # Arrange
        bars = pd.DataFrame({"symbol": ["AAA"], "timestamp": [1000]})
        news = self.make_news([["AAA", "a", None, 990, "Zacks", None, 1]])
        # Act
        out = attach_news_columns(bars, news, 1, self.THRESHOLD,
                                  slot_columns(NewsFeatureOptions(include_event_types=True)))
        # Assert
        self.assertEqual(out.loc[0, "news1_event_type"], NO_CATEGORY)

    def test_switched_off_adds_no_columns(self):
        # Arrange
        bars = pd.DataFrame({"symbol": ["AAA"], "timestamp": [1000]})
        news = self.make_news([["AAA", "a", None, 990, "Zacks", "dividend", 1]])
        # Act
        out = attach_news_columns(bars, news, 1, self.THRESHOLD,
                                  slot_columns(NewsFeatureOptions()))
        # Assert
        self.assertNotIn("news1_source", out.columns)
        self.assertNotIn("news1_relevance", out.columns)


class TestIndustryPerformanceColumns(unittest.TestCase):
    """The reader side: two joins, no CTE, no new window functions."""

    def _build(self, **kwargs):
        return construct_industry_performance_columns("hour", 24, 12, **kwargs)

    def test_it_joins_the_table_directly_rather_than_through_a_cte(self):
        # Arrange - a CTE here forces SQLite to materialise the table and build
        # an automatic index on the wrong key. That measured 324s against 7.6s
        # on a 30-day window, so the join has to hit the real primary key.
        _cols, joins = self._build()
        self.assertEqual(len(joins), 2)
        for join in joins:
            with self.subTest(join=join):
                self.assertIn("LEFT JOIN IndustryPerformance", join)
                self.assertNotIn("SELECT", join)

    def test_joins_key_on_every_primary_key_column(self):
        # Arrange - the primary key is (date, hour, scope, scope_id); leaving any
        # of them off drops the index and scans per outer row.
        _cols, joins = self._build()
        for join in joins:
            with self.subTest(join=join):
                self.assertIn(".date = t.date", join)
                self.assertIn(".hour = t.hour", join)
                self.assertIn(".scope = ", join)
                self.assertIn(".scope_id = ", join)

    def test_the_market_scope_is_the_all_industry_roll_up(self):
        cols, joins = self._build(include_industry_context=False)
        self.assertIn("mkt.scope = 'market' AND mkt.scope_id = 0", joins[0])

    def test_the_industry_scope_keys_on_the_office(self):
        # Arrange - 370 industries average 8.8 members with 212 under five, so
        # the aggregate is rolled up to the 10 offices.
        _cols, joins = self._build(include_market_context=False)
        self.assertIn("ip.scope_id = i.office_id", joins[0])
        self.assertNotIn("industry_id", joins[0])

    def test_thin_scopes_are_nulled_rather_than_averaged(self):
        # Arrange - pre- and post-market bars can carry a handful of companies.
        # A NULL the missing-data filter can act on beats a two-company average
        # presented as the market.
        cols, _joins = self._build()
        for col in cols:
            with self.subTest(col=col):
                self.assertIn(f"n_members >= {MIN_CONTEXT_GROUP_SIZE}", col)

    def test_windows_match_the_own_company_lag_ratios(self):
        # Arrange - a residual only means anything when numerator and
        # denominator cover the same span.
        own = construct_calculated_columns(
            "hour", max_window=24, num_windows=12,
            include_cv_close_ratio=False, include_avg_volume_ratio=False,
            include_cv_volume_ratio=False,
        )
        own_offsets = sorted(int(c.rsplit("_", 1)[1]) for c in own)
        self.assertEqual(sorted(context_windows(24, 12)), own_offsets)

    def test_one_column_per_window_per_enabled_scope(self):
        offsets = context_windows(24, 12)
        # One ratio per window, plus one volatility column, plus share_members_up for
        # market only.
        market_only, _ = self._build(include_industry_context=False)
        self.assertEqual(len(market_only), len(offsets) + 3)
        industry_only, _ = self._build(include_market_context=False)
        self.assertEqual(len(industry_only), len(offsets) + 2)

    def test_each_scope_carries_one_volatility_column(self):
        # Arrange - the mean of the members' own within-hour cv_close, for the
        # uncertainty head. Industry's version varies within a bar, so unlike
        # the market ratio columns it can also affect rank.
        cols, _joins = self._build()
        for name in ("market_avg_member_cv_close", "market_member_return_cv",
                     "industry_avg_member_cv_close", "industry_member_return_cv"):
            with self.subTest(column=name):
                self.assertEqual(sum(c.endswith(f"AS {name}") for c in cols), 1)

    def test_the_volatility_column_carries_the_group_guard(self):
        # Arrange - a volatility averaged over two companies is not a scope's
        # volatility, same as the ratios.
        cols, _joins = self._build()
        for col in cols:
            if col.endswith(("_avg_member_cv_close", "_member_return_cv")):
                with self.subTest(col=col):
                    self.assertIn(f"n_members >= {MIN_CONTEXT_GROUP_SIZE}", col)

    def test_share_members_up_is_emitted_once_not_per_window(self):
        cols, _joins = self._build()
        self.assertEqual(sum("market_share_members_up" in c for c in cols), 1)

    def test_both_flags_off_yields_nothing(self):
        cols, joins = self._build(
            include_market_context=False, include_industry_context=False
        )
        self.assertEqual((cols, joins), ([], []))

    def test_minute_aggregation_is_skipped(self):
        # Arrange - IndustryPerformance is keyed on (date, hour); there is no
        # minute-level equivalent, and joining anyway would attach an hourly
        # average to every minute bar in that hour.
        self.assertEqual(construct_industry_performance_columns("minute", 24, 12), ([], []))


class TestContextResidualColumns(unittest.TestCase):

    def test_residuals_are_off_by_default(self):
        # Arrange - measured on real data, corr(rel, own - market + 1) is
        # 0.99996 to 0.99999 at every lookback, because all three quantities are
        # ratios near 1 and a/b = 1 + alpha - beta + O(alpha*beta) there. The
        # column is a linear combination of two already present, so it adds no
        # information and multiplied the standardized condition number of the
        # ratio block by about seven.
        self.assertEqual(construct_context_residual_columns(24, 12), [])

    def test_the_residual_divides_own_by_context_when_asked(self):
        # Arrange - the expression is kept because the argument for it returns
        # if these columns ever stop being ratios near 1.
        cols = construct_context_residual_columns(24, 12, include_market_context=True)
        self.assertIn(
            "close_ratio_lag_24 / NULLIF(market_avg_close_ratio_lag_24, 0)"
            " AS rel_market_avg_close_ratio_lag_24",
            cols,
        )

    def test_it_references_aliases_rather_than_repeating_the_lag(self):
        # Arrange - these run in the wrapping SELECT, where the inner query's
        # aliases are in scope. Repeating LAG(t.close, k) here instead measured
        # +14% against the baseline query where this is +8%.
        for col in construct_context_residual_columns(24, 12):
            with self.subTest(col=col):
                self.assertNotIn("LAG(", col)
                self.assertNotIn("OVER", col)

    def test_division_by_zero_is_guarded(self):
        for col in construct_context_residual_columns(24, 12):
            with self.subTest(col=col):
                self.assertIn("NULLIF(", col)

    def test_both_flags_off_yields_nothing(self):
        self.assertEqual(
            construct_context_residual_columns(
                24, 12, include_market_context=False, include_industry_context=False
            ),
            [],
        )


class TestContextInTheGeneratedQuery(unittest.TestCase):

    KWARGS = dict(
        min_timestamp=1000, max_timestamp=2000, max_window=24, num_windows=12,
        target_offset=24, include_after_hours=False,
    )

    def test_context_adds_no_window_functions(self):
        # Arrange - the whole point of computing residuals in the outer SELECT.
        # The 48 own-company lag windows already dominate this query; adding 24
        # more for the residuals would be the single largest cost of the feature.
        on, _ = construct_query("hour", **self.KWARGS)
        off, _ = construct_query(
            "hour", include_market_context=False,
            include_industry_context=False, **self.KWARGS
        )
        self.assertEqual(on.count("LAG("), off.count("LAG("))

    def test_the_query_joins_the_table_twice(self):
        sql, _ = construct_query("hour", **self.KWARGS)
        self.assertEqual(sql.count("LEFT JOIN IndustryPerformance"), 2)

    def test_all_three_levels_reach_the_generated_query(self):
        # Arrange - own, industry and market are the decomposition the feature
        # exists to provide; the model needs all three to tell a stock that rose
        # because its sector rose from one that rose on its own.
        sql, _ = construct_query("hour", **self.KWARGS)
        self.assertIn("close_ratio_lag_24", sql)
        self.assertIn("industry_avg_close_ratio_lag_24", sql)
        self.assertIn("market_avg_close_ratio_lag_24", sql)

    def test_residuals_do_not_reach_the_generated_query(self):
        # Arrange - they are a linear combination of two of the three above, so
        # a single linear layer reproduces them for free.
        sql, _ = construct_query("hour", **self.KWARGS)
        self.assertNotIn("rel_market_avg_close_ratio_lag_24", sql)
        self.assertNotIn("rel_industry_avg_close_ratio_lag_24", sql)

    def test_flags_off_removes_every_trace(self):
        sql, _ = construct_query(
            "hour", include_market_context=False,
            include_industry_context=False, **self.KWARGS
        )
        self.assertNotIn("IndustryPerformance", sql)
        self.assertNotIn("rel_market", sql)
        self.assertNotIn("market_breadth", sql)


class TestFlagsReachEveryLayer(unittest.TestCase):
    """A flag added to the SQL builder but not the callers above it.

    load_data -> DataCompiler.get_data -> construct_query -> construct_inner_query.
    Every layer restates the keyword, so adding one to the builder and stopping
    there raises TypeError only when something actually loads data -- which the
    SQL-level tests never do. That is exactly how include_market_context shipped
    broken.
    """

    @staticmethod
    def _params(func):
        import inspect

        return set(inspect.signature(func).parameters)

    def test_every_include_flag_is_accepted_by_the_whole_chain(self):
        # Arrange
        import inspect

        from src.data_access.DataCompiler import DataCompiler
        from src.prediction.pipeline_components import load_data

        builder_flags = {
            name for name in self._params(construct_query) if name.startswith("include_")
        }
        self.assertTrue(builder_flags, "expected construct_query to expose include_ flags")

        # Act / Assert
        for layer in (DataCompiler.get_data, load_data):
            with self.subTest(layer=layer.__qualname__):
                missing = builder_flags - self._params(layer)
                self.assertEqual(
                    missing, set(),
                    f"{layer.__qualname__} does not accept {sorted(missing)}",
                )

    def test_get_data_forwards_every_flag_it_accepts(self):
        # Arrange - accepting a keyword and then dropping it is the quieter
        # version of the same bug: no error, just a silently ignored setting.
        # Checked by calling rather than reading the source, because some flags
        # are forwarded positionally and both are correct.
        import asyncio
        from unittest.mock import AsyncMock, MagicMock, patch

        import pandas as pd

        from src.data_access.DataCompiler import DataCompiler

        flags = {
            name for name in self._params(construct_query) if name.startswith("include_")
        }
        # include_target=False changes which columns exist, so vary it separately.
        toggled = {flag: False for flag in flags if flag != "include_target"}

        db = MagicMock()
        db.execute_query = AsyncMock(return_value=pd.DataFrame({"symbol": []}))
        compiler = DataCompiler(db)

        with patch(
            "src.data_access.DataCompiler.construct_query",
            return_value=("SELECT 1", ()),
        ) as builder:
            # Act
            asyncio.run(compiler.get_data("hour", **toggled))

        # Assert
        _args, kwargs = builder.call_args
        positional = dict(
            zip(self._ordered_params(construct_query), builder.call_args.args)
        )
        seen = {**positional, **kwargs}
        for flag, value in toggled.items():
            with self.subTest(flag=flag):
                self.assertIn(flag, seen, f"get_data dropped {flag}")
                self.assertEqual(seen[flag], value, f"get_data altered {flag}")

    @staticmethod
    def _ordered_params(func):
        import inspect

        return list(inspect.signature(func).parameters)


if __name__ == "__main__":
    unittest.main()


class TestSessionBarsClock(unittest.TestCase):
    """Every window function runs over regular-session bars, or none do.

    Bars exist for UTC hours 8-23 while the session is 14-20, so more than half
    are outside it. If the sequence the window functions walk is not restricted,
    "one bar ahead" can mean a thin after-hours print nobody could trade.
    """

    def _query(self, **kwargs):
        options = {"target_offset": 1, "include_after_hours": False}
        options.update(kwargs)
        return construct_query("hour", **options)[0]

    def test_the_sequence_is_restricted_to_session_bars(self):
        # Arrange / Act
        query = self._query()
        # Assert
        self.assertIn("session_bars AS", query)
        self.assertIn(f"FROM {SESSION_BARS_TABLE} t", query)

    def test_the_restriction_comes_from_the_market_calendar(self):
        # Arrange - not a hardcoded UTC offset, which breaks on DST and half days.
        query = self._query()
        # Assert
        self.assertIn("JOIN MarketCalendar mc", query)
        self.assertIn("tda.end > mc.open_ts", query)
        self.assertIn("tda.end <= mc.close_ts", query)

    def test_asking_for_after_hours_leaves_the_sequence_whole(self):
        # Arrange - the flag now chooses the clock, not just which rows are
        # emitted, so turning it on must restore the unfiltered table.
        query = self._query(include_after_hours=True)
        # Assert
        self.assertNotIn("session_bars AS", query)
        self.assertIn("FROM TradingDataAggregation t", query)

    def test_lag_features_walk_the_same_sequence_as_the_target(self):
        # Arrange - "k back" and "k forward" have to count the same thing.
        query = self._query(max_window=2, num_windows=2)
        # Assert
        self.assertIn("LAG(t.close, 1) OVER (PARTITION BY t.company_id", query)
        self.assertIn("LEAD(t.close, 1) OVER (PARTITION BY t.company_id", query)
        self.assertIn(f"FROM {SESSION_BARS_TABLE} t", query)


class TestTargetColumn(unittest.TestCase):

    def test_an_integer_offset_counts_bars_ahead(self):
        # Arrange / Act
        columns, _joins, _filters = construct_target_column("hour", 3)
        # Assert
        self.assertIn("LEAD(t.close, 3)", columns[0])
        self.assertTrue(columns[0].rstrip().endswith("as target"))

    def test_it_needs_no_join_and_no_filter(self):
        # Arrange - the range self-join it replaced needed both, plus a
        # ROW_NUMBER tiebreak in the outer query to pick the nearest match.
        _columns, joins, filters = construct_target_column("hour", 1)
        # Assert
        self.assertEqual(joins, [])
        self.assertEqual(filters, [])

    def test_the_row_number_tiebreak_is_gone(self):
        # Arrange - a leftover rn_target = 1 condition would drop every row,
        # since nothing computes that column any more.
        query = construct_query("hour", target_offset=1, include_after_hours=False)[0]
        # Assert
        self.assertNotIn("rn_target", query)

    def test_a_zero_denominator_yields_null_not_an_error(self):
        columns, _joins, _filters = construct_target_column("hour", 1)
        self.assertIn("NULLIF(t.close, 0)", columns[0])

    def test_next_close_still_joins_the_calendar(self):
        # Arrange - the other offset form is untouched by the bar counting.
        _columns, joins, _filters = construct_target_column("hour", "next_close")
        # Assert
        self.assertIn("last_market_hour", joins[0])

    def test_an_unsupported_offset_is_rejected(self):
        with self.assertRaises(ValueError):
            construct_target_column("hour", 1.5)

    def test_minute_aggregation_is_rejected(self):
        with self.assertRaises(NotImplementedError):
            construct_target_column("minute", 1)


def _build_fixture_db() -> sqlite3.Connection:
    """Two trading days of bars, most of them outside the session.

    Session closes rise 100/110/120 then 200/210/220, so every expected target
    and lag ratio is a round number. Bars outside the session all close at
    AFTER_HOURS_CLOSE, so a leak into a target or a lag fails an assertion by a
    mile rather than by a rounding error.
    """
    con = sqlite3.connect(":memory:")
    con.executescript(
        "CREATE TABLE TradingDataAggregation ("
        " company_id INTEGER, interval TEXT, date DATE, hour INTEGER,"
        " start INTEGER, end INTEGER, open REAL, high REAL, low REAL,"
        " close REAL, avg_close REAL, cv_close REAL, price_change REAL,"
        " avg_volume REAL, cv_volume REAL, row_count INTEGER);"
        "CREATE TABLE Company (id INTEGER, symbol TEXT, industry_id INTEGER,"
        " ticker_type_id TEXT, primary_exchange TEXT, enabled BIT);"
        "CREATE TABLE Exchange (market_id TEXT, market_name TEXT, active BIT);"
        "CREATE TABLE TickerType (id TEXT, name TEXT, enabled BIT);"
        "CREATE TABLE Industry (id INTEGER, name TEXT, office_id INTEGER);"
        "CREATE TABLE IndustryOffice (id INTEGER, name TEXT);"
        "CREATE TABLE MarketCalendar (date DATE, open_ts INTEGER,"
        " close_ts INTEGER, last_market_hour INTEGER);"
        # Left empty here: the training query LEFT JOINs it, so an unbackfilled
        # window must still produce rows.
        "CREATE TABLE CompanyBarMetrics (company_id INTEGER, date DATE,"
        " hour INTEGER, spread_pct_est REAL,"
        " volume_to_hour_of_day_median_ratio REAL, overnight_gap_pct REAL,"
        " return_std_1bar REAL, return_std_7bar REAL, return_std_21bar REAL);"
        "INSERT INTO Company VALUES (1, 'AAA', 1, 'CS', 'XNAS', 1);"
        "INSERT INTO Exchange VALUES ('XNAS', 'NASDAQ', 1);"
        "INSERT INTO TickerType VALUES ('CS', 'Common Stock', 1);"
        "INSERT INTO Industry VALUES (1, 'Widgets', 1);"
        "INSERT INTO IndustryOffice VALUES (1, 'Manufacturing');"
    )

    days = {"2026-01-05": 1767571200, "2026-01-06": 1767657600}
    session_closes = {"2026-01-05": [100.0, 110.0, 120.0],
                      "2026-01-06": [200.0, 210.0, 220.0]}
    for date, base in days.items():
        con.execute(
            "INSERT INTO MarketCalendar VALUES (?, ?, ?, ?)",
            (date, base + FIXTURE_OPEN_HOUR * HOUR,
             base + FIXTURE_CLOSE_HOUR * HOUR, FIXTURE_CLOSE_HOUR),
        )
        for hour in FIXTURE_OUTSIDE_HOURS + FIXTURE_SESSION_HOURS:
            if hour in FIXTURE_SESSION_HOURS:
                close = session_closes[date][FIXTURE_SESSION_HOURS.index(hour)]
            else:
                close = AFTER_HOURS_CLOSE
            end = base + hour * HOUR
            con.execute(
                "INSERT INTO TradingDataAggregation VALUES"
                " (1,'hour',?,?,?,?,?,?,?,?,?,0.01,0.0,1000,0.1,60)",
                (date, hour, end - HOUR, end, close, close, close, close, close),
            )
    con.commit()
    return con


class TestTheClockAgainstRealRows(unittest.TestCase):
    """Executed, not pattern-matched.

    The string tests above prove the SQL says the right thing. Only running it
    proves a target actually steps from one tradeable bar to the next.
    """

    def setUp(self):
        self.con = _build_fixture_db()
        self.addCleanup(self.con.close)

    def compile_frame(self, **kwargs):
        options = {"target_offset": 1, "include_after_hours": False,
                   "include_market_context": False,
                   "include_industry_context": False}
        options.update(kwargs)
        query, params = construct_query("hour", **options)
        frame = pd.read_sql(query, self.con, params=list(params))
        return frame.sort_values("timestamp").reset_index(drop=True)

    def test_only_session_bars_become_rows(self):
        # Arrange - four of every seven bars in the fixture sit outside.
        frame = self.compile_frame()
        # Assert
        self.assertFalse((frame["close"] == AFTER_HOURS_CLOSE).any())

    def test_the_target_is_the_next_session_bar(self):
        frame = self.compile_frame()
        # Assert - 100 -> 110
        self.assertAlmostEqual(frame.iloc[0]["target"], 0.10)

    def test_the_last_bar_of_a_day_reaches_the_next_morning(self):
        # Arrange - the case the old wall-clock window could not express: it
        # either found nothing or found an after-hours print.
        frame = self.compile_frame()
        # Assert - 120 -> 200, crossing the night
        self.assertAlmostEqual(frame.iloc[2]["target"], 200.0 / 120.0 - 1.0)

    def test_the_final_bar_is_dropped_for_having_no_future(self):
        # Arrange - LEAD returns NULL past the end of a company's series, and
        # the magnitude filter removes it.
        frame = self.compile_frame()
        # Assert - six session bars, the last has no successor
        self.assertEqual(len(frame), 5)

    def test_lag_ratios_step_over_session_bars_too(self):
        # Arrange - the first bar of day two lags to the last bar of day one
        # (120), never to the after-hours print sitting between them.
        frame = self.compile_frame(max_window=1, num_windows=1)
        # Assert
        self.assertAlmostEqual(frame.iloc[3]["close_ratio_lag_1"], 200.0 / 120.0)

    def test_a_wider_offset_skips_the_right_number_of_bars(self):
        # Arrange - offset 3 from the first bar of day one lands on the first
        # bar of day two: 100 -> 200.
        frame = self.compile_frame(target_offset=3)
        # Assert
        self.assertAlmostEqual(frame.iloc[0]["target"], 1.0)

    def thin_out_second_session_bar(self):
        """Mark the 110 bar of day one as barely traded."""
        self.con.execute(
            "UPDATE TradingDataAggregation SET row_count = ? WHERE close = 110.0",
            (MAX_THIN_BAR_MINUTES,),
        )

    def test_a_thin_bar_is_not_a_row(self):
        # Arrange
        self.thin_out_second_session_bar()
        # Act
        frame = self.compile_frame()
        # Assert
        self.assertNotIn(110.0, frame["close"].tolist())

    def test_the_target_still_steps_onto_a_thin_bar(self):
        # Arrange - skipping it would make the target 100 -> 120.
        self.thin_out_second_session_bar()
        # Act
        frame = self.compile_frame()
        # Assert - 100 -> 110
        self.assertAlmostEqual(frame.iloc[0]["target"], 0.10)

    def test_a_lag_still_steps_onto_a_thin_bar(self):
        # Arrange - skipping it would make the 120 bar lag to 100.
        self.thin_out_second_session_bar()
        # Act
        frame = self.compile_frame(max_window=1, num_windows=1)
        # Assert
        row = frame[frame["close"] == 120.0].iloc[0]
        self.assertAlmostEqual(row["close_ratio_lag_1"], 120.0 / 110.0)

    def test_latest_only_skips_a_thin_final_bar(self):
        # Arrange - the newest bar (220) is thin.
        self.con.execute(
            "UPDATE TradingDataAggregation SET row_count = 0 WHERE close = 220.0"
        )
        # Act
        frame = self.compile_frame(include_target=False, keep_latest_only=True)
        # Assert
        self.assertEqual(frame["close"].tolist(), [210.0])

    def test_minute_bars_have_no_row_count_filter(self):
        # Arrange - minute rows carry no row_count column.
        inner_query = "SELECT 1 AS timestamp, 'AAA' AS symbol"
        # Act
        query = construct_full_query(inner_query, False, False, 1,
                                     has_row_count=False)
        # Assert
        self.assertNotIn("row_count", query)

    def test_asking_for_after_hours_puts_them_back(self):
        # Arrange - the inverse case, so the flag is proven to do something.
        frame = self.compile_frame(include_after_hours=True)
        # Assert
        self.assertTrue((frame["close"] == AFTER_HOURS_CLOSE).any())


class TestBarShapeColumns(unittest.TestCase):
    """Single-bar estimators built from OHLCV the query already reads."""

    def setUp(self):
        self.columns = construct_bar_shape_columns()
        self.names = [c.split(" AS ")[-1].strip() for c in self.columns]

    def test_it_emits_every_estimator(self):
        for name in ("amihud_illiquidity", "signed_volume_pct",
                     "parkinson_volatility", "garman_klass_volatility"):
            with self.subTest(column=name):
                self.assertIn(name, self.names)

    def test_none_of_them_needs_a_window(self):
        # Arrange - the point of putting these in the SELECT rather than in
        # CompanyBarMetrics is that they cost only arithmetic.
        for column in self.columns:
            with self.subTest(column=column[:40]):
                self.assertNotIn("OVER", column)
                self.assertNotIn("LAG", column)

    def test_every_division_is_guarded(self):
        # Arrange - a flat bar has high == low, and a halted name has no volume.
        for column in self.columns:
            with self.subTest(column=column[:40]):
                if "/" in column:
                    self.assertIn("NULLIF", column)

    def test_amihud_divides_the_move_by_dollar_volume(self):
        expression = next(c for c in self.columns if "amihud" in c)
        # Assert - avg_volume is a per-minute mean, so the hour needs row_count
        self.assertIn("t.avg_volume * t.row_count", expression)


class TestCompanyMetricsColumns(unittest.TestCase):

    def test_it_joins_on_the_whole_primary_key(self):
        # Arrange - a partial join would fan out across every hour of a day.
        _columns, joins = construct_company_metrics_columns("hour", 1)
        for key in ("company_id", "date", "hour"):
            with self.subTest(key=key):
                self.assertIn(f"{COMPANY_METRICS_ALIAS}.{key} =", joins[0])

    def test_it_is_a_left_join(self):
        # Arrange - a bar with no metrics row yet must still be a training
        # example, not silently dropped.
        _columns, joins = construct_company_metrics_columns("hour", 1)
        self.assertTrue(joins[0].strip().startswith("LEFT JOIN"))

    def test_the_volatility_column_matches_the_target_offset(self):
        # Arrange - the divisor has to describe the same horizon the target
        # looks ahead over.
        columns, _joins = construct_company_metrics_columns("hour", 7)
        self.assertIn(f"{COMPANY_METRICS_ALIAS}.return_std_7bar", columns)
        self.assertNotIn(f"{COMPANY_METRICS_ALIAS}.return_std_1bar", columns)

    def test_the_spread_estimate_comes_through(self):
        # Arrange - raw_price_data carries it to the broker, which charges it.
        columns, _joins = construct_company_metrics_columns("hour", 1)
        self.assertIn(f"{COMPANY_METRICS_ALIAS}.spread_pct_est", columns)

    def test_minute_aggregation_has_no_metrics_table(self):
        self.assertEqual(construct_company_metrics_columns("minute", 1), ([], []))

    def test_next_close_asks_for_no_volatility_column(self):
        # Arrange - there is no bar count to match, so nothing lines up.
        columns, _joins = construct_company_metrics_columns("hour", "next_close")
        self.assertFalse(any("return_std" in c for c in columns))


class TestRiskAdjustedTarget(unittest.TestCase):

    def test_the_raw_target_divides_by_nothing(self):
        columns, _joins, _filters = construct_target_column("hour", 1, TARGET_RETURN)
        self.assertNotIn("return_std", columns[0])

    def test_the_risk_adjusted_target_divides_by_matching_volatility(self):
        columns, _joins, _filters = construct_target_column(
            "hour", 7, TARGET_RISK_ADJUSTED)
        self.assertIn("return_std_7bar", columns[0])

    def test_a_zero_divisor_yields_null(self):
        # Arrange - the floor in CompanyBarMetrics should prevent it, but a
        # NULL row from the LEFT JOIN would still divide by nothing.
        columns, _joins, _filters = construct_target_column(
            "hour", 1, TARGET_RISK_ADJUSTED)
        self.assertIn("NULLIF(cbm.return_std_1bar, 0)", columns[0])

    def test_only_one_column_is_ever_named_target(self):
        # Arrange - emitting both definitions would leave the unselected one in
        # the feature matrix as a near-perfect proxy for the answer, and
        # NON_FEATURE_COLS lists only the one name.
        query = construct_query("hour", target_offset=1, include_after_hours=False,
                                target_type=TARGET_RISK_ADJUSTED)[0]
        # Assert
        self.assertEqual(query.count(" as target"), 1)

    def test_an_unknown_target_type_is_rejected(self):
        with self.assertRaises(ValueError):
            construct_target_column("hour", 1, "normalised")


class TestTargetMagnitudeCap(unittest.TestCase):
    """The cap is in the target's own units, and they are not the same units."""

    def test_a_raw_return_is_capped_in_percent(self):
        self.assertEqual(max_abs_target(TARGET_RETURN), MAX_ABS_TARGET)

    def test_a_risk_adjusted_target_is_capped_in_sigmas(self):
        # Arrange - reusing the percent cap would truncate at one standard
        # deviation. Measured on three liquid names over eight days: 102 rows
        # kept as a raw return against 79 as a risk-adjusted one, with the
        # distribution flat against the bound.
        self.assertEqual(max_abs_target(TARGET_RISK_ADJUSTED),
                         MAX_ABS_TARGET_SIGMAS)

    def test_the_sigma_cap_admits_the_real_tails(self):
        # Arrange - a 3-sigma hour is ordinary and must survive.
        self.assertGreater(MAX_ABS_TARGET_SIGMAS, 3.0)

    def test_the_query_uses_the_cap_for_its_own_target_type(self):
        query = construct_query("hour", target_offset=1, include_after_hours=False,
                                target_type=TARGET_RISK_ADJUSTED)[0]
        # Assert
        self.assertIn(f"ABS(target) <= {MAX_ABS_TARGET_SIGMAS}", query)


class TestNewColumnsAgainstRealRows(TestTheClockAgainstRealRows):
    """The fixture database again, now carrying a metrics table."""

    def setUp(self):
        super().setUp()
        # 10% volatility, chosen against the fixture's own moves: its overnight
        # step is 120 -> 200, and a smaller sigma would make that a 13-sigma
        # event that the magnitude cap correctly discards.
        for hour in FIXTURE_SESSION_HOURS:
            for date in ("2026-01-05", "2026-01-06"):
                self.con.execute(
                    "INSERT INTO CompanyBarMetrics VALUES (1,?,?,0.002,1.0,NULL,"
                    "0.10,0.2,0.4)", (date, hour))
        self.con.commit()

    def test_the_spread_estimate_reaches_the_frame(self):
        # Arrange - it has to, or the broker charges nothing.
        frame = self.compile_frame()
        self.assertAlmostEqual(frame.iloc[0]["spread_pct_est"], 0.002)

    def test_the_risk_adjusted_target_is_the_return_over_volatility(self):
        # Arrange - the first bar returns 10% and return_std_1bar is 0.10, so
        # the risk-adjusted target is exactly one sigma.
        frame = self.compile_frame(target_type="risk_adjusted")
        # Assert
        self.assertAlmostEqual(frame.iloc[0]["target"], 0.10 / 0.10)

    def test_the_two_target_types_keep_the_same_rows(self):
        # Arrange - the units differ, so the magnitude cap has to differ too or
        # the risk-adjusted branch trains on a truncated sample.
        raw = self.compile_frame(target_type="return")
        adjusted = self.compile_frame(target_type="risk_adjusted")
        # Assert
        self.assertEqual(len(raw), len(adjusted))

    def test_a_bar_with_no_metrics_row_is_still_a_training_example(self):
        # Arrange - the join is LEFT, so an unbackfilled bar keeps its raw
        # target rather than vanishing.
        self.con.execute("DELETE FROM CompanyBarMetrics WHERE hour = 15")
        self.con.commit()
        # Act
        frame = self.compile_frame(target_type="return")
        # Assert
        self.assertEqual(len(frame), 5)


class TestRiskAdjustmentNeedsAStoredHorizon(unittest.TestCase):
    """A divisor from the wrong horizon is wrong by a silent constant."""

    def test_a_supported_offset_is_accepted(self):
        for offset in RISK_ADJUSTED_OFFSETS:
            with self.subTest(offset=offset):
                columns, _joins, _filters = construct_target_column(
                    "hour", offset, TARGET_RISK_ADJUSTED)
                self.assertIn(f"return_std_{offset}bar", columns[0])

    def test_an_unstored_offset_is_refused(self):
        # Arrange - quietly falling back to a raw return would put some
        # organisms on a different target scale than others while every log
        # said they shared one.
        self.assertNotIn(3, RISK_ADJUSTED_OFFSETS)
        with self.assertRaises(ValueError):
            construct_target_column("hour", 3, TARGET_RISK_ADJUSTED)

    def test_a_raw_target_accepts_any_offset(self):
        # Arrange - only the risk adjustment needs a matching divisor.
        columns, _joins, _filters = construct_target_column("hour", 3, TARGET_RETURN)
        self.assertIn("LEAD(t.close, 3)", columns[0])

    def test_an_unstored_offset_asks_for_no_volatility_feature(self):
        # Arrange - requesting a column the table does not have is a SQL error,
        # not a missing feature.
        columns, _joins = construct_company_metrics_columns("hour", 3)
        self.assertFalse(any("return_std" in c for c in columns))

    def test_the_metrics_table_stores_exactly_these_offsets(self):
        # Arrange - the two lists are the same object, so they cannot drift.
        from src.data_access.CompanyBarMetrics import RETURN_STD_OFFSETS
        self.assertEqual(RETURN_STD_OFFSETS, RISK_ADJUSTED_OFFSETS)


class TestOvernightGapIsNeverMissing(TestNewColumnsAgainstRealRows):
    """84% of rows have no overnight gap, and that is a value, not a hole."""

    def test_a_midday_bar_reports_no_gap_rather_than_null(self):
        # Arrange - left NULL this puts one NaN in almost every row, which lands
        # under filter_out_missing_data's threshold and reaches impute, where
        # MissForest fits forests across millions of rows to guess something
        # that definitionally did not happen.
        frame = self.compile_frame()
        # Assert
        self.assertFalse(frame["overnight_gap_pct"].isna().any())

    def test_it_is_zero_where_no_market_closure_preceded_the_bar(self):
        frame = self.compile_frame()
        self.assertEqual(frame["overnight_gap_pct"].iloc[0], 0.0)

    def test_a_real_gap_survives_the_fill(self):
        # Arrange - the fill must not flatten an actual overnight move.
        self.con.execute(
            "UPDATE CompanyBarMetrics SET overnight_gap_pct = 0.05"
            " WHERE date = '2026-01-06' AND hour = 14")
        self.con.commit()
        # Act
        frame = self.compile_frame()
        # Assert
        self.assertAlmostEqual(frame.iloc[3]["overnight_gap_pct"], 0.05)
