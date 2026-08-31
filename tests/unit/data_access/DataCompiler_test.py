import unittest

from src.data_access.DataCompiler import (
    MIN_CONTEXT_GROUP_SIZE,
    construct_calculated_columns,
    construct_context_residual_columns,
    construct_industry_performance_columns,
    construct_news_columns,
    construct_query,
    context_windows,
)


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


class TestConstructNewsColumns(unittest.TestCase):
    """The RankedNews CTE must stay scoped to the requested companies/time
    window — otherwise it joins News/NewsCompanyLink against all history for
    every company on every call (confirmed: this took a query from 26s to 58
    minutes in production before this scoping was added)."""

    def test_returns_empty_when_num_news_zero(self):
        result = construct_news_columns("hour", 0, 86400)
        self.assertEqual(result, ([], [], [], ()))

    def test_cte_scopes_to_symbols_when_given(self):
        cte, _cols, _joins, params = construct_news_columns(
            "hour", 1, 86400, symbols=["AAPL", "MSFT"]
        )
        cte_text = cte[0]
        self.assertIn("JOIN Company c2 ON t.company_id = c2.id", cte_text)
        self.assertIn("c2.symbol IN (?,?)", cte_text)
        self.assertEqual(params, ("AAPL", "MSFT"))

    def test_cte_omits_company_scope_when_no_symbols(self):
        cte, _cols, _joins, params = construct_news_columns("hour", 1, 86400)
        self.assertNotIn("Company c2", cte[0])
        self.assertEqual(params, ())

    def test_cte_scopes_to_min_timestamp(self):
        cte, _cols, _joins, _params = construct_news_columns(
            "hour", 1, 86400, min_timestamp=1700000000
        )
        self.assertIn("t.end >= 1700000000", cte[0])

    def test_cte_scopes_to_max_timestamp(self):
        cte, _cols, _joins, _params = construct_news_columns(
            "hour", 1, 86400, max_timestamp=1800000000
        )
        self.assertIn("t.end <= 1800000000", cte[0])

    def test_cte_omits_time_bounds_when_unset(self):
        cte, _cols, _joins, _params = construct_news_columns("hour", 1, 86400)
        self.assertNotIn("t.end >=", cte[0])
        self.assertNotIn("t.end <=", cte[0])

    def test_columns_and_joins_scale_with_num_news(self):
        _cte, cols, joins, _params = construct_news_columns("hour", 2, 86400)
        self.assertEqual(len(joins), 2)
        col_text = " ".join(cols)
        self.assertIn("news1_id", col_text)
        self.assertIn("news2_id", col_text)
        self.assertIn("n1.rn = 1", joins[0])
        self.assertIn("n2.rn = 2", joins[1])

    def test_minute_aggregation_uses_trading_data(self):
        cte, _cols, _joins, _params = construct_news_columns("minute", 1, 86400)
        self.assertIn("FROM TradingData t", cte[0])
        self.assertIn("t.timestamp AS trade_ts", cte[0])

    def test_hour_aggregation_uses_trading_data_aggregation(self):
        cte, _cols, _joins, _params = construct_news_columns("hour", 1, 86400)
        self.assertIn("FROM TradingDataAggregation t", cte[0])
        self.assertIn("t.end AS trade_ts", cte[0])

    def test_unsupported_aggregation_raises(self):
        with self.assertRaises(ValueError):
            construct_news_columns("daily", 1, 86400)


class TestConstructQueryNewsParamOrdering(unittest.TestCase):
    """The CTE's ? placeholders appear before the outer query's in the final
    SQL text, so params must be ordered to match — a mismatch here silently
    binds the wrong values to the wrong placeholders."""

    def test_news_params_precede_outer_symbol_params(self):
        symbols = ["AAPL", "MSFT"]
        query, params = construct_query(
            "hour",
            min_timestamp=1700000000,
            num_news=1,
            news_history_threshold=86400,
            symbols=symbols,
        )
        # Both the CTE's Company-scoping join and the outer c.symbol IN (...)
        # filter bind the same two symbols, so params should contain them twice.
        self.assertEqual(params, ("AAPL", "MSFT", "AAPL", "MSFT"))
        # Sanity: the CTE text (containing the first placeholder pair) really
        # does appear before the outer SELECT's filter in the final query.
        cte_pos = query.find("RankedNews")
        outer_filter_pos = query.find("c.symbol IN")
        self.assertGreater(outer_filter_pos, cte_pos)

    def test_no_news_params_when_num_news_zero(self):
        query, params = construct_query(
            "hour", min_timestamp=1700000000, num_news=0, symbols=["AAPL"]
        )
        self.assertEqual(params, ("AAPL",))
        self.assertNotIn("RankedNews", query)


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
        num_news=1, target_offset=24, include_after_hours=False,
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
