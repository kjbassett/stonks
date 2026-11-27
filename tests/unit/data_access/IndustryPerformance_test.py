"""Unit tests for src/data_access/IndustryPerformance.py.

Assertions are against the generated SQL, matching DataCompiler_test.py — no
database, so these stay fast and run anywhere.
"""

import math
import re
import sqlite3
import unittest

from src.data_access.DataCompiler import MAX_THIN_BAR_MINUTES
from src.data_access.IndustryPerformance import (
    LAG_BUFFER_SECONDS,
    SPLIT_CLEAR_DAYS_AFTER,
    SPLIT_CLEAR_DAYS_BEFORE,
    MARKET_SCOPE_ID,
    MAX_BAR_GAP_SECONDS,
    MAX_LAG,
    MAX_LOG_RETURN,
    MAX_MEMBER_CV,
    SCOPE_MARKET,
    SCOPE_OFFICE,
    _CREATE_TABLE,
    build_member_returns_cte,
    build_update_query,
    value_column_names,
    lag_log_return_cap,
    lag_span_cap,
)


def _squash(sql: str) -> str:
    """Collapse whitespace so assertions do not depend on formatting."""
    return re.sub(r"\s+", " ", sql)


class TestSchema(unittest.TestCase):
    """The declared types have to match TradingDataAggregation's."""

    def test_hour_is_declared_integer(self):
        # Arrange - TradingDataAggregation declares hour INTEGER, so its stored
        # values are integers even though strftime('%H') produced '09'. Declaring
        # TEXT here still returns correct results, because SQLite applies numeric
        # affinity when comparing, so nothing fails and nothing looks wrong -- but
        # a TEXT-ordered index cannot serve an integer comparison, and the planner
        # drops to a scan per outer row. Measured at 324s against 7.6s.
        self.assertIn("hour            INTEGER", _CREATE_TABLE)

    def test_date_is_declared_date(self):
        self.assertIn("date            DATE", _CREATE_TABLE)

    def test_primary_key_leads_with_the_join_columns(self):
        # Arrange - the training query joins on date and hour, so they must lead
        # the key for it to be usable.
        self.assertIn("PRIMARY KEY (date, hour, scope, scope_id)", _CREATE_TABLE)

    def test_a_column_exists_for_every_lag(self):
        for k in range(1, MAX_LAG + 1):
            with self.subTest(lag=k):
                self.assertIn(f"avg_close_ratio_lag_{k} REAL", _CREATE_TABLE)


class TestCaps(unittest.TestCase):

    def test_the_return_cap_grows_with_the_square_root_of_the_lookback(self):
        # Arrange - volatility accumulates with sqrt(k). Scaling the cap linearly
        # instead allows e^(0.5*24), a ratio of 162,000x, which let one microcap
        # move a 24-bar industry average by more than 11.
        self.assertAlmostEqual(lag_log_return_cap(1), MAX_LOG_RETURN)
        self.assertAlmostEqual(lag_log_return_cap(4), MAX_LOG_RETURN * 2)
        self.assertAlmostEqual(lag_log_return_cap(MAX_LAG),
                               MAX_LOG_RETURN * math.sqrt(MAX_LAG))

    def test_the_deepest_return_cap_stays_plausible(self):
        # Arrange - a 24-bar move is about 3.5 trading days. Anything past a few
        # hundred percent there is a split or a pump, not a return.
        self.assertLess(math.exp(lag_log_return_cap(MAX_LAG)), 20.0)

    def test_the_span_cap_covers_a_long_weekend_at_one_bar(self):
        # Arrange - normal gaps are 1h intraday, ~17.5h overnight, ~65h over a
        # weekend and ~89h over a long weekend. Cutting below that would discard
        # every Monday-morning bar.
        self.assertGreater(lag_span_cap(1), 89 * 3600)

    def test_the_span_cap_grows_with_the_lookback(self):
        self.assertGreater(lag_span_cap(MAX_LAG), lag_span_cap(1))

    def test_the_deepest_span_cap_still_excludes_dormancy(self):
        # Arrange - 24 bars is ~5 calendar days in practice. The cap is generous
        # but has to stay well short of the months-long gaps that made the result
        # depend on how far back the query happened to read.
        self.assertLess(lag_span_cap(MAX_LAG), 40 * 24 * 3600)


class TestMemberReturnsCte(unittest.TestCase):

    def setUp(self):
        self.sql = _squash(build_member_returns_cte())

    def test_each_lag_is_computed_independently(self):
        # Arrange - one LAG per lookback against the company's own bars. Nothing
        # chains, so no row's value depends on any other row's, and the result
        # cannot drift with where the query started.
        for k in range(1, MAX_LAG + 1):
            with self.subTest(lag=k):
                self.assertIn(f"LAG(t.close, {k}) OVER w", self.sql)
        self.assertNotIn("EXP(SUM(", self.sql)
        self.assertNotIn("LN(t.close / LAG(t.close, 1)", self.sql)

    def test_lookback_is_partitioned_by_company(self):
        # Arrange - the return is per company; partitioning by anything else
        # would difference one company's close against another's.
        self.assertIn("WINDOW w AS (PARTITION BY t.company_id ORDER BY t.end)", self.sql)

    def test_both_ends_of_the_ratio_are_guarded(self):
        self.assertIn("t.close > 0", self.sql)
        for k in range(1, MAX_LAG + 1):
            with self.subTest(lag=k):
                self.assertIn(f"LAG(t.close, {k}) OVER w > 0", self.sql)

    def test_each_lag_uses_its_own_span_and_return_caps(self):
        # Arrange - a cap applied at the wrong depth is invisible: it still
        # produces a number, just one filtered against the wrong threshold.
        for k in range(1, MAX_LAG + 1):
            with self.subTest(lag=k):
                self.assertIn(
                    f"t.end - LAG(t.end, {k}) OVER w <= {lag_span_cap(k)}", self.sql
                )
                self.assertIn(f"<= {lag_log_return_cap(k):.6f}", self.sql)

    def test_membership_matches_the_training_query(self):
        # Arrange - context members and training rows have to be one population,
        # or the market average describes a different universe than the model sees.
        for clause in (
            "c.enabled = 1",
            "e.active IS NOT 0",
            "tt.enabled IS NOT 0",
            "t.interval = 'hour'",
        ):
            with self.subTest(clause=clause):
                self.assertIn(clause, self.sql)

    def test_window_is_bounded_by_the_requested_range(self):
        self.assertIn("t.end >= ?", self.sql)
        self.assertIn("t.end <= ?", self.sql)


class TestUpdateQuery(unittest.TestCase):

    def setUp(self):
        self.query, self.params = build_update_query(1_000, 2_000)
        self.sql = _squash(self.query)

    def test_parameter_count_matches_the_placeholders(self):
        # Arrange - MemberReturns is declared once and referenced twice, so
        # binding its bounds twice would raise at execution, not at import.
        self.assertEqual(self.query.count("?"), len(self.params))

    def test_history_is_read_before_the_window_it_writes(self):
        # Arrange - the deepest lag needs a predecessor to reach, and the leading
        # bars of a window have nothing behind them without extra history.
        read_start, read_end, write_start = self.params
        self.assertEqual(read_start, 1_000 - LAG_BUFFER_SECONDS)
        self.assertEqual(read_end, 2_000)
        self.assertEqual(write_start, 1_000)

    def test_buffer_rows_are_discarded_from_the_write(self):
        self.assertIn("WHERE date >= DATE(?, 'unixepoch')", self.sql)

    def test_grouping_is_by_date_and_hour_never_by_end(self):
        # Arrange - each company's bar ends when that company last traded, so
        # `end` is not a shared clock. Grouping on it gives 1-7 companies per
        # group instead of ~3,700, and the tell is own/industry coming back as
        # exactly 1.0 because each company is its own industry.
        self.assertIn("GROUP BY date, hour", self.sql)
        self.assertIn("GROUP BY date, hour, office_id", self.sql)
        self.assertNotIn("GROUP BY end", self.sql)
        self.assertNotIn("GROUP BY t.end", self.sql)

    def test_industries_are_scoped_at_the_office_level(self):
        # Arrange - 370 industries average 8.8 members with 212 under five, so a
        # per-industry mean is frequently a company against itself. The 10
        # offices average 326.
        self.assertIn("office_id", self.sql)
        self.assertNotIn("GROUP BY date, hour, industry_id", self.sql)

    def test_the_market_roll_up_is_emitted(self):
        self.assertIn(f"'{SCOPE_MARKET}' AS scope", self.sql)
        self.assertIn(f"{MARKET_SCOPE_ID} AS scope_id", self.sql)
        self.assertIn(f"'{SCOPE_OFFICE}'", self.sql)

    def test_every_lag_is_averaged_across_members(self):
        # Arrange - the average of k-bar returns is the buy-and-hold return of an
        # equal-weighted basket, which is the same quantity the model's own
        # close_ratio_lag_k measures. That match is what makes own / market a
        # meaningful residual rather than a comparison of two different things.
        for k in range(1, MAX_LAG + 1):
            with self.subTest(lag=k):
                self.assertIn(f"AVG(ret_{k}) AS avg_close_ratio_lag_{k}", self.sql)

    def test_member_count_reflects_contributors_not_rows(self):
        # Arrange - MIN_GROUP_SIZE downstream needs the number of members that
        # actually produced a return, not the number of companies present.
        self.assertIn("COUNT(ret_1) AS n_members", self.sql)
        self.assertNotIn("COUNT(*) AS n_members", self.sql)

    def test_upsert_keys_on_every_primary_key_column(self):
        # Arrange - a partial conflict target would insert duplicates rather
        # than updating, and the table would silently grow.
        self.assertIn("ON CONFLICT (date, hour, scope, scope_id) DO UPDATE SET", self.sql)

    def test_every_non_key_column_is_refreshed_on_conflict(self):
        # Arrange - a column left out of the update would keep a stale value
        # forever, which no re-run would repair.
        for col in ["n_members", "share_members_up"] + [
            f"avg_close_ratio_lag_{k}" for k in range(1, MAX_LAG + 1)
        ]:
            with self.subTest(column=col):
                self.assertIn(f"{col} = excluded.{col}", self.sql)


# 2026-01-05 14:00 UTC; consecutive bars an hour apart, well inside every cap.
FIXTURE_FIRST_END = 1767621600
HOUR = 3600
TRADED_MINUTES = 60


class TestThinBarsAgainstRealRows(unittest.TestCase):
    """Executed: a thin bar leaves the averages but stays in each lag's path."""

    def setUp(self):
        self.con = sqlite3.connect(":memory:")
        self.addCleanup(self.con.close)
        self.con.executescript(
            _CREATE_TABLE + ";"
            "CREATE TABLE TradingDataAggregation (company_id INTEGER,"
            " interval TEXT, date DATE, hour INTEGER, end INTEGER, close REAL,"
            " cv_close REAL, row_count INTEGER);"
            "CREATE TABLE Company (id INTEGER, industry_id INTEGER,"
            " ticker_type_id TEXT, primary_exchange TEXT, enabled BIT);"
            "CREATE TABLE Exchange (market_id TEXT, active BIT);"
            "CREATE TABLE TickerType (id TEXT, enabled BIT);"
            "CREATE TABLE Industry (id INTEGER, office_id INTEGER);"
            "INSERT INTO Company VALUES (1, 1, 'CS', 'XNAS', 1);"
            "INSERT INTO Exchange VALUES ('XNAS', 1);"
            "INSERT INTO TickerType VALUES ('CS', 1);"
            "INSERT INTO Industry VALUES (1, 1);"
        )

    def run_update(self, bars):
        """Insert (close, row_count) bars an hour apart and rebuild over them."""
        for i, (close, row_count) in enumerate(bars):
            end = FIXTURE_FIRST_END + i * HOUR
            self.con.execute(
                "INSERT INTO TradingDataAggregation VALUES"
                " (1, 'hour', '2026-01-05', ?, ?, ?, 0.01, ?)",
                (14 + i, end, close, row_count),
            )
        query, params = build_update_query(FIXTURE_FIRST_END, end)
        self.con.execute(query, params)
        return dict(self.con.execute(
            "SELECT hour, avg_close_ratio_lag_1 FROM IndustryPerformance"
            f" WHERE scope = '{SCOPE_MARKET}'"
        ).fetchall())

    def test_the_lag_steps_onto_a_thin_bar(self):
        # Arrange - skipping the thin 110 bar would read 121 / 100.
        bars = [(100.0, TRADED_MINUTES), (110.0, MAX_THIN_BAR_MINUTES),
                (121.0, TRADED_MINUTES)]
        # Act
        lag_1_by_hour = self.run_update(bars)
        # Assert
        self.assertAlmostEqual(lag_1_by_hour[16], 1.1)

    def test_a_thin_bar_is_not_averaged(self):
        # Arrange
        bars = [(100.0, TRADED_MINUTES), (110.0, MAX_THIN_BAR_MINUTES)]
        # Act
        lag_1_by_hour = self.run_update(bars)
        # Assert - its hour has no members, so no row
        self.assertNotIn(15, lag_1_by_hour)

    def test_one_minute_above_the_limit_is_averaged(self):
        # Arrange - edge case: the boundary itself.
        bars = [(100.0, TRADED_MINUTES), (110.0, MAX_THIN_BAR_MINUTES + 1)]
        # Act
        lag_1_by_hour = self.run_update(bars)
        # Assert
        self.assertAlmostEqual(lag_1_by_hour[15], 1.1)


class TestCleanData(unittest.IsolatedAsyncioTestCase):

    @staticmethod
    def _dao():
        from unittest.mock import AsyncMock, MagicMock

        from src.data_access.IndustryPerformance import IndustryPerformance

        db = MagicMock()
        db.execute_query = AsyncMock()
        return IndustryPerformance(db), db

    async def test_the_unix_cutoff_is_converted_to_a_date(self):
        # Arrange - DAOManager.clean_data passes a unix timestamp to every DAO,
        # but this table is keyed on a date string. Comparing them directly would
        # delete everything or nothing.
        dao, db = self._dao()

        # Act
        await dao.clean_data(1_700_000_000)

        # Assert
        query, params = db.execute_query.call_args[0][:2]
        self.assertIn("DATE(?, 'unixepoch')", query)
        self.assertEqual(params, (1_700_000_000,))

    async def test_it_deletes_only_rows_before_the_cutoff(self):
        dao, db = self._dao()
        await dao.clean_data(1_700_000_000)
        self.assertIn("WHERE date <", db.execute_query.call_args[0][0])


class TestClearBarsNear(unittest.IsolatedAsyncioTestCase):

    @staticmethod
    def _dao():
        from unittest.mock import AsyncMock, MagicMock

        from src.data_access.IndustryPerformance import IndustryPerformance

        db = MagicMock()
        db.execute_query = AsyncMock()
        return IndustryPerformance(db), db

    async def test_it_clears_a_window_around_the_split(self):
        # Arrange - a ratio is scale-invariant, so an unadjusted split only
        # corrupts bars whose lookback straddles it. Clearing the company's
        # whole history instead would discard correct bars and force a full
        # 35-minute rebuild for every split.
        dao, db = self._dao()

        # Act
        await dao.clear_bars_near("2026-05-11")

        # Assert
        query, params = db.execute_query.call_args[0][:2]
        self.assertIn(f"-{SPLIT_CLEAR_DAYS_BEFORE} days", query)
        self.assertIn(f"+{SPLIT_CLEAR_DAYS_AFTER} days", query)
        self.assertEqual(params, ("2026-05-11", "2026-05-11"))

    async def test_the_window_reaches_past_the_deepest_lookback(self):
        # Arrange - a bar MAX_LAG bars after the split still has a lookback that
        # spans it. At roughly 7 session bars a day that is about 3.5 trading
        # days, so a shorter window would leave stale rows behind.
        self.assertGreater(SPLIT_CLEAR_DAYS_AFTER, MAX_LAG / 7.0)

    async def test_it_clears_every_scope_not_just_one_industry(self):
        # Arrange - the market roll-up averages the split company too, so its
        # row is equally stale.
        dao, db = self._dao()
        await dao.clear_bars_near("2026-05-11")
        query = db.execute_query.call_args[0][0]
        self.assertNotIn("scope", query)

    async def test_it_deletes_rather_than_updates(self):
        # Arrange - the rows have to be absent so the maintenance plugin
        # recomputes them; overwriting with nulls would leave them joinable.
        dao, db = self._dao()
        await dao.clear_bars_near("2026-05-11")
        self.assertEqual(db.execute_query.call_args.kwargs["query_type"], "DELETE")


class TestMemberVolatility(unittest.TestCase):

    def setUp(self):
        self.query, _params = build_update_query(1_000, 2_000)
        self.sql = _squash(self.query)

    def test_it_averages_the_members_own_within_hour_volatility(self):
        # Arrange - cv_close is already computed per company per hour by
        # TradingDataAggregation, so this is one more average over rows the
        # query reads anyway. Deriving a cross-sectional dispersion per lookback
        # instead cost 24 columns and made the writer ~40% slower for a
        # different quantity than was asked for.
        self.assertIn("AS avg_member_cv_close", self.sql)

    def test_implausible_member_volatility_is_excluded(self):
        # Arrange - cv_close above 1.0 means an hour where the price moved as
        # much as its own mean: a corporate action or a bad print.
        self.assertIn(f"cv_close > 0 AND cv_close <= {MAX_MEMBER_CV}", self.sql)

    def test_a_zero_member_volatility_is_treated_as_missing(self):
        # Arrange - TradingDataAggregation writes cv_close = 0 rather than NULL
        # when avg_close is zero. That is a fallback, not a perfectly flat hour,
        # and averaging it in drags the scope's volatility toward zero.
        self.assertIn("cv_close > 0", self.sql)

    def test_volatility_is_one_column_each_not_one_per_lag(self):
        # Arrange - twice each, once per UNION branch (market and office).
        # Deriving these per lookback instead cost 24 columns apiece and made
        # the writer ~40% slower.
        self.assertEqual(self.sql.count("AS avg_member_cv_close"), 2)
        self.assertEqual(self.sql.count("AS member_return_cv"), 2)

    def test_cross_sectional_dispersion_is_stored_too(self):
        # Arrange - measures a different thing from avg_member_cv_close and moves
        # independently of it: members can be choppy inside the hour yet all
        # end it at the same return, or glide smoothly to very different ones.
        # Measured correlation between the two is 0.61 across industry bars.
        self.assertIn("AS member_return_cv", self.sql)
        self.assertIn("AVG(ret_1 * ret_1)", self.sql)

    def test_the_dispersion_sqrt_is_guarded_against_cancellation(self):
        # Arrange - AVG(x*x) - AVG(x)^2 with x near 1 loses about five digits,
        # and rounding can push it slightly negative, which makes SQRT return
        # NULL rather than raise.
        self.assertIn("SQRT(MAX(0.0,", self.sql)

    def test_dispersion_is_scale_free(self):
        # Arrange - divided by the mean, like cv_close, so it is comparable
        # across scopes with different return levels.
        self.assertIn("/ AVG(ret_1) END) AS member_return_cv", self.sql)

    def test_it_is_refreshed_on_conflict(self):
        self.assertIn("avg_member_cv_close = excluded.avg_member_cv_close", self.sql)


class TestSchemaMigration(unittest.IsolatedAsyncioTestCase):

    @staticmethod
    def _dao(existing_columns):
        from unittest.mock import AsyncMock, MagicMock

        from src.data_access.IndustryPerformance import IndustryPerformance

        db = MagicMock()
        db.execute_query = AsyncMock(
            side_effect=lambda q, *a, **k: (
                [(i, name, "REAL", 0, None, 0) for i, name in enumerate(existing_columns)]
                if "PRAGMA" in q else []
            )
        )
        dao = IndustryPerformance(db)
        dao.table_exists = AsyncMock(return_value=True)
        dao.get_column_names = AsyncMock()
        return dao, db

    async def test_a_pre_rename_table_is_dropped(self):
        # Arrange - the old schema named these ret_lag_N and n_companies.
        # Adding the new columns alongside would leave the old ones holding the
        # only populated data, so the whole row set would read as NULL while
        # looking present.
        dao, db = self._dao(["date", "hour", "scope", "scope_id", "n_companies",
                             "breadth", "ret_lag_1"])

        # Act
        await dao.init2()

        # Assert
        queries = [c[0][0] for c in db.execute_query.call_args_list]
        self.assertTrue(any("DROP TABLE IndustryPerformance" in q for q in queries))

    async def test_a_current_table_is_left_alone(self):
        # Arrange - dropping on every startup would discard a 40-minute rebuild.
        dao, db = self._dao(value_column_names() + ["date", "hour", "scope", "scope_id"])

        # Act
        await dao.init2()

        # Assert
        queries = [c[0][0] for c in db.execute_query.call_args_list]
        self.assertFalse(any("DROP TABLE" in q for q in queries))

    async def test_a_missing_column_is_added_without_dropping(self):
        # Arrange - raising MAX_LAG or adding a statistic should be additive.
        current = value_column_names() + ["date", "hour", "scope", "scope_id"]
        current.remove("member_return_cv")
        dao, db = self._dao(current)

        # Act
        await dao.init2()

        # Assert
        queries = [c[0][0] for c in db.execute_query.call_args_list]
        self.assertFalse(any("DROP TABLE" in q for q in queries))
        self.assertTrue(any("ADD COLUMN member_return_cv" in q for q in queries))


if __name__ == "__main__":
    unittest.main()
