"""Unit tests for src/data_access/IndustryPerformance.py.

Assertions are against the generated SQL, matching DataCompiler_test.py — no
database, so these stay fast and run anywhere.
"""

import re
import unittest

from src.data_access.IndustryPerformance import (
    LAG_BUFFER_SECONDS,
    MARKET_SCOPE_ID,
    MAX_BAR_GAP_SECONDS,
    MAX_LAG,
    MAX_LOG_RETURN,
    SCOPE_MARKET,
    SCOPE_OFFICE,
    _CREATE_TABLE,
    build_bar_returns_cte,
    build_update_query,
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
        # Act / Assert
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
                self.assertIn(f"ret_lag_{k} REAL", _CREATE_TABLE)


class TestBarReturnsCte(unittest.TestCase):

    def setUp(self):
        self.sql = _squash(build_bar_returns_cte())

    def test_lag_is_partitioned_by_company(self):
        # Arrange - the return is per company; partitioning by anything else
        # would difference one company's close against another's.
        self.assertIn(
            "LAG(t.close, 1) OVER ( PARTITION BY t.company_id ORDER BY t.end )",
            self.sql,
        )

    def test_close_is_guarded_before_the_logarithm(self):
        # Arrange - ln of a non-positive close is undefined, on either end of
        # the ratio.
        self.assertIn("t.close > 0", self.sql)
        self.assertIn("prev_close > 0", self.sql)

    def test_returns_across_a_long_gap_are_dropped(self):
        # Arrange - an illiquid company can go weeks without printing, and
        # close/prev_close across that gap is a month's return wearing an hour's
        # label. It also made the result depend on how far back the query read,
        # since a distant previous bar falls inside one read window and outside
        # another -- which is how this was found.
        self.assertIn(f"end - prev_end <= {MAX_BAR_GAP_SECONDS}", self.sql)

    def test_the_gap_allowance_covers_a_long_weekend(self):
        # Arrange - normal gaps are 1h intraday, ~17.5h overnight, ~65h over a
        # weekend and ~89h over a long weekend. Cutting below that would discard
        # every Monday-morning bar.
        self.assertGreater(MAX_BAR_GAP_SECONDS, 89 * 3600)

    def test_membership_matches_the_training_query(self):
        # Arrange - context members and training rows have to be one population,
        # or the market average describes a different universe than the model sees.
        for clause in (
            "c.enabled = 1",
            "e.active IS NOT 0",
            "tt.enabled IS NOT 0",
            "t.row_count > 5",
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
        # Arrange - BarReturns is declared once and referenced twice, so binding
        # its bounds twice would raise at execution rather than at import.
        self.assertEqual(self.query.count("?"), len(self.params))

    def test_history_is_read_before_the_window_it_writes(self):
        # Arrange - the lag columns chain with "ROWS BETWEEN k-1 PRECEDING", and
        # that frame only sees rows inside the query. Without extra history the
        # first MAX_LAG-1 bars of every window would get a partial sum labelled
        # as a full-depth return: a wrong value, not a missing one, and one that
        # looks entirely plausible.
        read_start, read_end, write_start = self.params
        self.assertEqual(read_start, 1_000 - LAG_BUFFER_SECONDS)
        self.assertEqual(read_end, 2_000)
        self.assertEqual(write_start, 1_000)

    def test_the_buffer_covers_the_deepest_lag(self):
        # Arrange - at ~7 session hours a day, MAX_LAG bars is about 3.5 trading
        # days; the buffer has to clear that plus weekends and holidays.
        trading_days_needed = MAX_LAG / 7.0
        self.assertGreater(LAG_BUFFER_SECONDS / 86400.0, trading_days_needed * 2)

    def test_buffer_rows_are_discarded_after_the_window_functions(self):
        # Arrange - WHERE runs before window functions, so filtering inside
        # Scoped would shrink the very frames the buffer exists to fill. The
        # filter has to sit outside, on the already-computed lags.
        self.assertIn("FROM WithLags", self.sql)
        self.assertIn("WHERE date >= DATE(?, 'unixepoch')", self.sql)
        before_lags, _, _ = self.sql.partition("WithLags AS (")
        self.assertNotIn("DATE(?, 'unixepoch')", before_lags)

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

    def test_extreme_returns_are_removed_before_the_average(self):
        # Arrange - a reverse split is not a return, so it should not contribute
        # a capped value either. RCON prints +21,794% in one bar in this data.
        # The exclusion belongs in the WHERE so the row leaves entirely.
        self.assertIn(f"ABS(log_return) <= {MAX_LOG_RETURN}", self.sql)
        self.assertIn(f"WHERE log_return IS NOT NULL AND ABS(log_return) <= {MAX_LOG_RETURN}",
                      self.sql)

    def test_the_average_is_taken_over_the_unclipped_value(self):
        # Arrange - clipping into the average instead of excluding would let a
        # split contribute MAX_LOG_RETURN, which is still 65% and still wrong.
        self.assertIn("AVG(log_return) AS mean_log_return", self.sql)

    def test_the_extreme_filter_applies_to_both_scopes(self):
        # Arrange - filtering only the market roll-up would leave industry means
        # contaminated, and industries are small enough that one split dominates.
        self.assertEqual(
            self.sql.count(f"ABS(log_return) <= {MAX_LOG_RETURN}"), 2
        )

    def test_upsert_keys_on_every_primary_key_column(self):
        # Arrange - a partial conflict target would insert duplicates rather
        # than updating, and the table would silently grow.
        self.assertIn("ON CONFLICT (date, hour, scope, scope_id) DO UPDATE SET", self.sql)

    def test_every_non_key_column_is_refreshed_on_conflict(self):
        # Arrange - a column left out of the update would keep a stale value
        # forever, which no re-run would repair.
        for col in ["n_companies", "mean_log_return", "breadth"] + [
            f"ret_lag_{k}" for k in range(1, MAX_LAG + 1)
        ]:
            with self.subTest(column=col):
                self.assertIn(f"{col} = excluded.{col}", self.sql)

    def test_each_lag_guards_the_frame_depth_it_uses(self):
        # Arrange - the off-by-one here is invisible: lag k built on a k-1 frame
        # returns a shorter-horizon return that still looks entirely plausible.
        # Asserting the frame and its row-count guard together is what pins the
        # two to the same k.
        for k in range(1, MAX_LAG + 1):
            with self.subTest(lag=k):
                self.assertIn(
                    f"ROWS BETWEEN {k - 1} PRECEDING AND CURRENT ROW) = {k} THEN",
                    self.sql,
                )
                self.assertIn(f"END AS ret_lag_{k}", self.sql)

    def test_a_short_frame_yields_null_rather_than_a_partial_sum(self):
        # Arrange - SUM over "ROWS BETWEEN k-1 PRECEDING" happily returns a
        # partial sum when fewer than k rows exist, which is a shorter-horizon
        # return wearing a longer horizon's name. That happens at the start of
        # history and for any thinly-traded industry whose k bars reach back
        # further than the read buffer.
        self.assertIn("CASE WHEN COUNT(*) OVER", self.sql)
        # One guard per lag column, no unguarded stragglers.
        self.assertEqual(self.sql.count("CASE WHEN COUNT(*) OVER"), MAX_LAG)

    def test_lags_chain_within_a_scope(self):
        # Arrange - summing across scopes would mix the market into an industry.
        self.assertIn("PARTITION BY scope, scope_id ORDER BY date, hour", self.sql)

    def test_lags_are_exponentiated_back_out_of_log_space(self):
        # Arrange - the stored value is a ratio; leaving it as a summed log would
        # centre the feature on 0 instead of 1 and silently change its meaning.
        self.assertIn("EXP(SUM(mean_log_return)", self.sql)


class TestCleanData(unittest.IsolatedAsyncioTestCase):

    async def test_the_unix_cutoff_is_converted_to_a_date(self):
        # Arrange - DAOManager.clean_data passes a unix timestamp to every DAO,
        # but this table is keyed on a date string. Comparing them directly would
        # delete everything or nothing.
        from unittest.mock import AsyncMock, MagicMock

        from src.data_access.IndustryPerformance import IndustryPerformance

        db = MagicMock()
        db.execute_query = AsyncMock()
        dao = IndustryPerformance(db)

        # Act
        await dao.clean_data(1_700_000_000)

        # Assert
        query, params = db.execute_query.call_args[0][:2]
        self.assertIn("DATE(?, 'unixepoch')", query)
        self.assertEqual(params, (1_700_000_000,))

    async def test_it_deletes_only_rows_before_the_cutoff(self):
        from unittest.mock import AsyncMock, MagicMock

        from src.data_access.IndustryPerformance import IndustryPerformance

        db = MagicMock()
        db.execute_query = AsyncMock()
        await IndustryPerformance(db).clean_data(1_700_000_000)
        query = db.execute_query.call_args[0][0]
        self.assertIn("WHERE date <", query)


if __name__ == "__main__":
    unittest.main()
