"""Unit tests for src/data_access/CompanyBarMetrics.py.

The formulas are pure functions of a price series, so most of this needs no
database. The one thing that genuinely needs asserting against a whole frame is
that nothing reads forward -- these values divide the target, so a leak here
would not raise, it would just quietly make the model look good.
"""

import math
import unittest

import numpy as np
import pandas as pd

from src.data_access.CompanyBarMetrics import (
    _READ_BARS,
    MIN_RETURN_STD,
    SPREAD_AVERAGE_BARS,
    SPREAD_MIN_OBSERVATIONS,
    RETURN_STD_MIN_OBSERVATIONS,
    RETURN_STD_OFFSETS,
    RETURN_STD_WINDOW,
    CompanyBarMetrics,
    compute_metrics,
    estimate_spread,
    MIN_MINUTES_TRADED_SHARE,
    overnight_gap,
    return_std_column_names,
    trailing_return_std,
    value_column_names,
    volume_to_hour_of_day_median,
)
from src.data_access.DataCompiler import MAX_THIN_BAR_MINUTES
from tests.unit.data_access.DataCompiler_test import _build_fixture_db

HOUR = 3600


def make_bars(closes, highs=None, lows=None, company_id=1,
              start_end=1767571200, bars_per_day=3, volumes=None,
              row_counts=None):
    """Session bars for one company, ordered oldest first."""
    n = len(closes)
    highs = [c * 1.01 for c in closes] if highs is None else highs
    lows = [c * 0.99 for c in closes] if lows is None else lows
    rows = []
    for i in range(n):
        day, slot = divmod(i, bars_per_day)
        rows.append({
            "company_id": company_id,
            "date": f"2026-01-{5 + day:02d}",
            "hour": 14 + slot,
            "end": start_end + day * 24 * HOUR + slot * HOUR,
            "high": highs[i],
            "low": lows[i],
            "close": closes[i],
            "avg_volume": 1000.0 if volumes is None else volumes[i],
            "row_count": 60 if row_counts is None else row_counts[i],
        })
    return pd.DataFrame(rows)


class TestEstimateSpread(unittest.TestCase):
    """One tick, widened by how often the name fails to trade."""

    BARS = SPREAD_MIN_OBSERVATIONS

    def estimate(self, closes, row_counts=None):
        counts = [60] * len(closes) if row_counts is None else row_counts
        return estimate_spread(pd.Series(closes), pd.Series(counts, dtype=float))

    def test_a_continuously_traded_name_is_one_tick_wide(self):
        # Arrange - $100 and trading every minute, so a penny is the spread.
        spread = self.estimate([100.0] * self.BARS)
        # Assert
        self.assertAlmostEqual(spread.iloc[-1], 0.0001)

    def test_trading_half_the_minutes_doubles_the_spread(self):
        # Arrange
        spread = self.estimate([100.0] * self.BARS, [30.0] * self.BARS)
        # Assert
        self.assertAlmostEqual(spread.iloc[-1], 0.0002)

    def test_a_cheaper_share_pays_a_wider_proportional_spread(self):
        # Arrange - the same penny is a tenth of a percent on a $10 share.
        spread = self.estimate([10.0] * self.BARS)
        # Assert
        self.assertAlmostEqual(spread.iloc[-1], 0.001)

    def test_a_barely_traded_name_is_capped(self):
        # Arrange - edge case: one minute a bar would read as 60x the tick on
        # almost no evidence.
        spread = self.estimate([100.0] * self.BARS, [1.0] * self.BARS)
        # Assert
        self.assertAlmostEqual(
            spread.iloc[-1], 0.0001 / MIN_MINUTES_TRADED_SHARE)

    def test_more_minutes_than_a_bar_holds_cannot_narrow_it(self):
        # Arrange - edge case: a bad row_count must not price below one tick.
        spread = self.estimate([100.0] * self.BARS, [600.0] * self.BARS)
        # Assert
        self.assertAlmostEqual(spread.iloc[-1], 0.0001)

    def test_too_few_bars_yield_nothing(self):
        spread = self.estimate([100.0] * (SPREAD_MIN_OBSERVATIONS - 1))
        self.assertTrue(spread.isna().all())

    def test_a_non_positive_price_yields_nothing(self):
        # Arrange - invalid input: a zero close cannot carry a proportional
        # spread, and dividing by it would return infinity.
        spread = self.estimate([0.0] * self.BARS)
        self.assertTrue(spread.isna().all())


class TestSpreadIgnoresVolatility(unittest.TestCase):
    """The defect this estimator replaces: range-based readings measured how far
    the price travelled, so the jumpiest names were priced as the costliest."""

    def stored_spread(self, high_multiple):
        closes = [100.0] * 60
        bars = make_bars(closes,
                         highs=[c * high_multiple for c in closes],
                         lows=[c / high_multiple for c in closes])
        return compute_metrics(bars)["spread_pct_est"].iloc[-1]

    def test_a_wild_range_costs_the_same_as_a_calm_one(self):
        # Arrange - identical prices and identical activity, 1% bars against
        # 30% bars.
        # Act
        calm, wild = self.stored_spread(1.01), self.stored_spread(1.30)
        # Assert
        self.assertAlmostEqual(calm, wild)

    def test_the_illiquid_name_is_the_expensive_one(self):
        # Arrange - the ordering the old estimator got backwards.
        liquid = make_bars([100.0] * 60, row_counts=[60.0] * 60)
        thin = make_bars([100.0] * 60, row_counts=[6.0] * 60)
        # Act / Assert
        self.assertLess(compute_metrics(liquid)["spread_pct_est"].iloc[-1],
                        compute_metrics(thin)["spread_pct_est"].iloc[-1])



class TestTrailingReturnStd(unittest.TestCase):

    def test_it_needs_a_minimum_number_of_observations(self):
        # Arrange - too short a window gives a standard deviation of noise.
        closes = [100.0 + i for i in range(RETURN_STD_MIN_OBSERVATIONS)]
        # Act
        std = trailing_return_std(pd.Series(closes), 1)
        # Assert - the first offset return is NaN, so the window fills one late
        self.assertTrue(math.isnan(std.iloc[RETURN_STD_MIN_OBSERVATIONS - 2]))

    def test_it_produces_a_value_once_the_window_fills(self):
        rng = np.random.default_rng(0)
        closes = pd.Series(100.0 * np.cumprod(1 + rng.normal(0, 0.01, 200)))
        std = trailing_return_std(closes, 1)
        self.assertFalse(math.isnan(std.iloc[-1]))
        self.assertGreater(std.iloc[-1], 0.0)

    def test_a_constant_price_is_floored_not_zero(self):
        # Arrange - a perfectly flat series has zero volatility, and dividing a
        # target by zero produces an infinity that poisons the loss.
        std = trailing_return_std(pd.Series([100.0] * 100), 1)
        # Assert
        self.assertAlmostEqual(std.iloc[-1], MIN_RETURN_STD)

    def test_a_wider_offset_compares_more_distant_closes(self):
        # Arrange - a steady trend has no variance in its 1-bar returns but its
        # k-bar returns still differ, so the two offsets must not agree.
        rng = np.random.default_rng(1)
        closes = pd.Series(100.0 * np.cumprod(1 + rng.normal(0, 0.01, 300)))
        # Act
        one = trailing_return_std(closes, 1).iloc[-1]
        wide = trailing_return_std(closes, 21).iloc[-1]
        # Assert - volatility accumulates with horizon
        self.assertGreater(wide, one)

    def test_it_only_looks_back(self):
        # Arrange - the return at bar t compares close[t] to close[t-offset],
        # both known at t. Nothing after t may enter.
        rng = np.random.default_rng(2)
        closes = pd.Series(100.0 * np.cumprod(1 + rng.normal(0, 0.01, 120)))
        spiked = closes.copy()
        spiked.iloc[100:] = spiked.iloc[100:] * 5.0
        # Act
        original = trailing_return_std(closes, 1).iloc[99]
        perturbed = trailing_return_std(spiked, 1).iloc[99]
        # Assert
        self.assertAlmostEqual(original, perturbed)


class TestOvernightGap(unittest.TestCase):

    def test_it_is_defined_on_the_first_bar_of_a_day(self):
        # Arrange - three bars a day, so bar 3 opens day two.
        bars = make_bars([100.0, 101.0, 102.0, 110.0, 111.0, 112.0])
        # Act
        gap = overnight_gap(bars)
        # Assert - 102 -> 110
        self.assertAlmostEqual(gap.iloc[3], 110.0 / 102.0 - 1.0)

    def test_it_is_absent_within_a_day(self):
        bars = make_bars([100.0, 101.0, 102.0, 110.0])
        gap = overnight_gap(bars)
        self.assertTrue(math.isnan(gap.iloc[1]))

    def test_the_very_first_bar_has_no_previous_day(self):
        bars = make_bars([100.0, 101.0])
        self.assertTrue(math.isnan(overnight_gap(bars).iloc[0]))


class TestVolumeToHourOfDayMedian(unittest.TestCase):

    def test_a_bar_is_not_part_of_its_own_norm(self):
        # Arrange - including the current bar would drag the median toward it
        # and mute exactly the spikes this column exists to expose.
        volumes = [100.0] * 18 + [10_000.0]
        bars = make_bars([100.0] * 19, bars_per_day=1, volumes=volumes)
        # Act - one bar per day, so every bar shares hour 14
        ratio = volume_to_hour_of_day_median(bars)
        # Assert - the spike reads as 100x its norm, not diluted
        self.assertAlmostEqual(ratio.iloc[-1], 100.0)

    def test_it_compares_within_an_hour_of_day(self):
        # Arrange - hour 14 always trades heavily, hour 15 never. Compared
        # against the whole day, every hour-14 bar would look unusual.
        volumes = [1000.0, 10.0] * 12
        bars = make_bars([100.0] * 24, bars_per_day=2, volumes=volumes)
        # Act
        ratio = volume_to_hour_of_day_median(bars)
        # Assert - both are normal for their own hour
        self.assertAlmostEqual(ratio.iloc[-2], 1.0)
        self.assertAlmostEqual(ratio.iloc[-1], 1.0)

    def test_a_zero_median_does_not_divide(self):
        # Arrange - a name that did not trade at all leaves a zero median.
        bars = make_bars([100.0] * 12, bars_per_day=1, volumes=[0.0] * 12)
        # Act
        ratio = volume_to_hour_of_day_median(bars)
        # Assert
        self.assertFalse(np.isinf(ratio.dropna()).any())


class TestComputeMetrics(unittest.TestCase):

    def test_every_declared_column_is_produced(self):
        bars = make_bars([100.0 + i for i in range(120)])
        metrics = compute_metrics(bars)
        for name in value_column_names():
            with self.subTest(column=name):
                self.assertIn(name, metrics.columns)

    def test_the_key_columns_come_through(self):
        bars = make_bars([100.0 + i for i in range(10)])
        metrics = compute_metrics(bars)
        for name in ("company_id", "date", "hour"):
            with self.subTest(column=name):
                self.assertIn(name, metrics.columns)

    def test_one_row_per_bar(self):
        bars = make_bars([100.0 + i for i in range(30)])
        self.assertEqual(len(compute_metrics(bars)), 30)

    def test_a_column_exists_for_every_declared_offset(self):
        self.assertEqual(len(return_std_column_names()), len(RETURN_STD_OFFSETS))


class TestNoValueReadsForward(unittest.TestCase):
    """The verification the plan calls for, and the one that cannot be eyeballed.

    These values divide the target. A leak would not raise an error -- it would
    make the model appear to work.
    """

    def test_perturbing_the_future_leaves_earlier_rows_identical(self):
        # Arrange - two histories agreeing up to bar 150 and diverging wildly
        # after it.
        rng = np.random.default_rng(7)
        closes = list(100.0 * np.cumprod(1 + rng.normal(0, 0.01, 220)))
        tampered = list(closes)
        for i in range(150, len(tampered)):
            tampered[i] *= 7.0
        # Act
        original = compute_metrics(make_bars(closes))
        perturbed = compute_metrics(make_bars(tampered))
        # Assert - every row before the divergence must be untouched
        columns = value_column_names()
        pd.testing.assert_frame_equal(
            original.loc[:149, columns], perturbed.loc[:149, columns]
        )


class TestBuildMetrics(unittest.TestCase):

    def test_buffer_rows_are_dropped_after_filling_the_windows(self):
        # Arrange - history before the window exists only so the rolling
        # windows can fill; writing it would redo an earlier call's work.
        bars = make_bars([100.0 + i for i in range(60)])
        cutoff = bars["end"].iloc[30]
        # Act
        metrics = CompanyBarMetrics.build_metrics(bars, cutoff)
        # Assert
        self.assertEqual(len(metrics), 30)

    def test_the_buffer_still_informs_the_kept_rows(self):
        # Arrange - the point of reading it. The first kept row should carry a
        # volatility that only a filled window can produce.
        closes = [100.0 + i * 0.5 for i in range(120)]
        bars = make_bars(closes)
        # Act
        with_buffer = CompanyBarMetrics.build_metrics(bars, bars["end"].iloc[100])
        # Assert
        self.assertFalse(math.isnan(with_buffer.iloc[0]["return_std_1bar"]))

    def test_companies_do_not_bleed_into_one_another(self):
        # Arrange - one frame, two companies. A window that ran across the whole
        # frame would compute company two's first bars from company one's last.
        first = make_bars([100.0] * 40, company_id=1)
        second = make_bars([500.0] * 40, company_id=2)
        bars = pd.concat([first, second], ignore_index=True)
        # Act
        metrics = CompanyBarMetrics.build_metrics(bars, 0)
        second_rows = metrics[metrics["company_id"] == 2]
        # Assert - a constant price gives the floored volatility, never a jump
        self.assertTrue(
            (second_rows["return_std_1bar"].dropna() == MIN_RETURN_STD).all()
        )

    def test_an_empty_window_yields_nothing(self):
        bars = make_bars([100.0 + i for i in range(10)])
        metrics = CompanyBarMetrics.build_metrics(bars, bars["end"].iloc[-1] + HOUR)
        self.assertTrue(metrics.empty)


class TestThinBarsAgainstRealRows(unittest.TestCase):
    """Executed: thin bars stay in the sequence the shifts and windows run over.

    The fixture's session closes are 100/110/120, then 200/210/220.
    """

    def setUp(self):
        self.con = _build_fixture_db()
        self.addCleanup(self.con.close)

    def read_metrics(self):
        bars = pd.read_sql(_READ_BARS, self.con, params=[0, 2**31])
        return bars, CompanyBarMetrics.build_metrics(bars, 0)

    def thin_out(self, close):
        self.con.execute(
            "UPDATE TradingDataAggregation SET row_count = ? WHERE close = ?",
            (MAX_THIN_BAR_MINUTES, close),
        )

    def test_a_thin_bar_is_read(self):
        # Arrange
        self.thin_out(110.0)
        # Act
        bars, _ = self.read_metrics()
        # Assert
        self.assertIn(110.0, bars["close"].tolist())

    def test_the_overnight_gap_steps_onto_a_thin_close(self):
        # Arrange - skipping the thin 120 bar would read 200 / 110.
        self.thin_out(120.0)
        # Act
        bars, metrics = self.read_metrics()
        # Assert
        gap = metrics["overnight_gap_pct"][bars["close"] == 200.0].iloc[0]
        self.assertAlmostEqual(gap, 200.0 / 120.0 - 1.0)

    def test_after_hours_bars_are_still_not_read(self):
        # Arrange - edge case: thin bars came back, after-hours ones must not.
        self.thin_out(110.0)
        # Act
        bars, _ = self.read_metrics()
        # Assert
        self.assertEqual(len(bars), 6)


if __name__ == "__main__":
    unittest.main()
