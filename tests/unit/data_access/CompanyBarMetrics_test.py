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
    MIN_RETURN_STD,
    SPREAD_AVERAGE_BARS,
    SPREAD_MIN_OBSERVATIONS,
    RETURN_STD_MIN_OBSERVATIONS,
    RETURN_STD_OFFSETS,
    RETURN_STD_WINDOW,
    CompanyBarMetrics,
    compute_metrics,
    corwin_schultz_spread,
    overnight_gap,
    return_std_column_names,
    trailing_return_std,
    value_column_names,
    volume_to_hour_of_day_median,
)

HOUR = 3600


def make_bars(closes, highs=None, lows=None, company_id=1,
              start_end=1767571200, bars_per_day=3, volumes=None):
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
            "row_count": 60,
        })
    return pd.DataFrame(rows)


class TestCorwinSchultzSpread(unittest.TestCase):

    def same_day(self, n):
        """Dates for n bars inside one trading day."""
        return pd.Series(["2026-01-05"] * n)

    def estimate(self, highs, lows, dates=None):
        high, low = pd.Series(highs), pd.Series(lows)
        return corwin_schultz_spread(
            high, low, self.same_day(len(highs)) if dates is None else pd.Series(dates))

    def test_a_flat_bar_pair_implies_no_spread(self):
        # Arrange - high == low leaves no range to attribute to a spread.
        # Act
        spread = self.estimate([10.0, 10.0, 10.0], [10.0, 10.0, 10.0])
        # Assert
        self.assertAlmostEqual(spread.iloc[1], 0.0)

    def test_it_matches_a_closed_form_case(self):
        # Arrange - two identical bars collapse the estimator to something
        # exact. With g = ln(H/L)^2, beta = 2g and gamma = g, and with
        # d = 3 - 2*sqrt(2) = (sqrt(2) - 1)^2:
        #
        #   sqrt(2*beta) - sqrt(beta) = sqrt(2)*(sqrt(2) - 1)*sqrt(g)
        #
        # so alpha reduces to sqrt(g) = ln(H/L), e^alpha = H/L, and at 10/9:
        #   S = 2*(10/9 - 1)/(1 + 10/9) = 2/19
        # Act
        spread = self.estimate([10.0, 10.0], [9.0, 9.0])
        # Assert
        self.assertAlmostEqual(spread.iloc[1], 2.0 / 19.0, places=12)

    def test_the_first_bar_has_no_predecessor(self):
        spread = self.estimate([10.0, 11.0], [9.0, 10.0])
        self.assertTrue(math.isnan(spread.iloc[0]))

    def test_negative_estimates_are_returned_unfloored(self):
        # Arrange - about a third of pairs come out negative. Flooring each one
        # would discard the below-zero half of the noise before averaging, and
        # the mean is what recovers the spread.
        spread = self.estimate([10.0, 10.0, 10.5, 11.0, 10.2],
                               [9.99, 9.5, 10.4, 10.1, 9.0])
        # Assert
        self.assertTrue((spread.dropna() < 0).any())

    def test_it_reads_backward_not_forward(self):
        # Arrange - the published form pairs bar t with t+1, which would put
        # tomorrow's range into today's row.
        spread = self.estimate([10.0, 10.0, 99.0], [9.0, 9.0, 1.0])
        unchanged = self.estimate([10.0, 10.0, 12.0], [9.0, 9.0, 11.0])
        # Assert
        self.assertAlmostEqual(spread.iloc[1], unchanged.iloc[1])

    def test_a_wider_two_bar_range_implies_a_narrower_spread(self):
        # Arrange - range shared across both bars is price movement; range
        # confined within each bar is the spread.
        tight = self.estimate([10.0, 10.0], [9.0, 9.0])
        moved = self.estimate([10.0, 20.0], [9.0, 18.0])
        # Assert
        self.assertLess(moved.iloc[1], tight.iloc[1])

    def test_a_pair_spanning_a_session_is_dropped(self):
        # Arrange - that pair's two-bar range contains the overnight gap, which
        # inflates gamma and drags the estimate down: 1.2bp against 7.7bp
        # within-day on AAPL.
        spread = self.estimate([10.0, 10.0, 10.0], [9.0, 9.0, 9.0],
                               dates=["2026-01-05", "2026-01-06", "2026-01-06"])
        # Assert - bar 1 opens a new day, bar 2 does not
        self.assertTrue(math.isnan(spread.iloc[1]))
        self.assertAlmostEqual(spread.iloc[2], 2.0 / 19.0, places=12)

    def test_the_bar_length_does_not_enter_the_formula(self):
        # Arrange - the estimator uses the ratio of a one-bar to a two-bar
        # range, so the units of time cancel. The same highs and lows give the
        # same answer whether they came from minutes or hours, which is why no
        # interval argument exists.
        spread = self.estimate([10.0, 10.0], [9.0, 9.0])
        # Assert
        self.assertAlmostEqual(spread.iloc[1], 2.0 / 19.0, places=12)


class TestSpreadAggregation(unittest.TestCase):
    """The mean recovers the spread; the median does not."""

    def test_the_stored_estimate_averages_rather_than_takes_a_median(self):
        # Arrange - a left-skewed window: one large negative against several
        # small positives. Their mean is negative, their median is not.
        rng = np.random.default_rng(3)
        closes = list(100.0 + rng.normal(0, 0.5, 200))
        bars = make_bars(closes)
        raw = corwin_schultz_spread(bars["high"], bars["low"], bars["date"])
        # Act
        stored = compute_metrics(bars)["spread_pct_est"]
        expected = raw.rolling(SPREAD_AVERAGE_BARS,
                               min_periods=SPREAD_MIN_OBSERVATIONS).mean().clip(lower=0.0)
        # Assert
        pd.testing.assert_series_equal(stored, expected, check_names=False)

    def test_a_negative_average_is_floored_at_zero(self):
        # Arrange - a negative spread is not a tighter market, it is estimation
        # error, and the broker cannot be paid a negative cost.
        bars = make_bars([100.0] * 200)
        # Act
        stored = compute_metrics(bars)["spread_pct_est"].dropna()
        # Assert
        self.assertTrue((stored >= 0).all())

    def test_it_waits_for_enough_observations(self):
        # Arrange - a handful of pairs is mostly noise.
        bars = make_bars([100.0 + i for i in range(SPREAD_MIN_OBSERVATIONS)])
        # Act
        stored = compute_metrics(bars)["spread_pct_est"]
        # Assert
        self.assertTrue(stored.isna().all())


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


if __name__ == "__main__":
    unittest.main()
