"""Unit tests for the equity curve, bar returns and naive benchmark.

Kept apart from trading_engine_test.py, which covers the safety guardrails.
"""

import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd

from src.trading.strategy import (
    EqualWeight,
    PositivePredictionRule,
    StrategyPolicy,
    TopFractionRule,
)
from src.trading.trading_engine import (
    backtest_policy,
    run_naive_benchmark,
    score_per_day,
    to_bar_returns,
    train_trading_policy,
)

HOUR = 3600
STARTING_CASH = 100_000.0

TRADING_CONFIG = {
    "trading_rules": {
        "starting_cash": STARTING_CASH,
        "flat_fee": 0.0,
        "percent_fee": 0.0,
    }
}


def make_prices(symbols=("AAA", "BBB"), n_bars=6, start_price=10.0, drift=0.01):
    """Prices that rise steadily, so a strategy that holds anything makes money."""
    rows = []
    for bar in range(n_bars):
        for i, symbol in enumerate(symbols):
            rows.append(
                {
                    "symbol": symbol,
                    "timestamp": bar * HOUR,
                    "close": start_price * (1 + drift * (i + 1)) ** bar,
                }
            )
    return pd.DataFrame(rows)


def make_predictions(prices, predictions_by_symbol):
    """Attach a fixed prediction and variance to every price row."""
    frame = prices.copy()
    frame["prediction"] = frame["symbol"].map(predictions_by_symbol)
    frame["variance"] = 0.001
    return frame


class TestToBarReturns(unittest.TestCase):

    def test_returns_are_the_bar_over_bar_change(self):
        # Arrange
        curve = [(0, 100.0), (HOUR, 110.0), (2 * HOUR, 99.0)]
        # Act
        returns = to_bar_returns(curve)
        # Assert
        np.testing.assert_allclose(returns["bar_return"], [0.1, -0.1])

    def test_the_first_bar_is_dropped_because_it_has_no_predecessor(self):
        # Arrange
        curve = [(0, 100.0), (HOUR, 110.0)]
        # Act
        returns = to_bar_returns(curve)
        # Assert
        self.assertEqual(list(returns["timestamp"]), [HOUR])

    def test_a_single_point_yields_no_returns(self):
        # Arrange - a backtest over one tick has no realised return to report.
        returns = to_bar_returns([(0, 100.0)])
        # Assert
        self.assertTrue(returns["bar_return"].isna().all())

    def test_an_empty_curve_yields_an_empty_frame(self):
        # Arrange - a halted run can produce no ticks at all.
        returns = to_bar_returns([])
        # Assert
        self.assertTrue(returns.empty)
        self.assertIn("bar_return", returns.columns)

    def test_flat_equity_reports_zero_rather_than_nothing(self):
        # Arrange - holding cash is a result, not missing data.
        returns = to_bar_returns([(0, 100.0), (HOUR, 100.0)])
        # Assert
        np.testing.assert_allclose(returns["bar_return"], [0.0])


class TestScorePerDay(unittest.TestCase):

    def setUp(self):
        patcher = patch("src.trading.trading_engine.config", TRADING_CONFIG)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _spanning(self, days, curve_days=None):
        """Predictions and an equity curve, both starting at t=0.

        curve_days defaults to matching the predictions; pass a larger value to
        model the real case, where the broker steps through a price history that
        outlasts the predictions.
        """
        predictions = pd.DataFrame({"timestamp": [0, days * 24 * HOUR]})
        end = (curve_days if curve_days is not None else days) * 24 * HOUR
        return predictions, [(0, STARTING_CASH), (end, STARTING_CASH)]

    def test_a_gain_compounds_down_to_a_per_day_rate(self):
        # Arrange - 21% over two days is 10% per day compounded.
        predictions, curve = self._spanning(2)
        # Act
        score = score_per_day(STARTING_CASH * 1.21, predictions, curve)
        # Assert
        self.assertAlmostEqual(score, 0.10, places=6)

    def test_the_exposure_window_runs_to_the_end_of_the_backtest(self):
        # Arrange - the broker steps through its whole price history while
        # rebalancing only happens where predictions exist. The curve therefore
        # starts before the first prediction and ends after the last, and the
        # period actually at risk is first-prediction to end-of-curve: here a
        # quarter-day in, running two days. Dividing by the prediction span
        # alone put a 10-day gain in the exponent of a 4-hour window: 38811.
        quarter_day = 0.25 * 24 * HOUR
        predictions = pd.DataFrame({"timestamp": [quarter_day, 0.5 * 24 * HOUR]})
        curve = [(0, STARTING_CASH), (quarter_day + 2 * 24 * HOUR, STARTING_CASH)]
        # Act - 21% earned over those two days
        score = score_per_day(STARTING_CASH * 1.21, predictions, curve)
        # Assert
        self.assertAlmostEqual(score, 0.10, places=6)

    def test_a_short_prediction_window_no_longer_explodes_the_score(self):
        # Arrange - the smoke run's shape: predictions covering four hours near
        # the end of a ten-day backtest, and a modest gain. Under the old
        # denominator this returned a five-figure score.
        predictions = pd.DataFrame({"timestamp": [10.0 * 24 * HOUR, 10.1667 * 24 * HOUR]})
        curve = [(0, STARTING_CASH), (10.26 * 24 * HOUR, STARTING_CASH)]
        # Act
        score = score_per_day(STARTING_CASH * 1.05, predictions, curve)
        # Assert - 5% over a quarter of a day is still a large daily rate, but a
        # rate rather than a five-figure artefact
        self.assertLess(score, 1.0)

    def test_breaking_even_scores_zero(self):
        predictions, curve = self._spanning(5)
        self.assertAlmostEqual(score_per_day(STARTING_CASH, predictions, curve), 0.0)

    def test_a_loss_scores_negative(self):
        predictions, curve = self._spanning(5)
        self.assertLess(score_per_day(STARTING_CASH * 0.5, predictions, curve), 0.0)

    def test_a_zero_length_window_scores_zero_rather_than_dividing_by_zero(self):
        # Arrange - the curve ends where the first prediction is.
        predictions = pd.DataFrame({"timestamp": [0, 0]})
        # Act / Assert
        self.assertEqual(
            score_per_day(STARTING_CASH * 2, predictions, [(0, STARTING_CASH)]), 0.0
        )

    def test_an_empty_equity_curve_scores_zero(self):
        # Arrange - a run halted before its first tick has nothing to measure.
        predictions, _ = self._spanning(5)
        self.assertEqual(score_per_day(STARTING_CASH * 2, predictions, []), 0.0)

    def test_a_wiped_out_account_scores_zero_rather_than_raising(self):
        # Arrange - a fractional power of a non-positive number is undefined.
        predictions, curve = self._spanning(5)
        self.assertEqual(score_per_day(0.0, predictions, curve), 0.0)


class TestBacktestPolicy(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        patcher = patch("src.trading.trading_engine.config", TRADING_CONFIG)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.prices = make_prices()
        self.predictions = make_predictions(self.prices, {"AAA": 0.02, "BBB": 0.03})

    async def _backtest(self, policy=None):
        return await backtest_policy(
            self.predictions,
            self.prices,
            policy or StrategyPolicy(PositivePredictionRule(), EqualWeight()),
            rebalance_interval_hours=1.0,
            allow_intraday=True,
        )

    async def test_the_equity_curve_has_a_point_per_tick(self):
        # Arrange / Act
        result = await self._backtest()
        # Assert
        self.assertEqual(
            len(result["equity_curve"]), self.prices["timestamp"].nunique()
        )

    async def test_the_equity_curve_starts_at_the_starting_cash(self):
        # Arrange - the first tick is marked before any trade is placed.
        result = await self._backtest()
        # Assert
        self.assertAlmostEqual(result["equity_curve"][0][1], STARTING_CASH)

    async def test_the_equity_curve_is_timestamped_in_order(self):
        result = await self._backtest()
        timestamps = [ts for ts, _ in result["equity_curve"]]
        self.assertEqual(timestamps, sorted(timestamps))

    async def test_a_rising_market_produces_a_rising_curve(self):
        # Arrange - holding anything in make_prices must make money, or the
        # fixture is not exercising what these tests claim.
        result = await self._backtest()
        # Assert
        equity = [e for _, e in result["equity_curve"]]
        self.assertGreater(equity[-1], equity[0])

    async def test_missing_prediction_columns_are_rejected(self):
        # Arrange
        broken = self.predictions.drop(columns=["variance"])
        # Act / Assert
        with self.assertRaises(ValueError):
            await backtest_policy(
                broken, self.prices,
                StrategyPolicy(PositivePredictionRule(), EqualWeight()),
            )


class TestTrainTradingPolicy(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        patcher = patch("src.trading.trading_engine.config", TRADING_CONFIG)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.prices = make_prices()
        self.predictions = make_predictions(self.prices, {"AAA": 0.02, "BBB": 0.03})

    async def _train(self, **kwargs):
        return await train_trading_policy(
            self.predictions, self.prices,
            rebalance_interval_hours=1.0, allow_intraday=True, **kwargs
        )

    async def test_it_reports_bar_returns_alongside_the_score(self):
        # Arrange - the score is a per-day summary; the run is judged on the
        # bar returns it actually realised.
        policy, score, trade_log, bars = await self._train()
        # Assert
        self.assertIsInstance(bars, pd.DataFrame)
        self.assertIn("bar_return", bars.columns)
        self.assertFalse(bars.empty)

    async def test_the_named_selection_rule_is_the_one_that_runs(self):
        # Arrange - the whole point of the genes is that they reach the policy.
        policy, _, _, _ = await self._train(
            selection_rule="top_fraction", keep_fraction=0.5
        )
        # Assert
        self.assertIsInstance(policy.selection_rule, TopFractionRule)
        self.assertEqual(policy.selection_rule.keep_fraction, 0.5)

    async def test_the_named_weighting_rule_is_the_one_that_runs(self):
        policy, _, _, _ = await self._train(weighting_rule="inverse_variance")
        self.assertEqual(type(policy.weighting_rule).__name__, "InverseVarianceWeight")

    async def test_the_position_cap_reaches_the_policy(self):
        policy, _, _, _ = await self._train(max_position_weight=0.05)
        self.assertEqual(policy.max_position_weight, 0.05)

    async def test_an_unknown_selection_rule_is_rejected(self):
        # Arrange - a typo in a gene must fail loudly, not fall back to a
        # default and quietly score a strategy nobody asked for.
        with self.assertRaises(ValueError):
            await self._train(selection_rule="not_a_rule")

    async def test_an_unknown_weighting_rule_is_rejected(self):
        with self.assertRaises(ValueError):
            await self._train(weighting_rule="not_a_rule")


class TestNaiveBenchmark(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        patcher = patch("src.trading.trading_engine.config", TRADING_CONFIG)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.prices = make_prices()
        self.predictions = make_predictions(self.prices, {"AAA": 0.02, "BBB": 0.03})

    async def _naive(self):
        return await run_naive_benchmark(
            self.predictions, self.prices,
            rebalance_interval_hours=1.0, allow_intraday=True,
        )

    async def test_it_reports_bar_returns(self):
        returns = await self._naive()
        self.assertIn("bar_return", returns.columns)
        self.assertFalse(returns.empty)

    async def test_it_matches_running_the_naive_policy_by_hand(self):
        # Arrange - it has to be the same engine, same fees and same guardrails
        # as the tuned strategy, or the comparison measures the harness.
        by_hand = await train_trading_policy(
            self.predictions, self.prices,
            rebalance_interval_hours=1.0, allow_intraday=True,
            selection_rule="positive", weighting_rule="equal",
        )
        # Act
        returns = await self._naive()
        # Assert
        np.testing.assert_allclose(
            returns["bar_return"], by_hand[3]["bar_return"]
        )

    async def test_it_differs_from_a_concentrated_strategy(self):
        # Arrange - establishes the benchmark can tell strategies apart, so the
        # equality above is not passing because everything returns the same.
        concentrated = await train_trading_policy(
            self.predictions, self.prices,
            rebalance_interval_hours=1.0, allow_intraday=True,
            selection_rule="top_fraction", keep_fraction=0.5,
        )
        # Act
        returns = await self._naive()
        # Assert
        self.assertFalse(
            np.allclose(returns["bar_return"], concentrated[3]["bar_return"])
        )


if __name__ == "__main__":
    unittest.main()
