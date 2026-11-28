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
from src.trading.brokers.paper_broker import PaperBroker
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


def make_predictions(prices, predictions_by_symbol, targets_by_symbol=None):
    """Attach a fixed prediction, variance and outcome to every price row.

    Args:
        prices: The price frame to build on.
        predictions_by_symbol: What the model predicted for each symbol.
        targets_by_symbol: What actually happened. Omitted when the test does
            not score the predictions -- live predictions have no target either.
    """
    frame = prices.copy()
    if targets_by_symbol is not None:
        frame["target"] = frame["symbol"].map(targets_by_symbol)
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

    async def test_the_curve_starts_at_the_first_prediction(self):
        # Arrange - prices run from bar 0, predictions only from bar 3.
        self.predictions = self.predictions[self.predictions["timestamp"] >= 3 * HOUR]
        # Act
        result = await self._backtest()
        # Assert
        self.assertEqual(result["equity_curve"][0][0], 3 * HOUR)

    async def test_the_trimmed_curve_still_starts_at_the_starting_cash(self):
        # Arrange
        self.predictions = self.predictions[self.predictions["timestamp"] >= 3 * HOUR]
        # Act
        result = await self._backtest()
        # Assert
        self.assertAlmostEqual(result["equity_curve"][0][1], STARTING_CASH)

    async def test_predictions_on_the_last_bar_leave_one_point(self):
        # Arrange
        last = self.prices["timestamp"].max()
        self.predictions = self.predictions[self.predictions["timestamp"] == last]
        # Act
        result = await self._backtest()
        # Assert
        self.assertEqual([ts for ts, _ in result["equity_curve"]], [last])

    async def test_missing_prediction_columns_are_rejected(self):
        # Arrange
        broken = self.predictions.drop(columns=["variance"])
        # Act / Assert
        with self.assertRaises(ValueError):
            await backtest_policy(
                broken, self.prices,
                StrategyPolicy(PositivePredictionRule(), EqualWeight()),
            )


class TestSelectedPredictions(unittest.IsolatedAsyncioTestCase):
    """Metrics over the predictions the strategy actually put money on.

    The whole-validation figure measures the network. This measures the slice
    that reached the equity curve, which is the part whose accuracy the returns
    depend on -- and the gap between the two is what the selection rules buy.
    """

    def setUp(self):
        patcher = patch("src.trading.trading_engine.config", TRADING_CONFIG)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.prices = make_prices()

    def predictions(self, predicted, actual=None):
        return make_predictions(self.prices, predicted, actual)

    async def _backtest(self, predictions, policy=None):
        return await backtest_policy(
            predictions, self.prices,
            policy or StrategyPolicy(PositivePredictionRule(), EqualWeight()),
            rebalance_interval_hours=1.0, allow_intraday=True,
        )

    async def test_only_the_selected_rows_are_returned(self):
        # Arrange - BBB is predicted to fall, so PositivePredictionRule gives it
        # no weight and it never reaches the portfolio.
        result = await self._backtest(
            self.predictions({"AAA": 0.02, "BBB": -0.03}))
        # Assert
        self.assertEqual(set(result["selected_predictions"]["symbol"]), {"AAA"})

    async def test_each_selected_row_carries_its_weight(self):
        result = await self._backtest(self.predictions({"AAA": 0.02, "BBB": 0.03}))
        # Assert
        selected = result["selected_predictions"]
        self.assertIn("portfolio_weight", selected.columns)
        self.assertTrue((selected["portfolio_weight"] > 0).all())

    async def test_a_strategy_that_selects_nothing_returns_an_empty_frame(self):
        # Arrange - an edge case that would otherwise raise inside concat.
        result = await self._backtest(
            self.predictions({"AAA": -0.02, "BBB": -0.03}))
        # Assert
        self.assertTrue(result["selected_predictions"].empty)

    async def test_selection_is_applied_one_rebalance_at_a_time(self):
        # Arrange - top_fraction ranks within a timestamp. Applied to the whole
        # frame at once it would keep the best rows overall, which is a
        # different set than the backtest held.
        result = await self._backtest(
            self.predictions({"AAA": 0.02, "BBB": 0.03}),
            StrategyPolicy(TopFractionRule(keep_fraction=0.5), EqualWeight()),
        )
        # Assert - one of two symbols per rebalance, not one row in total
        selected = result["selected_predictions"]
        self.assertGreater(selected["timestamp"].nunique(), 1)
        counts = selected.groupby("timestamp").size()
        self.assertTrue((counts == 1).all())

    async def test_the_metrics_score_only_what_was_held(self):
        # Arrange - AAA is predicted up and rises; BBB is predicted down. Only
        # AAA is ever held, so every scored row is a true positive, even though
        # the model was wrong about BBB half the time.
        _, _, _, _, metrics = await train_trading_policy(
            self.predictions({"AAA": 0.02, "BBB": -0.03},
                             {"AAA": 0.05, "BBB": 0.05}),
            self.prices, rebalance_interval_hours=1.0, allow_intraday=True,
        )
        # Assert
        self.assertEqual(metrics["true_positive_pct"], 1.0)
        self.assertEqual(metrics["precision"], 1.0)

    async def test_a_wrong_selection_shows_up_as_a_false_positive(self):
        # Arrange - the measure has to be able to fail, or it is decoration.
        _, _, _, _, metrics = await train_trading_policy(
            self.predictions({"AAA": 0.02, "BBB": -0.03},
                             {"AAA": -0.05, "BBB": 0.05}),
            self.prices, rebalance_interval_hours=1.0, allow_intraday=True,
        )
        # Assert
        self.assertEqual(metrics["false_positive_pct"], 1.0)
        self.assertEqual(metrics["precision"], 0.0)

    async def test_predictions_without_an_outcome_score_to_nothing(self):
        # Arrange - live predictions have no target yet. That is a question
        # without an answer, not an error.
        _, _, _, _, metrics = await train_trading_policy(
            self.predictions({"AAA": 0.02, "BBB": 0.03}),
            self.prices, rebalance_interval_hours=1.0, allow_intraday=True,
        )
        # Assert
        self.assertEqual(metrics, {})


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
        policy, score, trade_log, bars, _ = await self._train()
        # Assert
        self.assertIsInstance(bars, pd.DataFrame)
        self.assertIn("bar_return", bars.columns)
        self.assertFalse(bars.empty)

    async def test_the_named_selection_rule_is_the_one_that_runs(self):
        # Arrange - the whole point of the genes is that they reach the policy.
        policy, _, _, _, _ = await self._train(
            selection_rule="top_fraction", keep_fraction=0.5
        )
        # Assert
        self.assertIsInstance(policy.selection_rule, TopFractionRule)
        self.assertEqual(policy.selection_rule.keep_fraction, 0.5)

    async def test_the_named_weighting_rule_is_the_one_that_runs(self):
        policy, _, _, _, _ = await self._train(weighting_rule="inverse_variance")
        self.assertEqual(type(policy.weighting_rule).__name__, "InverseVarianceWeight")

    async def test_the_position_cap_reaches_the_policy(self):
        policy, _, _, _, _ = await self._train(max_position_weight=0.05)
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


class TestSpreadCost(unittest.IsolatedAsyncioTestCase):
    """Fills cross the spread, because a real order does.

    Schwab charges no commission on listed stock, so this is the dominant cost
    of trading and it appears on no fee schedule. Every score measured before
    this assumed it away.
    """

    def prices(self, spread=None):
        frame = make_prices(symbols=("AAA",), n_bars=3)
        if spread is not None:
            frame["spread_pct_est"] = spread
        return frame

    def broker(self, spread=None):
        return PaperBroker(self.prices(spread), starting_cash=STARTING_CASH)

    async def test_a_buy_fills_above_the_close(self):
        # Arrange - a buyer lifts the offer, which is above the mid.
        broker = self.broker(spread=0.01)
        broker.advance_time()
        close = await broker.get_price("AAA")
        # Act
        result = await broker.fill_order("AAA", 10.0, close)
        # Assert - half of a 1% spread
        self.assertAlmostEqual(result.price, close * 1.005)

    async def test_a_sell_fills_below_the_close(self):
        broker = self.broker(spread=0.01)
        broker.advance_time()
        close = await broker.get_price("AAA")
        await broker.fill_order("AAA", 10.0, close)
        # Act
        result = await broker.fill_order("AAA", -10.0, close)
        # Assert
        self.assertAlmostEqual(result.price, close * 0.995)

    async def test_a_round_trip_loses_the_whole_spread(self):
        # Arrange - buying and immediately selling at an unchanged price is not
        # free; it costs one full spread. That is the cost the strategy pays for
        # every rebalance it makes.
        broker = self.broker(spread=0.02)
        broker.advance_time()
        close = await broker.get_price("AAA")
        # Act
        await broker.fill_order("AAA", 100.0, close)
        await broker.fill_order("AAA", -100.0, close)
        # Assert - 100 shares * close * 2%
        self.assertAlmostEqual(
            STARTING_CASH - broker.portfolio.cash, 100.0 * close * 0.02, places=6
        )

    async def test_the_cost_is_tracked_apart_from_fees(self):
        # Arrange - one is charged by the broker and one by the market, and only
        # the second scales with how illiquid the traded names are.
        broker = PaperBroker(self.prices(spread=0.01), starting_cash=STARTING_CASH,
                             flat_fee=1.0)
        broker.advance_time()
        close = await broker.get_price("AAA")
        # Act
        await broker.fill_order("AAA", 10.0, close)
        # Assert
        self.assertAlmostEqual(broker.get_fees_paid(), 1.0)
        self.assertGreater(broker.get_spread_paid(), 0.0)

    async def test_a_wider_spread_costs_more(self):
        costs = []
        for spread in (0.001, 0.05):
            broker = self.broker(spread=spread)
            broker.advance_time()
            close = await broker.get_price("AAA")
            await broker.fill_order("AAA", 10.0, close)
            costs.append(broker.get_spread_paid())
        # Assert
        self.assertLess(costs[0], costs[1])

    # --- the regression guard ---

    async def test_a_frame_without_the_column_trades_free(self):
        # Arrange - costs are opt-in by data, never a silent behaviour change.
        # This is what makes every earlier result reproducible.
        broker = self.broker(spread=None)
        broker.advance_time()
        close = await broker.get_price("AAA")
        # Act
        result = await broker.fill_order("AAA", 10.0, close)
        # Assert
        self.assertAlmostEqual(result.price, close)
        self.assertEqual(broker.get_spread_paid(), 0.0)

    async def test_a_missing_estimate_is_not_charged(self):
        # Arrange - unknown is not the same as expensive. Inventing a cost for a
        # bar with no estimate would bias against thinly-covered names.
        frame = self.prices(spread=0.01)
        frame.loc[:, "spread_pct_est"] = np.nan
        broker = PaperBroker(frame, starting_cash=STARTING_CASH)
        broker.advance_time()
        close = await broker.get_price("AAA")
        # Act
        result = await broker.fill_order("AAA", 10.0, close)
        # Assert
        self.assertAlmostEqual(result.price, close)

    async def test_an_unknown_symbol_has_no_spread(self):
        broker = self.broker(spread=0.01)
        broker.advance_time()
        self.assertEqual(await broker.get_spread("NOPE"), 0.0)

    async def test_a_spread_before_any_bar_is_zero(self):
        # Arrange - the clock has not advanced, so nothing is known yet.
        broker = self.broker(spread=0.01)
        self.assertEqual(await broker.get_spread("AAA"), 0.0)

    async def test_the_crossed_price_limits_what_is_affordable(self):
        # Arrange - a buy capped by cash must be capped against the price it
        # actually pays, or the fill overdraws the account.
        broker = PaperBroker(self.prices(spread=0.10), starting_cash=1000.0)
        broker.advance_time()
        close = await broker.get_price("AAA")
        # Act - ask for far more than the cash allows
        await broker.fill_order("AAA", 10_000.0, close)
        # Assert
        self.assertGreaterEqual(broker.portfolio.cash, -1e-6)


class TestSpreadReachesTheBacktest(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        patcher = patch("src.trading.trading_engine.config", TRADING_CONFIG)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.prices = make_prices()
        self.predictions = make_predictions(self.prices, {"AAA": 0.02, "BBB": 0.03})

    async def _backtest(self, spread=None):
        prices = self.prices.copy()
        if spread is not None:
            prices["spread_pct_est"] = spread
        return await backtest_policy(
            self.predictions, prices,
            StrategyPolicy(PositivePredictionRule(), EqualWeight()),
            rebalance_interval_hours=1.0, allow_intraday=True,
        )

    async def test_the_result_reports_what_the_spread_cost(self):
        result = await self._backtest(spread=0.01)
        self.assertIn("spread_paid", result)
        self.assertGreater(result["spread_paid"], 0.0)

    async def test_charging_the_spread_lowers_the_equity(self):
        # Arrange - the finding that matters: after this, a lower score is the
        # expected outcome and does not mean a change failed. Only the naive
        # benchmark, which pays the same spread, carries across runs.
        free = await self._backtest(spread=None)
        costly = await self._backtest(spread=0.02)
        # Assert
        self.assertLess(costly["total_equity"], free["total_equity"])

    async def test_a_frame_without_the_column_reproduces_the_old_result(self):
        # Arrange - the regression guard at the backtest level.
        without = await self._backtest(spread=None)
        zeroed = await self._backtest(spread=0.0)
        # Assert
        self.assertAlmostEqual(without["total_equity"], zeroed["total_equity"])
        self.assertEqual(without["spread_paid"], 0.0)
