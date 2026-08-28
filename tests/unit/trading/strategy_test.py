"""Unit tests for src/trading/strategy.py."""

import unittest

import numpy as np
import pandas as pd

from src.trading.strategy import (
    AbsoluteThresholdRule,
    DropWorstFractionRule,
    EqualWeight,
    InformationRatioSelectionRule,
    InverseVarianceWeight,
    PositivePredictionRule,
    ProportionalWeight,
    StrategyPolicy,
    TopFractionRule,
    normalize,
)


def make_bar(predictions, variances=None, index=None):
    """One timestamp's rows.

    The index defaults to something other than 0..n-1 on purpose: df_ts is a
    slice of a longer frame, so it carries the parent's labels. Anything doing
    positional lookups on a Series would silently read them as labels.
    """
    n = len(predictions)
    if variances is None:
        variances = [0.01] * n
    if index is None:
        index = range(100, 100 + n)
    return pd.DataFrame(
        {
            "symbol": [f"S{i}" for i in range(n)],
            "prediction": predictions,
            "variance": variances,
        },
        index=list(index),
    )


class TestPositivePredictionRule(unittest.TestCase):

    def test_only_positive_predictions_are_selected(self):
        # Arrange
        bar = make_bar([0.02, -0.01, 0.005])
        # Act
        selected = PositivePredictionRule().select(bar)
        # Assert
        np.testing.assert_array_equal(selected, [True, False, True])

    def test_a_zero_prediction_is_not_selected(self):
        # Arrange - zero is not a reason to hold something.
        bar = make_bar([0.0, 0.01])
        # Act / Assert
        np.testing.assert_array_equal(
            PositivePredictionRule().select(bar), [False, True]
        )

    def test_an_all_negative_bar_selects_nothing(self):
        bar = make_bar([-0.01, -0.02])
        self.assertFalse(PositivePredictionRule().select(bar).any())


class TestDropWorstFractionRule(unittest.TestCase):

    def test_the_weakest_share_of_positives_is_dropped(self):
        # Arrange
        bar = make_bar([0.01, 0.02, 0.03, 0.04])
        # Act
        selected = DropWorstFractionRule(0.5).select(bar)
        # Assert
        np.testing.assert_array_equal(selected, [False, False, True, True])

    def test_negative_predictions_are_never_selected(self):
        # Arrange - the fraction is of the positives, not of every symbol. A
        # rule that only ranked would buy the least-bad loser here.
        bar = make_bar([-0.05, -0.04, 0.01, 0.02])
        # Act
        selected = DropWorstFractionRule(0.5).select(bar)
        # Assert
        np.testing.assert_array_equal(selected, [False, False, False, True])

    def test_dropping_nothing_matches_the_positive_rule(self):
        # Arrange
        bar = make_bar([0.01, -0.02, 0.03])
        # Act / Assert
        np.testing.assert_array_equal(
            DropWorstFractionRule(0.0).select(bar),
            PositivePredictionRule().select(bar),
        )

    def test_a_fraction_too_small_to_drop_a_whole_symbol_drops_none(self):
        # Arrange - floor(3 * 0.1) == 0
        bar = make_bar([0.01, 0.02, 0.03])
        # Act / Assert
        self.assertEqual(DropWorstFractionRule(0.1).select(bar).sum(), 3)

    def test_an_all_negative_bar_selects_nothing(self):
        bar = make_bar([-0.01, -0.02])
        self.assertFalse(DropWorstFractionRule(0.5).select(bar).any())

    def test_a_fraction_of_one_is_rejected(self):
        # Arrange - dropping everything is never a strategy, only a bug.
        with self.assertRaises(ValueError):
            DropWorstFractionRule(1.0)

    def test_a_negative_fraction_is_rejected(self):
        with self.assertRaises(ValueError):
            DropWorstFractionRule(-0.1)


class TestTopFractionRule(unittest.TestCase):

    def test_only_the_strongest_share_is_kept(self):
        # Arrange
        bar = make_bar([0.01, 0.02, 0.03, 0.04])
        # Act
        selected = TopFractionRule(0.5).select(bar)
        # Assert
        np.testing.assert_array_equal(selected, [False, False, True, True])

    def test_at_least_one_symbol_is_kept_when_anything_is_positive(self):
        # Arrange - ceil(2 * 0.01) rounds up rather than selecting nothing at
        # all, which would silently turn a strict rule into "hold cash".
        bar = make_bar([0.01, 0.02])
        # Act
        selected = TopFractionRule(0.01).select(bar)
        # Assert
        np.testing.assert_array_equal(selected, [False, True])

    def test_negative_predictions_are_never_kept(self):
        # Arrange - the top decile of an all-negative bar is still a loser.
        bar = make_bar([-0.05, -0.01])
        # Act / Assert
        self.assertFalse(TopFractionRule(0.5).select(bar).any())

    def test_keeping_everything_matches_the_positive_rule(self):
        bar = make_bar([0.01, -0.02, 0.03])
        np.testing.assert_array_equal(
            TopFractionRule(1.0).select(bar), PositivePredictionRule().select(bar)
        )

    def test_a_fraction_of_zero_is_rejected(self):
        with self.assertRaises(ValueError):
            TopFractionRule(0.0)

    def test_a_fraction_above_one_is_rejected(self):
        with self.assertRaises(ValueError):
            TopFractionRule(1.5)


class TestAbsoluteThresholdRule(unittest.TestCase):

    def test_predictions_below_the_threshold_are_excluded(self):
        # Arrange
        bar = make_bar([0.001, 0.01, 0.02])
        # Act
        selected = AbsoluteThresholdRule(0.01).select(bar)
        # Assert
        np.testing.assert_array_equal(selected, [False, True, True])

    def test_a_zero_threshold_matches_the_positive_rule(self):
        # Arrange - this degeneracy is why the rule is in the search at all.
        bar = make_bar([0.01, -0.02, 0.0])
        # Act / Assert
        np.testing.assert_array_equal(
            AbsoluteThresholdRule(0.0).select(bar),
            PositivePredictionRule().select(bar),
        )

    def test_a_threshold_nothing_reaches_selects_nothing(self):
        bar = make_bar([0.01, 0.02])
        self.assertFalse(AbsoluteThresholdRule(1.0).select(bar).any())

    def test_a_negative_threshold_is_rejected(self):
        # Arrange - it would read as permission to buy predicted losers.
        with self.assertRaises(ValueError):
            AbsoluteThresholdRule(-0.01)


class TestInformationRatioSelectionRule(unittest.TestCase):

    def test_uncertain_predictions_are_excluded(self):
        # Arrange - same prediction, different confidence. 0.01^2/0.001 = 0.1
        # passes; 0.01^2/1.0 = 0.0001 does not.
        bar = make_bar([0.01, 0.01], variances=[0.001, 1.0])
        # Act
        selected = InformationRatioSelectionRule(min_ratio=0.05).select(bar)
        # Assert
        np.testing.assert_array_equal(selected, [True, False])

    def test_a_confident_negative_prediction_is_still_excluded(self):
        # Arrange - the ratio squares the prediction, so a large negative scores
        # as well as a large positive. Only the explicit gate stops it.
        bar = make_bar([-0.05], variances=[0.0001])
        # Act / Assert
        self.assertFalse(
            InformationRatioSelectionRule(min_ratio=0.05).select(bar).any()
        )

    def test_zero_variance_does_not_divide_by_zero(self):
        # Arrange
        bar = make_bar([0.01], variances=[0.0])
        # Act
        selected = InformationRatioSelectionRule(min_ratio=0.05).select(bar)
        # Assert
        self.assertTrue(selected.all())

    def test_a_zero_minimum_matches_the_positive_rule(self):
        bar = make_bar([0.01, -0.02])
        np.testing.assert_array_equal(
            InformationRatioSelectionRule(0.0).select(bar),
            PositivePredictionRule().select(bar),
        )

    def test_adaptation_loosens_the_gate_while_capital_is_idle(self):
        # Arrange
        rule = InformationRatioSelectionRule(min_ratio=1.0, learning_rate=0.1)
        # Act
        rule.adapt(avg_return=0.01, avg_utilization=0.5)
        # Assert
        self.assertAlmostEqual(rule.min_ratio, 0.9)

    def test_adaptation_tightens_the_gate_when_losing_money(self):
        rule = InformationRatioSelectionRule(min_ratio=1.0, learning_rate=0.1)
        rule.adapt(avg_return=-0.01, avg_utilization=0.5)
        self.assertAlmostEqual(rule.min_ratio, 1.1)

    def test_a_zero_learning_rate_pins_the_gate(self):
        # Arrange - this is what live trading runs, so it has to hold still.
        rule = InformationRatioSelectionRule(min_ratio=0.02, learning_rate=0.0)
        # Act
        rule.adapt(avg_return=-0.5, avg_utilization=0.1)
        # Assert
        self.assertEqual(rule.min_ratio, 0.02)

    def test_a_negative_minimum_is_rejected(self):
        with self.assertRaises(ValueError):
            InformationRatioSelectionRule(min_ratio=-1.0)


class TestWeightingRules(unittest.TestCase):

    def test_equal_weight_ignores_the_prediction_size(self):
        # Arrange - a 10x stronger prediction gets the same share.
        bar = make_bar([0.10, 0.01, -0.01])
        selected = np.array([True, True, False])
        # Act
        weights = EqualWeight().weight(bar, selected)
        # Assert
        np.testing.assert_array_equal(weights, [1.0, 1.0, 0.0])

    def test_proportional_weight_follows_the_prediction(self):
        # Arrange
        bar = make_bar([0.03, 0.01])
        selected = np.array([True, True])
        # Act
        weights = ProportionalWeight(1.0).weight(bar, selected)
        # Assert
        np.testing.assert_allclose(weights, [0.03, 0.01])

    def test_aggressiveness_concentrates_into_the_strongest(self):
        # Arrange - squaring turns a 3:1 prediction ratio into 9:1.
        bar = make_bar([0.03, 0.01])
        selected = np.array([True, True])
        # Act
        weights = ProportionalWeight(2.0).weight(bar, selected)
        # Assert
        self.assertAlmostEqual(weights[0] / weights[1], 9.0)

    def test_weighting_never_resurrects_an_unselected_symbol(self):
        # Arrange - the selection rule has the final say; a strong prediction
        # that was filtered out must stay out.
        bar = make_bar([0.10, 0.01])
        selected = np.array([False, True])
        # Act / Assert
        self.assertEqual(ProportionalWeight(1.0).weight(bar, selected)[0], 0.0)
        self.assertEqual(InverseVarianceWeight().weight(bar, selected)[0], 0.0)

    def test_inverse_variance_favours_the_confident_symbol(self):
        # Arrange
        bar = make_bar([0.01, 0.01], variances=[0.001, 0.01])
        selected = np.array([True, True])
        # Act
        weights = InverseVarianceWeight().weight(bar, selected)
        # Assert
        self.assertAlmostEqual(weights[0] / weights[1], 10.0, places=3)

    def test_inverse_variance_survives_zero_variance(self):
        bar = make_bar([0.01], variances=[0.0])
        weights = InverseVarianceWeight().weight(bar, np.array([True]))
        self.assertTrue(np.isfinite(weights).all())

    def test_a_non_positive_aggressiveness_is_rejected(self):
        with self.assertRaises(ValueError):
            ProportionalWeight(0.0)


class TestStrategyPolicy(unittest.TestCase):

    def test_weights_sum_to_one_when_anything_is_held(self):
        # Arrange - cap lifted, so this is about normalisation rather than about
        # how much three symbols are allowed to deploy.
        policy = StrategyPolicy(
            PositivePredictionRule(), EqualWeight(), max_position_weight=1.0
        )
        bar = make_bar([0.01, 0.02, -0.01, 0.03])
        # Act
        weights = policy.apply(bar)
        # Assert
        self.assertAlmostEqual(weights.sum(), 1.0)

    def test_an_all_negative_bar_holds_nothing(self):
        # Arrange - going fully to cash is the correct answer, not an error.
        policy = StrategyPolicy(PositivePredictionRule(), EqualWeight())
        # Act
        weights = policy.apply(make_bar([-0.01, -0.02]))
        # Assert
        np.testing.assert_array_equal(weights, [0.0, 0.0])

    def test_an_empty_bar_returns_no_weights(self):
        policy = StrategyPolicy(PositivePredictionRule(), EqualWeight())
        self.assertEqual(len(policy.apply(make_bar([]))), 0)

    def test_no_position_exceeds_the_cap(self):
        # Arrange - one symbol would otherwise take the whole portfolio.
        policy = StrategyPolicy(
            PositivePredictionRule(), ProportionalWeight(1.0), max_position_weight=0.25
        )
        bar = make_bar([1.0, 0.01, 0.01, 0.01, 0.01])
        # Act
        weights = policy.apply(bar)
        # Assert
        self.assertLessEqual(weights.max(), 0.25 + 1e-9)

    def test_capped_weight_is_redistributed_rather_than_dropped(self):
        # Arrange - four symbols at a 0.25 cap must still deploy the full
        # portfolio; losing the excess to cash would be a silent drag.
        policy = StrategyPolicy(
            PositivePredictionRule(), ProportionalWeight(1.0), max_position_weight=0.25
        )
        bar = make_bar([1.0, 0.5, 0.4, 0.3])
        # Act
        weights = policy.apply(bar)
        # Assert
        self.assertAlmostEqual(weights.sum(), 1.0)

    def test_capping_works_on_a_frame_that_is_a_slice(self):
        # Arrange - df_ts always carries the parent frame's labels, so a
        # positional lookup read as a label raises KeyError. The cap path is the
        # only place that indexes by position, and only fires when a weight is
        # actually above the cap, which is how this stayed hidden.
        policy = StrategyPolicy(
            PositivePredictionRule(), ProportionalWeight(1.0), max_position_weight=0.25
        )
        bar = make_bar([1.0, 0.5, 0.4, 0.3], index=[7, 19, 23, 41])
        # Act
        weights = policy.apply(bar)
        # Assert
        self.assertAlmostEqual(weights.sum(), 1.0)
        self.assertLessEqual(weights.max(), 0.25 + 1e-9)

    def test_a_cap_too_small_to_deploy_everything_leaves_cash(self):
        # Arrange - two symbols capped at 0.25 can only hold half the portfolio.
        policy = StrategyPolicy(
            PositivePredictionRule(), EqualWeight(), max_position_weight=0.25
        )
        # Act
        weights = policy.apply(make_bar([0.01, 0.02]))
        # Assert
        self.assertAlmostEqual(weights.sum(), 0.5)

    def test_weights_line_up_with_the_rows_they_describe(self):
        # Arrange - the engine zips these onto df_ts by position, so an order
        # change here would buy the wrong symbols.
        policy = StrategyPolicy(
            TopFractionRule(0.5), EqualWeight(), max_position_weight=1.0
        )
        bar = make_bar([0.01, 0.09, 0.02, 0.08])
        # Act
        weights = policy.apply(bar)
        # Assert - the two strongest are rows 1 and 3
        np.testing.assert_allclose(weights, [0.0, 0.5, 0.0, 0.5])

    def test_adaptation_waits_for_enough_history(self):
        # Arrange - reacting to one bar would be reacting to noise.
        rule = InformationRatioSelectionRule(min_ratio=1.0, learning_rate=0.1)
        policy = StrategyPolicy(rule, EqualWeight())
        # Act
        for _ in range(4):
            policy.adapt(realized_return=-0.01, utilization=0.5)
        # Assert
        self.assertEqual(rule.min_ratio, 1.0)

    def test_adaptation_reaches_the_rules_once_there_is_history(self):
        # Arrange
        rule = InformationRatioSelectionRule(min_ratio=1.0, learning_rate=0.1)
        policy = StrategyPolicy(rule, EqualWeight())
        # Act
        for _ in range(5):
            policy.adapt(realized_return=-0.01, utilization=0.5)
        # Assert
        self.assertGreater(rule.min_ratio, 1.0)

    def test_a_cap_above_one_is_rejected(self):
        with self.assertRaises(ValueError):
            StrategyPolicy(PositivePredictionRule(), EqualWeight(), 1.5)

    def test_a_cap_of_zero_is_rejected(self):
        # Arrange - it would hold nothing, forever, silently.
        with self.assertRaises(ValueError):
            StrategyPolicy(PositivePredictionRule(), EqualWeight(), 0.0)


class TestNormalize(unittest.TestCase):

    def test_values_are_scaled_to_sum_to_one(self):
        np.testing.assert_allclose(normalize(np.array([1.0, 3.0])), [0.25, 0.75])

    def test_all_zeros_stay_zero_rather_than_dividing_by_zero(self):
        np.testing.assert_array_equal(normalize(np.zeros(3)), np.zeros(3))

    def test_an_empty_array_is_returned_empty(self):
        self.assertEqual(len(normalize(np.zeros(0))), 0)


if __name__ == "__main__":
    unittest.main()
