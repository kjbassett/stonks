import unittest

import numpy as np
import pandas as pd

from src.ml_diagnostics.checks import (
    LOSS_SPIKE_FAIL_MULTIPLIER,
    LOSS_SPIKE_ROLLING_WINDOW,
    LOSS_SPIKE_WARN_MULTIPLIER,
    NEAR_CONSTANT_RANGE_FAIL,
    NEAR_CONSTANT_RANGE_WARN,
    OUTLIER_FRACTION_FAIL,
    OUTLIER_FRACTION_WARN,
    OUTLIER_Z_THRESHOLD,
    _check_outlier_fraction,
    _check_post_scale_range,
    compute_classification_metrics,
    compute_within_bar_rank_correlation,
    MIN_SYMBOLS_PER_BAR,
    check_features,
    check_loss_spikes,
    run_data_quality_checks,
)


class TestCheckPostScaleRange(unittest.TestCase):
    # --- happy path ---

    def test_normal_spread_passes(self):
        values = np.linspace(-3.0, 3.0, 1000)
        result = _check_post_scale_range("col", values)
        self.assertEqual(result["status"], "pass")
        self.assertGreater(result["value"], NEAR_CONSTANT_RANGE_WARN)

    # --- edge cases ---

    def test_near_constant_fails(self):
        values = np.full(500, 0.5) + np.random.default_rng(0).normal(0, 1e-6, 500)
        result = _check_post_scale_range("col", values)
        self.assertEqual(result["status"], "fail")
        self.assertLess(result["value"], NEAR_CONSTANT_RANGE_FAIL)

    def test_low_variance_warns(self):
        # spread deliberately between FAIL and WARN thresholds
        values = np.linspace(0.0, NEAR_CONSTANT_RANGE_WARN * 0.5, 1000)
        result = _check_post_scale_range("col", values)
        self.assertEqual(result["status"], "warn")

    def test_single_value_returns_pass(self):
        result = _check_post_scale_range("col", np.array([1.0]))
        self.assertEqual(result["status"], "pass")

    # --- invalid input ---

    def test_empty_array_returns_pass(self):
        result = _check_post_scale_range("col", np.array([]))
        self.assertEqual(result["status"], "pass")


class TestCheckOutlierFraction(unittest.TestCase):
    # --- happy path ---

    def test_no_outliers_passes(self):
        rng = np.random.default_rng(42)
        values = rng.normal(0, 1, 10000)
        result = _check_outlier_fraction("col", values)
        self.assertEqual(result["status"], "pass")

    # --- edge cases ---

    def test_high_outlier_fraction_fails(self):
        # force > OUTLIER_FRACTION_FAIL fraction above threshold
        n = 10000
        n_outliers = int(n * (OUTLIER_FRACTION_FAIL + 0.01))
        values = np.concatenate([
            np.zeros(n - n_outliers),
            np.full(n_outliers, OUTLIER_Z_THRESHOLD + 1.0),
        ])
        result = _check_outlier_fraction("col", values)
        self.assertEqual(result["status"], "fail")

    def test_moderate_outlier_fraction_warns(self):
        n = 10000
        mid = (OUTLIER_FRACTION_WARN + OUTLIER_FRACTION_FAIL) / 2
        n_outliers = int(n * mid)
        values = np.concatenate([
            np.zeros(n - n_outliers),
            np.full(n_outliers, OUTLIER_Z_THRESHOLD + 1.0),
        ])
        result = _check_outlier_fraction("col", values)
        self.assertEqual(result["status"], "warn")

    def test_empty_array_returns_pass(self):
        result = _check_outlier_fraction("col", np.array([]))
        self.assertEqual(result["status"], "pass")

    # --- invalid input ---

    def test_all_extreme_values_fails(self):
        values = np.full(100, OUTLIER_Z_THRESHOLD + 10.0)
        result = _check_outlier_fraction("col", values)
        self.assertEqual(result["status"], "fail")
        self.assertAlmostEqual(result["value"], 1.0)


class TestCheckFeatures(unittest.TestCase):
    def _make_df(self, **cols) -> pd.DataFrame:
        return pd.DataFrame(cols)

    # --- happy path ---

    def test_normal_columns_all_pass(self):
        rng = np.random.default_rng(0)
        df = self._make_df(
            a=rng.normal(0, 1, 1000),
            b=rng.normal(0, 1, 1000),
        )
        report = check_features(df)
        self.assertTrue(all(v["status"] == "pass" for v in report.values()))

    def test_report_contains_both_checks(self):
        df = self._make_df(x=np.linspace(-3, 3, 200))
        report = check_features(df)
        self.assertIn("x", report)
        self.assertIn("post_scale_range", report["x"])
        self.assertIn("outlier_fraction", report["x"])

    # --- edge cases ---

    def test_near_constant_column_fails(self):
        df = self._make_df(flat=np.full(500, 0.0))
        report = check_features(df)
        self.assertEqual(report["flat"]["status"], "fail")

    def test_ignore_cols_excluded(self):
        df = self._make_df(
            symbol=pd.Categorical(["A"] * 100),
            price=np.linspace(-2, 2, 100),
        )
        report = check_features(df, ignore_cols=["symbol"])
        self.assertNotIn("symbol", report)
        self.assertIn("price", report)

    def test_non_numeric_cols_skipped_automatically(self):
        df = self._make_df(
            label=["cat"] * 100,
            value=np.linspace(-2, 2, 100),
        )
        report = check_features(df)
        self.assertNotIn("label", report)

    # --- invalid input ---

    def test_empty_dataframe_returns_empty_report(self):
        report = check_features(pd.DataFrame())
        self.assertEqual(report, {})


class TestCheckLossSpikes(unittest.TestCase):
    def _smooth_loss(self, n: int = 500) -> list:
        """Decreasing loss with no spikes."""
        return list(np.linspace(10.0, 0.01, n) + np.random.default_rng(1).normal(0, 0.001, n))

    def _spiked_loss(self, n: int = 500, spike_at: int = 300) -> list:
        """Decreasing loss with one massive spike."""
        arr = np.linspace(10.0, 0.01, n)
        arr[spike_at] = arr[spike_at - 1] * (LOSS_SPIKE_FAIL_MULTIPLIER + 50)
        return list(arr)

    # --- happy path ---

    def test_smooth_loss_passes(self):
        result = check_loss_spikes(self._smooth_loss())
        self.assertEqual(result["train"]["status"], "pass")

    def test_val_loss_included_when_provided(self):
        result = check_loss_spikes(self._smooth_loss(), val_loss_history=self._smooth_loss())
        self.assertIn("train", result)
        self.assertIn("val", result)

    # --- edge cases ---

    def test_spike_in_train_fails(self):
        result = check_loss_spikes(self._spiked_loss())
        self.assertEqual(result["train"]["status"], "fail")

    def test_spike_ratio_recorded_in_value(self):
        result = check_loss_spikes(self._spiked_loss())
        self.assertGreater(result["train"]["value"], LOSS_SPIKE_FAIL_MULTIPLIER)

    def test_too_few_batches_passes(self):
        short = [1.0] * (LOSS_SPIKE_ROLLING_WINDOW - 1)
        result = check_loss_spikes(short)
        self.assertEqual(result["train"]["status"], "pass")

    def test_empty_train_history_returns_empty_dict(self):
        result = check_loss_spikes([])
        self.assertNotIn("train", result)

    # --- invalid input ---

    def test_none_val_history_ignored(self):
        result = check_loss_spikes(self._smooth_loss(), val_loss_history=None)
        self.assertNotIn("val", result)

    def test_warn_multiplier_in_warn_range(self):
        n = 500
        arr = np.full(n, 1.0)
        # spike at 400, just above warn but below fail
        arr[400] = LOSS_SPIKE_WARN_MULTIPLIER * 5 + 1
        result = check_loss_spikes(list(arr))
        self.assertIn(result["train"]["status"], ("warn", "fail"))


class TestRunDataQualityChecks(unittest.TestCase):
    def _good_data(self) -> pd.DataFrame:
        rng = np.random.default_rng(7)
        return pd.DataFrame({
            "feature_a": rng.normal(0, 1, 500),
            "feature_b": rng.normal(0, 1, 500),
            "symbol": ["X"] * 500,
            "timestamp": list(range(500)),
            "target": rng.normal(0, 1, 500),
        })

    def _good_loss(self, n: int = 500) -> list:
        return list(np.linspace(5.0, 0.01, n))

    # --- happy path ---

    def test_good_data_overall_pass(self):
        report = run_data_quality_checks(self._good_data(), self._good_loss())
        self.assertEqual(report["overall_status"], "pass")

    def test_report_has_required_keys(self):
        report = run_data_quality_checks(self._good_data(), self._good_loss())
        for key in ("overall_status", "feature_checks", "loss_spike_check", "summary"):
            self.assertIn(key, report)

    def test_ignored_cols_absent_from_feature_checks(self):
        report = run_data_quality_checks(self._good_data(), self._good_loss())
        feature_cols = set(report["feature_checks"].keys())
        self.assertNotIn("symbol", feature_cols)
        self.assertNotIn("timestamp", feature_cols)
        self.assertNotIn("target", feature_cols)

    # --- edge cases ---

    def test_near_constant_feature_yields_fail_overall(self):
        df = self._good_data()
        df["feature_a"] = 0.0
        report = run_data_quality_checks(df, self._good_loss())
        self.assertEqual(report["overall_status"], "fail")

    def test_loss_spike_escalates_overall_status(self):
        n = 500
        arr = np.linspace(5.0, 0.01, n)
        arr[400] = arr[399] * (LOSS_SPIKE_FAIL_MULTIPLIER + 50)
        report = run_data_quality_checks(self._good_data(), list(arr))
        self.assertEqual(report["loss_spike_check"]["train"]["status"], "fail")
        self.assertEqual(report["overall_status"], "fail")

    # --- invalid input ---

    def test_custom_ignore_cols_respected(self):
        df = self._good_data()
        df["my_id"] = 0.0  # near-constant numeric, should be ignored
        report = run_data_quality_checks(
            df, self._good_loss(), ignore_cols=["symbol", "timestamp", "target", "my_id"]
        )
        self.assertNotIn("my_id", report["feature_checks"])


class TestComputeClassificationMetrics(unittest.TestCase):
    def _make_predictions(self, pred, target) -> pd.DataFrame:
        return pd.DataFrame({"prediction": pred, "target": target})

    # --- happy path ---

    def test_perfect_classifier_has_precision_recall_one(self):
        pred =   [1.0,  1.0, -1.0, -1.0]
        target = [1.0,  1.0, -1.0, -1.0]
        m = compute_classification_metrics(self._make_predictions(pred, target))
        self.assertAlmostEqual(m["precision"], 1.0)
        self.assertAlmostEqual(m["recall"], 1.0)
        self.assertAlmostEqual(m["accuracy"], 1.0)
        self.assertAlmostEqual(m["f1_score"], 1.0)

    def test_worst_classifier_all_false_positives(self):
        pred =   [1.0,  1.0,  1.0,  1.0]
        target = [-1.0, -1.0, -1.0, -1.0]
        m = compute_classification_metrics(self._make_predictions(pred, target))
        self.assertAlmostEqual(m["true_positive_pct"], 0.0)
        self.assertAlmostEqual(m["false_positive_pct"], 1.0)
        self.assertAlmostEqual(m["accuracy"], 0.0)
        self.assertAlmostEqual(m["f1_score"], 0.0)

    def test_mixed_results_metrics_sum_to_one(self):
        pred =   [1.0, 1.0, -1.0, -1.0]
        target = [1.0, -1.0,  1.0, -1.0]
        m = compute_classification_metrics(self._make_predictions(pred, target))
        total = m["true_positive_pct"] + m["false_positive_pct"] + m["true_negative_pct"] + m["false_negative_pct"]
        self.assertAlmostEqual(total, 1.0)

    # --- edge cases ---

    def test_no_positive_predictions_precision_zero(self):
        pred =   [-1.0, -1.0, -1.0]
        target = [ 1.0, -1.0, -1.0]
        m = compute_classification_metrics(self._make_predictions(pred, target))
        self.assertAlmostEqual(m["precision"], 0.0)
        self.assertAlmostEqual(m["f1_score"], 0.0)

    def test_all_positive_targets_recall_one(self):
        pred =   [1.0, 1.0, 1.0]
        target = [1.0, 1.0, 1.0]
        m = compute_classification_metrics(self._make_predictions(pred, target))
        self.assertAlmostEqual(m["recall"], 1.0)
        self.assertAlmostEqual(m["true_negative_pct"], 0.0)

    # --- invalid input ---

    def test_empty_dataframe_returns_empty_dict(self):
        df = pd.DataFrame({"prediction": [], "target": []})
        m = compute_classification_metrics(df)
        self.assertEqual(m, {})

    def test_predictions_with_nans_ignored(self):
        pred =   [1.0, float("nan"), -1.0]
        target = [1.0, 1.0,          -1.0]
        m = compute_classification_metrics(self._make_predictions(pred, target))
        self.assertEqual(m["n"], 2)

    def test_classification_metrics_included_in_report_when_predictions_passed(self):
        df = pd.DataFrame({
            "feature_a": np.random.default_rng(1).normal(0, 1, 300),
            "symbol": ["X"] * 300,
            "timestamp": list(range(300)),
            "target": np.random.default_rng(2).normal(0, 1, 300),
        })
        preds = pd.DataFrame({
            "prediction": np.random.default_rng(3).normal(0, 1, 300),
            "target": np.random.default_rng(4).normal(0, 1, 300),
        })
        report = run_data_quality_checks(df, list(np.linspace(5, 0.01, 300)), predictions=preds)
        self.assertIn("classification_metrics", report)
        self.assertIn("f1_score", report["classification_metrics"])

    def test_no_predictions_excludes_classification_metrics(self):
        df = pd.DataFrame({
            "feature_a": np.random.default_rng(5).normal(0, 1, 300),
            "symbol": ["X"] * 300,
            "timestamp": list(range(300)),
            "target": np.random.default_rng(6).normal(0, 1, 300),
        })
        report = run_data_quality_checks(df, list(np.linspace(5, 0.01, 300)))
        self.assertNotIn("classification_metrics", report)


if __name__ == "__main__":
    unittest.main()


class TestLossSpikesAcceptsPairedHistories(unittest.TestCase):
    """val_loss_history stores (step, loss); train_loss_history stores losses.

    A guard returns early below LOSS_SPIKE_ROLLING_WINDOW entries, so the
    mismatch stayed hidden until an organism trained past 100 validations and
    the 2-D array reached pd.Series. That killed a run 21 hours in.
    """

    def paired(self, n, loss=0.5):
        return [(i * 1000, loss) for i in range(n)]

    def flat(self, n, loss=0.5):
        return [loss] * n

    def test_a_long_paired_history_is_accepted(self):
        # Arrange - 152 entries is what crashed the run.
        result = check_loss_spikes(self.flat(152), self.paired(152))
        # Assert
        self.assertIn("val", result)

    def test_the_loss_is_read_not_the_step(self):
        # Arrange - steps climb into the thousands, so reading them as losses
        # would report an enormous spike ratio.
        result = check_loss_spikes(self.flat(152), self.paired(152))
        # Assert - a flat loss has no spike
        self.assertEqual(result["val"]["status"], "pass")

    def test_a_spike_in_a_paired_history_is_still_caught(self):
        # Arrange - the fix must not blind the check.
        history = self.paired(152)
        history[-1] = (152000, 500.0)
        # Act
        result = check_loss_spikes(self.flat(152), history)
        # Assert
        self.assertEqual(result["val"]["status"], "fail")

    def test_a_short_paired_history_still_returns_early(self):
        # Arrange - below the window there are too few points to judge.
        result = check_loss_spikes(self.flat(10), self.paired(10))
        self.assertIn("too few", result["val"]["message"])

    def test_an_empty_history_is_skipped(self):
        result = check_loss_spikes([], [])
        self.assertEqual(result, {})


class TestWithinBarRankCorrelation(unittest.TestCase):
    """What the strategy consumes: the ordering of symbols inside one bar."""

    def frame(self, prediction, target, timestamps=None, n_bars=25, n_symbols=16):
        if timestamps is None:
            # Real bars end on the hour, and the metric groups by the hour.
            timestamps = np.repeat(np.arange(1, n_bars + 1) * 3600, n_symbols)
        return pd.DataFrame({"timestamp": timestamps, "prediction": prediction,
                             "target": target})

    def random_target(self, n, seed=0):
        return np.random.default_rng(seed).normal(0, 1, n)

    def test_a_perfect_ranking_scores_one(self):
        # Arrange
        target = self.random_target(400)
        # Act / Assert
        self.assertAlmostEqual(
            compute_within_bar_rank_correlation(self.frame(target, target)), 1.0)

    def test_an_inverted_ranking_scores_minus_one(self):
        target = self.random_target(400)
        self.assertAlmostEqual(
            compute_within_bar_rank_correlation(self.frame(-target, target)), -1.0)

    def test_a_random_ranking_scores_near_zero(self):
        target = self.random_target(4000)
        noise = self.random_target(4000, seed=1)
        result = compute_within_bar_rank_correlation(
            self.frame(noise, target, n_bars=250))
        self.assertLess(abs(result), 0.1)

    def test_a_constant_prediction_scores_zero(self):
        # Arrange - the failure mode this metric exists to expose: a model that
        # predicts the same thing for everything ranks nothing.
        target = self.random_target(400)
        result = compute_within_bar_rank_correlation(
            self.frame(np.zeros(400), target))
        # Assert
        self.assertEqual(result, 0.0)

    def test_ordering_is_judged_within_a_bar_not_across_bars(self):
        # Arrange - two bars, each ranked perfectly internally, but with
        # opposite levels. A global correlation would be dragged down; a
        # within-bar one should not be.
        frame = pd.DataFrame({
            "timestamp": [3600] * 12 + [7200] * 12,
            "prediction": list(range(12)) * 2,
            "target": list(range(10, 22)) + list(range(-30, -18)),
        })
        # Assert
        self.assertAlmostEqual(compute_within_bar_rank_correlation(frame), 1.0)

    def test_a_bar_with_too_few_symbols_is_skipped(self):
        # Arrange - a handful of symbols rank against each other by luck.
        few = MIN_SYMBOLS_PER_BAR - 1
        frame = pd.DataFrame({"timestamp": [3600] * few,
                              "prediction": np.arange(few, dtype=float),
                              "target": np.arange(few, dtype=float)})
        self.assertEqual(compute_within_bar_rank_correlation(frame), 0.0)

    def test_symbols_in_one_hour_are_ranked_together(self):
        # Arrange - the bug this guards: a bar is stamped with its last trade,
        # so the same hour arrives as many timestamps. Ranked apart, these two
        # halves each score +1; ranked together, they score -1.
        symbols = MIN_SYMBOLS_PER_BAR
        frame = pd.DataFrame({
            "timestamp": [3540] * symbols + [3500] * symbols,
            "prediction": list(range(symbols)) + list(range(symbols, 2 * symbols)),
            "target": list(range(symbols, 0, -1)) + list(range(0, -symbols, -1)),
        })
        # Assert
        self.assertAlmostEqual(compute_within_bar_rank_correlation(frame), -1.0)

    def test_missing_columns_yield_zero(self):
        # Arrange - invalid input: live predictions have no target.
        frame = pd.DataFrame({"timestamp": [1, 1], "prediction": [1.0, 2.0]})
        self.assertEqual(compute_within_bar_rank_correlation(frame), 0.0)

    def test_an_empty_frame_yields_zero(self):
        self.assertEqual(compute_within_bar_rank_correlation(
            pd.DataFrame(columns=["timestamp", "prediction", "target"])), 0.0)
