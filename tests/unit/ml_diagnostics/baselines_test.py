"""Unit tests for src/ml_diagnostics/baselines.py."""

import json
import os
import tempfile
import unittest

import numpy as np
import pandas as pd

from src.ml_diagnostics.baselines import (
    compare_baselines,
    load_embedding_features,
    load_organism_frames,
    score_predictions,
    select_feature_columns,
)


def _signal_frame(n: int, noise: float, seed: int) -> pd.DataFrame:
    """Build a frame whose target is a linear function of one feature plus noise."""
    rng = np.random.default_rng(seed)
    useful = rng.normal(size=n)
    return pd.DataFrame(
        {
            "symbol": ["AAA"] * n,
            "timestamp": np.arange(n),
            "useful": useful,
            "noise_feature": rng.normal(size=n),
            "target": useful + rng.normal(scale=noise, size=n),
        }
    )


class TestSelectFeatureColumns(unittest.TestCase):
    def test_excludes_identifiers_and_target(self):
        # Arrange
        df = _signal_frame(10, 0.1, seed=0)
        # Act
        cols = select_feature_columns(df)
        # Assert
        self.assertEqual(cols, ["noise_feature", "useful"])

    def test_excludes_non_numeric_columns(self):
        # Arrange
        df = _signal_frame(10, 0.1, seed=0)
        df["category"] = "x"
        # Act / Assert
        self.assertNotIn("category", select_feature_columns(df))

    def test_empty_frame_yields_no_features(self):
        self.assertEqual(select_feature_columns(pd.DataFrame()), [])


class TestScorePredictions(unittest.TestCase):
    def test_perfect_prediction_scores_r2_of_one(self):
        # Arrange
        y = np.array([-2.0, -1.0, 1.0, 2.0])
        # Act
        result = score_predictions(y, y)
        # Assert
        self.assertAlmostEqual(result["r2"], 1.0)
        self.assertAlmostEqual(result["directional_accuracy"], 1.0)

    def test_predicting_the_mean_scores_r2_of_zero(self):
        # Arrange - this is the bar. r2 <= 0 means no skill.
        y = np.array([-2.0, -1.0, 1.0, 2.0])
        # Act
        result = score_predictions(y, np.full_like(y, y.mean()))
        # Assert
        self.assertAlmostEqual(result["r2"], 0.0)

    def test_worse_than_the_mean_scores_negative_r2(self):
        # Arrange
        y = np.array([-2.0, -1.0, 1.0, 2.0])
        # Act
        result = score_predictions(y, -y)
        # Assert
        self.assertLess(result["r2"], 0.0)

    def test_edge_is_zero_when_matching_the_majority_baseline(self):
        # Arrange - 3 of 4 targets positive; always predicting up matches the
        # majority rate exactly, so the edge must be zero, not +75 points.
        y = np.array([-1.0, 1.0, 1.0, 1.0])
        # Act
        result = score_predictions(y, np.ones_like(y))
        # Assert
        self.assertAlmostEqual(result["majority_baseline"], 0.75)
        self.assertAlmostEqual(result["directional_accuracy"], 0.75)
        self.assertAlmostEqual(result["edge_pp"], 0.0)

    def test_edge_is_negative_when_worse_than_always_guessing_up(self):
        # Arrange
        y = np.array([-1.0, 1.0, 1.0, 1.0])
        # Act
        result = score_predictions(y, np.array([1.0, -1.0, -1.0, 1.0]))
        # Assert
        self.assertLess(result["edge_pp"], 0.0)

    def test_constant_target_yields_nan_r2_rather_than_dividing_by_zero(self):
        result = score_predictions(np.ones(4), np.ones(4))
        self.assertTrue(np.isnan(result["r2"]))


class TestCompareBaselines(unittest.TestCase):
    def test_detects_signal_when_signal_exists(self):
        # Arrange - the critical test. If these metrics cannot find a planted
        # linear relationship, a "no skill" verdict on real data proves nothing.
        train = _signal_frame(600, noise=0.2, seed=1)
        test = _signal_frame(300, noise=0.2, seed=2)

        # Act
        results = compare_baselines(train, test)

        # Assert
        self.assertGreater(results.loc["ridge", "r2"], 0.8)
        self.assertGreater(results.loc["gradient_boosting", "r2"], 0.5)

    def test_reports_no_skill_when_target_is_pure_noise(self):
        # Arrange - features carry nothing, which is the hypothesis under test
        # for the real pipeline.
        rng = np.random.default_rng(3)
        def noise_frame(n):
            return pd.DataFrame({
                "symbol": ["AAA"] * n,
                "timestamp": np.arange(n),
                "a": rng.normal(size=n),
                "b": rng.normal(size=n),
                "target": rng.normal(size=n),
            })

        # Act
        results = compare_baselines(noise_frame(600), noise_frame(300))

        # Assert
        self.assertLess(results.loc["ridge", "r2"], 0.05)
        self.assertLess(results.loc["mean", "r2"], 0.05)

    def test_mean_baseline_is_always_present_as_the_reference(self):
        results = compare_baselines(_signal_frame(200, 0.2, 4), _signal_frame(100, 0.2, 5))
        self.assertIn("mean", results.index)

    def test_missing_target_column_raises_value_error(self):
        # Arrange
        train = _signal_frame(50, 0.2, 6).drop(columns=["target"])
        # Act / Assert
        with self.assertRaises(ValueError):
            compare_baselines(train, _signal_frame(50, 0.2, 7))

    def test_features_absent_from_test_are_skipped(self):
        # Arrange - guards against a shape mismatch when one-hot encoding
        # produces a column in train that never appears in test.
        train = _signal_frame(300, 0.2, 8)
        train["train_only"] = 1.0
        # Act
        results = compare_baselines(train, _signal_frame(150, 0.2, 9))
        # Assert
        self.assertGreater(results.loc["ridge", "r2"], 0.8)


class TestLoadEmbeddingFeatures(unittest.TestCase):
    def _organism_with_embeddings(self, folder: str, vectors: dict) -> None:
        import pickle

        lookup = {}
        for news_id, vec in vectors.items():
            name = f"{news_id}.pkl"
            with open(os.path.join(folder, name), "wb") as f:
                pickle.dump(np.asarray(vec, dtype=np.float32), f)
            lookup[news_id] = name
        with open(os.path.join(folder, "knowledge.json"), "w") as f:
            json.dump({"embedding_lookup": lookup}, f)

    def test_returns_one_column_per_embedding_dimension(self):
        # Arrange
        with tempfile.TemporaryDirectory() as folder:
            self._organism_with_embeddings(folder, {"a": [1.0, 2.0, 3.0]})
            ids = pd.Series(["a", "a"])
            # Act
            result = load_embedding_features(folder, ids)
        # Assert
        self.assertEqual(list(result.columns), ["emb_0", "emb_1", "emb_2"])
        self.assertEqual(result.iloc[0].tolist(), [1.0, 2.0, 3.0])

    def test_unknown_and_missing_ids_become_zero_vectors(self):
        # Arrange - matches HybridDataset, which zero-fills rows with no article.
        with tempfile.TemporaryDirectory() as folder:
            self._organism_with_embeddings(folder, {"a": [1.0, 2.0]})
            ids = pd.Series(["a", "unknown", None])
            # Act
            result = load_embedding_features(folder, ids)
        # Assert
        self.assertEqual(result.iloc[1].tolist(), [0.0, 0.0])
        self.assertEqual(result.iloc[2].tolist(), [0.0, 0.0])

    def test_organism_without_embeddings_yields_no_columns(self):
        with tempfile.TemporaryDirectory() as folder:
            with open(os.path.join(folder, "knowledge.json"), "w") as f:
                json.dump({}, f)
            result = load_embedding_features(folder, pd.Series(["a", "b"]))
        self.assertEqual(len(result.columns), 0)
        self.assertEqual(len(result), 2)

    def test_index_is_preserved_for_safe_concatenation(self):
        # Arrange - a misaligned index would silently scramble rows on concat.
        with tempfile.TemporaryDirectory() as folder:
            self._organism_with_embeddings(folder, {"a": [1.0]})
            ids = pd.Series(["a", "a"], index=[7, 9])
            # Act
            result = load_embedding_features(folder, ids)
        # Assert
        self.assertEqual(result.index.tolist(), [7, 9])


class TestLoadOrganismFrames(unittest.TestCase):
    def test_reads_frames_named_by_knowledge_json(self):
        # Arrange
        with tempfile.TemporaryDirectory() as folder:
            pd.DataFrame({"target": [1.0]}).to_csv(os.path.join(folder, "tr.csv"), index=False)
            pd.DataFrame({"target": [2.0]}).to_csv(os.path.join(folder, "te.csv"), index=False)
            with open(os.path.join(folder, "knowledge.json"), "w") as f:
                json.dump({"train_data": "tr.csv", "test_data": "te.csv"}, f)

            # Act
            train, test = load_organism_frames(folder)

        # Assert
        self.assertEqual(train["target"].tolist(), [1.0])
        self.assertEqual(test["target"].tolist(), [2.0])

    def test_missing_knowledge_file_raises(self):
        with tempfile.TemporaryDirectory() as folder:
            with self.assertRaises(FileNotFoundError):
                load_organism_frames(folder)

    def test_knowledge_without_train_data_raises(self):
        with tempfile.TemporaryDirectory() as folder:
            with open(os.path.join(folder, "knowledge.json"), "w") as f:
                json.dump({"test_data": "te.csv"}, f)
            with self.assertRaises(KeyError):
                load_organism_frames(folder)


if __name__ == "__main__":
    unittest.main()
