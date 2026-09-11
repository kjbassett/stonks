"""Unit tests for src/prediction/dataset.py."""

import os
import tempfile
import unittest

import numpy as np
import pandas as pd

from src.prediction.dataset import (
    NON_FEATURE_COLS,
    HybridDataset,
    NumericalDataset,
    create_datasets,
)
from src.prediction.pipeline_components import (
    get_num_x_columns,
    load_embedding_lookup,
    save_embedding_lookup,
)

EMBEDDING_DIM = 4


def _frame(n: int = 6) -> pd.DataFrame:
    """A preprocessed frame with metadata, a feature and a news slot."""
    return pd.DataFrame(
        {
            "symbol": ["AAA"] * n,
            "timestamp": np.arange(n, dtype=np.int64),
            "close": np.linspace(10.0, 20.0, n),
            "target": np.linspace(-1.0, 1.0, n),
            "range_pct": np.linspace(0.01, 0.05, n),
            "body_pct": np.linspace(-0.02, 0.02, n),
            "news1_id": ["a"] * n,
        }
    )


def _lookup() -> dict:
    return {"a": np.ones(EMBEDDING_DIM, dtype=np.float32)}


class TestCloseIsMetadataNotAFeature(unittest.TestCase):
    """close is needed downstream but must not reach the model as an input.

    Standardised against pooled cross-company statistics it encodes a company's
    price level, which is an identity proxy rather than a directional signal.
    """

    def test_close_is_declared_a_non_feature(self):
        self.assertIn("close", NON_FEATURE_COLS)

    def test_hybrid_dataset_excludes_close_from_features(self):
        # Arrange - 2 real features + 4 embedding dims, close excluded.
        dataset = HybridDataset(_frame(), _lookup())
        # Act
        x, _y, _w, _meta = dataset[0]
        # Assert
        self.assertEqual(len(x), 2 + EMBEDDING_DIM)

    def test_numerical_dataset_excludes_close_from_features(self):
        # Arrange
        dataset = NumericalDataset(_frame().drop(columns=["news1_id"]))
        # Act
        x, _y, _w, _meta = dataset[0]
        # Assert
        self.assertEqual(len(x), 2)

    def test_close_is_still_available_as_metadata(self):
        # Arrange - raw_price_data, unscale_data and the trading engine need it.
        dataset = HybridDataset(_frame(), _lookup())
        # Act
        _x, _y, _w, meta = dataset[0]
        # Assert
        self.assertAlmostEqual(meta["close"], 10.0)

    def test_close_value_does_not_leak_into_the_feature_vector(self):
        # Arrange - a distinctive close would be visible if it were included.
        frame = _frame()
        frame["close"] = 999.0
        dataset = HybridDataset(frame, _lookup())
        # Act
        x, _y, _w, _meta = dataset[0]
        # Assert
        self.assertNotIn(999.0, [float(v) for v in x])


class TestFeatureCountMatchesDataset(unittest.TestCase):
    """get_num_x_columns sizes the model; a mismatch is a silent shape bug."""

    def test_declared_input_dim_matches_actual_hybrid_feature_width(self):
        # Arrange
        frame = _frame()
        lookup = _lookup()

        # Act
        declared = get_num_x_columns(
            frame,
            ignore_cols=sorted(NON_FEATURE_COLS),
            num_news=1,
            embedding_lookup=lookup,
        )
        actual = len(HybridDataset(frame, lookup)[0][0])

        # Assert
        self.assertEqual(declared, actual)

    def test_mismatch_appears_if_close_is_counted_as_a_feature(self):
        # Arrange - proves the test above would catch the drift it guards
        # against, rather than passing for an unrelated reason.
        frame = _frame()
        lookup = _lookup()

        # Act
        stale = get_num_x_columns(
            frame,
            ignore_cols=["symbol", "timestamp", "target"],
            num_news=1,
            embedding_lookup=lookup,
        )
        actual = len(HybridDataset(frame, lookup)[0][0])

        # Assert
        self.assertEqual(stale, actual + 1)



class TestEmbeddingLookupPersistence(unittest.TestCase):
    """The lookup must round-trip as one file, not one file per embedding."""

    def _lookup(self, n: int = 5, dim: int = 4) -> dict:
        return {f"id{i}": np.arange(dim, dtype=np.float32) + i for i in range(n)}

    def test_saves_a_single_archive(self):
        # Arrange - ThePickler's generic path writes one pickle per array, which
        # produced 17,255 files for a single organism.
        with tempfile.TemporaryDirectory() as folder:
            # Act
            save_embedding_lookup(folder, "embedding_lookup", self._lookup())
            # Assert
            self.assertEqual(len(os.listdir(folder)), 1)

    def test_round_trips_every_embedding(self):
        # Arrange
        lookup = self._lookup()
        with tempfile.TemporaryDirectory() as folder:
            # Act
            name = save_embedding_lookup(folder, "embedding_lookup", lookup)
            restored = load_embedding_lookup(folder, name)
        # Assert
        self.assertEqual(sorted(restored), sorted(lookup))
        for key, value in lookup.items():
            np.testing.assert_array_equal(restored[key], value)

    def test_empty_lookup_round_trips(self):
        with tempfile.TemporaryDirectory() as folder:
            name = save_embedding_lookup(folder, "embedding_lookup", {})
            self.assertEqual(load_embedding_lookup(folder, name), {})

if __name__ == "__main__":
    unittest.main()


class TestSampleWeightsAreControllable(unittest.IsolatedAsyncioTestCase):
    """create_datasets ignored its own use_weights for the training split.

    It passed a hardcoded True, so weighting was always on and the caller's
    setting did nothing -- including the model space's, which said False.
    """

    def frame(self, n=400):
        rng = np.random.default_rng(0)
        return pd.DataFrame({
            "symbol": ["A"] * n, "timestamp": range(n), "close": [10.0] * n,
            "target": rng.normal(0, 1, n), "feature": rng.normal(0, 1, n),
        })

    async def datasets(self, **kwargs):
        frame = self.frame()
        return await create_datasets(frame, test_data=frame, **kwargs)

    async def test_weighting_off_leaves_every_weight_at_one(self):
        # Arrange / Act
        train, _test, _val = await self.datasets(use_weights=False)
        # Assert
        self.assertEqual(float(train.weights.max()), 1.0)

    async def test_weighting_on_raises_the_rare_samples(self):
        # Arrange - inverse density, so the sparse tails outweigh the middle.
        train, _test, _val = await self.datasets(use_weights=True, max_weight=5.0)
        # Assert
        self.assertGreater(float(train.weights.max()), 1.0)

    async def test_the_cap_is_respected(self):
        train, _test, _val = await self.datasets(use_weights=True, max_weight=5.0)
        self.assertLessEqual(float(train.weights.max()), 5.0)

    async def test_a_higher_cap_admits_a_higher_weight(self):
        # Arrange - proves the cap is the binding constraint, not a coincidence.
        tight, _t, _v = await self.datasets(use_weights=True, max_weight=5.0)
        loose, _t2, _v2 = await self.datasets(use_weights=True, max_weight=10.0)
        # Assert
        self.assertGreater(float(loose.weights.max()), float(tight.weights.max()))

    async def test_validation_is_never_weighted(self):
        # Arrange - a weighted validation loss would not be comparable across
        # organisms that weight differently.
        _train, test, validation = await self.datasets(use_weights=True, max_weight=10.0)
        # Assert
        self.assertEqual(float(test.weights.max()), 1.0)
        self.assertEqual(float(validation.weights.max()), 1.0)
