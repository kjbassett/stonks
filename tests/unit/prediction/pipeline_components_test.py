"""Unit tests for src/prediction/pipeline_components.py."""

import unittest

import pandas as pd

from src.prediction.pipeline_components import filter_out_missing_data



class TestIgnoreColsToleratesAbsentColumns(unittest.TestCase):
    """Which columns exist is a hyperparameter, so a caller cannot know.

    The news columns appear only when num_news is above zero. Naming them in
    ignore_cols used to raise a KeyError the moment the search turned news off,
    which is how a 24-organism run died on its first organism.
    """

    def frame(self):
        return pd.DataFrame({
            "symbol": ["A", "B"],
            "timestamp": [1, 2],
            "target": [0.1, 0.2],
            "feature": [1.0, None],
        })

    def test_an_absent_ignore_column_is_skipped(self):
        # Arrange / Act
        out = filter_out_missing_data(
            self.frame(), 0.5,
            ignore_cols=["symbol", "timestamp", "news1_id"],
            no_tolerance_cols=["target"])
        # Assert
        self.assertEqual(len(out), 1)

    def test_the_present_ignore_columns_still_do_their_job(self):
        # Arrange - a row that is all-null outside the ignored columns must
        # still be dropped, so the relaxation cannot become a no-op.
        frame = self.frame()
        frame.loc[1, "feature"] = None
        # Act
        out = filter_out_missing_data(
            frame, 0.5, ignore_cols=["symbol", "timestamp", "news1_id"],
            no_tolerance_cols=["target"])
        # Assert
        self.assertEqual(len(out), 1)

    def test_every_column_surviving_is_still_returned(self):
        out = filter_out_missing_data(
            self.frame(), 0.9, ignore_cols=["symbol", "nope"],
            no_tolerance_cols=["target"])
        self.assertEqual(set(out.columns), {"symbol", "timestamp", "target", "feature"})

    def test_an_absent_no_tolerance_column_still_raises(self):
        # Arrange - naming a column whose nulls must drop a row is an assertion
        # that it exists. Silently skipping it would let a run train with no
        # target filter at all.
        with self.assertRaises(KeyError):
            filter_out_missing_data(
                self.frame(), 0.5, ignore_cols=["symbol"],
                no_tolerance_cols=["target", "not_a_column"])

    def test_no_ignore_columns_at_all_is_fine(self):
        out = filter_out_missing_data(self.frame(), 0.9, ignore_cols=None)
        self.assertEqual(len(out), 2)


if __name__ == "__main__":
    unittest.main()
