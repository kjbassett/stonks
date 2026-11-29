"""Unit tests for src/prediction/pipeline_components.py."""

import os
import shutil
import tempfile
import unittest
import warnings
from unittest.mock import AsyncMock, MagicMock, patch

import numpy as np
import pandas as pd

from src.prediction.pipeline_components import (
    NO_EMBEDDINGS,
    filter_out_missing_data,
    keep_rows_with_news,
    load_data,
    load_embedding_lookup,
    save_embedding_lookup,
    scale_data,
)


class TestTrainingUniverse(unittest.IsolatedAsyncioTestCase):
    """Training saw every company; the strategy can only trade the watchlist.

    Learning from thin names it will never buy spends the model's capacity on
    moves that are almost entirely their own noise.
    """

    def setUp(self):
        self.compiler = MagicMock(get_data=AsyncMock(
            return_value=pd.DataFrame(
                columns=["symbol", "timestamp", "close"])))

    async def load(self, **kwargs):
        manager = MagicMock()
        manager.get_dao.return_value = self.compiler
        with patch("src.prediction.pipeline_components.dao_manager", manager),              patch("src.data_sources.watchlist.get_watchlist_symbols",
                   AsyncMock(return_value=["AAA", "BBB"])),              patch("src.data_sources.watchlist.get_active_symbols",
                   MagicMock(return_value=None)):
            await load_data(0, 0, **kwargs)
        return self.compiler.get_data.await_args

    async def test_the_watchlist_is_what_training_loads(self):
        # Act
        _args, kwargs = await self.load(restrict_to_watchlist=True)
        # Assert
        self.assertEqual(kwargs.get("symbols"), ["AAA", "BBB"])

    async def test_it_loads_everything_when_not_restricted(self):
        # Arrange - the default, so nothing that already calls load_data
        # silently narrows.
        _args, kwargs = await self.load(restrict_to_watchlist=False)
        # Assert
        self.assertIsNone(kwargs.get("symbols"))

    async def test_an_explicit_list_wins(self):
        # Arrange - edge case: a caller naming symbols means those symbols.
        _args, kwargs = await self.load(symbols=["ZZZ"],
                                        restrict_to_watchlist=True)
        self.assertEqual(kwargs.get("symbols"), ["ZZZ"])

    async def test_an_active_filter_wins(self):
        # Arrange - edge case: live prediction sets one, and it already
        # includes held positions the watchlist may have dropped.
        manager = MagicMock()
        manager.get_dao.return_value = self.compiler
        with patch("src.prediction.pipeline_components.dao_manager", manager),              patch("src.data_sources.watchlist.get_active_symbols",
                   MagicMock(return_value=["HELD"])):
            await load_data(0, 0, restrict_to_watchlist=True)
        _args, kwargs = self.compiler.get_data.await_args
        self.assertEqual(kwargs.get("symbols"), ["HELD"])

    async def test_an_empty_watchlist_is_passed_through(self):
        # Arrange - invalid input: an unbuilt watchlist must not silently
        # become "train on everything".
        manager = MagicMock()
        manager.get_dao.return_value = self.compiler
        with patch("src.prediction.pipeline_components.dao_manager", manager),              patch("src.data_sources.watchlist.get_watchlist_symbols",
                   AsyncMock(return_value=[])),              patch("src.data_sources.watchlist.get_active_symbols",
                   MagicMock(return_value=None)):
            await load_data(0, 0, restrict_to_watchlist=True)
        _args, kwargs = self.compiler.get_data.await_args
        self.assertEqual(kwargs.get("symbols"), [])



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
        # Arrange - 0.4, not 0.5: one null across the two checked columns is a
        # ratio of exactly 0.5, and the threshold is inclusive.
        out = filter_out_missing_data(
            self.frame(), 0.4,
            ignore_cols=["symbol", "timestamp", "news1_id"],
            no_tolerance_cols=["target"])
        # Assert - it ran at all, rather than raising on the absent column
        self.assertEqual(len(out), 1)

    def test_the_present_ignore_columns_still_do_their_job(self):
        # Arrange - a row that is all-null outside the ignored columns must
        # still be dropped, so the relaxation cannot become a no-op.
        frame = self.frame()
        frame.loc[1, "feature"] = None
        # Act
        out = filter_out_missing_data(
            frame, 0.4, ignore_cols=["symbol", "timestamp", "news1_id"],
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

    def news_frame(self, num_news: int) -> pd.DataFrame:
        """Rows whose only nulls are in empty news slots beyond the first."""
        frame = self.frame().assign(feature=[1.0, 2.0])
        for slot in range(1, num_news + 1):
            frame[f"news{slot}_id"] = ["a", None] if slot == 1 else [None, None]
            frame[f"news{slot}_age"] = [5.0, None] if slot == 1 else [None, None]
        return frame

    def test_empty_slots_never_drop_a_row_for_any_num_news(self):
        for num_news in (1, 2, 3):
            with self.subTest(num_news=num_news):
                out = filter_out_missing_data(
                    self.news_frame(num_news), 0.0, ignore_cols=["symbol", "timestamp"],
                    no_tolerance_cols=["target"], ignore_col_prefixes=["news"])
                self.assertEqual(len(out), 2)

    def test_prefixed_columns_are_kept_in_the_output(self):
        out = filter_out_missing_data(
            self.news_frame(2), 0.0, ignore_col_prefixes=["news"])
        self.assertIn("news2_age", out.columns)

    def test_without_the_prefix_empty_slots_drop_rows(self):
        # Arrange - invalid setup the prefix exists to prevent.
        out = filter_out_missing_data(self.news_frame(2), 0.0, ignore_cols=["symbol"])
        # Assert
        self.assertEqual(len(out), 0)

    def test_a_prefix_matching_nothing_changes_nothing(self):
        out = filter_out_missing_data(self.frame(), 0.9, ignore_col_prefixes=["zzz"])
        self.assertEqual(len(out), 2)


class TestEmbeddingLookupRoundTrip(unittest.TestCase):
    """A run with no news still has to be able to save itself.

    load_data returns None for the lookup whenever num_news is 0. Passing that
    to np.savez_compressed(**lookup) raises, which lost an organism that had
    already trained and backtested successfully.
    """

    def setUp(self):
        self.folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.folder, ignore_errors=True)

    def test_no_lookup_writes_no_file(self):
        # Arrange / Act
        token = save_embedding_lookup(self.folder, "embedding_lookup", None)
        # Assert
        self.assertEqual(token, NO_EMBEDDINGS)
        self.assertEqual(os.listdir(self.folder), [])

    def test_an_empty_lookup_still_round_trips_as_empty(self):
        # Arrange - an empty mapping is a real value, distinct from having no
        # mapping at all, and savez_compressed handles it. dataset_test pins
        # this contract; only None was ever broken.
        token = save_embedding_lookup(self.folder, "embedding_lookup", {})
        self.assertEqual(load_embedding_lookup(self.folder, token), {})

    def test_reloading_absence_gives_back_none(self):
        # Arrange - a resumed organism must see what a fresh one sees.
        token = save_embedding_lookup(self.folder, "embedding_lookup", None)
        # Assert
        self.assertIsNone(load_embedding_lookup(self.folder, token))

    def test_a_real_lookup_still_round_trips(self):
        # Arrange - the relaxation must not break the path that matters when
        # news is switched back on.
        lookup = {"abc": np.arange(4, dtype=np.float32)}
        # Act
        token = save_embedding_lookup(self.folder, "embedding_lookup", lookup)
        loaded = load_embedding_lookup(self.folder, token)
        # Assert
        self.assertEqual(list(loaded), ["abc"])
        np.testing.assert_allclose(loaded["abc"], lookup["abc"])

    def test_a_real_lookup_writes_exactly_one_file(self):
        # Arrange - the whole point of this pair: ThePickler would otherwise
        # write one pickle per embedding.
        save_embedding_lookup(self.folder, "embedding_lookup",
                              {str(i): np.zeros(2, dtype=np.float32) for i in range(50)})
        self.assertEqual(len(os.listdir(self.folder)), 1)


class TestThresholdZeroDropsEveryNullRow(unittest.TestCase):
    """Zero has to mean "no nulls", not "no rows".

    The comparison was strict, so a threshold of 0 discarded the whole frame --
    a ratio is never below zero. Making it inclusive gives the parameter the
    meaning its name claims and lets a run skip imputation entirely.
    """

    def frame(self):
        return pd.DataFrame({
            "symbol": list("ABCD"),
            "timestamp": [1, 2, 3, 4],
            "target": [0.1, 0.2, 0.3, 0.4],
            "a": [1.0, None, 1.0, 1.0],
            "b": [1.0, 1.0, None, 1.0],
            "c": [1.0, 1.0, 1.0, 1.0],
        })

    def filter(self, threshold):
        return filter_out_missing_data(
            self.frame(), threshold, ignore_cols=["symbol", "timestamp"],
            no_tolerance_cols=["target"])

    def test_zero_keeps_the_rows_with_no_nulls(self):
        # Arrange / Act
        kept = self.filter(0)
        # Assert - two of four rows are clean
        self.assertEqual(len(kept), 2)

    def test_zero_leaves_nothing_for_the_imputer(self):
        # Arrange - this is what removes MissForest from the run: impute
        # returns immediately when the frame has no nulls.
        kept = self.filter(0)
        # Assert
        self.assertEqual(kept.isna().sum().sum(), 0)

    def test_zero_does_not_empty_the_frame(self):
        # Arrange - the failure mode a strict comparison produced.
        self.assertGreater(len(self.filter(0)), 0)

    def test_a_row_exactly_at_the_threshold_is_kept(self):
        # Arrange - one null across six columns is a ratio of 1/4 once the two
        # ignored columns are removed, so a threshold of 0.25 admits it.
        kept = self.filter(0.25)
        # Assert
        self.assertEqual(len(kept), 4)

    def test_a_generous_threshold_still_leaves_work_to_impute(self):
        # Arrange - the inclusive comparison must not quietly drop rows a
        # tolerant threshold means to keep.
        kept = self.filter(0.5)
        self.assertEqual(len(kept), 4)
        self.assertEqual(kept.isna().sum().sum(), 2)


if __name__ == "__main__":
    unittest.main()


class TestKeepRowsWithNews(unittest.TestCase):
    """Training on news-bearing rows only, so the news signal is not diluted."""

    def make_frame(self, news_ids: list) -> pd.DataFrame:
        return pd.DataFrame({
            "symbol": ["AAA"] * len(news_ids),
            "timestamp": range(len(news_ids)),
            "news1_id": news_ids,
        })

    def test_keeps_only_rows_with_an_article(self):
        # Arrange
        frame = self.make_frame(["n1", None, "n3", np.nan])

        # Act
        kept = keep_rows_with_news(frame, is_news_required=True)

        # Assert
        self.assertEqual(kept["news1_id"].tolist(), ["n1", "n3"])

    def test_returns_the_frame_unchanged_when_not_required(self):
        # Arrange - no news column at all, as at num_news 0
        frame = self.make_frame([None, None]).drop(columns="news1_id")

        # Act
        kept = keep_rows_with_news(frame, is_news_required=False)

        # Assert
        self.assertIs(kept, frame)

    def test_a_frame_without_news_yields_no_rows(self):
        # Arrange
        frame = self.make_frame([None, None, None])

        # Act
        kept = keep_rows_with_news(frame, is_news_required=True)

        # Assert
        self.assertTrue(kept.empty)

    def test_an_empty_frame_stays_empty(self):
        # Arrange
        frame = self.make_frame([])

        # Act
        kept = keep_rows_with_news(frame, is_news_required=True)

        # Assert
        self.assertTrue(kept.empty)

    def test_requiring_news_without_news_columns_is_rejected(self):
        # Arrange - invalid: silently keeping everything would hide a num_news 0 organism
        frame = self.make_frame(["n1"]).drop(columns="news1_id")

        # Act / Assert
        with self.assertRaises(ValueError):
            keep_rows_with_news(frame, is_news_required=True)


class TestScaleData(unittest.TestCase):

    def frame(self):
        return pd.DataFrame({"volume": [10, 20, 30], "price": [1.0, 2.0, 3.0], "id": [7, 8, 9]})

    def test_an_int_column_is_scaled_without_a_dtype_warning(self):
        # Arrange - fractional results, which an int column cannot hold; pandas
        # will raise on that in a future version.
        df = pd.DataFrame({"volume": [10, 20, 60]})
        # Act
        with warnings.catch_warnings():
            warnings.simplefilter("error", FutureWarning)
            scaled, _test, _means, _stds = scale_data(df, target_col="none")
        # Assert
        np.testing.assert_allclose(scaled["volume"], [-0.7559289, -0.3779645, 1.1338934], rtol=1e-6)

    def test_ignored_columns_keep_their_values_and_type(self):
        scaled, *_ = scale_data(self.frame(), ignore_cols=["id"], target_col="none")
        self.assertEqual(list(scaled["id"]), [7, 8, 9])
        self.assertTrue(pd.api.types.is_integer_dtype(scaled["id"]))

    def test_the_test_set_uses_the_training_statistics(self):
        # Edge case: a test value outside the training range.
        test_df = pd.DataFrame({"volume": [40], "price": [2.0], "id": [1]})
        _train, scaled_test, *_ = scale_data(self.frame(), test_df, ignore_cols=["id"], target_col="none")
        self.assertEqual(scaled_test["volume"].iloc[0], 2.0)

    def test_a_constant_column_does_not_divide_by_zero(self):
        # Edge case: zero spread.
        df = pd.DataFrame({"flat": [5, 5, 5]})
        scaled, *_ = scale_data(df, target_col="none")
        self.assertEqual(list(scaled["flat"]), [0.0, 0.0, 0.0])


if __name__ == "__main__":
    unittest.main()
