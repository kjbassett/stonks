"""Unit tests for the per-bar news window features and article novelty."""

import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd

from src.data_access import news_features
from src.data_access.news_features import (
    ARTICLE_ORDER,
    DAY_SECONDS,
    NO_CATEGORY,
    NewsFeatureOptions,
    add_article_columns,
    article_novelty,
    history_needed,
    window_features,
    window_sums,
)

CONFIG = {"news_features": {"baseline_days": 10, "novelty_lookback_days": 7,
                            "sentiment_change_lag_hours": 72}}


def make_news(rows: list) -> pd.DataFrame:
    """Articles as (symbol, news_id, news_timestamp), sorted the way callers sort them."""
    frame = pd.DataFrame(rows, columns=["symbol", "news_id", "news_timestamp"])
    return frame.sort_values(ARTICLE_ORDER).reset_index(drop=True)


def make_bars(rows: list) -> pd.DataFrame:
    return pd.DataFrame(rows, columns=["symbol", "timestamp"])


class _ConfigTestCase(unittest.TestCase):
    def setUp(self):
        patcher = patch.object(news_features, "config", CONFIG)
        patcher.start()
        self.addCleanup(patcher.stop)


class TestWindowSums(unittest.TestCase):
    def test_counts_articles_in_the_half_open_window(self):
        # Arrange - the window is (900, 1000]: 900 is out, 1000 is in.
        news = make_news([["A", "a", 900], ["A", "b", 950], ["A", "c", 1000], ["A", "d", 1001]])
        bars = make_bars([["A", 1000]])
        # Act
        sums = window_sums(bars, news, np.ones((4, 1)), 100)
        # Assert
        self.assertEqual(sums[0, 0], 2)

    def test_each_symbol_only_sees_its_own_articles(self):
        # Arrange
        news = make_news([["A", "a", 990], ["B", "b", 995], ["B", "c", 996]])
        bars = make_bars([["B", 1000], ["A", 1000]])
        # Act
        sums = window_sums(bars, news, np.ones((3, 1)), 100)
        # Assert - bar order kept
        self.assertEqual(sums[:, 0].tolist(), [2, 1])

    def test_a_symbol_with_no_news_sums_to_zero(self):
        news = make_news([["A", "a", 990]])
        sums = window_sums(make_bars([["Z", 1000]]), news, np.ones((1, 1)), 100)
        self.assertEqual(sums[0, 0], 0)

    def test_no_bars_gives_no_rows(self):
        sums = window_sums(make_bars([]), make_news([["A", "a", 1]]), np.ones((1, 2)), 100)
        self.assertEqual(sums.shape, (0, 2))


class TestAttentionFeatures(_ConfigTestCase):
    def test_count_and_spike(self):
        # Arrange - 2 articles today, 5 over a 10-day baseline: 0.5 a day expected.
        now = 20 * DAY_SECONDS
        news = make_news([["A", str(i), now - DAY_SECONDS * day]
                          for i, day in enumerate([0.1, 0.5, 3, 5, 8])])
        options = NewsFeatureOptions(include_attention=True, window=DAY_SECONDS)
        # Act
        columns = window_features(make_bars([["A", now]]), news, options)
        # Assert
        self.assertEqual(columns["news_count"][0], 2)
        self.assertAlmostEqual(columns["news_spike"][0], 4.0)

    def test_no_news_has_zero_spike_not_nan(self):
        options = NewsFeatureOptions(include_attention=True)
        columns = window_features(make_bars([["A", 1000]]), make_news([]), options)
        self.assertEqual(columns["news_spike"].tolist(), [0.0])

    def test_switched_off_adds_nothing(self):
        columns = window_features(make_bars([["A", 1000]]), make_news([]), NewsFeatureOptions())
        self.assertEqual(columns, {})

    def test_history_covers_the_baseline(self):
        options = NewsFeatureOptions(include_attention=True)
        self.assertEqual(history_needed(options), 10 * DAY_SECONDS)
        self.assertEqual(history_needed(NewsFeatureOptions()), 0)


class TestEventTypeFeatures(_ConfigTestCase):
    def setUp(self):
        super().setUp()
        patcher = patch.object(news_features, "EVENT_TYPES", ("dividend", "lawsuit", "other"))
        patcher.start()
        self.addCleanup(patcher.stop)
        self.options = NewsFeatureOptions(include_event_types=True, window=100)

    def test_each_type_is_counted_over_the_window(self):
        # Arrange
        news = make_news([["A", "a", 950], ["A", "b", 960], ["A", "c", 970], ["A", "old", 800]])
        news["event_type"] = ["lawsuit", "lawsuit", "dividend", "lawsuit"]
        # Act
        columns = window_features(make_bars([["A", 1000]]), news, self.options)
        # Assert
        self.assertEqual({k: v[0] for k, v in columns.items()},
                         {"news_events_dividend": 1, "news_events_lawsuit": 2, "news_events_other": 0})

    def test_an_uncategorized_article_counts_toward_no_type(self):
        # Arrange
        news = make_news([["A", "a", 950]])
        news["event_type"] = [NO_CATEGORY]
        # Act
        columns = window_features(make_bars([["A", 1000]]), news, self.options)
        # Assert
        self.assertEqual(sum(v[0] for v in columns.values()), 0)

    def test_every_type_gets_a_column_even_with_no_news(self):
        news = make_news([]).assign(event_type=pd.Series(dtype=object))
        columns = window_features(make_bars([["A", 1000]]), news, self.options)
        self.assertEqual(len(columns), 3)

    def test_history_covers_the_window(self):
        self.assertEqual(history_needed(self.options), 100)


class TestSentimentFeatures(_ConfigTestCase):
    def setUp(self):
        super().setUp()
        self.options = NewsFeatureOptions(include_sentiment=True, window=DAY_SECONDS)
        self.now = 20 * DAY_SECONDS

    def make(self, rows: list) -> pd.DataFrame:
        """rows: (seconds before now, sentiment, companies mentioned)."""
        news = pd.DataFrame({
            "symbol": "A", "news_id": [str(i) for i in range(len(rows))],
            "news_timestamp": [self.now - ago for ago, _, _ in rows],
            "sentiment": [sentiment for _, sentiment, _ in rows],
            "n_companies": [companies for _, _, companies in rows],
            "source": None, "event_type": None,
        })
        return add_article_columns(news).sort_values(ARTICLE_ORDER).reset_index(drop=True)

    def features(self, news: pd.DataFrame) -> dict:
        columns = window_features(make_bars([["A", self.now]]), news, self.options)
        return {name: value[0] for name, value in columns.items()}

    def test_the_mean_weights_by_relevance(self):
        # Arrange - a single-company positive outweighs a 3-company negative 3:1.
        news = self.make([(100, "positive", 1), (200, "negative", 3)])
        # Act / Assert
        self.assertAlmostEqual(self.features(news)["sentiment_mean"], (1 - 1 / 3) / (4 / 3))

    def test_std_measures_disagreement(self):
        news = self.make([(100, "positive", 1), (200, "negative", 1)])
        self.assertAlmostEqual(self.features(news)["sentiment_std"], 1.0)

    def test_a_single_article_has_zero_std(self):
        self.assertEqual(self.features(self.make([(100, "positive", 1)]))["sentiment_std"], 0.0)

    def test_change_compares_with_three_days_earlier(self):
        # Arrange - negative 3 days ago, positive now.
        news = self.make([(100, "positive", 1), (3 * DAY_SECONDS + 100, "negative", 1)])
        # Act / Assert
        self.assertAlmostEqual(self.features(news)["sentiment_change"], 2.0)

    def test_centered_is_against_the_baseline(self):
        # Arrange - today positive; baseline holds today plus 3 older negatives.
        news = self.make([(100, "positive", 1)] + [(d * DAY_SECONDS, "negative", 1) for d in (2, 4, 6)])
        # Act / Assert - mean 1 minus baseline mean -0.5
        self.assertAlmostEqual(self.features(news)["sentiment_centered"], 1.5)

    def test_no_news_in_the_window_is_all_zero(self):
        values = self.features(self.make([(5 * DAY_SECONDS, "negative", 1)]))
        self.assertEqual(
            (values["sentiment_mean"], values["sentiment_std"], values["sentiment_centered"]),
            (0.0, 0.0, 0.0),
        )

    def test_unscored_articles_read_as_neutral(self):
        self.assertEqual(self.features(self.make([(100, None, 1)]))["sentiment_mean"], 0.0)

    def test_history_covers_the_lag_and_the_baseline(self):
        self.assertEqual(history_needed(self.options), 10 * DAY_SECONDS)


class TestArticleNovelty(_ConfigTestCase):
    def test_a_repeat_is_not_novel_and_a_new_story_is(self):
        # Arrange
        news = make_news([["A", "a", 0], ["A", "b", 10], ["A", "c", 20]])
        embeddings = {"a": np.array([1.0, 0.0]), "b": np.array([2.0, 0.0]), "c": np.array([0.0, 1.0])}
        # Act
        novelty = article_novelty(news, embeddings)
        # Assert - first has nothing before it; b repeats a; c is orthogonal
        np.testing.assert_allclose(novelty, [1.0, 0.0, 1.0])

    def test_articles_outside_the_lookback_are_ignored(self):
        # Arrange
        news = make_news([["A", "a", 0], ["A", "b", 8 * DAY_SECONDS]])
        embeddings = {"a": np.array([1.0, 0.0]), "b": np.array([1.0, 0.0])}
        # Act / Assert
        np.testing.assert_allclose(article_novelty(news, embeddings), [1.0, 1.0])

    def test_other_companies_articles_are_ignored(self):
        news = make_news([["A", "a", 0], ["B", "b", 10]])
        embeddings = {"a": np.array([1.0, 0.0]), "b": np.array([1.0, 0.0])}
        np.testing.assert_allclose(article_novelty(news, embeddings), [1.0, 1.0])

    def test_a_missing_embedding_counts_as_novel(self):
        news = make_news([["A", "a", 0], ["A", "b", 10]])
        np.testing.assert_allclose(article_novelty(news, {"a": np.array([1.0, 0.0])}), [1.0, 1.0])

    def test_an_opposite_story_caps_at_one(self):
        news = make_news([["A", "a", 0], ["A", "b", 10]])
        embeddings = {"a": np.array([1.0, 0.0]), "b": np.array([-1.0, 0.0])}
        np.testing.assert_allclose(article_novelty(news, embeddings), [1.0, 1.0])


if __name__ == "__main__":
    unittest.main()
