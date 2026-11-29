"""Unit tests for event classification. Toy vectors stand in for the encoder."""

import unittest
from unittest.mock import patch

import numpy as np

from src.data_sources import news_embeddings, news_events
from src.data_sources.news_events import OTHER_EVENT, classify_embeddings

PROTOTYPES = {
    "earnings": np.array([[1.0, 0.0, 0.0]]),
    "lawsuit": np.array([[0.0, 1.0, 0.0], [0.0, 0.8, 0.6]]),
}
CONFIG = {"news": {"min_event_similarity": 0.5}}


class TestClassifyEmbeddings(unittest.TestCase):
    def setUp(self):
        patcher = patch.object(news_events, "config", CONFIG)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_each_article_takes_its_closest_type(self):
        # Arrange
        articles = np.array([[0.9, 0.1, 0.0], [0.1, 0.9, 0.1]])
        # Act / Assert
        self.assertEqual(classify_embeddings(articles, PROTOTYPES), ["earnings", "lawsuit"])

    def test_the_best_headline_of_a_type_counts(self):
        # Arrange - matches the second lawsuit headline, not the first.
        articles = np.array([[0.0, 0.8, 0.6]])
        # Act / Assert
        self.assertEqual(classify_embeddings(articles, PROTOTYPES), ["lawsuit"])

    def test_length_does_not_matter_only_direction(self):
        self.assertEqual(classify_embeddings(np.array([[50.0, 1.0, 0.0]]), PROTOTYPES), ["earnings"])

    def test_below_the_threshold_is_other(self):
        # Arrange - orthogonal to every headline.
        articles = np.array([[0.0, -0.6, 0.8]])
        # Act / Assert
        self.assertEqual(classify_embeddings(articles, PROTOTYPES), [OTHER_EVENT])

    def test_no_articles_gives_no_types(self):
        self.assertEqual(classify_embeddings(np.empty((0, 3)), PROTOTYPES), [])

    def test_a_dimension_mismatch_is_rejected(self):
        with self.assertRaises(ValueError):
            classify_embeddings(np.array([[1.0, 0.0]]), PROTOTYPES)


class TestClassifyTexts(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.vectors = {"beat estimates": [1.0, 0.0, 0.0], "class action": [0.0, 1.0, 0.0]}
        for target, value in (("config", CONFIG), ("EVENT_PROTOTYPES",
                              {"earnings": ["beat estimates"], "lawsuit": ["class action"]})):
            patcher = patch.object(news_events, target, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        patcher = patch.object(news_events, "encode_texts", self._fake_encode)
        patcher.start()
        self.addCleanup(patcher.stop)
        news_events._prototype_cache.clear()
        self.addCleanup(news_events._prototype_cache.clear)

    async def _fake_encode(self, texts, model_name):
        return np.array([self.vectors[text] for text in texts])

    async def test_returns_embeddings_and_types(self):
        # Act
        embeddings, types = await news_events.classify_texts(["class action"], "m")
        # Assert
        np.testing.assert_array_equal(embeddings, [[0.0, 1.0, 0.0]])
        self.assertEqual(types, ["lawsuit"])

    async def test_stored_embeddings_classify_without_encoding_articles(self):
        # Act
        types = await news_events.classify_stored_embeddings(np.array([[1.0, 0.1, 0.0]]), "m")
        # Assert
        self.assertEqual(types, ["earnings"])

    async def test_prototypes_are_encoded_once_per_model(self):
        # Arrange
        await news_events.classify_stored_embeddings(np.array([[1.0, 0.0, 0.0]]), "m")
        self.vectors = {}  # any further prototype encoding would raise KeyError
        # Act
        types = await news_events.classify_stored_embeddings(np.array([[0.0, 1.0, 0.0]]), "m")
        # Assert
        self.assertEqual(types, ["lawsuit"])


class TestBuildText(unittest.TestCase):
    def test_joins_title_and_body(self):
        self.assertEqual(news_embeddings.build_text("Title", "Body"), "Title Body")

    def test_skips_a_missing_part(self):
        self.assertEqual(news_embeddings.build_text("Title", None), "Title")

    def test_both_missing_is_empty(self):
        self.assertEqual(news_embeddings.build_text("", ""), "")


if __name__ == "__main__":
    unittest.main()
