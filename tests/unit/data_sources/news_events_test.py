"""Unit tests for event classification. Toy vectors stand in for the encoder."""

import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np

from src.data_access.db.async_database import AsyncDatabase
from src.data_access.News import News
from src.data_access.NewsEmbedding import NewsEmbedding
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


_SCHEMA = (
    "CREATE TABLE News (id TEXT PRIMARY KEY, source TEXT, timestamp INTEGER, title TEXT,"
    " body TEXT, event_type TEXT)",
    "CREATE TABLE NewsEmbedding (news_id TEXT, model TEXT, embedding BLOB,"
    " PRIMARY KEY (news_id, model))",
)


class TestCategorizeNews(unittest.IsolatedAsyncioTestCase):
    """Real SQLite; only the encoder is faked, and it counts what it encodes."""

    async def asyncSetUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db = AsyncDatabase(os.path.join(self._tmpdir.name, "t.db"), read_pool_size=1)
        for statement in _SCHEMA:
            await self.db.execute_query(statement, query_type="INSERT")
        daos = {"News": News(self.db), "NewsEmbedding": NewsEmbedding(self.db)}
        manager = SimpleNamespace(get_dao=daos.__getitem__, db=self.db)
        self.encoded = []
        for module, target, value in (
            (news_events, "dao_manager", manager),
            (news_embeddings, "dao_manager", manager),
            (news_events, "config", CONFIG),
            (news_events, "EVENT_PROTOTYPES", {"earnings": ["beat"], "lawsuit": ["sued"]}),
            (news_events, "encode_texts", self._fake_encode),
        ):
            patcher = patch.object(module, target, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        news_events._prototype_cache.clear()

    async def asyncTearDown(self):
        news_events._prototype_cache.clear()
        await self.db.close()
        self._tmpdir.cleanup()

    async def _fake_encode(self, texts, model_name):
        self.encoded.extend(texts)
        return np.array([[1.0, 0.0] if "beat" in t else [0.0, 1.0] for t in texts], dtype=np.float32)

    async def _add(self, news_id, title, event_type=None, embedding=None):
        await self.db.execute_query(
            "INSERT INTO News VALUES (?, 's', 1, ?, '', ?)", (news_id, title, event_type),
            query_type="INSERT",
        )
        if embedding is not None:
            await NewsEmbedding(self.db).insert_embedding(news_id, "m", np.array(embedding))

    async def _types(self) -> dict:
        return dict(await self.db.execute_query("SELECT id, event_type FROM News"))

    async def test_every_uncategorized_article_gets_a_type(self):
        # Arrange
        await self._add("a", "Company beat estimates")
        await self._add("b", "Company sued by investors")
        # Act
        result = await news_events.categorize_news("m", batch_size=1)
        # Assert
        self.assertEqual(await self._types(), {"a": "earnings", "b": "lawsuit"})
        self.assertIn("2", result)

    async def test_categorized_articles_are_left_alone(self):
        # Arrange
        await self._add("a", "Company beat estimates", event_type="dividend")
        # Act
        await news_events.categorize_news("m")
        # Assert
        self.assertEqual(await self._types(), {"a": "dividend"})

    async def test_stored_embeddings_are_reused(self):
        # Arrange - stored vector says lawsuit, though the title says beat.
        await self._add("a", "Company beat estimates", embedding=[0.0, 1.0])
        # Act
        await news_events.categorize_news("m")
        # Assert
        self.assertEqual(await self._types(), {"a": "lawsuit"})
        self.assertNotIn("Company beat estimates", self.encoded)

    async def test_new_embeddings_are_stored(self):
        # Arrange
        await self._add("a", "Company beat estimates")
        # Act
        await news_events.categorize_news("m")
        # Assert
        stored = await NewsEmbedding(self.db).get_embeddings(["a"], "m")
        np.testing.assert_array_equal(stored["a"], [1.0, 0.0])

    async def test_an_empty_table_does_nothing(self):
        self.assertIn("0", await news_events.categorize_news("m"))


if __name__ == "__main__":
    unittest.main()
