"""Unit tests for event classification. A toy encoder stands in for the sentence model."""

import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import pandas as pd

from src.data_access.db.async_database import AsyncDatabase
from src.data_access.News import News
from src.data_access.NewsEmbedding import NewsEmbedding
from src.data_sources import news_embeddings, news_events

CONFIG = {"news": {"event_classifier_inverse_regularization": 16}}
LABELS = pd.DataFrame({
    "news_id": ["1", "2", "3", "4"],
    "event_type": ["earnings_guidance", "earnings_guidance", "legal_class_action", "legal_class_action"],
    "title": ["Company beat estimates", "Profit beat forecasts", "Company sued", "Investors sued"],
    "body": ["", "", "", ""],
})
EARNINGS, LAWSUIT = [1.0, 0.0], [0.0, 1.0]


class _ClassifierTestCase(unittest.IsolatedAsyncioTestCase):
    """Trains on LABELS written to a temporary file; counts what the encoder sees."""

    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmpdir.cleanup)
        self.labels_path = os.path.join(self._tmpdir.name, "labels.csv")
        LABELS.to_csv(self.labels_path, index=False)
        self.encoded = []
        for module, target, value in (
            (news_events, "config", CONFIG),
            (news_events, "LABELS_PATH", self.labels_path),
            (news_events, "encode_texts", self._fake_encode),
        ):
            patcher = patch.object(module, target, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        news_events._classifier_cache.clear()
        self.addCleanup(news_events._classifier_cache.clear)

    async def _fake_encode(self, texts, model_name):
        self.encoded.extend(texts)
        return np.array([EARNINGS if "beat" in t else LAWSUIT for t in texts], dtype=np.float32)


class TestLoadLabels(_ClassifierTestCase):
    def test_reads_every_label(self):
        self.assertEqual(len(news_events.load_labels(self.labels_path)), len(LABELS))

    def test_an_unknown_event_type_is_rejected(self):
        # Arrange
        LABELS.assign(event_type="rumour").to_csv(self.labels_path, index=False)
        # Act / Assert
        with self.assertRaisesRegex(ValueError, "rumour"):
            news_events.load_labels(self.labels_path)

    def test_a_missing_body_reads_as_empty_text(self):
        # Arrange
        LABELS.assign(body=None).to_csv(self.labels_path, index=False)
        # Act / Assert
        self.assertEqual(set(news_events.load_labels(self.labels_path)["body"]), {""})


class TestClassifyStoredEmbeddings(_ClassifierTestCase):
    async def test_each_article_takes_its_learned_type(self):
        # Act
        types = await news_events.classify_stored_embeddings(np.array([[0.9, 0.1], [0.2, 0.8]]), "m")
        # Assert
        self.assertEqual(types, ["earnings_guidance", "legal_class_action"])

    async def test_trains_once_per_model(self):
        # Arrange
        await news_events.classify_stored_embeddings(np.array([EARNINGS]), "m")
        trained_on = len(self.encoded)
        # Act
        await news_events.classify_stored_embeddings(np.array([LAWSUIT]), "m")
        # Assert
        self.assertEqual(len(self.encoded), trained_on)

    async def test_no_articles_gives_no_types_without_training(self):
        # Act
        types = await news_events.classify_stored_embeddings(np.empty((0, 2)), "m")
        # Assert
        self.assertEqual(types, [])
        self.assertEqual(self.encoded, [])

    async def test_a_dimension_mismatch_is_rejected(self):
        with self.assertRaises(ValueError):
            await news_events.classify_stored_embeddings(np.array([[1.0, 0.0, 0.0]]), "m")


class TestClassifyTexts(_ClassifierTestCase):
    async def test_returns_embeddings_and_types(self):
        # Act
        embeddings, types = await news_events.classify_texts(["Shareholders sued"], "m")
        # Assert
        np.testing.assert_array_equal(embeddings, [LAWSUIT])
        self.assertEqual(types, ["legal_class_action"])

    async def test_no_texts_gives_no_types(self):
        # Act
        embeddings, types = await news_events.classify_texts([], "m")
        # Assert
        self.assertEqual(len(embeddings), 0)
        self.assertEqual(types, [])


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


class TestCategorizeNews(_ClassifierTestCase):
    """Real SQLite; only the encoder is faked."""

    async def asyncSetUp(self):
        self.db = AsyncDatabase(os.path.join(self._tmpdir.name, "t.db"), read_pool_size=1)
        for statement in _SCHEMA:
            await self.db.execute_query(statement, query_type="INSERT")
        daos = {"News": News(self.db), "NewsEmbedding": NewsEmbedding(self.db)}
        manager = SimpleNamespace(get_dao=daos.__getitem__, db=self.db)
        for module in (news_events, news_embeddings):
            patcher = patch.object(module, "dao_manager", manager)
            patcher.start()
            self.addCleanup(patcher.stop)

    async def asyncTearDown(self):
        await self.db.close()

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
        self.assertEqual(await self._types(), {"a": "earnings_guidance", "b": "legal_class_action"})
        self.assertIn("2", result)

    async def test_categorized_articles_are_left_alone(self):
        # Arrange
        await self._add("a", "Company beat estimates", event_type="dividend")
        # Act
        await news_events.categorize_news("m")
        # Assert
        self.assertEqual(await self._types(), {"a": "dividend"})

    async def test_recategorize_classifies_every_article_again(self):
        # Arrange
        await self._add("a", "Company beat estimates", event_type="dividend")
        await self._add("b", "Company sued by investors")
        # Act
        result = await news_events.categorize_news("m", recategorize=True)
        # Assert
        self.assertEqual(await self._types(), {"a": "earnings_guidance", "b": "legal_class_action"})
        self.assertIn("2", result)

    async def test_stored_embeddings_are_reused(self):
        # Arrange - stored vector says lawsuit, though the title says beat.
        await self._add("a", "Firm beat estimates", embedding=LAWSUIT)
        # Act
        await news_events.categorize_news("m")
        # Assert
        self.assertEqual(await self._types(), {"a": "legal_class_action"})
        self.assertNotIn("Firm beat estimates", self.encoded)

    async def test_new_embeddings_are_stored(self):
        # Arrange
        await self._add("a", "Company beat estimates")
        # Act
        await news_events.categorize_news("m")
        # Assert
        stored = await NewsEmbedding(self.db).get_embeddings(["a"], "m")
        np.testing.assert_array_equal(stored["a"], EARNINGS)

    async def test_an_empty_table_does_nothing(self):
        self.assertIn("0", await news_events.categorize_news("m"))


if __name__ == "__main__":
    unittest.main()
