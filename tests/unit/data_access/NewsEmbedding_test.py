"""Unit tests for reading embeddings back in chunks."""

import os
import tempfile
import unittest
from unittest.mock import patch

import numpy as np

from src.data_access import NewsEmbedding as news_embedding_module
from src.data_access.db.async_database import AsyncDatabase
from src.data_access.NewsEmbedding import NewsEmbedding


class TestGetEmbeddings(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db = AsyncDatabase(os.path.join(self._tmpdir.name, "t.db"), read_pool_size=1)
        await self.db.execute_query(
            "CREATE TABLE NewsEmbedding (news_id TEXT, model TEXT, embedding BLOB,"
            " PRIMARY KEY (news_id, model))", query_type="INSERT",
        )
        self.dao = NewsEmbedding(self.db)
        for i in range(5):
            await self.dao.insert_embedding(str(i), "m", np.array([float(i)]))

    async def asyncTearDown(self):
        await self.db.close()
        self._tmpdir.cleanup()

    async def test_more_ids_than_one_query_holds_are_all_returned(self):
        # Arrange
        with patch.object(news_embedding_module, "_MAX_IDS_PER_QUERY", 2):
            # Act
            embeddings = await self.dao.get_embeddings([str(i) for i in range(5)], "m")
        # Assert
        self.assertEqual({k: v[0] for k, v in embeddings.items()}, {str(i): i for i in range(5)})

    async def test_unknown_ids_are_skipped(self):
        embeddings = await self.dao.get_embeddings(["0", "missing"], "m")
        self.assertEqual(list(embeddings), ["0"])

    async def test_no_ids_returns_nothing(self):
        self.assertEqual(await self.dao.get_embeddings([], "m"), {})

    async def test_another_model_is_not_returned(self):
        self.assertEqual(await self.dao.get_embeddings(["0"], "other"), {})


if __name__ == "__main__":
    unittest.main()
