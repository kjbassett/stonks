"""Unit tests for the News DAO against a real temporary SQLite file."""

import os
import tempfile
import unittest

from src.data_access.db.async_database import AsyncDatabase
from src.data_access.News import News

_OLD_NEWS_SCHEMA = """
CREATE TABLE News (
  id TEXT PRIMARY KEY, source TEXT, timestamp INTEGER, title TEXT, body TEXT,
  UNIQUE (source, title, timestamp)
)"""


class _NewsDbTestCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db = AsyncDatabase(os.path.join(self._tmpdir.name, "test.db"), read_pool_size=1)
        await self.db.execute_query(_OLD_NEWS_SCHEMA, query_type="INSERT")
        self.dao = News(self.db)

    async def asyncTearDown(self):
        await self.db.close()
        self._tmpdir.cleanup()

    async def _column_names(self) -> set:
        return {row[1] for row in await self.db.execute_query("PRAGMA table_info(News)", query_type="SELECT")}


class TestEventTypeMigration(_NewsDbTestCase):
    async def test_an_old_table_gains_the_column(self):
        # Act
        await self.dao.init2()
        # Assert
        self.assertIn("event_type", await self._column_names())

    async def test_running_twice_is_harmless(self):
        # Arrange
        await self.dao.init2()
        # Act
        await self.dao.init2()
        # Assert
        self.assertIn("event_type", await self._column_names())

    async def test_existing_rows_survive_with_no_type(self):
        # Arrange
        await self.db.execute_query(
            "INSERT INTO News VALUES ('a', 's', 1, 't', 'b')", query_type="INSERT"
        )
        # Act
        await self.dao.init2()
        # Assert
        rows = await self.db.execute_query("SELECT id, event_type FROM News")
        self.assertEqual(rows, [("a", None)])

    async def test_a_missing_table_is_left_alone(self):
        # Arrange
        await self.db.execute_query("DROP TABLE News", query_type="DELETE")
        # Act
        await self.dao.init2()
        # Assert
        self.assertFalse(await self.dao.table_exists())


class TestGetIds(_NewsDbTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        await self.dao.init2()

    async def _add(self, news_id: str, event_type: str | None) -> None:
        await self.db.execute_query(
            "INSERT INTO News (id, source, timestamp, title, event_type) VALUES (?, 's', 1, ?, ?)",
            (news_id, news_id, event_type), query_type="INSERT",
        )

    async def test_returns_every_article(self):
        # Arrange
        await self._add("a", "dividend")
        await self._add("b", None)
        # Act / Assert
        self.assertEqual(set(await self.dao.get_ids()), {"a", "b"})

    async def test_uncategorized_only_skips_typed_articles(self):
        # Arrange
        await self._add("a", "dividend")
        await self._add("b", None)
        # Act / Assert
        self.assertEqual(await self.dao.get_ids(uncategorized_only=True), ["b"])

    async def test_an_empty_table_has_no_ids(self):
        self.assertEqual(await self.dao.get_ids(uncategorized_only=True), [])


class TestDeleteNonEnglish(_NewsDbTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        await self.dao.init2()
        await self.db.execute_query(
            "CREATE TABLE NewsCompanyLink (company_id INTEGER, news_id TEXT)", query_type="INSERT"
        )
        await self.db.execute_query(
            "CREATE TABLE NewsEmbedding (news_id TEXT, model TEXT, embedding BLOB)",
            query_type="INSERT",
        )

    async def _add_article(self, news_id: str, title: str) -> None:
        await self.db.execute_query(
            "INSERT INTO News (id, source, timestamp, title, body) VALUES (?, 's', 1, ?, '')",
            (news_id, title), query_type="INSERT",
        )
        await self.db.execute_query(
            "INSERT INTO NewsCompanyLink VALUES (1, ?)", (news_id,), query_type="INSERT"
        )
        await self.db.execute_query(
            "INSERT INTO NewsEmbedding VALUES (?, 'm', x'00')", (news_id,), query_type="INSERT"
        )

    async def _ids(self, table: str, column: str) -> set:
        rows = await self.db.execute_query(f"SELECT {column} FROM {table}", query_type="SELECT")
        return {row[0] for row in rows}

    async def test_translations_go_with_their_links_and_embeddings(self):
        # Arrange
        await self._add_article("en", "Bitget launches Stock+")
        await self._add_article("ko", "Bitget, 암호화폐 업계 최초로 미국 주식 옵션 거래 서비스 출시")
        # Act
        deleted = await self.dao.delete_non_english()
        # Assert
        self.assertEqual(deleted, 1)
        self.assertEqual(await self._ids("News", "id"), {"en"})
        self.assertEqual(await self._ids("NewsCompanyLink", "news_id"), {"en"})
        self.assertEqual(await self._ids("NewsEmbedding", "news_id"), {"en"})

    async def test_an_all_english_table_is_untouched(self):
        # Arrange
        await self._add_article("a", "Earnings beat")
        # Act
        deleted = await self.dao.delete_non_english()
        # Assert
        self.assertEqual(deleted, 0)
        self.assertEqual(await self._ids("News", "id"), {"a"})

    async def test_an_empty_table_deletes_nothing(self):
        self.assertEqual(await self.dao.delete_non_english(), 0)


if __name__ == "__main__":
    unittest.main()
