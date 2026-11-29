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


if __name__ == "__main__":
    unittest.main()
