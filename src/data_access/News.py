from typing import Dict, List

import pandas as pd

from src.data_access.base_dao import BaseDAO
from src.data_access.db.async_database import AsyncDatabase
from src.utils.project_utilities import config

# Tables holding rows keyed by an article id, children first.
_ARTICLE_TABLES = (("NewsCompanyLink", "news_id"), ("NewsEmbedding", "news_id"), ("News", "id"))
_DELETE_CHUNK = 500


def is_english(text: str | None) -> bool:
    """Whether enough of text is ASCII to be English. Translations of a release fail it."""
    if not text:
        return True
    ascii_count = sum(char.isascii() for char in text)
    return ascii_count / len(text) >= config["news"]["min_ascii_share"]


class News(BaseDAO):
    def __init__(self, db: AsyncDatabase):
        super().__init__(db, "News")

    async def init2(self) -> None:
        """Add the event_type column to databases created before it existed."""
        columns = await self.db.execute_query("PRAGMA table_info(News)", query_type="SELECT")
        if columns and "event_type" not in {row[1] for row in columns}:
            await self.db.execute_query(
                "ALTER TABLE News ADD COLUMN event_type TEXT", query_type="INSERT"
            )
        await super().init2()

    async def get_timestamps_by_company(
        self, company_id: int, min_timestamp: int = 0
    ) -> pd.DataFrame:
        """Read the publish times of a company's articles after min_timestamp."""
        query = f"""
        SELECT timestamp
        FROM News INNER JOIN NewsCompanyLink
        ON News.id = NewsCompanyLink.news_id
        WHERE NewsCompanyLink.company_id =? AND News.timestamp >?;
        """

        data = await self.db(
            query, (company_id, min_timestamp), return_type="DataFrame"
        )
        return data

    async def get_uncategorized_ids(self) -> List[str]:
        """Return the ids of articles with no event type."""
        rows = await self.db.execute_query(
            "SELECT id FROM News WHERE event_type IS NULL", query_type="SELECT"
        )
        return [row[0] for row in rows]

    async def set_event_types(self, event_types: Dict[str, str]) -> None:
        """Store each article's event type.

        Args:
            event_types: news id -> event type.
        """
        await self.db.execute_query(
            "UPDATE News SET event_type = ? WHERE id = ?",
            [(event_type, news_id) for news_id, event_type in event_types.items()],
            many=True, query_type="UPDATE",
        )

    async def delete_non_english(self) -> int:
        """Delete articles whose title fails is_english, with their links and embeddings.

        Returns:
            Number of articles deleted.
        """
        rows = await self.db.execute_query("SELECT id, title FROM News", query_type="SELECT")
        ids = [news_id for news_id, title in rows if not is_english(title)]
        for start in range(0, len(ids), _DELETE_CHUNK):
            chunk = ids[start:start + _DELETE_CHUNK]
            placeholders = ",".join("?" * len(chunk))
            for table, column in _ARTICLE_TABLES:
                await self.db.execute_query(
                    f"DELETE FROM {table} WHERE {column} IN ({placeholders})",
                    tuple(chunk), query_type="DELETE",
                )
        return len(ids)

    async def clean_data(self, min_timestamp: int) -> None:
        """Delete non-English, old and orphaned articles, and links to disabled companies."""
        await self.delete_non_english()
        # Delete items from linking table for companies with ticker type having enabled = 0
        query = """DELETE FROM NewsCompanyLink WHERE company_id IN (
            SELECT Company.id
            FROM Company
            LEFT JOIN TickerType ON Company.ticker_type_id = TickerType.id
            LEFT JOIN Exchange ON Company.primary_exchange = Exchange.market_id
            WHERE TickerType.enabled <> 1 OR Company.enabled <> 1 OR Exchange.active IS 0
        )"""
        await self.db.execute_query(query, query_type="DELETE")
        # Delete old news items and ones with no rows in NewsCompanyLink table
        query = "DELETE FROM News WHERE timestamp < ? OR id NOT IN (SELECT news_id FROM NewsCompanyLink)"
        await self.db.execute_query(query, (min_timestamp,), query_type="DELETE")
        query = f"""
        DELETE FROM NewsAttemptedQueries
        WHERE company_id IN (
            SELECT Company.id
            FROM Company
            LEFT JOIN TickerType ON Company.ticker_type_id = TickerType.id
            LEFT JOIN Exchange ON Company.primary_exchange = Exchange.market_id
            WHERE TickerType.enabled <> 1 OR Company.enabled <> 1 OR Exchange.active IS 0
        )
        OR end < ?"""
        await self.db.execute_query(query, (min_timestamp,), query_type="DELETE")
