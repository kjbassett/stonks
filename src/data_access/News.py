import pandas as pd

from src.data_access.base_dao import BaseDAO
from src.data_access.db.async_database import AsyncDatabase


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

    async def clean_data(self, min_timestamp: int) -> None:
        """Delete articles older than min_timestamp, links to disabled companies, and orphaned articles."""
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
