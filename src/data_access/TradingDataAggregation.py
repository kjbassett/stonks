import logging
from typing import List, Tuple

from src.data_access.base_dao import BaseDAO
from src.data_access.db.async_database import AsyncDatabase

_log = logging.getLogger("data_access.trading_data_aggregation")


class TradingDataAggregation(BaseDAO):
    """DAO for the TradingDataAggregation table."""

    def __init__(self, db: AsyncDatabase):
        super().__init__(db, "TradingDataAggregation")

    async def update_missing_hourly_aggregations(
        self, company_ids: List[int], start: int, end: int
    ) -> None:
        """Update or insert hourly OHLCV aggregations for a batch of companies.

        Args:
            company_ids: IDs of the companies to aggregate.
            start: Unix timestamp for the start of the window (inclusive).
            end: Unix timestamp for the end of the window (exclusive).
        """
        placeholders = ",".join("?" * len(company_ids))
        params: Tuple = (start, end, *company_ids)
        query = f"""
    -- One pass over the minute bars. Open and close come from the first and
    -- last bar by primary-key lookup; per-group correlated subqueries made this
    -- step take hours.
    WITH Grouped AS (
        SELECT
            company_id,
            DATE(timestamp, 'unixepoch') AS date, -- TODO convert to eastern time zone maybe
            strftime('%H', timestamp, 'unixepoch') AS hour,
            MIN(timestamp) AS start,
            MAX(timestamp) AS end,
            MAX(high) AS high,
            MIN(low) AS low,
            AVG(close) AS avg_close,
            AVG(volume) AS avg_volume,
            AVG(close * close) AS avg_sq_close,
            AVG(volume * volume) AS avg_sq_volume,
            COUNT(*) AS row_count
        FROM TradingData
        WHERE timestamp >= ? AND timestamp < ? AND company_id IN ({placeholders})
        GROUP BY company_id, date, hour
    ),
    -- Only hours that are new, or have more bars than when last aggregated.
    Changed AS (
        SELECT g.*
        FROM Grouped g
        LEFT JOIN TradingDataAggregation tda
            ON tda.company_id = g.company_id AND tda.date = g.date AND tda.hour = g.hour
        WHERE tda.row_count IS NULL OR g.row_count > tda.row_count
    )
    INSERT INTO TradingDataAggregation (
        company_id, interval, date, hour, start, end, open, high, low, close, avg_close, cv_close, price_change, avg_volume, cv_volume, row_count
    )
    SELECT
        c.company_id, 'hour', c.date, c.hour, c.start, c.end, first.open, c.high, c.low, last.close,
        c.avg_close,
        CASE WHEN c.avg_close != 0
            THEN SQRT(c.avg_sq_close - c.avg_close * c.avg_close) / c.avg_close ELSE 0 END,
        (last.close - first.open) / first.open,
        c.avg_volume,
        CASE WHEN c.avg_volume != 0
            THEN SQRT(c.avg_sq_volume - c.avg_volume * c.avg_volume) / c.avg_volume ELSE 0 END,
        c.row_count
    FROM Changed c
    JOIN TradingData first ON first.company_id = c.company_id AND first.timestamp = c.start
    JOIN TradingData last ON last.company_id = c.company_id AND last.timestamp = c.end
    WHERE true -- sqlite needs a WHERE clause so it knows that the ON is part of the UPSERT and not part of a table join
    ON CONFLICT (company_id, interval, date, hour) DO UPDATE SET
        start = excluded.start,
        end = excluded.end,
        open = excluded.open,
        high = excluded.high,
        low = excluded.low,
        close = excluded.close,
        avg_close = excluded.avg_close,
        cv_close = excluded.cv_close,
        price_change = excluded.price_change,
        avg_volume = excluded.avg_volume,
        cv_volume = excluded.cv_volume,
        row_count = excluded.row_count;
            """
        await self.db.execute_query(query, params, query_type="INSERT")

    async def clean_data(self, min_timestamp: int) -> None:
        """Delete aggregations ending before min_timestamp or for disabled companies."""
        # delete old data and data on companies with disabled ticker types
        query = f"""
        DELETE FROM {self.table_name} 
          WHERE end <=? 
          OR company_id in (
            SELECT Company.id
            FROM Company
            LEFT JOIN TickerType ON Company.ticker_type_id = TickerType.id
            LEFT JOIN Exchange ON Company.primary_exchange = Exchange.market_id
            WHERE TickerType.enabled <> 1 OR Company.enabled <> 1 OR Exchange.active IS 0
          );
        """
        _log.debug("Delete query: %s", query)
        await self.db.execute_query(query, (min_timestamp,), query_type="DELETE")
