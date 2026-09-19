"""The watchlist picks what gets streamed, traded, and now trained on."""

import sqlite3
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from src.data_sources.watchlist import compute_watchlist

SCHEMA = """
CREATE TABLE Company (id INTEGER, symbol TEXT, enabled BIT,
                      primary_exchange TEXT);
CREATE TABLE Exchange (market_id TEXT, active BIT);
CREATE TABLE TradingDataAggregation (company_id INTEGER, start INTEGER,
                                     avg_volume REAL, close REAL);
"""


class FakeDatabase:
    """Runs the real SQL against an in-memory copy of the schema."""

    def __init__(self) -> None:
        self.connection = sqlite3.connect(":memory:")
        self.connection.executescript(SCHEMA)

    async def execute_query(self, query, params=(), return_type="list",
                            **_kwargs):
        """Execute the query, returning rows the way AsyncDatabase does."""
        return self.connection.execute(query, params).fetchall()

    def add_company(self, company_id, symbol, price, shares_per_minute):
        """Insert a company with one hour of trading at a given price."""
        self.connection.execute(
            "INSERT INTO Company VALUES (?, ?, 1, 'XNAS')",
            (company_id, symbol))
        self.connection.execute(
            "INSERT INTO TradingDataAggregation VALUES (?, ?, ?, ?)",
            (company_id, 4_000_000_000, shares_per_minute, price))


class TestComputeWatchlist(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        self.database = FakeDatabase()
        self.database.connection.execute(
            "INSERT INTO Exchange VALUES ('XNAS', 1)")
        self.watchlist_dao = MagicMock(save_symbols=AsyncMock())

    async def compute(self, **overrides):
        settings = {"lookback_days": 30, "max_symbols": 10,
                    "min_dollar_volume": 0}
        settings.update(overrides)
        manager = MagicMock(db=self.database)
        manager.get_dao.return_value = self.watchlist_dao
        with patch("src.data_sources.watchlist.dao_manager", manager), \
             patch("src.data_sources.watchlist.config", {"watchlist": settings}):
            return await compute_watchlist()

    async def test_the_pricier_share_outranks_the_busier_one(self):
        # Arrange - the defect this replaces: equal share counts are not equal
        # liquidity. PENNY trades 5x the shares for a fifth of the dollars.
        self.database.add_company(1, "BIG", price=200.0, shares_per_minute=1_000)
        self.database.add_company(2, "PENNY", price=2.0, shares_per_minute=5_000)
        # Act
        symbols = await self.compute()
        # Assert
        self.assertEqual(symbols, ["BIG", "PENNY"])

    async def test_the_floor_is_measured_in_dollars(self):
        # Arrange - 1000 shares a minute at $2 is $2000, under the floor.
        self.database.add_company(1, "BIG", price=200.0, shares_per_minute=1_000)
        self.database.add_company(2, "PENNY", price=2.0, shares_per_minute=1_000)
        # Act
        symbols = await self.compute(min_dollar_volume=100_000)
        # Assert
        self.assertEqual(symbols, ["BIG"])

    async def test_it_keeps_no_more_than_the_cap(self):
        for company_id in range(1, 6):
            self.database.add_company(company_id, f"S{company_id}",
                                      price=10.0 * company_id,
                                      shares_per_minute=1_000)
        symbols = await self.compute(max_symbols=2)
        self.assertEqual(symbols, ["S5", "S4"])

    async def test_dollars_traded_are_stored_not_share_counts(self):
        # Arrange - the column now holds dollars, so a caller ordering by it
        # gets liquidity rather than share count.
        self.database.add_company(1, "BIG", price=200.0, shares_per_minute=1_000)
        # Act
        await self.compute()
        # Assert
        rows = self.watchlist_dao.save_symbols.await_args.args[0]
        self.assertEqual(rows, [{"company_id": 1, "dollar_volume": 200_000.0}])

    async def test_a_delisted_exchange_is_excluded(self):
        # Arrange - edge case: inactive venue.
        self.database.connection.execute(
            "UPDATE Exchange SET active = 0 WHERE market_id = 'XNAS'")
        self.database.add_company(1, "BIG", price=200.0, shares_per_minute=1_000)
        self.assertEqual(await self.compute(), [])

    async def test_no_qualifying_company_yields_an_empty_list(self):
        # Arrange - invalid input: nothing clears an impossible floor.
        self.database.add_company(1, "BIG", price=200.0, shares_per_minute=1_000)
        self.assertEqual(await self.compute(min_dollar_volume=1e12), [])


if __name__ == "__main__":
    unittest.main()
