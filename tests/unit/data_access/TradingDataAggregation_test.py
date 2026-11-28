"""Tests for src/data_access/TradingDataAggregation.py, executed against real SQLite."""

import sqlite3
import unittest

from src.data_access.TradingDataAggregation import TradingDataAggregation

# 2026-01-05 14:00:00 UTC, the top of an hour.
HOUR_START = 1767621600
MINUTE = 60
HOUR = 3600

_SCHEMA = """
CREATE TABLE TradingData (company_id INTEGER, timestamp INTEGER, open REAL, high REAL,
    low REAL, close REAL, vw_average REAL, volume INTEGER, UNIQUE (company_id, timestamp));
CREATE TABLE TradingDataAggregation (company_id INTEGER NOT NULL, interval TEXT NOT NULL,
    date DATE, hour INTEGER, start INTEGER, end INTEGER, open REAL, high REAL, low REAL,
    close REAL, avg_close REAL, cv_close REAL, price_change REAL, avg_volume REAL,
    cv_volume REAL, row_count INTEGER, UNIQUE (company_id, interval, date, hour));
"""


class _SqliteDatabase:
    """Just enough of AsyncDatabase to run the DAO's query on a real connection."""

    def __init__(self, con: sqlite3.Connection):
        self.con = con

    async def execute_query(self, query, params=(), query_type="SELECT"):
        self.con.execute(query, params)
        self.con.commit()


class TestUpdateMissingHourlyAggregations(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        self.con = sqlite3.connect(":memory:")
        self.addCleanup(self.con.close)
        self.con.executescript(_SCHEMA)
        self.dao = TradingDataAggregation(_SqliteDatabase(self.con))

    def add_bars(self, company_id, bars, first=HOUR_START):
        """Insert (open, high, low, close, volume) bars a minute apart."""
        self.con.executemany(
            "INSERT INTO TradingData VALUES (?, ?, ?, ?, ?, ?, NULL, ?)",
            [(company_id, first + i * MINUTE, *bar) for i, bar in enumerate(bars)],
        )

    async def aggregate(self, company_ids=(1,), start=HOUR_START, end=HOUR_START + 2 * HOUR):
        await self.dao.update_missing_hourly_aggregations(list(company_ids), start, end)

    def rows(self, columns="*"):
        return self.con.execute(
            f"SELECT {columns} FROM TradingDataAggregation ORDER BY company_id, hour"
        ).fetchall()

    async def test_an_hour_takes_its_first_open_and_last_close(self):
        # Arrange - the middle bar has the extremes, so open/close cannot come from it.
        self.add_bars(1, [(10, 11, 9, 10.5, 100), (10.5, 15, 5, 12, 300), (12, 12.5, 11, 12.2, 200)])
        # Act
        await self.aggregate()
        # Assert
        self.assertEqual(
            self.rows("hour, start, end, open, high, low, close, row_count, avg_volume"),
            [(14, HOUR_START, HOUR_START + 2 * MINUTE, 10, 15, 5, 12.2, 3, 200.0)],
        )

    async def test_price_change_runs_from_open_to_close(self):
        self.add_bars(1, [(10, 10, 10, 10, 1), (10, 11, 10, 11, 1)])
        await self.aggregate()
        self.assertAlmostEqual(self.rows("price_change")[0][0], 0.1)

    async def test_bars_split_into_their_own_hours(self):
        # Edge case: one bar either side of the hour boundary.
        self.add_bars(1, [(1, 1, 1, 1, 1)], first=HOUR_START + HOUR - MINUTE)
        self.add_bars(1, [(2, 2, 2, 2, 1)], first=HOUR_START + HOUR)
        await self.aggregate()
        self.assertEqual(self.rows("hour, open, row_count"), [(14, 1, 1), (15, 2, 1)])

    async def test_an_hour_with_more_bars_is_rewritten(self):
        # Arrange - a late bar arrives after the hour was first aggregated.
        self.add_bars(1, [(10, 10, 10, 10, 1)])
        await self.aggregate()
        self.add_bars(1, [(10, 12, 10, 12, 1)], first=HOUR_START + MINUTE)
        # Act
        await self.aggregate()
        # Assert
        self.assertEqual(self.rows("close, row_count"), [(12, 2)])

    async def test_an_unchanged_hour_is_left_alone(self):
        # Arrange - same bar count as stored, so the stored row is not touched.
        self.add_bars(1, [(10, 10, 10, 10, 1)])
        await self.aggregate()
        self.con.execute("UPDATE TradingDataAggregation SET close = -1")
        # Act
        await self.aggregate()
        # Assert
        self.assertEqual(self.rows("close"), [(-1,)])

    async def test_other_companies_and_times_are_ignored(self):
        # Edge case: a bar for an unlisted company, and one past the window.
        self.add_bars(1, [(10, 10, 10, 10, 1)])
        self.add_bars(2, [(20, 20, 20, 20, 1)])
        self.add_bars(1, [(30, 30, 30, 30, 1)], first=HOUR_START + 2 * HOUR)
        await self.aggregate()
        self.assertEqual(self.rows("company_id, open"), [(1, 10)])

    async def test_no_companies_writes_nothing(self):
        # Invalid input: an empty chunk.
        self.add_bars(1, [(10, 10, 10, 10, 1)])
        await self.aggregate(company_ids=())
        self.assertEqual(self.rows(), [])


if __name__ == "__main__":
    unittest.main()
