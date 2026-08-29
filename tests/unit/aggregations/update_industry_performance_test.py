"""Unit tests for src/aggregations/update_industry_performance.py.

All I/O is mocked: the DAO, the market calendar and the pause hook. What is
under test is the windowing, not the SQL, which IndustryPerformance_test covers.
"""

import unittest
from unittest.mock import AsyncMock, patch

from src.aggregations.update_industry_performance import (
    _process_window,
    update_industry_performance,
)

HOUR = 3600
NOW = 1_800_000_000


class TestUpdateIndustryPerformance(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        self.dao = AsyncMock()
        self.dao.update_missing_performance = AsyncMock()

        manager = unittest.mock.MagicMock()
        manager.get_dao.return_value = self.dao
        # Imported inside the function, so patch it where it is looked up.
        self.dao_patch = patch.dict(
            "sys.modules",
            {"src.data_access.dao_manager": unittest.mock.MagicMock(dao_manager=manager)},
        )
        self.dao_patch.start()
        self.addCleanup(self.dao_patch.stop)

        self.pause = patch(
            "src.aggregations.update_industry_performance.wait_if_paused", new=AsyncMock()
        )
        self.pause.start()
        self.addCleanup(self.pause.stop)

        self.earliest = patch(
            "src.aggregations.update_industry_performance.earliest_market_time",
            return_value=NOW - 10 * 24 * HOUR,
        )
        self.earliest.start()
        self.addCleanup(self.earliest.stop)

        clock = patch("src.aggregations.update_industry_performance.datetime")
        self.clock = clock.start()
        self.addCleanup(clock.stop)
        self.clock.now.return_value.timestamp.return_value = NOW
        self.clock.fromtimestamp.side_effect = lambda ts: unittest.mock.MagicMock(
            **{"date.return_value": ts}
        )

    def _windows(self):
        """The (start, end) pairs the DAO was asked to rebuild."""
        return [c.args for c in self.dao.update_missing_performance.call_args_list]

    async def test_it_covers_the_requested_lookback(self):
        # Arrange - 10 days back in 5-day windows.
        await update_industry_performance(hours_per_query=120, lookback_hours=240)
        # Assert
        windows = self._windows()
        self.assertEqual(len(windows), 2)
        self.assertEqual(windows[0][0], NOW - 240 * HOUR)

    async def test_windows_are_contiguous(self):
        # Arrange - a gap between windows leaves bars with no context row, which
        # surfaces later as silently dropped training rows rather than an error.
        await update_industry_performance(hours_per_query=48, lookback_hours=240)
        windows = self._windows()
        # Assert
        for earlier, later in zip(windows, windows[1:]):
            self.assertEqual(earlier[1], later[0])

    async def test_zero_lookback_walks_from_the_earliest_market_time(self):
        # Arrange - 0 means all of history, not nothing.
        await update_industry_performance(hours_per_query=240, lookback_hours=0)
        self.assertEqual(self._windows()[0][0], NOW - 10 * 24 * HOUR)

    async def test_it_chunks_by_time_and_never_by_company(self):
        # Arrange - the aggregate is cross-sectional, so a bar has to see every
        # member at once. Splitting by company would average a subset.
        await update_industry_performance(hours_per_query=120, lookback_hours=240)
        for call in self.dao.update_missing_performance.call_args_list:
            with self.subTest(call=call):
                self.assertEqual(len(call.args), 2)
                self.assertNotIn("company_ids", call.kwargs)

    async def test_a_lookback_shorter_than_one_window_still_runs_once(self):
        # Arrange - edge case: the window is larger than the range requested.
        await update_industry_performance(hours_per_query=720, lookback_hours=24)
        self.assertEqual(len(self._windows()), 1)

    async def test_it_waits_for_the_pause_flag_each_window(self):
        # Arrange - long rebuilds have to be interruptible.
        from src.aggregations.update_industry_performance import wait_if_paused

        await update_industry_performance(hours_per_query=120, lookback_hours=240)
        self.assertEqual(wait_if_paused.await_count, len(self._windows()))

    async def test_a_negative_lookback_produces_no_windows(self):
        # Arrange - invalid input: a lookback in the future means the range is
        # empty, and range() yields nothing rather than looping backwards.
        await update_industry_performance(hours_per_query=120, lookback_hours=-240)
        self.assertEqual(self._windows(), [])


class TestProcessWindow(unittest.IsolatedAsyncioTestCase):

    async def test_it_forwards_the_bounds_to_the_dao(self):
        # Arrange
        dao = AsyncMock()
        with patch("src.aggregations.update_industry_performance.datetime") as clock:
            clock.now.return_value.timestamp.return_value = NOW
            clock.fromtimestamp.return_value.date.return_value = "d"
            # Act
            await _process_window(dao, 100, 200, 1, 1)
        # Assert
        dao.update_missing_performance.assert_awaited_once_with(100, 200)


if __name__ == "__main__":
    unittest.main()
