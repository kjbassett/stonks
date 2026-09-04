"""Unit tests for src/aggregations/windowed_rebuild.py.

The windowing that both derived tables share. All I/O is mocked: the rebuild
callable, the market calendar and the pause hook.
"""

import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from src.aggregations.windowed_rebuild import rebuild_in_windows

HOUR = 3600
NOW = 1_800_000_000
PLUGIN_ID = "test.plugin"


class WindowedRebuildTestCase(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        self.rebuild = AsyncMock()

        self.earliest = patch(
            "src.aggregations.windowed_rebuild.earliest_market_time",
            return_value=NOW - 10 * 24 * HOUR,
        )
        self.earliest.start()
        self.addCleanup(self.earliest.stop)

        self.pause = patch(
            "src.aggregations.windowed_rebuild.wait_if_paused", new=AsyncMock()
        )
        self.paused = self.pause.start()
        self.addCleanup(self.pause.stop)

        clock = patch("src.aggregations.windowed_rebuild.datetime")
        self.clock = clock.start()
        self.addCleanup(clock.stop)
        self.clock.now.return_value.timestamp.return_value = NOW
        self.clock.fromtimestamp.side_effect = lambda ts: MagicMock(
            **{"date.return_value": ts}
        )

    async def run_rebuild(self, hours_per_query, lookback_hours):
        await rebuild_in_windows(
            self.rebuild, PLUGIN_ID, "test table", hours_per_query, lookback_hours
        )

    def windows(self):
        """The (start, end) pairs the callable was asked to rebuild."""
        return [c.args for c in self.rebuild.call_args_list]


class TestRebuildInWindows(WindowedRebuildTestCase):

    async def test_it_covers_the_requested_lookback(self):
        # Arrange - 10 days back in 5-day windows.
        await self.run_rebuild(hours_per_query=120, lookback_hours=240)
        # Assert
        windows = self.windows()
        self.assertEqual(len(windows), 2)
        self.assertEqual(windows[0][0], NOW - 240 * HOUR)

    async def test_windows_are_contiguous(self):
        # Arrange - a gap between windows leaves bars with no row, which
        # surfaces later as silently dropped training rows rather than an error.
        await self.run_rebuild(hours_per_query=48, lookback_hours=240)
        windows = self.windows()
        # Assert
        for earlier, later in zip(windows, windows[1:]):
            self.assertEqual(earlier[1], later[0])

    async def test_zero_lookback_walks_from_the_earliest_market_time(self):
        # Arrange - 0 means all of history, not nothing.
        await self.run_rebuild(hours_per_query=240, lookback_hours=0)
        self.assertEqual(self.windows()[0][0], NOW - 10 * 24 * HOUR)

    async def test_it_chunks_by_time_and_never_by_company(self):
        # Arrange - an aggregate has to see every member of a bar at once, and a
        # rolling window has to see its own history. Splitting by company would
        # break the first; splitting a company's series would break the second.
        await self.run_rebuild(hours_per_query=120, lookback_hours=240)
        for call in self.rebuild.call_args_list:
            with self.subTest(call=call):
                self.assertEqual(len(call.args), 2)
                self.assertNotIn("company_ids", call.kwargs)

    async def test_a_lookback_shorter_than_one_window_still_runs_once(self):
        # Arrange - edge case: the window is larger than the range requested.
        await self.run_rebuild(hours_per_query=720, lookback_hours=24)
        self.assertEqual(len(self.windows()), 1)

    async def test_it_waits_for_the_pause_flag_each_window(self):
        # Arrange - long rebuilds have to be interruptible.
        await self.run_rebuild(hours_per_query=120, lookback_hours=240)
        self.assertEqual(self.paused.await_count, len(self.windows()))

    async def test_it_checks_the_pause_flag_for_the_caller_s_plugin(self):
        # Arrange - a shared helper must not pause on its own name, or the
        # caller's pause button does nothing.
        await self.run_rebuild(hours_per_query=720, lookback_hours=24)
        self.paused.assert_awaited_with(PLUGIN_ID)

    async def test_a_negative_lookback_produces_no_windows(self):
        # Arrange - invalid input: a lookback in the future means the range is
        # empty, and range() yields nothing rather than looping backwards.
        await self.run_rebuild(hours_per_query=120, lookback_hours=-240)
        self.assertEqual(self.windows(), [])


if __name__ == "__main__":
    unittest.main()
