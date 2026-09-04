"""Unit tests for src/aggregations/update_industry_performance.py.

The windowing itself moved to windowed_rebuild, which both derived tables share
and windowed_rebuild_test covers. What is left here is the wiring: that this
plugin hands the shared loop the right DAO method and its own plugin id.
"""

import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from src.aggregations.update_industry_performance import (
    UPDATE_PERFORMANCE_PLUGIN_ID,
    update_industry_performance,
)


class TestUpdateIndustryPerformance(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        self.dao = AsyncMock()
        self.dao.update_missing_performance = AsyncMock()

        manager = MagicMock()
        manager.get_dao.return_value = self.dao
        # Imported inside the function, so patch it where it is looked up.
        self.dao_patch = patch.dict(
            "sys.modules",
            {"src.data_access.dao_manager": MagicMock(dao_manager=manager)},
        )
        self.dao_patch.start()
        self.addCleanup(self.dao_patch.stop)
        self.manager = manager

        self.rebuild = patch(
            "src.aggregations.update_industry_performance.rebuild_in_windows",
            new=AsyncMock(),
        )
        self.rebuilder = self.rebuild.start()
        self.addCleanup(self.rebuild.stop)

    async def test_it_rebuilds_the_industry_performance_dao(self):
        # Arrange / Act
        await update_industry_performance()
        # Assert
        self.manager.get_dao.assert_called_once_with("IndustryPerformance")

    async def test_it_passes_the_daos_update_method(self):
        # Arrange - the shared loop calls whatever it is given, so handing it
        # the wrong method would rebuild the wrong table without complaint.
        await update_industry_performance()
        # Assert
        args, _kwargs = self.rebuilder.await_args
        self.assertIs(args[0], self.dao.update_missing_performance)

    async def test_it_pauses_on_its_own_plugin_id(self):
        # Arrange - the pause button is per plugin; a shared id would stop both.
        await update_industry_performance()
        args, _kwargs = self.rebuilder.await_args
        self.assertEqual(args[1], UPDATE_PERFORMANCE_PLUGIN_ID)

    async def test_the_window_size_reaches_the_loop(self):
        await update_industry_performance(hours_per_query=48, lookback_hours=240)
        args, _kwargs = self.rebuilder.await_args
        self.assertEqual(args[3], 48)
        self.assertEqual(args[4], 240)

    async def test_it_defaults_to_all_of_history(self):
        # Arrange - 0 means walk from the retention cutoff, not do nothing.
        await update_industry_performance()
        args, _kwargs = self.rebuilder.await_args
        self.assertEqual(args[4], 0)


if __name__ == "__main__":
    unittest.main()
