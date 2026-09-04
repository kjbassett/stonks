"""Unit tests for src/aggregations/update_company_bar_metrics.py.

The windowing is windowed_rebuild's and is tested there. What matters here is
that this plugin rebuilds its own table under its own pause id -- handing the
shared loop the wrong DAO method would rebuild the wrong table silently.
"""

import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from src.aggregations.update_company_bar_metrics import (
    UPDATE_METRICS_PLUGIN_ID,
    update_company_bar_metrics,
)


class TestUpdateCompanyBarMetrics(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        self.dao = AsyncMock()
        self.dao.update_missing_metrics = AsyncMock()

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
            "src.aggregations.update_company_bar_metrics.rebuild_in_windows",
            new=AsyncMock(),
        )
        self.rebuilder = self.rebuild.start()
        self.addCleanup(self.rebuild.stop)

    async def test_it_rebuilds_the_company_bar_metrics_dao(self):
        # Arrange / Act
        await update_company_bar_metrics()
        # Assert
        self.manager.get_dao.assert_called_once_with("CompanyBarMetrics")

    async def test_it_passes_the_daos_update_method(self):
        await update_company_bar_metrics()
        args, _kwargs = self.rebuilder.await_args
        self.assertIs(args[0], self.dao.update_missing_metrics)

    async def test_it_pauses_on_its_own_plugin_id(self):
        # Arrange - sharing IndustryPerformance's id would make one pause button
        # stop both rebuilds.
        await update_company_bar_metrics()
        args, _kwargs = self.rebuilder.await_args
        self.assertEqual(args[1], UPDATE_METRICS_PLUGIN_ID)

    async def test_the_window_size_reaches_the_loop(self):
        await update_company_bar_metrics(hours_per_query=48, lookback_hours=240)
        args, _kwargs = self.rebuilder.await_args
        self.assertEqual(args[3], 48)
        self.assertEqual(args[4], 240)

    async def test_it_defaults_to_all_of_history(self):
        await update_company_bar_metrics()
        args, _kwargs = self.rebuilder.await_args
        self.assertEqual(args[4], 0)


if __name__ == "__main__":
    unittest.main()
