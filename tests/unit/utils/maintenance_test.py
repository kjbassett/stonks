"""Unit tests for src/utils/maintenance.py."""

import unittest
from unittest.mock import AsyncMock, patch

from src.utils.maintenance import (
    DEFAULT_BACKUP_PATH,
    MaintenanceOptions,
    _ordered_steps,
    run_all_maintenance,
    run_maintenance,
)


def fake_steps(names, failing=()):
    """Build (label, AsyncMock) pairs, optionally raising on some."""
    steps = []
    for name in names:
        mock = AsyncMock()
        if name in failing:
            mock.side_effect = RuntimeError(f"{name} broke")
        steps.append((name, mock))
    return steps


class MaintenanceTestCase(unittest.IsolatedAsyncioTestCase):

    def patch_steps(self, steps):
        patcher = patch("src.utils.maintenance._ordered_steps", return_value=steps)
        patcher.start()
        self.addCleanup(patcher.stop)


class TestRunMaintenance(MaintenanceTestCase):

    async def test_every_step_runs(self):
        # Arrange
        steps = fake_steps(["a", "b", "c"])
        self.patch_steps(steps)
        # Act
        await run_maintenance()
        # Assert
        for _label, step in steps:
            step.assert_awaited_once()

    async def test_steps_run_in_the_order_given(self):
        # Arrange - the order is load-bearing: aggregations read what the fills
        # wrote, and the backup has to see all of it.
        calls = []
        steps = [(name, AsyncMock(side_effect=lambda n=name: calls.append(n)))
                 for name in ("first", "second", "third")]
        self.patch_steps(steps)
        # Act
        await run_maintenance()
        # Assert
        self.assertEqual(calls, ["first", "second", "third"])

    async def test_each_step_reports_success(self):
        self.patch_steps(fake_steps(["a", "b"]))
        results = await run_maintenance()
        self.assertTrue(all(v.startswith("ok in") for v in results.values()))

    async def test_a_failing_step_does_not_stop_the_rest(self):
        # Arrange - stopping would skip the backup, and every step is
        # idempotent, so continuing is safe.
        steps = fake_steps(["a", "b", "c"], failing=["b"])
        self.patch_steps(steps)
        # Act
        await run_maintenance()
        # Assert
        steps[2][1].assert_awaited_once()

    async def test_a_failure_is_recorded_rather_than_swallowed(self):
        self.patch_steps(fake_steps(["a", "b"], failing=["a"]))
        results = await run_maintenance()
        self.assertTrue(results["a"].startswith("failed:"))
        self.assertIn("a broke", results["a"])

    async def test_an_empty_sequence_returns_nothing(self):
        # Arrange - invalid configuration, not a crash.
        self.patch_steps([])
        self.assertEqual(await run_maintenance(), {})

    async def test_the_options_reach_the_steps(self):
        # Arrange
        options = MaintenanceOptions(backup_path="D:/elsewhere")
        with patch("src.utils.maintenance._ordered_steps",
                   return_value=[]) as ordered:
            # Act
            await run_maintenance(options=options)
        # Assert
        ordered.assert_called_once_with(options)


class TestStepSelection(MaintenanceTestCase):

    async def test_only_the_chosen_steps_run(self):
        # Arrange
        steps = fake_steps(["a", "b", "c"])
        self.patch_steps(steps)
        # Act
        results = await run_maintenance(["a", "c"])
        # Assert
        self.assertEqual(list(results), ["a", "c"])
        steps[1][1].assert_not_awaited()

    async def test_chosen_steps_keep_the_run_order(self):
        # Arrange - edge case: asked for backwards, the dependency order wins.
        calls = []
        steps = [(name, AsyncMock(side_effect=lambda n=name: calls.append(n)))
                 for name in ("first", "second")]
        self.patch_steps(steps)
        # Act
        await run_maintenance(["second", "first"])
        # Assert
        self.assertEqual(calls, ["first", "second"])

    async def test_an_empty_choice_runs_nothing(self):
        # Arrange - edge case: [] is a choice, unlike None.
        steps = fake_steps(["a"])
        self.patch_steps(steps)
        # Act
        results = await run_maintenance([])
        # Assert
        self.assertEqual(results, {})
        steps[0][1].assert_not_awaited()

    async def test_an_unknown_step_runs_nothing(self):
        # Arrange - a typo must not quietly run the rest.
        steps = fake_steps(["a"])
        self.patch_steps(steps)
        # Act / Assert
        with self.assertRaises(ValueError):
            await run_maintenance(["a", "nope"])
        steps[0][1].assert_not_awaited()


class TestOrderedSteps(unittest.TestCase):
    """The real sequence, without running any of it."""

    def steps(self):
        return [label for label, _step in _ordered_steps(MaintenanceOptions())]

    def test_the_backup_runs_last(self):
        # Arrange - it closes and reopens the connection, and should contain
        # everything the run produced.
        self.assertEqual(self.steps()[-1], "backup")

    def test_the_calendar_runs_first(self):
        # Arrange - session boundaries decide which bars every derived table
        # even looks at.
        self.assertEqual(self.steps()[0], "market calendar")

    def test_splits_are_cleared_before_data_is_refilled(self):
        # Arrange - the other way round refetches around stale prices.
        labels = self.steps()
        self.assertLess(labels.index("split adjustments"),
                        labels.index("fill trading data"))

    def test_aggregations_run_after_the_fills(self):
        # Arrange - a bar aggregated from a half-filled hour is silently wrong
        # rather than missing.
        labels = self.steps()
        self.assertLess(labels.index("fill trading data"),
                        labels.index("hourly aggregations"))

    def test_derived_tables_run_after_the_hourly_aggregation(self):
        labels = self.steps()
        for derived in ("industry performance", "company bar metrics"):
            with self.subTest(table=derived):
                self.assertLess(labels.index("hourly aggregations"),
                                labels.index(derived))

    def test_statistics_are_rebuilt_before_optimising(self):
        labels = self.steps()
        self.assertLess(labels.index("analyze"), labels.index("optimize"))

    def test_every_step_is_callable_without_arguments(self):
        # Arrange - run_maintenance awaits each with no arguments, so a step
        # needing one would fail only at runtime.
        import inspect
        for label, step in _ordered_steps(MaintenanceOptions()):
            with self.subTest(step=label):
                target = step.func if hasattr(step, "func") else step
                required = [
                    p for name, p in inspect.signature(target).parameters.items()
                    if p.default is inspect.Parameter.empty
                ]
                bound = len(getattr(step, "args", ()))
                self.assertLessEqual(len(required) - bound, 0)


class TestOptionsAreBound(unittest.TestCase):
    """The options land in the steps that take them."""

    def keywords(self, label, options):
        step = dict(_ordered_steps(options))[label]
        return step.args, step.keywords

    def test_the_lookback_reaches_every_aggregation(self):
        # Arrange
        options = MaintenanceOptions(lookback_hours=2400)
        for label in ("hourly aggregations", "industry performance",
                      "company bar metrics"):
            with self.subTest(step=label):
                # Act
                _args, keywords = self.keywords(label, options)
                # Assert
                self.assertEqual(keywords["lookback_hours"], 2400)

    def test_the_companies_reach_the_fills_and_hourly_aggregation(self):
        options = MaintenanceOptions(companies="AAPL,MSFT")
        for label in ("fill trading data", "fill news", "hourly aggregations"):
            with self.subTest(step=label):
                args, _keywords = self.keywords(label, options)
                self.assertEqual(args, ("AAPL,MSFT",))

    def test_the_split_offset_reaches_the_split_step(self):
        args, _keywords = self.keywords(
            "split adjustments", MaintenanceOptions(split_since_days=-730))
        self.assertEqual(args, (-730,))


class TestPluginWrapper(unittest.IsolatedAsyncioTestCase):

    async def run_plugin(self, *args, **kwargs):
        with patch("src.utils.maintenance.run_maintenance",
                   new=AsyncMock(return_value={"a": "ok in 0s"})) as runner:
            result = await run_all_maintenance(*args, **kwargs)
        return runner, result

    async def test_it_forwards_to_run_maintenance(self):
        # Act
        runner, result = await self.run_plugin(
            "hourly aggregations, backup", "D:/elsewhere", 2400, "AAPL", -30)
        # Assert
        runner.assert_awaited_once_with(
            ["hourly aggregations", "backup"],
            MaintenanceOptions("D:/elsewhere", 2400, "AAPL", -30))
        self.assertEqual(result, {"a": "ok in 0s"})

    async def test_no_steps_means_every_step(self):
        runner, _result = await self.run_plugin()
        runner.assert_awaited_once_with(None, MaintenanceOptions())

    async def test_blank_entries_are_ignored(self):
        # Edge case: a trailing comma from the textbox.
        runner, _result = await self.run_plugin("backup, ,")
        runner.assert_awaited_once_with(["backup"], MaintenanceOptions())

    async def test_it_defaults_to_the_configured_backup_path(self):
        runner, _result = await self.run_plugin()
        self.assertEqual(runner.await_args.args[1].backup_path, DEFAULT_BACKUP_PATH)

    def test_it_is_registered_as_a_plugin(self):
        self.assertTrue(getattr(run_all_maintenance, "is_plugin", False))


if __name__ == "__main__":
    unittest.main()


class TestMaintenanceRespondsToStop(unittest.IsolatedAsyncioTestCase):
    """Maintenance holds the machine for hours; it has to be interruptible."""

    def steps(self, calls):
        async def record(label):
            calls.append(label)
        return [("first", lambda: record("first")),
                ("second", lambda: record("second"))]

    async def run_with(self, is_stopped, calls):
        with patch("src.utils.maintenance._ordered_steps",
                   return_value=self.steps(calls)), \
             patch("src.utils.maintenance.wait_while_paused", AsyncMock()), \
             patch("src.utils.maintenance.is_stop_requested",
                   side_effect=is_stopped):
            return await run_maintenance()

    async def test_every_step_runs_when_nothing_is_asked_for(self):
        # Arrange
        calls = []
        # Act
        await self.run_with(lambda: False, calls)
        # Assert
        self.assertEqual(calls, ["first", "second"])

    async def test_a_stop_leaves_the_remaining_steps_alone(self):
        # Arrange - asked for after the first step has already run.
        calls = []
        answers = iter([False, True])
        # Act
        results = await self.run_with(lambda: next(answers), calls)
        # Assert
        self.assertEqual(calls, ["first"])
        self.assertEqual(results["second"], "skipped: stop requested")

    async def test_it_waits_at_every_step_boundary(self):
        # Arrange - edge case: the pause is checked before each step, not once.
        waited = AsyncMock()
        with patch("src.utils.maintenance._ordered_steps",
                   return_value=self.steps([])), \
             patch("src.utils.maintenance.wait_while_paused", waited), \
             patch("src.utils.maintenance.is_stop_requested",
                   return_value=False):
            await run_maintenance()
        # Assert
        self.assertEqual(waited.await_count, 2)
