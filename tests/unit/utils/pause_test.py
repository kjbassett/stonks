"""A long run has to be interruptible without killing it."""

import unittest
from unittest.mock import AsyncMock, patch

import src.utils.pause as pause_module
from src.utils.pause import is_stop_requested, wait_while_paused


class FakeFlag:
    """Stands in for a flag file, reporting presence a set number of times."""

    def __init__(self, present_for: int = 0) -> None:
        self.checks = 0
        self.present_for = present_for

    def exists(self) -> bool:
        """Report presence for the first present_for checks, then absence."""
        self.checks += 1
        return self.checks <= self.present_for


class TestWaitWhilePaused(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        # Each test starts with the throttle expired, or a later test would be
        # skipped by an earlier one's check.
        pause_module._last_checked_at = 0.0

    async def wait(self, flag, sleep=None):
        with patch.object(pause_module, "PAUSE_PATH", flag), \
             patch.object(pause_module.asyncio, "sleep",
                          sleep or AsyncMock()):
            await wait_while_paused()

    async def test_an_unpaused_run_continues_immediately(self):
        # Arrange
        flag, sleep = FakeFlag(present_for=0), AsyncMock()
        # Act
        await self.wait(flag, sleep)
        # Assert
        sleep.assert_not_awaited()

    async def test_a_paused_run_waits_until_the_flag_goes(self):
        # Arrange - one check enters the wait, three more keep it there.
        flag, sleep = FakeFlag(present_for=4), AsyncMock()
        # Act
        await self.wait(flag, sleep)
        # Assert
        self.assertEqual(sleep.await_count, 3)

    async def test_it_is_cheap_to_call_in_a_loop(self):
        # Arrange - edge case: called every batch, it must not stat the file
        # every time.
        flag = FakeFlag(present_for=0)
        await self.wait(flag)
        checks_after_first = flag.checks
        for _ in range(100):
            await self.wait(flag)
        # Assert
        self.assertEqual(flag.checks, checks_after_first)

    async def test_the_throttle_does_not_block_the_first_call(self):
        # Arrange - edge case: a run that starts already paused must notice
        # rather than sail through its first checkpoint.
        flag, sleep = FakeFlag(present_for=2), AsyncMock()
        await self.wait(flag, sleep)
        self.assertEqual(sleep.await_count, 1)


class TestIsStopRequested(unittest.TestCase):

    def test_no_file_means_keep_going(self):
        with patch.object(pause_module, "STOP_PATH", FakeFlag(present_for=0)):
            self.assertFalse(is_stop_requested())

    def test_the_file_means_shut_down(self):
        with patch.object(pause_module, "STOP_PATH", FakeFlag(present_for=1)):
            self.assertTrue(is_stop_requested())

    def test_it_is_not_throttled(self):
        # Arrange - invalid to share the pause throttle: a stop must be seen
        # the moment it is asked for, not up to two seconds later.
        flag = FakeFlag(present_for=5)
        with patch.object(pause_module, "STOP_PATH", flag):
            results = [is_stop_requested() for _ in range(3)]
        # Assert
        self.assertEqual(results, [True, True, True])


if __name__ == "__main__":
    unittest.main()
