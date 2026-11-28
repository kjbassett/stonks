"""Tests for src/utils/log_config.py: what reaches the log file when a real process exits."""

import os
import subprocess
import sys
import tempfile
import textwrap
import unittest

_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))


def _run_process(log_dir: str, body: str) -> str:
    """Run body in a fresh interpreter with logging set up in log_dir; return app.log."""
    script = textwrap.dedent(f"""
        import logging
        from src.utils.log_config import setup_logging
        setup_logging({log_dir!r})
        log = logging.getLogger("log_config_test")
    """) + textwrap.dedent(body)
    subprocess.run([sys.executable, "-c", script], cwd=_PROJECT_ROOT, check=False,
                   capture_output=True, timeout=120)
    with open(os.path.join(log_dir, "app.log"), encoding="utf-8") as f:
        return f.read()


class TestQueuedRecordsSurviveExit(unittest.TestCase):

    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)

    def test_the_last_record_before_a_normal_exit_is_written(self):
        # Act
        text = _run_process(self.folder.name, 'log.warning("last words")')
        # Assert
        self.assertIn("last words", text)

    def test_a_burst_right_before_exit_is_all_written(self):
        # Edge case: many records still queued when the interpreter shuts down.
        text = _run_process(self.folder.name, 'for i in range(2000): log.warning("burst %d", i)')
        self.assertIn("burst 1999", text)

    def test_a_record_before_an_uncaught_error_is_written(self):
        # Edge case: the process dies from an exception, the case logs matter most.
        text = _run_process(self.folder.name, 'log.error("about to fail")\nraise RuntimeError("x")')
        self.assertIn("about to fail", text)

    def test_shutting_down_twice_is_harmless(self):
        # Invalid use: an explicit call, then the exit hook runs it again.
        text = _run_process(self.folder.name, textwrap.dedent('''
            from src.utils.log_config import shutdown_logging
            log.warning("before")
            shutdown_logging()
            shutdown_logging()
        '''))
        self.assertIn("before", text)


if __name__ == "__main__":
    unittest.main()
