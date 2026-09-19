"""Pause or stop a long run from outside the process, with a file.

Maintenance and a training run both hold the machine for hours. webrock's
pause only works when the function is running inside the webrock server, so a
standalone run had no way to yield. Creating a file is something a person, a
script or another session can do without signalling the process.

    pause:   create PAUSE   -- blocks at the next checkpoint, frees the GPU
    resume:  delete PAUSE
    stop:    create STOP    -- finishes the current step and shuts down cleanly
"""

import asyncio
import logging
import time
from pathlib import Path

_PROJECT_ROOT = Path(__file__).resolve().parents[2]
PAUSE_PATH = _PROJECT_ROOT / "PAUSE"
STOP_PATH = _PROJECT_ROOT / "STOP"

# How often a paused run looks to see whether it may continue.
POLL_SECONDS = 2.0

# Checkpoints sit in batch loops, so the flags are read at most this often
# rather than once per batch.
CHECK_INTERVAL_SECONDS = 2.0

_log = logging.getLogger("utils.pause")
_last_checked_at = 0.0


def _is_due() -> bool:
    """Report whether enough time has passed to read the flags again."""
    global _last_checked_at
    now = time.monotonic()
    if now - _last_checked_at < CHECK_INTERVAL_SECONDS:
        return False
    _last_checked_at = now
    return True


def is_stop_requested() -> bool:
    """Report whether a clean shutdown has been asked for.

    Returns:
        True if the STOP file is present.
    """
    return STOP_PATH.exists()


async def wait_while_paused() -> None:
    """Block while the PAUSE file exists, then return.

    Cheap enough to call inside a batch loop: the flags are read at most once
    every CHECK_INTERVAL_SECONDS.
    """
    if not _is_due() or not PAUSE_PATH.exists():
        return
    _log.warning("Paused. Delete %s to continue.", PAUSE_PATH)
    while PAUSE_PATH.exists():
        await asyncio.sleep(POLL_SECONDS)
    _log.warning("Resumed.")
