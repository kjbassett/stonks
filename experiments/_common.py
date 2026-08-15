"""Shared setup for experiment scripts.

Experiments live outside the package, so each needs the project root on the path
and as the working directory (config.json is opened relative to it). They also
share one cache of the queried feature frame, which turns a ~7 minute database
query into a sub-second load.
"""

import os
import sys

EXPERIMENTS_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_DIR = os.path.dirname(EXPERIMENTS_DIR)

# Parquet over CSV: measured 24x faster to write, 12x faster to read and 2.6x
# smaller on a 943k x 73 frame.
CACHE_DIR = os.path.join(EXPERIMENTS_DIR, ".cache")
CACHE_PATH = os.path.join(CACHE_DIR, "raw_frame.parquet")

# Matches the window used for the runs these experiments were built against.
WINDOW_SECONDS = -60 * 24 * 60 * 60


def use_project_root() -> None:
    """Put the project root on sys.path and make it the working directory.

    genetic_algorithm imports both ``src.*`` and ``stonks.src.plot``, so the
    project directory and its parent both have to be importable.
    """
    for i, path in enumerate((PROJECT_DIR, os.path.dirname(PROJECT_DIR))):
        if path not in sys.path:
            sys.path.insert(i, path)
    os.chdir(PROJECT_DIR)


def require_cache() -> str:
    """Return the cache path, with a clear message when it has not been built.

    Returns:
        Path to the cached feature frame.

    Raises:
        FileNotFoundError: If the cache has not been created yet.
    """
    if not os.path.exists(CACHE_PATH):
        raise FileNotFoundError(
            f"No cached frame at {CACHE_PATH}. "
            "Run experiments/cache_raw_frame.py first."
        )
    return CACHE_PATH
