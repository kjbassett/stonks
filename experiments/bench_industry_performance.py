"""Cost of the IndustryPerformance join against the real DataCompiler query.

Re-run this whenever the query shape changes. The numbers it produces are easy
to get wrong by measuring the wrong baseline: an earlier version of this used
SELECT COUNT(*) and reported +27% for a join that is actually +8%, because the
48 lag window functions construct_inner_query already emits dwarf everything
else in the query.

Builds the context table in an ATTACHed in-memory database, so index and shape
candidates can be compared without writing to the real file.

Usage:
    python experiments/bench_industry_performance.py [days]
"""

import json
import os
import sqlite3
import sys
import time

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _HERE)
from _common import use_project_root

use_project_root()

import numpy as np

from src.data_access.DataCompiler import construct_query
from src.data_access.IndustryPerformance import _CREATE_TABLE, build_update_query

MAX_WINDOW = 24
NUM_WINDOWS = 12


def open_connection():
    """Read-only connection to the real database, plus a scratch in-memory one."""
    cfg = json.load(open("config.json"))
    path = os.path.join(cfg["db_folder"], cfg["db_name"]).replace(os.sep, "/")
    con = sqlite3.connect("file:" + path + "?mode=ro", uri=True)
    con.execute("ATTACH ':memory:' AS scratch")
    return con


def build_context(con, lo, hi):
    """Populate scratch.IndustryPerformance for the window, returning seconds taken."""
    con.execute(_CREATE_TABLE.replace("IndustryPerformance", "scratch.IndustryPerformance"))
    query, params = build_update_query(lo, hi)
    started = time.time()
    con.execute(
        query.replace("INSERT INTO IndustryPerformance",
                      "INSERT INTO scratch.IndustryPerformance"),
        params,
    )
    return time.time() - started


def timed(con, label, sql, params):
    """Run a query, print how long it took, and return the elapsed seconds."""
    started = time.time()
    cursor = con.execute(sql, params)
    rows = cursor.fetchall()
    elapsed = time.time() - started
    print(f"  {label:44s} {elapsed:8.2f}s   {len(rows):,} rows "
          f"x {len(cursor.description)} cols")
    return elapsed, rows, [d[0] for d in cursor.description]


def main() -> None:
    days = int(sys.argv[1]) if len(sys.argv) > 1 else 30
    con = open_connection()
    hi = con.execute("SELECT MAX(end) FROM TradingDataAggregation").fetchone()[0]
    lo = hi - days * 24 * 3600

    seconds = build_context(con, lo, hi)
    rows = con.execute("SELECT COUNT(*) FROM scratch.IndustryPerformance").fetchone()[0]
    print(f"context: {rows:,} rows in {seconds:.1f}s")

    shared = dict(
        min_timestamp=lo, max_timestamp=hi, max_window=MAX_WINDOW,
        num_windows=NUM_WINDOWS, num_news=1, target_offset=24,
        include_after_hours=False,
    )
    with_context, params = construct_query("hour", **shared)
    without_context, _ = construct_query(
        "hour", include_market_context=False, include_industry_context=False, **shared
    )
    # The real table does not exist in scratch, so point the join at the copy.
    with_context = with_context.replace(
        "JOIN IndustryPerformance", "JOIN scratch.IndustryPerformance")

    print(f"\n=== real generated query, {days}d ===")
    base, _, base_cols = timed(con, "without context", without_context, params)
    ctx, ctx_rows, ctx_cols = timed(con, "with context", with_context, params)
    print(f"\n  {len(base_cols)} -> {len(ctx_cols)} columns")
    print(f"  overhead {ctx - base:+.2f}s ({(ctx / base - 1) * 100:+.0f}%)")

    # The residuals are arithmetic in the wrapping SELECT precisely so that they
    # add no window functions; if that regresses, the cost above will too.
    print(f"\n  LAG( in query without context: {without_context.count('LAG(')}")
    print(f"  LAG( in query with context:    {with_context.count('LAG(')}")

    names = {n: i for i, n in enumerate(ctx_cols)}
    for column in ("market_close_ratio_lag_24", "rel_market_close_ratio_lag_24",
                   "rel_industry_close_ratio_lag_24"):
        if column in names:
            filled = sum(1 for r in ctx_rows if r[names[column]] is not None)
            print(f"  {column:34s} non-null {filled:,}/{len(ctx_rows):,} "
                  f"({filled / max(len(ctx_rows), 1):.1%})")

    # A residual of exactly 1.0 everywhere is the signature of grouping the
    # aggregate by `end` instead of (date, hour): each company becomes its own
    # industry, so own / industry is 1 by construction.
    idx = names.get("rel_industry_close_ratio_lag_24")
    if idx is not None:
        values = [r[idx] for r in ctx_rows if r[idx] is not None]
        if values:
            ones = sum(1 for v in values if abs(v - 1.0) < 1e-12)
            print(f"  rel_industry_close_ratio_lag_24 exactly 1.0: "
                  f"{ones:,}/{len(values):,}"
                  f"{'   <-- grouping bug' if ones == len(values) else ''}")


if __name__ == "__main__":
    main()
