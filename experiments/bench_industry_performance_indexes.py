"""Do any indexes speed up the IndustryPerformance writer?

The writer is the expensive half now -- roughly 250s per 90-day chunk, 40
minutes for a full rebuild -- and its plan carries two temp b-trees:

    SEARCH t USING INDEX idx_tda_interval_rowcount_end (interval=? AND end>? AND end<?)
    USE TEMP B-TREE FOR ORDER BY      <- the per-company window ordering
    USE TEMP B-TREE FOR GROUP BY      <- (date, hour)

Those are the two places an index could help. This copies a representative
slice of the real tables into an in-memory database so candidates can be
created and timed without writing to the real file, then reports the plan and
the runtime for each.

A slice is not the whole table, so treat the ranking as the finding and the
absolute times as indicative. Anything that does not beat the baseline here
will not be worth building on 22M rows either.

Usage:
    python experiments/bench_industry_performance_indexes.py [days]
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

from src.data_access.IndustryPerformance import _CREATE_TABLE, build_update_query

# Candidates, in the order the plan's two temp b-trees suggest.
CANDIDATES = {
    "none (baseline)": [],
    "ANALYZE only": ["ANALYZE"],
    "window ordering": [
        "CREATE INDEX ix_a ON TradingDataAggregation(company_id, end, interval)"
    ],
    "covering the scan": [
        "CREATE INDEX ix_b ON TradingDataAggregation"
        "(interval, end, company_id, close, cv_close, date, hour, row_count)"
    ],
    "grouping key": [
        "CREATE INDEX ix_c ON TradingDataAggregation(interval, date, hour, company_id)"
    ],
    "window ordering + ANALYZE": [
        "CREATE INDEX ix_d ON TradingDataAggregation(company_id, end, interval)",
        "ANALYZE",
    ],
}

COPY_TABLES = ("Company", "Industry", "IndustryOffice", "Exchange", "TickerType")


SLICE_MULTIPLE = 4


def build_slice(days: int) -> sqlite3.Connection:
    """Copy the tables the writer touches into an in-memory database.

    Copies SLICE_MULTIPLE times the queried range. A slice exactly as wide as
    the query makes the end-range filter select all of it, so the planner scans
    where production would use idx_tda_interval_rowcount_end -- which is the
    difference between measuring the real bottleneck and a different one.
    """
    cfg = json.load(open("config.json"))
    path = os.path.join(cfg["db_folder"], cfg["db_name"]).replace(os.sep, "/")
    source = sqlite3.connect("file:" + path + "?mode=ro", uri=True)
    hi = source.execute("SELECT MAX(end) FROM TradingDataAggregation").fetchone()[0]
    lo = hi - days * 24 * 3600
    slice_lo = hi - days * SLICE_MULTIPLE * 24 * 3600

    memory = sqlite3.connect(":memory:")
    for table in COPY_TABLES:
        ddl = source.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)
        ).fetchone()[0]
        memory.execute(ddl)
        rows = source.execute(f"SELECT * FROM {table}").fetchall()
        if rows:
            placeholders = ",".join("?" * len(rows[0]))
            memory.executemany(f"INSERT INTO {table} VALUES ({placeholders})", rows)

    ddl = source.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='TradingDataAggregation'"
    ).fetchone()[0]
    memory.execute(ddl)
    rows = source.execute(
        "SELECT * FROM TradingDataAggregation WHERE end >= ? AND end <= ?",
        (slice_lo, hi)
    ).fetchall()
    placeholders = ",".join("?" * len(rows[0]))
    memory.executemany(
        f"INSERT INTO TradingDataAggregation VALUES ({placeholders})", rows)
    # The indexes the real table already carries, so the baseline is honest.
    for name, ddl in source.execute(
        "SELECT name, sql FROM sqlite_master WHERE type='index' "
        "AND tbl_name='TradingDataAggregation' AND sql IS NOT NULL"
    ).fetchall():
        memory.execute(ddl)
    memory.commit()
    source.close()
    print(f"slice: {len(rows):,} rows over {days * SLICE_MULTIPLE} days; "
          f"querying the most recent {days}")
    return memory, lo, hi


def main() -> None:
    days = int(sys.argv[1]) if len(sys.argv) > 1 else 60
    memory, lo, hi = build_slice(days)
    query, params = build_update_query(lo, hi)
    write = query.replace("INSERT INTO IndustryPerformance",
                          "INSERT INTO Scratch")
    create = _CREATE_TABLE.replace("IndustryPerformance", "Scratch")

    print(f"\n{'candidate':<28} {'time':>9}   plan highlights")
    baseline = None
    for label, statements in CANDIDATES.items():
        for name in ("ix_a", "ix_b", "ix_c", "ix_d"):
            memory.execute(f"DROP INDEX IF EXISTS {name}")
        # ANALYZE writes sqlite_stat1, and those stats persist. Without this
        # every candidate after the first ANALYZE is measured with statistics
        # the ones before it did not have, so the comparison would be measuring
        # the order the candidates happen to be listed in.
        memory.execute("DROP TABLE IF EXISTS sqlite_stat1")
        memory.execute("ANALYZE sqlite_master")
        memory.execute("DROP TABLE IF EXISTS Scratch")
        memory.execute(create)
        for statement in statements:
            memory.execute(statement)

        started = time.time()
        memory.execute(write, params)
        elapsed = time.time() - started
        baseline = elapsed if baseline is None else baseline

        plan = [r[-1] for r in memory.execute("EXPLAIN QUERY PLAN " + write, params)]
        temps = sum("TEMP B-TREE" in line for line in plan)
        used = next((line.split("USING")[-1].strip() for line in plan
                     if "TradingDataAggregation" in line and "USING" in line), "scan")
        delta = "" if label.startswith("none") else f" ({elapsed / baseline - 1:+.0%})"
        print(f"{label:<28} {elapsed:>8.2f}s{delta}   temp b-trees: {temps}")
        print(f"{'':<28} {'':>9}   {used[:70]}")

    print("\nAn index only earns its place if it beats the baseline by enough to "
          "pay for\nthe write cost it adds to every aggregation update.")


if __name__ == "__main__":
    main()
