"""Test excluding the worst predictions rather than selecting the best.

Decile analysis showed the bottom decile realising about -0.14 pp/hour while
deciles 1-9 sit in a narrow +0.09 to +0.14 band. The ordering carries
information at the bottom and almost none across the rest, so a rule that drops
the worst and holds everything else should beat both naive and any top-K rule.

Compared against two baselines: equal-weight over all rows, and equal-weight
over positive predictions only.
"""

import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _HERE)
from _common import use_project_root

use_project_root()

import numpy as np
import pandas as pd
from scipy import stats

from threshold_backtest import ORGANISM, FILES, load, baseline
from threshold_significance import newey_west_t, HORIZON_BARS

DROP_FRACTIONS = (0.0, 0.10, 0.20, 0.30, 0.50, 0.75, 0.90)


def hold_after_dropping(df: pd.DataFrame, score: str, drop: float,
                        positive_only: bool) -> np.ndarray:
    """Equal-weight everything except the worst ``drop`` fraction, per hour."""
    out = []
    for _hour, group in df.groupby("hour"):
        pool = group[group["prediction"] > 0] if positive_only else group
        col = pool[score].dropna()
        if not len(col):
            out.append(0.0)
            continue
        n_drop = int(np.floor(len(col) * drop))
        kept = col.nlargest(len(col) - n_drop).index if n_drop else col.index
        if not len(kept):
            out.append(0.0)
            continue
        out.append(float(pool.loc[kept, "target"].mean()))
    return np.array(out)


def main() -> None:
    pd.set_option("display.width", 200)
    for label, name in FILES.items():
        df = load(os.path.join(ORGANISM, name))
        base, _ = baseline(df)
        print()
        print("=" * 104)
        print(f"{label}: {len(base)} hour buckets | naive (all rows) {base.mean()*100:+.4f} pp/hour")
        print("=" * 104)

        rows = []
        for positive_only in (False, True):
            for drop in DROP_FRACTIONS:
                series = hold_after_dropping(df, "prediction", drop, positive_only)
                diff = series - base
                rows.append({
                    "rule": ("positive only, " if positive_only else "all rows, ")
                            + (f"drop worst {drop:.0%}" if drop else "drop nothing"),
                    "pp_hour": series.mean() * 100,
                    "edge_pp": diff.mean() * 100,
                    "NW_t": newey_west_t(diff, HORIZON_BARS),
                    # Naive p, shown only to contrast with NW_t: it ignores the
                    # ~24-fold overlap and is optimistic. Trust NW_t.
                    "naive_p": stats.ttest_1samp(diff, 0.0).pvalue,
                })
        print(pd.DataFrame(rows).to_string(index=False, float_format=lambda v: f"{v:8.4f}"))


if __name__ == "__main__":
    main()
