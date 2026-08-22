"""Filter by a confidence ratio, then weight the survivors by that same ratio.

This is the configuration actually intended for trading: the ratio decides both
which rows qualify and how much each qualifying row receives.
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

KEEP_FRACTIONS = [0.50, 0.25, 0.10, 0.05]


def filter_and_weight(df: pd.DataFrame, ratio: str, keep: float) -> np.ndarray:
    """Per-hour return: keep the top ``keep`` by ratio, weight them by it."""
    out = []
    for _hour, group in df.groupby("hour"):
        pool = group[group["prediction"] > 0]
        n_keep = int(np.floor(len(pool) * keep))
        if n_keep < 1:
            out.append(0.0)
            continue
        picked = pool.nlargest(n_keep, ratio)
        w = picked[ratio].clip(lower=0)
        if w.sum() <= 0:
            out.append(0.0)
            continue
        out.append(float((picked["target"] * (w / w.sum())).sum()))
    return np.array(out)


def main() -> None:
    for label, name in FILES.items():
        df = load(os.path.join(ORGANISM, name))
        base, _ = baseline(df)
        print(f"\n{'='*100}\n{label}: {len(base)} hour buckets | "
              f"baseline {base.mean()*100:.3f} pp/hour\n{'='*100}")
        rows = []
        for ratio in ("mean_only", "mean_over_std", "mean_over_var"):
            for keep in KEEP_FRACTIONS:
                series = filter_and_weight(df, ratio, keep)
                diff = series - base
                rows.append({
                    "filter + weight by": f"{ratio} top {keep:.0%}",
                    "mean_pp": series.mean() * 100,
                    "edge_pp": diff.mean() * 100,
                    "NW_t": newey_west_t(diff, HORIZON_BARS),
                    "naive_p": stats.ttest_1samp(diff, 0.0).pvalue,
                })
        print(pd.DataFrame(rows).set_index("filter + weight by").to_string(
            float_format=lambda v: f"{v:9.3f}"))


if __name__ == "__main__":
    main()
