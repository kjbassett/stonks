"""Test the confidence ratio as a position weight rather than a filter.

Kelly sizing allocates in proportion to mean/variance, but that is a statement
about how much to put in each position, not about which to hold. Using the ratio
as a filter systematically prefers low-variance names; using it as a weight keeps
the high-mean names and merely sizes them down. These are different bets.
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


def weighted_strategy(df: pd.DataFrame, weight_col: str, top_frac: float = 1.0) -> np.ndarray:
    """Per-hour return weighting long-only positions by ``weight_col``."""
    out = []
    for _hour, group in df.groupby("hour"):
        pool = group[group["prediction"] > 0].copy()
        if top_frac < 1.0 and len(pool):
            pool = pool.nlargest(max(1, int(len(pool) * top_frac)), "prediction")
        w = pool[weight_col].clip(lower=0)
        if not len(pool) or w.sum() <= 0:
            out.append(0.0)
            continue
        out.append(float((pool["target"] * (w / w.sum())).sum()))
    return np.array(out)


def main() -> None:
    for label, name in FILES.items():
        df = load(os.path.join(ORGANISM, name))
        base, _ = baseline(df)
        print(f"\n{'='*92}\n{label}: {len(base)} hour buckets\n{'='*92}")

        variants = {
            "equal weight, all positive": ("ones", 1.0),
            "weight by mean": ("mean_only", 1.0),
            "weight by mean/std": ("mean_over_std", 1.0),
            "weight by mean/var (Kelly)": ("mean_over_var", 1.0),
            "top 10% by mean, equal wt": ("ones", 0.10),
            "top 10% by mean, Kelly wt": ("mean_over_var", 0.10),
        }
        df["ones"] = 1.0
        rows = []
        for lbl, (col, frac) in variants.items():
            series = weighted_strategy(df, col, frac)
            diff = series - base
            rows.append({
                "strategy": lbl,
                "mean_hourly_pp": series.mean() * 100,
                "edge_vs_base_pp": diff.mean() * 100,
                "NW_t": newey_west_t(diff, HORIZON_BARS),
                "naive_p": stats.ttest_1samp(diff, 0.0).pvalue,
            })
        print(pd.DataFrame(rows).set_index("strategy").to_string(
            float_format=lambda v: f"{v:9.3f}"))
        print(f"  baseline mean_hourly_pp = {base.mean()*100:.3f}")


if __name__ == "__main__":
    main()
