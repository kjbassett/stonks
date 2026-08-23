"""Absolute prediction thresholds, which can hold cash, versus naive equal-weight.

Relative rules (top X%, drop worst X%) have no concept of sign: they always fill
the basket, so in a bearish hour they buy stocks the model expects to fall. An
absolute threshold cannot do that - it holds only what clears a fixed predicted
return, and holds cash when nothing does.

That makes the untraded-hour accounting matter. An hour holding cash earns
exactly 0 while naive earns whatever the market did, so the paired difference
for that hour is -naive. Skipping those hours instead of scoring them 0 would
flatter every threshold rule, so they are scored explicitly and the deployment
rate is reported alongside every result.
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

# Predicted return a stock must clear to be bought, as a fraction.
THRESHOLDS = (0.0, 0.0025, 0.005, 0.0075, 0.010, 0.015, 0.020)


def run_absolute(df: pd.DataFrame, threshold: float) -> tuple:
    """Equal-weight everything predicted above ``threshold``; cash otherwise.

    Returns:
        (per-hour returns, per-hour position counts).
    """
    returns, positions = [], []
    for _hour, group in df.groupby("hour"):
        picked = group[group["prediction"] > threshold]
        if picked.empty:
            returns.append(0.0)
            positions.append(0)
            continue
        returns.append(float(picked["target"].mean()))
        positions.append(len(picked))
    return np.array(returns), np.array(positions)


def main() -> None:
    pd.set_option("display.width", 200)
    for label, name in FILES.items():
        df = load(os.path.join(ORGANISM, name))
        base, _ = baseline(df)
        print()
        print("=" * 112)
        print(f"{label}: {len(base)} hour buckets | naive {base.mean()*100:+.4f} pp/hour")
        print("=" * 112)

        rows = []
        for threshold in THRESHOLDS:
            series, positions = run_absolute(df, threshold)
            traded = positions > 0
            diff = series - base
            # What the rule earns only when it actually holds something, to
            # separate "picks badly" from "sits out while the market rises".
            active = series[traded].mean() * 100 if traded.any() else np.nan
            rows.append({
                "min predicted": f"{threshold:.2%}",
                "deployed%": 100.0 * traded.mean(),
                "avg positions": positions[traded].mean() if traded.any() else 0.0,
                "pp_hour": series.mean() * 100,
                "pp_when_traded": active,
                "edge_pp": diff.mean() * 100,
                "NW_t": newey_west_t(diff, HORIZON_BARS),
            })
        print(pd.DataFrame(rows).to_string(index=False, float_format=lambda v: f"{v:9.4f}"))


if __name__ == "__main__":
    main()
