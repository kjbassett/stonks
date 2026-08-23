"""Does the number of confident predictions in an hour predict that hour?

The >2% prediction band realises +0.30% row-weighted but only +0.07%
hour-weighted. That gap can only mean the good rows are concentrated in hours
that hold many of them, so the count itself - breadth - may say something about
the hour rather than about any stock in it.

This is market timing, not stock selection: every rule here holds the same
equal-weighted basket and only decides whether to be in the market at all.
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

CONFIDENT = 0.02


def main() -> None:
    pd.set_option("display.width", 200)
    for label, name in FILES.items():
        df = load(os.path.join(ORGANISM, name))
        base, _ = baseline(df)

        per_hour = df.groupby("hour").apply(
            lambda g: pd.Series({
                "breadth": (g["prediction"] > CONFIDENT).mean(),
                "market": g["target"].mean(),
            })
        ).sort_index()
        breadth = per_hour["breadth"].to_numpy()
        market = per_hour["market"].to_numpy()

        rho, p_rho = stats.spearmanr(breadth, market)
        print()
        print("=" * 100)
        print(f"{label}: {len(base)} hour buckets | naive {base.mean()*100:+.4f} pp/hour")
        print("=" * 100)
        print(f"  breadth (share predicted > {CONFIDENT:.0%}) vs that hour's market return:")
        print(f"    Spearman {rho:+.3f}  p={p_rho:.4f}   breadth range {breadth.min():.1%} to {breadth.max():.1%}")

        rows = []
        for q in (0.0, 0.25, 0.50, 0.75):
            cut = np.quantile(breadth, q)
            # Same basket as naive; breadth only decides whether to hold it.
            series = np.where(breadth >= cut, market, 0.0)
            diff = series - base
            rows.append({
                "rule": "always in" if q == 0 else f"in only when breadth >= {q:.0%}ile",
                "deployed%": 100.0 * (breadth >= cut).mean(),
                "pp_hour": series.mean() * 100,
                "edge_pp": diff.mean() * 100,
                "NW_t": newey_west_t(diff, HORIZON_BARS),
            })
        print()
        print(pd.DataFrame(rows).to_string(index=False, float_format=lambda v: f"{v:9.4f}"))


if __name__ == "__main__":
    main()
