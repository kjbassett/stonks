"""Does prediction ordering relate to realised return at all?

Threshold tests only look at a tail, so they throw away most of the data and
have little power. Sorting every hour's predictions into deciles and measuring
the realised return of each uses everything, and asks the more basic question:
is the ordering monotone? A rule can only beat naive if it is.

Reported per decile: mean realised return, and the spread between the top and
bottom decile with an overlap-robust t-statistic.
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

from threshold_backtest import ORGANISM, FILES, load
from threshold_significance import newey_west_t, HORIZON_BARS

N_DECILES = 10


def decile_returns(df: pd.DataFrame, score: str) -> pd.DataFrame:
    """Mean realised return per within-hour decile of ``score``."""
    work = df.dropna(subset=[score]).copy()
    work["decile"] = work.groupby("hour")[score].transform(
        lambda s: pd.qcut(s.rank(method="first"), N_DECILES, labels=False)
        if len(s) >= N_DECILES else np.nan
    )
    work = work.dropna(subset=["decile"])
    per_hour = work.groupby(["hour", "decile"])["target"].mean().unstack()
    return per_hour


def main() -> None:
    pd.set_option("display.width", 200)
    for label, name in FILES.items():
        df = load(os.path.join(ORGANISM, name))
        df["c_over_std"] = df["prediction"] / np.sqrt(df["variance"])
        print()
        print("=" * 96)
        print(f"{label}: {df['hour'].nunique()} hour buckets, {len(df):,} rows")
        print("=" * 96)

        for score, desc in (("prediction", "prediction"), ("c_over_std", "prediction / std")):
            per_hour = decile_returns(df, score)
            means = per_hour.mean() * 100
            spread = (per_hour[N_DECILES - 1] - per_hour[0]).dropna()
            rho, pval = stats.spearmanr(means.index, means.values)
            print(f"\n  ranked by {desc} (decile 0 = lowest, {N_DECILES-1} = highest)")
            print("   " + "  ".join(f"d{i}:{means[i]:+.3f}" for i in means.index))
            print(f"   top-bottom spread {spread.mean()*100:+.4f} pp/hour  "
                  f"NW_t {newey_west_t(spread.values, HORIZON_BARS):+.2f}  "
                  f"monotonicity (Spearman) {rho:+.2f} p={pval:.3f}")


if __name__ == "__main__":
    main()
