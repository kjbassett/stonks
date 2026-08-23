"""Search for any selection or weighting rule that beats naive equal-weight.

Not a test of one hypothesis. The naive strategy is investing equally in every
positive prediction each hour; the question is whether any rule for choosing or
sizing positions does better, and none is privileged going in.

Criteria families:
  raw          - the prediction itself and monotone transforms of it
  risk-scaled  - prediction divided by predicted uncertainty
  pessimistic  - prediction minus k standard deviations, a lower confidence bound
  relative     - rank or z-score within the hour rather than absolute level
  two-sided    - a prediction floor combined with a variance ceiling

Every rule is also run inverted, as a control: if reversing a rule beats naive
too, the rule is not the reason - the hours it happens to deploy in are.

Positions overlap ~24-fold because the target spans ~24 bars while selection is
hourly, so absolute magnitudes are not a realistic P&L. Only the paired
comparison against naive is meaningful.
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

KEEP_FRACTIONS = (0.50, 0.25, 0.10)


def add_criteria(df: pd.DataFrame) -> dict:
    """Add every candidate score column. Returns column name -> description."""
    std = np.sqrt(df["variance"])
    by_hour = df.groupby("hour")["prediction"]

    df["c_raw"] = df["prediction"]
    df["c_over_std"] = df["prediction"] / std
    df["c_over_var"] = df["prediction"] / df["variance"]
    # Penalise uncertainty additively rather than dividing by it, so a large
    # prediction can still win despite being volatile.
    df["c_lcb05"] = df["prediction"] - 0.5 * std
    df["c_lcb1"] = df["prediction"] - std
    # Level shifts with market conditions; rank within the hour does not.
    df["c_rank"] = by_hour.rank(pct=True)
    df["c_zscore"] = (df["prediction"] - by_hour.transform("mean")) / by_hour.transform("std")
    # Convex in the prediction: weights the extremes more heavily than rank.
    df["c_signed_sq"] = np.sign(df["prediction"]) * df["prediction"] ** 2
    # Require conviction and calm together instead of trading one against the other.
    calm = df["variance"] <= df.groupby("hour")["variance"].transform("median")
    df["c_two_sided"] = np.where(calm, df["prediction"], np.nan)

    return {
        "c_raw": "prediction",
        "c_over_std": "prediction / std",
        "c_over_var": "prediction / var",
        "c_lcb05": "prediction - 0.5*std",
        "c_lcb1": "prediction - 1*std",
        "c_rank": "within-hour rank",
        "c_zscore": "within-hour z-score",
        "c_signed_sq": "signed square",
        "c_two_sided": "prediction, calm half",
    }


def run(df: pd.DataFrame, score: str, keep: float, weight: bool, invert: bool) -> np.ndarray:
    """Per-hour return for one selection rule, 0 for hours it holds nothing."""
    out = []
    sign = -1.0 if invert else 1.0
    for _hour, group in df.groupby("hour"):
        pool = group[group["prediction"] > 0]
        col = (sign * pool[score]).replace([np.inf, -np.inf], np.nan).dropna()
        n_keep = int(np.floor(len(col) * keep))
        if n_keep < 1:
            out.append(0.0)
            continue
        picked = col.nlargest(n_keep).index
        if not weight:
            out.append(float(pool.loc[picked, "target"].mean()))
            continue
        w = pool.loc[picked, score].clip(lower=0)
        if w.sum() <= 0:
            out.append(0.0)
            continue
        out.append(float((pool.loc[picked, "target"] * (w / w.sum())).sum()))
    return np.array(out)


def main() -> None:
    pd.set_option("display.width", 220)
    for label, name in FILES.items():
        df = load(os.path.join(ORGANISM, name))
        base, _ = baseline(df)
        names = add_criteria(df)
        print()
        print("=" * 118)
        print(f"{label}: {len(base)} hour buckets | naive baseline {base.mean()*100:+.4f} pp/hour")
        print("=" * 118)

        rows = []
        for score, desc in names.items():
            for keep in KEEP_FRACTIONS:
                for weight in (False, True):
                    diff = run(df, score, keep, weight, invert=False) - base
                    inv = run(df, score, keep, weight, invert=True) - base
                    rows.append({
                        "criterion": desc,
                        "keep": f"{keep:.0%}",
                        "wt": "yes" if weight else "no",
                        "edge_pp": diff.mean() * 100,
                        "NW_t": newey_west_t(diff, HORIZON_BARS),
                        # Naive p, shown only to contrast with NW_t: it ignores the
                    # ~24-fold overlap and is optimistic. Trust NW_t.
                    "naive_p": stats.ttest_1samp(diff, 0.0).pvalue,
                        "inv_edge_pp": inv.mean() * 100,
                    })
        out = pd.DataFrame(rows).sort_values("edge_pp", ascending=False)
        print(out.to_string(index=False, float_format=lambda v: f"{v:8.4f}"))
        print()
        print(f"  {len(out)} rules tested; ~{0.05*len(out):.0f} nominal p<0.05 hits expected by chance")


if __name__ == "__main__":
    main()
