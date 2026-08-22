"""Compare confidence-threshold selection against always investing equally.

The model's R2 is ~0, but R2 scores every row equally. A trader only acts on the
rows it feels confident about, so the question that actually matters is whether
selecting on a confidence ratio beats equal-weighting everything.

Each hour: score every stock by a ratio, keep those above a threshold, invest
equally in them and realise the mean target return. Selecting nothing earns 0
for that hour rather than losing anything - holding cash is allowed.

CAVEAT ON MAGNITUDES: the target is a return over ~24 bars, but selection
happens hourly, so positions overlap roughly 24-fold. Comparisons between
strategies are valid because every strategy is measured identically; the
compounded totals are not a realistic P&L.
"""

import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _HERE)
from _common import use_project_root

use_project_root()

import json

import numpy as np
import pandas as pd
from scipy import stats

ORGANISM = r"H:/organisms/holdout_180d/2026-08-22_12-22-38"
# Resolved from knowledge.json rather than hardcoded: filenames are content
# hashes that change every run, so naming them directly breaks on each new
# organism and silently points at the wrong file if one is reused.
FILE_KEYS = {
    "test (early stopping)": "predictions",
    "validation (held out)": "validation_predictions",
}


def resolve_files(organism: str = ORGANISM) -> dict:
    """Map each label to the saved file for its knowledge key."""
    with open(os.path.join(organism, "knowledge.json")) as f:
        knowledge = json.load(f)
    return {label: knowledge[key] for label, key in FILE_KEYS.items()}


FILES = resolve_files()
# Fractions of the positive-prediction pool to keep, most permissive first.
KEEP_FRACTIONS = [1.00, 0.50, 0.25, 0.10, 0.05, 0.01]


def attach_targets(df: pd.DataFrame) -> pd.DataFrame:
    """Join realised targets for files that lack them.

    infer() runs in inference mode and emits no target column, so
    validation_predictions must be joined back to the preprocessed test frame.
    That frame stores the target asinh-transformed and standardised, so it is
    inverted here with the organism's own scaling constants.
    """
    if "target" in df.columns:
        return df
    knowledge = json.load(open(os.path.join(ORGANISM, "knowledge.json")))
    mean = knowledge["means"]["target"]
    std = knowledge["stds"]["target"]
    test = pd.read_csv(os.path.join(ORGANISM, knowledge["test_data"]))
    test = test[["symbol", "timestamp", "target"]].copy()
    test["target"] = np.sinh(test["target"] * std + mean)
    return df.merge(test, on=["symbol", "timestamp"], how="inner")


def load(path: str) -> pd.DataFrame:
    """Load predictions and attach the hour bucket and confidence ratios."""
    df = pd.read_csv(path)
    df = attach_targets(df)
    df = df.dropna(subset=["target", "prediction", "variance"])
    df = df[df["variance"] > 0]
    df["hour"] = (df["timestamp"] // 3600) * 3600
    df["mean_over_var"] = df["prediction"] / df["variance"]
    df["mean_over_std"] = df["prediction"] / np.sqrt(df["variance"])
    df["mean_only"] = df["prediction"]
    return df


def run_strategy(df: pd.DataFrame, ratio: str, keep_fraction: float) -> dict:
    """Select by ratio each hour, equal-weight, and summarise the outcome.

    Args:
        df: Predictions with hour buckets and ratio columns.
        ratio: Column to rank by.
        keep_fraction: Fraction of the positive-prediction pool to hold.

    Returns:
        Summary metrics for the strategy.
    """
    hourly, positions = [], []
    for _hour, group in df.groupby("hour"):
        # Long-only: never buy a negative prediction, regardless of ratio.
        pool = group[group["prediction"] > 0]
        n_keep = int(np.floor(len(pool) * keep_fraction))
        if len(pool) and keep_fraction == 1.0:
            n_keep = len(pool)
        if n_keep < 1:
            hourly.append(0.0)
            positions.append(0)
            continue
        picked = pool.nlargest(n_keep, ratio)
        hourly.append(float(picked["target"].mean()))
        positions.append(len(picked))

    hourly = np.array(hourly)
    invested = hourly != 0
    n_inv = int(invested.sum())
    return hourly, {
        "mean_hourly": hourly.mean(),
        "t_stat": (hourly.mean() / (hourly.std(ddof=1) / np.sqrt(len(hourly))))
        if hourly.std(ddof=1) > 0 else np.nan,
        "hit_rate": float((hourly[invested] > 0).mean()) if n_inv else np.nan,
        "deployed_pct": 100.0 * n_inv / len(hourly),
        "avg_positions": float(np.mean([p for p in positions if p])) if n_inv else 0.0,
        "compounded": float(np.prod(1 + hourly) - 1),
    }


def baseline(df: pd.DataFrame) -> dict:
    """Equal-weight every stock every hour - the bar to beat."""
    hourly = df.groupby("hour")["target"].mean().to_numpy()
    return hourly, {
        "mean_hourly": hourly.mean(),
        "t_stat": hourly.mean() / (hourly.std(ddof=1) / np.sqrt(len(hourly))),
        "hit_rate": float((hourly > 0).mean()),
        "deployed_pct": 100.0,
        "avg_positions": df.groupby("hour").size().mean(),
        "compounded": float(np.prod(1 + hourly) - 1),
    }


def main() -> None:
    pd.set_option("display.width", 200)
    for label, name in FILES.items():
        df = load(os.path.join(ORGANISM, name))
        hours = df["hour"].nunique()
        print(f"\n{'='*96}\n{label}: {len(df):,} rows, {hours} hour buckets, "
              f"{df['symbol'].nunique():,} symbols")
        print(f"{'='*96}")

        base_series, base_stats = baseline(df)
        rows = [{"strategy": "BASELINE equal-weight all", **base_stats,
                 "vs_base_pp": 0.0, "paired_t": np.nan, "paired_p": np.nan}]
        for ratio in ("mean_only", "mean_over_std", "mean_over_var"):
            for frac in KEEP_FRACTIONS:
                series, st = run_strategy(df, ratio, frac)
                # Paired on the same hours: the market's own move cancels, which
                # a raw mean comparison leaves in.
                diff = series - base_series
                t, pval = stats.ttest_1samp(diff, 0.0)
                rows.append({"strategy": f"{ratio} top {frac:.0%}", **st,
                             "vs_base_pp": diff.mean() * 100,
                             "paired_t": t, "paired_p": pval})
        out = pd.DataFrame(rows).set_index("strategy")
        out["mean_hourly"] *= 100
        out["compounded"] *= 100
        out["hit_rate"] *= 100
        print(out.to_string(float_format=lambda v: f"{v:8.3f}"))
        print("\n mean_hourly/compounded/hit_rate in %, positions overlap ~24x (see docstring)")


if __name__ == "__main__":
    main()
