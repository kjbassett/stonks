"""Test whether replacing scale-contaminated levels with scale-free bar shape helps.

scale_data z-scores each column against pooled statistics across all ~3,700
companies, so a raw price level encodes "how expensive is this company relative
to the universe" -- a company-identity proxy. Standardising open/high/low/close
independently also destroys the within-bar relationships, which is where the
information actually lives.

Variants tested against identical targets, all on cached raw data.
"""

import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _HERE)
from _common import require_cache, use_project_root

use_project_root()


import numpy as np
import pandas as pd

from src.ml_diagnostics.baselines import compare_baselines


# Standardised against pooled stats, these encode company size or price level
# rather than anything about direction.
LEVEL_COLS = ["open", "high", "low", "close", "avg_close", "avg_volume", "row_count"]

pd.set_option("display.width", 170)


def add_bar_shape(df: pd.DataFrame) -> pd.DataFrame:
    """Add scale-free features describing the shape of the current bar."""
    close = df["close"].replace(0, np.nan)
    rng = (df["high"] - df["low"]).replace(0, np.nan)
    df["range_pct"] = (df["high"] - df["low"]) / close
    df["body_pct"] = (df["close"] - df["open"]) / close
    df["close_location"] = (df["close"] - df["low"]) / rng
    df["upper_wick_pct"] = (df["high"] - df[["open", "close"]].max(axis=1)) / close
    df["lower_wick_pct"] = (df[["open", "close"]].min(axis=1) - df["low"]) / close
    return df


def split_chrono(df: pd.DataFrame, frac: float = 0.8) -> tuple:
    """Split chronologically, matching split_data's behaviour."""
    df = df.sort_values("timestamp")
    cut = int(len(df) * frac)
    return df.iloc[:cut].copy(), df.iloc[cut:].copy()


def main() -> None:
    raw = pd.read_parquet(require_cache())
    raw = raw.dropna(subset=["target"])
    raw = add_bar_shape(raw)

    # Market context as a TRAILING FEATURE, never as a target transform. The
    # strategy only buys on pred > 0 and may hold cash, so it needs absolute
    # return: in a market-wide fall, a stock that fell less has positive excess
    # return, clears the gate, and loses money. A trailing market move is also
    # the only version knowable at inference time.
    # Uses the PREVIOUS hour bucket, not the current one. Bars end at slightly
    # different moments within an hour, so a same-bucket cross-sectional mean
    # would not reliably be complete when the earliest stock in that bucket is
    # scored. Lagging one bucket makes the feature unambiguously available at
    # inference, so a positive result here is trustworthy rather than a timing
    # artifact.
    raw["bucket"] = (raw["timestamp"] // 3600) * 3600
    bar_return = (raw["close"] - raw["open"]) / raw["close"].replace(0, np.nan)
    raw["own_bar_return"] = bar_return

    per_bucket = raw.groupby("bucket")["own_bar_return"].agg(["mean", "std"])
    per_bucket = per_bucket.sort_index().shift(1)  # previous bucket
    per_bucket.columns = ["market_bar_return", "market_dispersion"]
    raw = raw.merge(per_bucket, left_on="bucket", right_index=True, how="left")
    raw["return_vs_market"] = raw["own_bar_return"] - raw["market_bar_return"]
    raw = raw.drop(columns=["bucket", "own_bar_return"])

    shape_cols = ["range_pct", "body_pct", "close_location", "upper_wick_pct", "lower_wick_pct"]
    market_cols = ["market_bar_return", "market_dispersion", "return_vs_market"]

    variants = {
        "A. current (raw levels)":       (LEVEL_COLS, [], []),
        "B. drop levels entirely":       ([], [], []),
        "C. levels -> bar shape":        ([], shape_cols, []),
        "D. bar shape + market context": ([], shape_cols, market_cols),
        "E. keep levels + bar shape":    (LEVEL_COLS, shape_cols, []),
    }

    rows = []
    for label, (keep_levels, keep_shape, keep_market) in variants.items():
        drop = [c for c in LEVEL_COLS if c not in keep_levels]
        drop += [c for c in shape_cols if c not in keep_shape]
        drop += [c for c in market_cols if c not in keep_market]
        frame = raw.drop(columns=[c for c in drop if c in raw.columns])
        train, test = split_chrono(frame)
        result = compare_baselines(train, test)
        rows.append({
            "variant": label,
            "feats": len([c for c in train.select_dtypes("number").columns
                          if c not in ("target", "timestamp")]),
            "ridge r2": result.loc["ridge", "r2"],
            "ridge edge": result.loc["ridge", "edge_pp"],
            "gbm r2": result.loc["gradient_boosting", "r2"],
            "gbm edge": result.loc["gradient_boosting", "edge_pp"],
        })
        print("  done:", label, flush=True)

    print()
    print(pd.DataFrame(rows).set_index("variant").to_string(
        float_format=lambda v: f"{v:+.5f}"))
    print()
    print("significance bar for edge at this n: %.3f pp"
          % (1.96 * np.sqrt(0.25 / (len(raw) * 0.2)) * 100))


if __name__ == "__main__":
    main()
