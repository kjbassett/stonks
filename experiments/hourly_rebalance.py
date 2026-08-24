"""Evaluate selection rules the way the live strategy actually trades them.

Every other experiment here measures hold-to-maturity: form a basket, hold it
for the ~24 bars the target spans, realise the target. The live engine does not
do that. run_rebalance fires hourly and rebuilds the entire portfolio from the
newest predictions, so the return it actually books in hour t is the *next
bar's* return on the weights held during hour t - never the 24-bar target.

That distinction matters because a 24-bar forecast used for a 1-bar holding
period only earns the first bar of whatever move it foresees, while paying
turnover every hour to keep re-forming the position. Whether the ranking that
works at 24 bars also works at 1 bar is an empirical question, and it is the one
that decides real P&L.

Two things follow that the overlapping design could not give:
  - periods no longer overlap, so 140 hour buckets are ~140 independent
    observations rather than ~6, and Newey-West barely differs from a plain t
  - turnover is a real cost, so it is measured and charged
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

from threshold_backtest import ORGANISM, FILES, load
from threshold_significance import newey_west_t

# Non-overlapping 1-bar returns need only a short lag; kept non-zero because
# consecutive hours still share most of their holdings.
REBALANCE_LAGS = 3

# Round-trip cost charged against turnover, in basis points of traded notional.
COST_BPS = (1.0, 5.0)

# Bars sit near but not exactly on the hour. Anything wider than this spans the
# overnight or weekend gap, which an hourly rebalancer holds through rather than
# avoids, so such bars are kept and only reported.
INTRADAY_GAP_SECONDS = 2 * 3600

# The price frame is unadjusted, so a reverse split shows up as a single-bar
# return of tens of thousands of percent - one such row moved a whole decile's
# mean by 0.6pp. clip_values already winsorises the target at these quantiles,
# so applying the same treatment to the next-bar return is what makes the two
# horizons comparable rather than an extra thumb on the scale.
CLIP_QUANTILES = (0.01, 0.99)

# Bounds are fitted on bars strictly before the evaluated period, mirroring
# clip_values fitting on train and applying to test.
SENSITIVITY_QUANTILES = ((0.0, 1.0), (0.001, 0.999), (0.01, 0.99))


def next_bar_returns(organism: str = ORGANISM) -> pd.DataFrame:
    """Return per-row next-bar return and the gap it spans.

    Uses the organism's own unscaled price frame rather than the standardised
    feature frame, so the return is in real percentage terms.
    """
    with open(os.path.join(organism, "knowledge.json")) as f:
        knowledge = json.load(f)
    prices = pd.read_csv(
        os.path.join(organism, knowledge["raw_price_data"]),
        usecols=["symbol", "timestamp", "close"],
    )
    prices = prices.sort_values(["symbol", "timestamp"])
    grouped = prices.groupby("symbol", sort=False)
    prices["r1"] = grouped["close"].shift(-1) / prices["close"] - 1.0
    prices["gap"] = grouped["timestamp"].shift(-1) - prices["timestamp"]
    return prices[["symbol", "timestamp", "r1", "gap"]]


def clip_bounds(returns: pd.DataFrame, before: int,
                quantiles: tuple = CLIP_QUANTILES) -> tuple:
    """Fit winsorisation bounds on bars strictly before the evaluated period."""
    earlier = returns.loc[returns["timestamp"] < before, "r1"].dropna()
    return tuple(earlier.quantile(list(quantiles)))


def attach_next_bar(df: pd.DataFrame, returns: pd.DataFrame,
                    quantiles: tuple = CLIP_QUANTILES) -> pd.DataFrame:
    """Join next-bar returns onto predictions, winsorised like the target.

    Args:
        df: Predictions carrying symbol, timestamp and hour.
        returns: Output of next_bar_returns.
        quantiles: Lower/upper quantiles to clip at, fitted out-of-sample.
            (0.0, 1.0) leaves the raw return untouched.
    """
    merged = df.merge(returns, on=["symbol", "timestamp"], how="left")
    merged = merged.dropna(subset=["r1"])
    if quantiles != (0.0, 1.0):
        lower, upper = clip_bounds(returns, merged["timestamp"].min(), quantiles)
        merged["r1"] = merged["r1"].clip(lower, upper)
    return merged


def _weights(group: pd.DataFrame, score: str, keep: float, drop_worst: float) -> pd.Series:
    """Equal weights over the hour's selection, empty when nothing qualifies.

    Mirrors strategy.normalize: weights sum to 1 when anything is held, and the
    portfolio sits in cash otherwise.
    """
    pool = group[group["prediction"] > 0]
    col = pool[score].replace([np.inf, -np.inf], np.nan).dropna()
    if drop_worst > 0 and len(col) > 1:
        col = col.nlargest(len(col) - int(np.floor(len(col) * drop_worst)))
    if keep < 1.0:
        n_keep = int(np.floor(len(col) * keep))
        if n_keep < 1:
            return pd.Series(dtype=float)
        col = col.nlargest(n_keep)
    if col.empty:
        return pd.Series(dtype=float)
    return pd.Series(1.0 / len(col), index=col.index)


def simulate(df: pd.DataFrame, score: str, keep: float = 1.0, drop_worst: float = 0.0,
             horizon: str = "r1") -> dict:
    """Run one rule through hourly rebalancing and summarise it.

    Args:
        df: Rows carrying prediction, the score column and the return column.
        score: Column to rank by within each hour.
        keep: Fraction of the ranked pool to hold.
        drop_worst: Fraction of the pool to discard from the bottom first.
        horizon: Return column to realise - 'r1' for rebalancing, 'target' for
            the hold-to-maturity comparison.

    Returns:
        Per-hour return series, per-hour turnover and the deployed fraction.
    """
    hourly, turnover, deployed = [], [], []
    previous = pd.Series(dtype=float)
    for _hour, group in df.groupby("hour", sort=True):
        weights = _weights(group, score, keep, drop_worst)
        if weights.empty:
            hourly.append(0.0)
            deployed.append(0.0)
            held = pd.Series(dtype=float)
        else:
            hourly.append(float((group.loc[weights.index, horizon] * weights).sum()))
            deployed.append(1.0)
            held = pd.Series(
                weights.to_numpy(), index=group.loc[weights.index, "symbol"].to_numpy()
            )
        # Symbols leaving the book are sold and symbols joining are bought, so
        # half the total absolute weight change is the capital actually traded.
        index = previous.index.union(held.index)
        change = held.reindex(index).fillna(0.0) - previous.reindex(index).fillna(0.0)
        turnover.append(float(change.abs().sum() / 2))
        previous = held
    return {
        "hourly": np.array(hourly),
        "turnover": np.array(turnover),
        "deployed": float(np.mean(deployed)),
    }


def _row(label: str, result: dict, base: np.ndarray) -> dict:
    """One summary line, with the turnover cost charged against the edge."""
    diff = result["hourly"] - base
    turnover = result["turnover"].mean()
    row = {
        "rule": label,
        "pp_hour": result["hourly"].mean() * 100,
        "edge_pp": diff.mean() * 100,
        "NW_t": newey_west_t(diff, REBALANCE_LAGS),
        "deployed%": result["deployed"] * 100,
        "turnover": turnover,
    }
    for bps in COST_BPS:
        row[f"net@{bps:g}bp"] = (result["hourly"].mean() - turnover * bps / 10000) * 100
    return row


def _rule_set() -> list:
    """(label, score column, keep fraction, drop-worst fraction) for each rule."""
    rules = [("hold all positive", "prediction", 1.0, 0.0)]
    for drop in (0.10, 0.25, 0.50):
        rules.append((f"drop worst {drop:.0%}", "prediction", 1.0, drop))
    for keep in (0.50, 0.25, 0.10):
        rules.append((f"top {keep:.0%} by prediction", "prediction", keep, 0.0))
        rules.append((f"top {keep:.0%} by pred/var", "mean_over_var", keep, 0.0))
        rules.append((f"top {keep:.0%} by pred/std", "mean_over_std", keep, 0.0))
    return rules


def report_ranking_power(df: pd.DataFrame) -> None:
    """Does a 24-bar forecast rank 1-bar outcomes at all?

    Prior to any selection rule: if the ranking does not survive the change of
    horizon, no rule built on it can.
    """
    per_hour = df.groupby("hour").apply(
        lambda g: g["prediction"].corr(g["r1"], method="spearman"),
        include_groups=False,
    ).dropna()
    t = per_hour.mean() / (per_hour.std(ddof=1) / np.sqrt(len(per_hour)))
    print(f"within-hour Spearman(prediction, next-bar return): "
          f"mean {per_hour.mean():+.4f}  t {t:+.2f}")

    decile = df.groupby("hour")["prediction"].rank(pct=True).mul(10).clip(upper=9.999).astype(int)
    by_decile = df.groupby(decile)["r1"].mean() * 100
    print("next-bar return by within-hour prediction decile (pp): "
          + "  ".join(f"d{i}:{v:+.4f}" for i, v in by_decile.items()))


def report_clip_sensitivity(raw: pd.DataFrame, returns: pd.DataFrame) -> None:
    """Show how much of the decile pattern is real and how much is split noise."""
    rows = []
    for quantiles in SENSITIVITY_QUANTILES:
        df = attach_next_bar(raw, returns, quantiles)
        decile = (
            df.groupby("hour")["prediction"].rank(pct=True).mul(10).clip(upper=9.999).astype(int)
        )
        by_decile = df.groupby(decile)["r1"].mean() * 100
        spread = by_decile.iloc[-1] - by_decile.iloc[0]
        rows.append({
            "clip": "none" if quantiles == (0.0, 1.0) else f"{quantiles[0]:.1%}/{quantiles[1]:.1%}",
            "d0_pp": by_decile.iloc[0],
            "d9_pp": by_decile.iloc[-1],
            "d9-d0_pp": spread,
            "all_rows_pp": df["r1"].mean() * 100,
        })
    print("\nsensitivity of the next-bar decile pattern to winsorising splits:")
    print(pd.DataFrame(rows).to_string(index=False, float_format=lambda v: f"{v:9.4f}"))


def main() -> None:
    pd.set_option("display.width", 240)
    returns = next_bar_returns()

    for label, name in FILES.items():
        raw = load(os.path.join(ORGANISM, name))
        report_clip_sensitivity(raw, returns)
        df = attach_next_bar(raw, returns)
        intraday = (df["gap"] <= INTRADAY_GAP_SECONDS).mean()
        print()
        print("=" * 132)
        print(f"{label}: {len(df):,} rows, {df['hour'].nunique()} hours, "
              f"{intraday:.1%} of next bars are intraday")
        print("=" * 132)

        report_ranking_power(df)

        base = simulate(df, "prediction", keep=1.0)
        held = simulate(df, "prediction", keep=1.0, horizon="target")
        print(f"\nnaive, rebalanced hourly:   {base['hourly'].mean()*100:+.4f} pp/hour"
              f"  (turnover {base['turnover'].mean():.3f})")
        print(f"naive, held to maturity:    {held['hourly'].mean()*100:+.4f} pp/hour"
              f"  <- what the other experiments measured")

        rows = [_row(name_, simulate(df, col, k, d), base["hourly"])
                for name_, col, k, d in _rule_set()]
        print()
        print(pd.DataFrame(rows).to_string(index=False, float_format=lambda v: f"{v:8.4f}"))


if __name__ == "__main__":
    main()
