"""How long a prediction stays useful, and what holding period that implies.

hourly_rebalance showed the ranking survives the change from a 24-bar to a
1-bar horizon, but that rebalancing the whole book every hour costs ~16% of
capital in turnover for the naive rule and ~70% for a top-decile rule - enough
to erase the entire gross edge at 5bp.

There is a third option between "rebalance everything hourly" and "hold 24 bars
and do nothing in between": a ladder. Split capital into k tranches, roll one
tranche each hour, hold each for k bars. Exposure stays continuous and fresh
predictions still enter every hour, but only 1/k of the book trades.

The ladder is only worth it if a prediction still ranks returns k bars later, so
that is measured first: Spearman and decile spread against the return earned in
each of the 24 hours after the prediction was made. If the signal is gone after
one bar, hourly rebalancing is right and the other experiments are wrong; if it
persists, the ladder keeps most of the edge at a fraction of the cost.
"""

import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _HERE)
from _common import use_project_root

use_project_root()

import numpy as np
import pandas as pd

from threshold_backtest import ORGANISM, FILES, load
from threshold_significance import newey_west_t
from hourly_rebalance import (
    CLIP_QUANTILES,
    COST_BPS,
    REBALANCE_LAGS,
    _weights,
    clip_bounds,
    next_bar_returns,
)

# The target spans ~24 bars, so that is the longest hold worth testing.
MAX_LAG = 24
HOLD_PERIODS = (1, 2, 4, 8, 12, 24)


def lagged_returns(prices: pd.DataFrame, max_lag: int = MAX_LAG) -> pd.DataFrame:
    """Add r_k: the return earned in the k-th hour after each row.

    r_1 is the row's own next-bar return, r_2 the bar after that, and so on, so
    a position opened at the row and held k bars earns r_1 + ... + r_k.
    """
    prices = prices.sort_values(["symbol", "timestamp"])
    grouped = prices.groupby("symbol", sort=False)["r1"]
    for k in range(2, max_lag + 1):
        prices[f"r{k}"] = grouped.shift(-(k - 1))
    return prices


def report_decay(df: pd.DataFrame, max_lag: int = MAX_LAG) -> None:
    """Rank correlation and decile spread against each hour after the prediction."""
    decile = (
        df.groupby("hour")["prediction"].rank(pct=True).mul(10).clip(upper=9.999).astype(int)
    )
    rows = []
    for k in range(1, max_lag + 1):
        col = f"r{k}"
        valid = df.dropna(subset=[col])
        per_hour = valid.groupby("hour").apply(
            lambda g: g["prediction"].corr(g[col], method="spearman"),
            include_groups=False,
        ).dropna()
        by_decile = valid.groupby(decile.loc[valid.index])[col].mean() * 100
        rows.append({
            "hour_after": k,
            "spearman": per_hour.mean(),
            "t": per_hour.mean() / (per_hour.std(ddof=1) / np.sqrt(len(per_hour))),
            "d0_pp": by_decile.iloc[0],
            "d9_pp": by_decile.iloc[-1],
            "d9-d0_pp": by_decile.iloc[-1] - by_decile.iloc[0],
        })
    print("\nsignal decay - does a prediction still rank the k-th hour after it was made?")
    print(pd.DataFrame(rows).to_string(index=False, float_format=lambda v: f"{v:9.4f}"))


def ladder(df: pd.DataFrame, score: str, keep: float, hold: int) -> dict:
    """Simulate a k-tranche ladder rolling one tranche per hour.

    Capital is split evenly across ``hold`` tranches. Each hour the oldest
    tranche is replaced by a fresh selection, so the book is a moving average of
    the last ``hold`` selection vectors and only 1/hold of it turns over.

    Args:
        df: Rows carrying prediction, the score column, symbol and r1.
        score: Column to rank by within each hour.
        keep: Fraction of the positive-prediction pool each tranche holds.
        hold: Number of tranches, equal to the bars each tranche is held.

    Returns:
        Per-hour return, per-hour turnover and the deployed fraction.
    """
    tranches: list = []
    hourly, turnover, deployed = [], [], []
    previous = pd.Series(dtype=float)
    for _hour, group in df.groupby("hour", sort=True):
        weights = _weights(group, score, keep, drop_worst=0.0)
        fresh = pd.Series(dtype=float)
        if not weights.empty:
            fresh = pd.Series(
                weights.to_numpy(), index=group.loc[weights.index, "symbol"].to_numpy()
            )
        tranches.append(fresh)
        tranches[:] = tranches[-hold:]

        # Every tranche gets an equal share of capital, including empty ones,
        # so a rule that sits out some hours holds cash rather than levering up.
        book = pd.Series(dtype=float)
        for tranche in tranches:
            if tranche.empty:
                continue
            book = book.add(tranche / hold, fill_value=0.0)
        deployed.append(float(book.sum()))

        if book.empty:
            hourly.append(0.0)
        else:
            realised = group.set_index("symbol")["r1"].reindex(book.index).fillna(0.0)
            hourly.append(float((realised * book).sum()))

        index = previous.index.union(book.index)
        change = book.reindex(index).fillna(0.0) - previous.reindex(index).fillna(0.0)
        turnover.append(float(change.abs().sum() / 2))
        previous = book
    return {
        "hourly": np.array(hourly),
        "turnover": np.array(turnover),
        "deployed_series": np.array(deployed),
    }


# A k-tranche ladder is only fully invested once k hours have passed, so every
# holding period is scored from the point the longest one is warm. Without this
# the 24-bar ladder is measured 92% deployed against a 100%-deployed baseline
# and looks worse for a reason that has nothing to do with the signal.
WARMUP_HOURS = max(HOLD_PERIODS) - 1


def compare_holds(df: pd.DataFrame, score: str, keep: float, base: np.ndarray) -> pd.DataFrame:
    """One row per holding period for a single selection rule."""
    rows = []
    for hold in HOLD_PERIODS:
        result = ladder(df, score, keep, hold)
        hourly = result["hourly"][WARMUP_HOURS:]
        cost = result["turnover"][WARMUP_HOURS:].mean()
        diff = hourly - base[WARMUP_HOURS:]
        row = {
            "hold_bars": hold,
            "pp_hour": hourly.mean() * 100,
            "edge_pp": diff.mean() * 100,
            "NW_t": newey_west_t(diff, REBALANCE_LAGS),
            "deployed%": result["deployed_series"][WARMUP_HOURS:].mean() * 100,
            "turnover": cost,
        }
        for bps in COST_BPS:
            row[f"net@{bps:g}bp"] = (hourly.mean() - cost * bps / 10000) * 100
        rows.append(row)
    return pd.DataFrame(rows)


def main() -> None:
    pd.set_option("display.width", 240)
    prices = lagged_returns(next_bar_returns())
    label = "validation (held out)"

    raw = load(os.path.join(ORGANISM, FILES[label]))
    df = raw.merge(prices, on=["symbol", "timestamp"], how="left").dropna(subset=["r1"])
    lower, upper = clip_bounds(prices, df["timestamp"].min(), CLIP_QUANTILES)
    for k in range(1, MAX_LAG + 1):
        df[f"r{k}"] = df[f"r{k}"].clip(lower, upper)

    print("=" * 132)
    print(f"{label}: {len(df):,} rows, {df['hour'].nunique()} hours")
    print("=" * 132)
    report_decay(df)

    base = ladder(df, "prediction", keep=1.0, hold=1)["hourly"]
    print(f"\nnaive rebalanced hourly (the current live behaviour): "
          f"{base[WARMUP_HOURS:].mean()*100:+.4f} pp/hour, scored over the "
          f"{len(base) - WARMUP_HOURS} hours every ladder is warm for")

    for score, keep, name in (
        ("prediction", 1.0, "hold all positive"),
        ("prediction", 0.25, "top 25% by prediction"),
        ("prediction", 0.10, "top 10% by prediction"),
    ):
        print(f"\n{name}, by holding period:")
        print(compare_holds(df, score, keep, base).to_string(
            index=False, float_format=lambda v: f"{v:9.4f}"))


if __name__ == "__main__":
    main()
