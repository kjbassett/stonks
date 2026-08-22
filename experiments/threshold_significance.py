"""Re-test the best threshold strategies with standard errors that survive overlap.

Selection happens hourly but the target spans ~24 bars, so consecutive hourly
observations share most of their holding period. A plain t-test treats them as
independent and badly overstates significance. This re-estimates the edge with a
moving-block bootstrap (block = the horizon) and a Newey-West correction.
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

from threshold_backtest import ORGANISM, FILES, load, run_strategy, baseline

HORIZON_BARS = 24
N_BOOTSTRAP = 20000
RNG = np.random.default_rng(0)


def newey_west_t(x: np.ndarray, lags: int) -> float:
    """t-statistic for mean(x) != 0 with autocorrelation-consistent errors."""
    n = len(x)
    dev = x - x.mean()
    var = (dev @ dev) / n
    for lag in range(1, min(lags, n - 1) + 1):
        cov = (dev[lag:] @ dev[:-lag]) / n
        var += 2 * (1 - lag / (lags + 1)) * cov
    return x.mean() / np.sqrt(max(var, 1e-18) / n)


def block_bootstrap_p(x: np.ndarray, block: int) -> float:
    """Two-sided p-value for mean(x) != 0 under a moving-block bootstrap."""
    n = len(x)
    block = min(block, n)
    centred = x - x.mean()
    n_blocks = int(np.ceil(n / block))
    starts = RNG.integers(0, n - block + 1, size=(N_BOOTSTRAP, n_blocks))
    idx = (starts[:, :, None] + np.arange(block)[None, None, :]).reshape(N_BOOTSTRAP, -1)[:, :n]
    means = centred[idx].mean(axis=1)
    return float((np.abs(means) >= abs(x.mean())).mean())


def main() -> None:
    for label, name in FILES.items():
        df = load(os.path.join(ORGANISM, name))
        base_series, _ = baseline(df)
        n = len(base_series)
        print(f"\n{'='*104}\n{label}: {n} hour buckets "
              f"(effective independent periods ~ {n / HORIZON_BARS:.1f})\n{'='*104}")

        rows = []
        for ratio in ("mean_only", "mean_over_std", "mean_over_var"):
            for frac in (0.25, 0.10, 0.05):
                series, _ = run_strategy(df, ratio, frac)
                diff = series - base_series
                ac1 = pd.Series(diff).autocorr(lag=1)
                rows.append({
                    "strategy": f"{ratio} top {frac:.0%}",
                    "edge_pp": diff.mean() * 100,
                    "naive_t": stats.ttest_1samp(diff, 0.0).statistic,
                    "naive_p": stats.ttest_1samp(diff, 0.0).pvalue,
                    "NW_t": newey_west_t(diff, HORIZON_BARS),
                    "bootstrap_p": block_bootstrap_p(diff, HORIZON_BARS),
                    "lag1_autocorr": ac1,
                })
        out = pd.DataFrame(rows).set_index("strategy")
        print(out.to_string(float_format=lambda v: f"{v:9.3f}"))


if __name__ == "__main__":
    main()
