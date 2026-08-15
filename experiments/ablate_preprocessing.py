"""Score baselines after each preprocessing stage to find where signal dies.

Runs the real pipeline components in order, snapshotting the frame at each
stage. A flat R2 at or below zero across every stage exonerates preprocessing
and confirms the features. A drop at one stage names the culprit.
"""

import asyncio
import logging
import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _HERE)
from _common import WINDOW_SECONDS, use_project_root

use_project_root()


import pandas as pd

from src.data_access.dao_manager import dao_manager
from src.ml_diagnostics.baselines import compare_baselines
from src.prediction.pipeline_components import (
    clip_values,
    filter_out_missing_data,
    impute,
    load_data,
    one_hot_encode,
    scale_data,
    split_data,
)

IGNORE = ["symbol", "timestamp", "hour_cos", "hour_sin"]

logging.basicConfig(level=logging.WARNING, format="%(message)s")
pd.set_option("display.width", 160)


async def main() -> None:
    await dao_manager.initialize()
    try:
        structured, _embeddings, _prices = await load_data(
            min_timestamp=WINDOW_SECONDS,
            max_timestamp=0,
            max_window=24,
            num_windows=12,
            num_news=1,
            news_history_threshold=86400,
            target_offset=24,
            include_close_ratio=True,
            include_cv_close_ratio=True,
            include_avg_volume_ratio=True,
            include_cv_volume_ratio=True,
            embedding_model_name="all-MiniLM-L6-v2",
            include_after_hours=False,
        )
    finally:
        await dao_manager.db.close()

    print(f"loaded {len(structured):,} rows x {structured.shape[1]} cols")
    print("has high:", "high" in structured.columns)

    structured = filter_out_missing_data(
        structured, 0.1,
        ignore_cols=["symbol", "timestamp", "news1_id", "news1_sentiment", "news1_age"],
        no_tolerance_cols=["symbol", "timestamp", "target"],
    )
    train, test = split_data(structured, split=0.8)

    stages = {}
    stages["1. raw (no preprocessing)"] = (train.copy(), test.copy())

    train, test, _limits = clip_values(train, test_df=test, ignore_cols=IGNORE)
    stages["2. + clip to p1/p99"] = (train.copy(), test.copy())

    train, test, _m, _s = scale_data(train, test_df=test, ignore_cols=IGNORE)
    stages["3. + asinh target & scale"] = (train.copy(), test.copy())

    train, test, _imp = impute(train, test_df=test, ignore_cols=["target", "symbol", "timestamp"])
    stages["4. + impute"] = (train.copy(), test.copy())

    train, test, _enc = one_hot_encode(
        train, test_df=test, ignore_cols=["target", "symbol", "timestamp"], max_categories=20
    )
    stages["5. + one-hot (full pipeline)"] = (train.copy(), test.copy())

    rows = []
    for label, (tr, te) in stages.items():
        tr = tr.dropna(subset=["target"])
        te = te.dropna(subset=["target"])
        result = compare_baselines(tr, te)
        rows.append({
            "stage": label,
            "rows": len(tr),
            "feats": len([c for c in tr.select_dtypes("number").columns
                          if c not in ("target", "timestamp")]),
            "ridge r2": result.loc["ridge", "r2"],
            "ridge edge": result.loc["ridge", "edge_pp"],
            "gbm r2": result.loc["gradient_boosting", "r2"],
            "gbm edge": result.loc["gradient_boosting", "edge_pp"],
        })
        print("  done:", label)

    print()
    print(pd.DataFrame(rows).set_index("stage").to_string(
        float_format=lambda v: f"{v:+.5f}"))


if __name__ == "__main__":
    asyncio.run(main())
