"""Does market and industry context add signal, or just columns?

Loads the same window twice -- context off, then on -- runs both through the
same preprocessing, and scores each with the ridge and gradient-boosting
baselines. Minutes on CPU, which is the point: answering this as a GA gene
would fork the data pipeline and cost hours.

The prior is that it does very little. The signal being chased is Spearman
+0.019 at one bar, and no feature added so far has moved it. What the context
columns are supposed to buy is not more information but a different shape --
letting the model separate the part of a return the market explains from the
part it does not.

Usage:
    python experiments/ablate_industry_performance.py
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

IGNORE = ["symbol", "timestamp", "hour_cos", "hour_sin", "close"]
NEWS_IGNORE = ["symbol", "timestamp", "news1_id", "news1_sentiment", "news1_age"]

logging.basicConfig(level=logging.WARNING, format="%(message)s")
pd.set_option("display.width", 200)


async def load(context: bool):
    """Load one window with context columns on or off."""
    return await load_data(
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
        include_market_context=context,
        include_industry_context=context,
    )


def preprocess(frame):
    """Run the real pipeline, returning scored train/test frames."""
    frame = filter_out_missing_data(
        frame, 0.1, ignore_cols=NEWS_IGNORE,
        no_tolerance_cols=["symbol", "timestamp", "target"],
    )
    train, test = split_data(frame, split=0.7)
    train, test, _ = clip_values(train, test_df=test, ignore_cols=IGNORE)
    train, test, _, _ = scale_data(train, test_df=test, ignore_cols=IGNORE)
    train, test, _ = impute(
        train, test_df=test, ignore_cols=["target", "symbol", "timestamp"])
    train, test, _ = one_hot_encode(
        train, test_df=test, ignore_cols=["target", "symbol", "timestamp"],
        max_categories=20,
    )
    return train.dropna(subset=["target"]), test.dropna(subset=["target"])


def context_coverage(frame) -> str:
    """What fraction of rows actually received context.

    A stale IndustryPerformance table shows up here and nowhere else: the join
    still returns every row, just with NULLs, and filter_out_missing_data then
    drops them quietly.
    """
    columns = [c for c in frame.columns if c.startswith(("market_", "rel_"))]
    if not columns:
        return "no context columns"
    filled = frame[columns].notna().mean()
    return (f"{len(columns)} context columns, "
            f"non-null {filled.min():.1%}-{filled.max():.1%}")


async def main() -> None:
    await dao_manager.initialize()
    try:
        rows = []
        for label, context in (("without context", False), ("with context", True)):
            structured, _embeddings, _prices = await load(context)
            coverage = context_coverage(structured)
            train, test = preprocess(structured)
            features = [
                c for c in train.select_dtypes("number").columns
                if c not in ("target", "timestamp")
            ]
            result = compare_baselines(train, test)
            rows.append({
                "variant": label,
                "rows": len(train),
                "features": len(features),
                "ridge r2": result.loc["ridge", "r2"],
                "ridge edge": result.loc["ridge", "edge_pp"],
                "gbm r2": result.loc["gradient_boosting", "r2"],
                "gbm edge": result.loc["gradient_boosting", "edge_pp"],
            })
            print(f"  {label}: {len(train):,} train rows, {len(features)} features, "
                  f"{coverage}")
    finally:
        await dao_manager.db.close()

    print()
    table = pd.DataFrame(rows).set_index("variant")
    print(table.to_string(float_format=lambda v: f"{v:+.5f}"))

    delta = table.iloc[1] - table.iloc[0]
    print(f"\ndelta: ridge r2 {delta['ridge r2']:+.5f}, "
          f"ridge edge {delta['ridge edge']:+.4f}pp, "
          f"gbm r2 {delta['gbm r2']:+.5f}, gbm edge {delta['gbm edge']:+.4f}pp")
    print("\nA delta inside the noise of these baselines is the expected result, "
          "not a bug.\nKeep the feature only if it moves edge, and treat any "
          "movement as a hypothesis\nfor the GA to confirm out of sample.")


if __name__ == "__main__":
    asyncio.run(main())
