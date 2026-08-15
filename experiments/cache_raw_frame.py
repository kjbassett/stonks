"""Query the raw feature frame once and cache it, so feature experiments are fast.

Caches pre-preprocessing output of load_data, which now includes `high`. Later
scripts read the parquet instead of hitting the 55GB database.
"""

import asyncio
import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _HERE)
from _common import CACHE_DIR, CACHE_PATH, WINDOW_SECONDS, use_project_root

use_project_root()


from src.data_access.dao_manager import dao_manager
from src.prediction.pipeline_components import load_data



async def main() -> None:
    await dao_manager.initialize()
    try:
        structured, _emb, _prices = await load_data(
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

    print(f"rows {len(structured):,}  cols {structured.shape[1]}")
    for col in ("open", "high", "low", "close", "avg_close", "target"):
        print(f"  {col:12} present={col in structured.columns}")
    os.makedirs(CACHE_DIR, exist_ok=True)
    structured.to_parquet(CACHE_PATH, index=False)
    print(f"cached -> {CACHE_PATH}")


if __name__ == "__main__":
    asyncio.run(main())
