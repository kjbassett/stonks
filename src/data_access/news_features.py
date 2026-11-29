"""News features beyond the raw article slots, switched on per group."""

from dataclasses import dataclass
from typing import Dict

import numpy as np
import pandas as pd

DAY_SECONDS = 24 * 60 * 60
# Filled in a slot with no article, and for an article with no source.
NO_CATEGORY = "none"


@dataclass(frozen=True)
class NewsFeatureOptions:
    """Which news feature groups to add, and the window the counts span."""

    include_source: bool = False
    include_attention: bool = False
    include_event_types: bool = False
    include_sentiment: bool = False
    window: int = DAY_SECONDS
    embedding_model_name: str = "all-MiniLM-L6-v2"


def add_article_columns(news: pd.DataFrame) -> pd.DataFrame:
    """Add per-article relevance and fill a missing source.

    Relevance is 1 / companies mentioned, so a 40-ticker roundup counts little.
    """
    return news.assign(
        relevance=1.0 / news["n_companies"].clip(lower=1),
        source=news["source"].fillna(NO_CATEGORY),
    )


def slot_columns(options: NewsFeatureOptions) -> Dict[str, object]:
    """Article columns to attach per news slot, with the value for an empty slot."""
    columns: Dict[str, object] = {}
    if options.include_source:
        columns.update(relevance=0.0, source=NO_CATEGORY)
    return columns
