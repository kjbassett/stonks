"""News features beyond the raw article slots, switched on per group."""

from dataclasses import dataclass
from typing import Dict

import numpy as np
import pandas as pd

from src.utils.news_event_types import EVENT_TYPES
from src.utils.project_utilities import config

HOUR_SECONDS = 60 * 60
DAY_SECONDS = 24 * HOUR_SECONDS
# Filled in a slot with no article, and for an article with no source.
NO_CATEGORY = "none"
SENTIMENT_SCORES = {"positive": 1.0, "negative": -1.0}
# Neutral, unscored and absent articles all read as 0, as the old SQL CASE did.
NEUTRAL_SENTIMENT = 0.0
# Articles must be sorted this way for the per-symbol window arithmetic.
ARTICLE_ORDER = ["symbol", "news_timestamp", "news_id"]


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
    """Add per-article relevance and sentiment score, and fill missing categories.

    Relevance is 1 / companies mentioned, so a 40-ticker roundup counts little.
    """
    return news.assign(
        relevance=1.0 / news["n_companies"].clip(lower=1),
        sentiment_score=news["sentiment"].map(SENTIMENT_SCORES).fillna(NEUTRAL_SENTIMENT),
        source=news["source"].fillna(NO_CATEGORY),
        event_type=news["event_type"].fillna(NO_CATEGORY),
    )


def slot_columns(options: NewsFeatureOptions) -> Dict[str, object]:
    """Article columns to attach per news slot, with the value for an empty slot."""
    columns: Dict[str, object] = {}
    if options.include_source:
        columns.update(relevance=0.0, source=NO_CATEGORY)
    if options.include_attention:
        columns.update(novelty=0.0)
    if options.include_event_types:
        columns.update(event_type=NO_CATEGORY)
    return columns


def _baseline_seconds() -> int:
    return config["news_features"]["baseline_days"] * DAY_SECONDS


def _sentiment_lag_seconds() -> int:
    return config["news_features"]["sentiment_change_lag_hours"] * HOUR_SECONDS


def history_needed(options: NewsFeatureOptions) -> int:
    """How long before the first bar articles must be fetched for these features."""
    needs = [options.window if options.include_event_types else 0]
    if options.include_attention:
        needs += [_baseline_seconds(), config["news_features"]["novelty_lookback_days"] * DAY_SECONDS]
    if options.include_sentiment:
        needs += [_baseline_seconds(), _sentiment_lag_seconds() + options.window]
    return max(needs)


def window_sums(
    bars: pd.DataFrame, news: pd.DataFrame, values: np.ndarray, length: float
) -> np.ndarray:
    """Sum each column of values over every bar's articles in (t - length, t].

    Args:
        bars: Frame with symbol and timestamp.
        news: Articles sorted by ARTICLE_ORDER.
        values: One row per article.
        length: Window length in seconds.

    Returns:
        One row of sums per bar, in bar order. Zeros for a symbol with no news.
    """
    sums = np.zeros((len(bars), values.shape[1]))
    article_ts = news["news_timestamp"].to_numpy(dtype=float)
    bar_ts = bars["timestamp"].to_numpy(dtype=float)
    news_rows = news.groupby("symbol", sort=False).indices
    for symbol, bar_rows in bars.groupby("symbol", sort=False).indices.items():
        rows = news_rows.get(symbol)
        if rows is None:
            continue
        cumulative = np.vstack([np.zeros((1, values.shape[1])), np.cumsum(values[rows], axis=0)])
        ends = bar_ts[bar_rows]
        upper = np.searchsorted(article_ts[rows], ends, side="right")
        lower = np.searchsorted(article_ts[rows], ends - length, side="right")
        sums[bar_rows] = cumulative[upper] - cumulative[lower]
    return sums


def article_novelty(news: pd.DataFrame, embeddings: Dict[str, np.ndarray]) -> np.ndarray:
    """1 - the highest cosine similarity to the company's earlier articles in the lookback.

    An article with no earlier article, or no embedding, scores 1.

    Args:
        news: Articles sorted by ARTICLE_ORDER.
        embeddings: news_id -> embedding.

    Returns:
        One novelty in [0, 1] per article.
    """
    lookback = config["news_features"]["novelty_lookback_days"] * DAY_SECONDS
    novelty = np.ones(len(news))
    article_ts = news["news_timestamp"].to_numpy(dtype=float)
    vectors = [embeddings.get(news_id) for news_id in news["news_id"]]
    for rows in news.groupby("symbol", sort=False).indices.values():
        has_vector = np.array([vectors[row] is not None for row in rows])
        if has_vector.sum() < 2:
            continue
        stacked = np.stack([vectors[row] for row in rows[has_vector]]).astype(float)
        unit = np.zeros((len(rows), stacked.shape[1]))
        unit[has_vector] = stacked / np.linalg.norm(stacked, axis=1, keepdims=True)
        starts = np.searchsorted(article_ts[rows], article_ts[rows] - lookback, side="left")
        for i in np.nonzero(has_vector)[0]:
            earlier = unit[starts[i]:i][has_vector[starts[i]:i]]
            if len(earlier):
                novelty[rows[i]] = 1.0 - max(float((earlier @ unit[i]).max()), 0.0)
    return novelty


def window_features(
    bars: pd.DataFrame, news: pd.DataFrame, options: NewsFeatureOptions
) -> Dict[str, np.ndarray]:
    """Per-bar features over each bar's recent articles, for the groups switched on.

    Args:
        bars: Frame with symbol and timestamp.
        news: Articles sorted by ARTICLE_ORDER, with add_article_columns applied.
        options: Which groups to build, and the window.

    Returns:
        Column name -> one value per bar. Never NaN.
    """
    columns: Dict[str, np.ndarray] = {}
    if options.include_attention:
        ones = np.ones((len(news), 1))
        count = window_sums(bars, news, ones, options.window)[:, 0]
        baseline = window_sums(bars, news, ones, _baseline_seconds())[:, 0]
        expected = baseline * options.window / _baseline_seconds()
        columns["news_count"] = count
        columns["news_spike"] = np.divide(
            count, expected, out=np.zeros(len(bars)), where=expected > 0
        )
    if options.include_event_types:
        is_type = (news["event_type"].to_numpy()[:, None] == np.array(EVENT_TYPES)).astype(float)
        counts = window_sums(bars, news, is_type, options.window)
        columns.update({f"news_events_{name}": counts[:, i] for i, name in enumerate(EVENT_TYPES)})
    if options.include_sentiment:
        columns.update(_sentiment_features(bars, news, options.window))
    return columns


def _sentiment_features(bars: pd.DataFrame, news: pd.DataFrame, window: int) -> Dict[str, np.ndarray]:
    """Relevance-weighted sentiment mean, std, 3-day change and level against the baseline."""
    weight = news["relevance"].to_numpy(dtype=float)
    score = news["sentiment_score"].to_numpy(dtype=float)
    values = np.column_stack([np.ones(len(news)), weight, weight * score, weight * score**2])

    def mean_over(sums: np.ndarray, column: int = 2) -> np.ndarray:
        return np.divide(sums[:, column], sums[:, 1], out=np.zeros(len(sums)), where=sums[:, 1] > 0)

    now = window_sums(bars, news, values, window)
    lagged_bars = bars.assign(timestamp=bars["timestamp"] - _sentiment_lag_seconds())
    mean = mean_over(now)
    variance = np.clip(mean_over(now, column=3) - mean**2, 0.0, None)
    return {
        "sentiment_mean": mean,
        "sentiment_std": np.where(now[:, 0] >= 2, np.sqrt(variance), 0.0),
        "sentiment_change": mean - mean_over(window_sums(lagged_bars, news, values, window)),
        "sentiment_centered": np.where(
            now[:, 0] > 0, mean - mean_over(window_sums(bars, news, values, _baseline_seconds())), 0.0
        ),
    }
