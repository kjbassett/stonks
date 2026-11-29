"""Tag each article with an event type, using a classifier trained on hand-labelled articles."""

import logging
from typing import Dict, List, Tuple

import numpy as np
import pandas as pd
from sklearn.linear_model import LogisticRegression

from src.data_access.dao_manager import dao_manager
from src.data_sources.news_embeddings import (
    DEFAULT_EMBEDDING_MODEL, build_text, encode_texts, load_texts,
)
from src.utils.news_event_types import EVENT_TYPES, LABELS_PATH
from src.utils.project_utilities import config
from webrock.decorator import plugin

_log = logging.getLogger("data_sources.news_events")

_MAX_TRAINING_ITERATIONS = 5000
_classifier_cache: Dict[str, LogisticRegression] = {}


def load_labels(path: str = LABELS_PATH) -> pd.DataFrame:
    """Read hand labels, rejecting any event type outside EVENT_TYPES."""
    labels = pd.read_csv(path, keep_default_na=False)
    unknown = set(labels["event_type"]) - set(EVENT_TYPES)
    if unknown:
        raise ValueError(f"Unknown event types in {path}: {sorted(unknown)}")
    return labels


async def _train_classifier(model_name: str) -> LogisticRegression:
    """Fit on the hand labels' embeddings. Balanced weights keep rare types from vanishing."""
    labels = load_labels(LABELS_PATH)
    texts = [build_text(title, body) for title, body in zip(labels["title"], labels["body"])]
    classifier = LogisticRegression(
        C=config["news"]["event_classifier_inverse_regularization"],
        class_weight="balanced",
        max_iter=_MAX_TRAINING_ITERATIONS,
    )
    classifier.fit(await encode_texts(texts, model_name), labels["event_type"])
    _log.info("Trained the event classifier on %d labelled articles", len(labels))
    return classifier


async def _load_classifier(model_name: str) -> LogisticRegression:
    """Train once per model and process; training takes seconds."""
    if model_name not in _classifier_cache:
        _classifier_cache[model_name] = await _train_classifier(model_name)
    return _classifier_cache[model_name]


async def classify_stored_embeddings(
    embeddings: np.ndarray, model_name: str = DEFAULT_EMBEDDING_MODEL
) -> List[str]:
    """Classify embeddings that are already stored, without re-encoding."""
    if len(embeddings) == 0:
        return []
    classifier = await _load_classifier(model_name)
    return classifier.predict(np.asarray(embeddings)).tolist()


async def classify_texts(
    texts: List[str], model_name: str = DEFAULT_EMBEDDING_MODEL
) -> Tuple[np.ndarray, List[str]]:
    """Embed and classify article texts.

    Args:
        texts: Article texts, see news_embeddings.build_text.
        model_name: sentence-transformers model identifier.

    Returns:
        (embeddings, event types), so callers can store both.
    """
    embeddings = await encode_texts(texts, model_name)
    return embeddings, await classify_stored_embeddings(embeddings, model_name)


async def _classify_ids(news_ids: List[str], model_name: str) -> Dict[str, str]:
    """Classify articles from stored embeddings, encoding and storing any that lack one."""
    embedding_dao = dao_manager.get_dao("NewsEmbedding")
    stored = await embedding_dao.get_embeddings(news_ids, model_name)
    event_types = {}
    if stored:
        types = await classify_stored_embeddings(np.stack(list(stored.values())), model_name)
        event_types.update(zip(stored, types))
    missing = [news_id for news_id in news_ids if news_id not in stored]
    rows = await load_texts(missing) if missing else []
    if rows:
        embeddings, types = await classify_texts([build_text(r[1], r[2]) for r in rows], model_name)
        for row, embedding in zip(rows, embeddings):
            await embedding_dao.insert_embedding(row[0], model_name, embedding)
        event_types.update(zip((row[0] for row in rows), types))
    return event_types


@plugin()
async def categorize_news(
    model_name: str = DEFAULT_EMBEDDING_MODEL, batch_size: int = 256, recategorize: bool = False
) -> str:
    """Give an event type to every article that has none, or to all.

    Args:
        model_name: sentence-transformers model identifier.
        batch_size: Articles classified at once.
        recategorize: Classify every article again, e.g. after adding labels.

    Returns:
        How many articles were categorized.
    """
    news_dao = dao_manager.get_dao("News")
    news_ids = await news_dao.get_ids(uncategorized_only=not recategorize)
    for start in range(0, len(news_ids), batch_size):
        await news_dao.set_event_types(
            await _classify_ids(news_ids[start:start + batch_size], model_name)
        )
        _log.info("Categorized %d/%d articles", min(start + batch_size, len(news_ids)), len(news_ids))
    return f"{len(news_ids)} articles categorized."
