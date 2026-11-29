"""Tag each article with an event type by its similarity to example headlines."""

import logging
from typing import Dict, List, Tuple

import numpy as np

from src.data_access.dao_manager import dao_manager
from src.data_sources.news_embeddings import (
    DEFAULT_EMBEDDING_MODEL, build_text, encode_texts, load_texts,
)
from src.utils.news_event_types import EVENT_PROTOTYPES, OTHER_EVENT
from src.utils.project_utilities import config
from webrock.decorator import plugin

_log = logging.getLogger("data_sources.news_events")

_prototype_cache: Dict[str, Dict[str, np.ndarray]] = {}


def _normalize(rows: np.ndarray) -> np.ndarray:
    """Scale rows to unit length so a dot product is cosine similarity."""
    return rows / np.linalg.norm(rows, axis=1, keepdims=True)


def classify_embeddings(
    embeddings: np.ndarray, prototype_embeddings: Dict[str, np.ndarray]
) -> List[str]:
    """Return each article's closest event type, or OTHER_EVENT below the threshold.

    Args:
        embeddings: One row per article.
        prototype_embeddings: Event type -> one row per example headline.

    Returns:
        One event type per article.
    """
    if len(embeddings) == 0:
        return []
    names = list(prototype_embeddings)
    articles = _normalize(np.asarray(embeddings, dtype=float))
    scores = np.stack(
        [(articles @ _normalize(prototype_embeddings[name]).T).max(axis=1) for name in names],
        axis=1,
    )
    best = scores.argmax(axis=1)
    threshold = config["news"]["min_event_similarity"]
    return [
        names[column] if scores[row, column] >= threshold else OTHER_EVENT
        for row, column in enumerate(best)
    ]


async def _encode_prototypes(model_name: str) -> Dict[str, np.ndarray]:
    """Embed EVENT_PROTOTYPES once per model."""
    if model_name not in _prototype_cache:
        _prototype_cache[model_name] = {
            name: await encode_texts(headlines, model_name)
            for name, headlines in EVENT_PROTOTYPES.items()
        }
    return _prototype_cache[model_name]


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


async def classify_stored_embeddings(
    embeddings: np.ndarray, model_name: str = DEFAULT_EMBEDDING_MODEL
) -> List[str]:
    """Classify embeddings that are already stored, without re-encoding."""
    return classify_embeddings(embeddings, await _encode_prototypes(model_name))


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
    model_name: str = DEFAULT_EMBEDDING_MODEL, batch_size: int = 256
) -> str:
    """Give an event type to every article that has none.

    Args:
        model_name: sentence-transformers model identifier.
        batch_size: Articles classified at once.

    Returns:
        How many articles were categorized.
    """
    news_dao = dao_manager.get_dao("News")
    news_ids = await news_dao.get_uncategorized_ids()
    for start in range(0, len(news_ids), batch_size):
        await news_dao.set_event_types(
            await _classify_ids(news_ids[start:start + batch_size], model_name)
        )
        _log.info("Categorized %d/%d articles", min(start + batch_size, len(news_ids)), len(news_ids))
    return f"{len(news_ids)} articles categorized."
