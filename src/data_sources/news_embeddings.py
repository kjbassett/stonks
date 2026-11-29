import asyncio
import logging
from functools import lru_cache
from typing import List

import numpy as np

from src.data_access.dao_manager import dao_manager
from webrock.decorator import plugin

_log = logging.getLogger("data_sources.news_embeddings")

DEFAULT_EMBEDDING_MODEL = "all-MiniLM-L6-v2"
_BATCH_SIZE = 256


@lru_cache(maxsize=None)
def _load_encoder(model_name: str):
    """Load a sentence-transformers model once per name."""
    from sentence_transformers import SentenceTransformer  # optional heavy dep
    return SentenceTransformer(model_name)


async def encode_texts(texts: List[str], model_name: str = DEFAULT_EMBEDDING_MODEL) -> np.ndarray:
    """Embed texts in a worker thread, so fetching can continue meanwhile.

    Args:
        texts: Strings to embed.
        model_name: sentence-transformers model identifier.

    Returns:
        One embedding row per text.
    """
    def _encode() -> np.ndarray:
        return _load_encoder(model_name).encode(texts, show_progress_bar=False)
    return await asyncio.to_thread(_encode)


async def load_texts(news_ids: List[str]) -> List[tuple]:
    """Fetch (id, title, body) for a list of news IDs.

    Args:
        news_ids: News article IDs to load.

    Returns:
        List of (id, title, body) tuples.
    """
    placeholders = ",".join("?" * len(news_ids))
    query = f"SELECT id, title, body FROM News WHERE id IN ({placeholders})"
    return await dao_manager.db.execute_query(query, tuple(news_ids))


def build_text(title: str, body: str) -> str:
    """Concatenate title and body into a single string for embedding.

    Args:
        title: Article title.
        body: Article body.

    Returns:
        Combined text string.
    """
    return " ".join(part for part in (title, body) if part)


@plugin()
async def compute_news_embeddings(model_name: str = DEFAULT_EMBEDDING_MODEL) -> str:
    """Pre-compute and store sentence-transformer embeddings for all un-embedded news.

    Args:
        model_name: HuggingFace sentence-transformers model identifier.

    Returns:
        Summary string with counts of embedded and skipped articles.
    """
    emb_dao = dao_manager.get_dao("NewsEmbedding")
    unembedded_ids = await emb_dao.get_unembedded_ids(model_name)

    if not unembedded_ids:
        return f"0 articles embedded (all already done for model '{model_name}')."

    embedded = 0
    skipped = 0

    for batch_start in range(0, len(unembedded_ids), _BATCH_SIZE):
        batch_ids = unembedded_ids[batch_start : batch_start + _BATCH_SIZE]
        rows = await load_texts(batch_ids)

        if not rows:
            skipped += len(batch_ids)
            continue

        embeddings = await encode_texts([build_text(row[1], row[2]) for row in rows], model_name)

        for row, emb in zip(rows, embeddings):
            await emb_dao.insert_embedding(row[0], model_name, emb)

        embedded += len(rows)
        skipped += len(batch_ids) - len(rows)
        _log.info("Embedded %d/%d articles", embedded, len(unembedded_ids))

    return (
        f"Done. {embedded} articles embedded, {skipped} skipped"
        f" (model: '{model_name}')."
    )
