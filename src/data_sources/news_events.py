"""Tag each article with an event type by its similarity to example headlines."""

import logging
from typing import Dict, List, Tuple

import numpy as np

from src.data_access.dao_manager import dao_manager
from src.data_sources.news_embeddings import (
    DEFAULT_EMBEDDING_MODEL, build_text, encode_texts, load_texts,
)
from src.utils.project_utilities import config
from webrock.decorator import plugin

_log = logging.getLogger("data_sources.news_events")

OTHER_EVENT = "other"

# A few headlines per type. An article takes the type of its closest headline.
EVENT_PROTOTYPES: Dict[str, List[str]] = {
    "earnings_guidance": [
        "Company reports quarterly earnings, beats revenue and EPS estimates",
        "Company misses earnings expectations and cuts full-year guidance",
        "Company raises annual outlook after a strong quarter",
        "Q3 earnings call transcript",
    ],
    "analyst_rating": [
        "Analyst upgrades the stock to buy and raises the price target",
        "Analyst downgrades shares to sell and cuts the price target",
        "Firm initiates coverage with an outperform rating",
    ],
    "merger_acquisition": [
        "Company agrees to acquire a rival in an all-cash deal",
        "Company to be acquired at a premium per share",
        "Merger agreement announced between two companies",
    ],
    "fda_clinical": [
        "FDA approves the company's drug",
        "Phase 3 clinical trial meets its primary endpoint",
        "Company receives an FDA complete response letter",
        "Biotech announces topline trial data",
    ],
    "offering_dilution": [
        "Company announces a public offering of common stock",
        "Company prices a convertible senior notes offering",
        "Registered direct offering and private placement of shares",
    ],
    "buyback_insider": [
        "Board authorizes a share repurchase program",
        "Director buys shares in an insider purchase",
        "CEO sells company stock, SEC Form 4 filing",
        "Form 8.3 disclosure of dealings and holdings",
    ],
    "dividend": [
        "Company declares a quarterly cash dividend",
        "Company raises its dividend",
    ],
    "contract_partnership": [
        "Company wins a multi-year government contract",
        "Company announces a strategic partnership",
        "Company signs a supply agreement with a major customer",
    ],
    "legal_class_action": [
        "Investors who suffered losses are encouraged to contact the law firm before the deadline",
        "Securities class action lawsuit filed on behalf of shareholders",
        "Law firm announces an investigation of possible securities fraud",
    ],
    "executive_change": [
        "Company appoints a new chief executive officer",
        "CFO resigns and the company names an interim replacement",
        "Board of directors names a new chairman",
    ],
    "price_move": [
        "Why the stock is soaring today",
        "Shares fall sharply after the announcement",
        "Stock hits a 52-week high",
    ],
    "market_update": [
        "Stock market today: Dow, S&P 500 and Nasdaq futures",
        "Will the S&P 500 open up or down today?",
    ],
    "market_report": [
        "Global market size to reach billions by 2032 at a CAGR",
        "Industry research report: share, trends and growth forecast",
    ],
    "opinion_listicle": [
        "3 top stocks to buy right now",
        "Is this stock a buy, sell or hold?",
        "Should you invest in this growth stock?",
        "Why this stock could make you a millionaire",
    ],
}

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
