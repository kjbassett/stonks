import asyncio
import logging
from datetime import datetime, timezone
from typing import List, Optional

_log = logging.getLogger("data_sources.news")

from massive import RESTClient
from src.data_access.dao_manager import dao_manager
from src.data_access.News import is_english
from src.data_sources.news_embeddings import DEFAULT_EMBEDDING_MODEL, build_text
from src.data_sources.news_events import classify_texts
from src.data_sources.missing_data import fill_gaps
from src.data_sources.tickers import get_or_create_company
from src.utils.project_utilities import make_rest_client
from webrock.decorator import plugin

cmp = dao_manager.get_dao("Company")
news = dao_manager.get_dao("News")
nc_link = dao_manager.get_dao("NewsCompanyLink")
embedding_dao = dao_manager.get_dao("NewsEmbedding")


async def _get_data(client: RESTClient, symbol: str, start: int, end: int) -> list:
    """Fetch news articles for a symbol over a time range.

    Args:
        client: Massive REST client.
        symbol: Ticker symbol.
        start: Unix timestamp (seconds) for range start.
        end: Unix timestamp (seconds) for range end.

    Returns:
        List of TickerNews objects.
    """
    from_str = datetime.fromtimestamp(start, tz=timezone.utc).isoformat()
    to_str = datetime.fromtimestamp(end, tz=timezone.utc).isoformat()
    return await asyncio.to_thread(
        lambda: list(
            client.list_ticker_news(
                symbol,
                published_utc_gte=from_str,
                published_utc_lte=to_str,
                limit=1000,
            )
        )
    )


async def save_data(company_id: int, data: list) -> int:
    """Persist a list of TickerNews articles to News and NewsCompanyLink.

    Args:
        company_id: Database ID of the primary company (unused directly; links built per ticker).
        data: List of TickerNews objects from the Massive API.

    Returns:
        Number of News rows inserted.
    """
    return await _save_articles(_english(data))


def _english(data: list) -> list:
    """Drop translations; see is_english."""
    return [article for article in data if is_english(article.title)]


async def _save_articles(articles: list, event_types: Optional[List[str]] = None) -> int:
    """Insert articles and their company links, with event types when given."""
    news_data = []
    n_c_link_data = []
    for d, event_type in zip(articles, event_types or [None] * len(articles)):
        news_data.append(
            {
                "id": d.id,
                "source": d.publisher.name if d.publisher else None,
                "timestamp": int(
                    datetime.fromisoformat(
                        d.published_utc.replace("Z", "+00:00")
                    ).timestamp()
                ),
                "title": d.title,
                "body": d.description or "",
                "event_type": event_type,
            }
        )
        for ticker in (d.tickers or []):
            link_data = {
                "company_id": await get_or_create_company(ticker),
                "news_id": d.id,
                "sentiment": None,
                "sentiment_reasoning": None,
            }
            for insight in (d.insights or []):
                if insight.ticker == ticker:
                    link_data["sentiment"] = insight.sentiment
                    link_data["sentiment_reasoning"] = insight.sentiment_reasoning
                    break
            n_c_link_data.append(link_data)

    n = await news.insert(news_data)
    await nc_link.insert(n_c_link_data)
    if n > 0:
        _log.info("%d rows inserted into News", n)
    return n


class _CategorizingSaver:
    """Classifies articles in a background worker, then saves them with their embeddings.

    save() only queues, so fetching continues while a batch is classified.
    """

    def __init__(self, batch_size: int, queue_max_batches: int) -> None:
        self._batch_size = batch_size
        self._queue: asyncio.Queue = asyncio.Queue(maxsize=queue_max_batches)
        self._pending: list = []
        self._error: Optional[BaseException] = None
        self._worker = asyncio.create_task(self._run())

    async def save(self, company_id: int, data: list) -> int:
        """Queue English articles in full batches. Same signature as save_data."""
        self._raise_worker_error()
        self._pending.extend(_english(data))
        while len(self._pending) >= self._batch_size:
            await self._queue.put(self._pending[:self._batch_size])
            self._pending = self._pending[self._batch_size:]
        return len(data)

    async def close(self) -> None:
        """Flush the partial batch and wait until everything queued is saved."""
        if self._pending:
            await self._queue.put(self._pending)
            self._pending = []
        await self._queue.put(None)
        await self._worker
        self._raise_worker_error()

    def _raise_worker_error(self) -> None:
        if self._error is not None:
            raise self._error

    async def _run(self) -> None:
        # Keeps draining after an error so save() never blocks on a full queue.
        while (batch := await self._queue.get()) is not None:
            if self._error is None:
                try:
                    await self._classify_and_save(batch)
                except Exception as error:
                    _log.exception("Categorizing %d articles failed", len(batch))
                    self._error = error

    @staticmethod
    async def _classify_and_save(batch: list) -> None:
        texts = [build_text(article.title, article.description) for article in batch]
        embeddings, event_types = await classify_texts(texts, DEFAULT_EMBEDDING_MODEL)
        await _save_articles(batch, event_types)
        for article, embedding in zip(batch, embeddings):
            await embedding_dao.insert_embedding(article.id, DEFAULT_EMBEDDING_MODEL, embedding)


@plugin()
async def fill_missing(
    companies: str = "",
    categorize_events: bool = False,
    batch_size: int = 256,
    queue_max_batches: int = 4,
) -> None:
    """Fill gaps in News by fetching missing articles from Massive.

    Args:
        companies: Comma-separated ticker symbols, ``"watchlist"``, or empty for all.
        categorize_events: Classify and embed articles before saving them.
        batch_size: Articles classified at once when categorizing.
        queue_max_batches: Batches fetched ahead of the classifier.
    """
    saver = _CategorizingSaver(batch_size, queue_max_batches) if categorize_events else None
    try:
        client = make_rest_client(32)
        await fill_gaps(
            client,
            "News",
            news.get_timestamps_by_company,
            _get_data,
            saver.save if saver else save_data,
            companies,
            min_gap_size=1800,
            max_gap_size=86400 * 30,
        )
    except asyncio.CancelledError:
        return
    finally:
        if saver:
            await saver.close()


@plugin()
async def query_api(symbol: str, start: int, end: int) -> list:
    """Fetch news articles directly from the Massive API for inspection.

    Args:
        symbol: Ticker symbol, or ``"all"``/``"*"`` for no filter.
        start: Unix timestamp (seconds) for range start.
        end: Unix timestamp (seconds) for range end.

    Returns:
        List of TickerNews objects.
    """
    if symbol in ("all", "*"):
        symbol = ""
    client = make_rest_client()
    return await _get_data(client, symbol, start, end)
