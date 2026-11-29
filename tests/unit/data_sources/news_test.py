"""Unit tests for saving fetched news articles, with and without categorizing."""

import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import numpy as np

from src.data_sources import news


def make_article(news_id: str, title: str, tickers=("AAA",)) -> SimpleNamespace:
    """A stand-in for the API's TickerNews object."""
    return SimpleNamespace(
        id=news_id, title=title, description="body", tickers=list(tickers), insights=[],
        publisher=SimpleNamespace(name="Source"), published_utc="2026-11-27T15:00:00Z",
    )


class _SaveTestCase(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.news_dao = SimpleNamespace(insert=AsyncMock(side_effect=len), get_timestamps_by_company=AsyncMock())
        self.link_dao = SimpleNamespace(insert=AsyncMock(return_value=0))
        self.embedding_dao = SimpleNamespace(insert_embedding=AsyncMock())
        self.classify = AsyncMock(side_effect=self._fake_classify)
        for target, value in (
            ("news", self.news_dao),
            ("nc_link", self.link_dao),
            ("embedding_dao", self.embedding_dao),
            ("classify_texts", self.classify),
            ("get_or_create_company", AsyncMock(return_value=1)),
        ):
            patcher = patch.object(news, target, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    @staticmethod
    async def _fake_classify(texts, model_name):
        return np.zeros((len(texts), 2)), ["earnings_guidance"] * len(texts)

    def saved_ids(self) -> list:
        return [row["id"] for row in self.news_dao.insert.await_args.args[0]]

    def all_saved_rows(self) -> list:
        return [row for call in self.news_dao.insert.await_args_list for row in call.args[0]]

    def linked_ids(self) -> list:
        return [row["news_id"] for row in self.link_dao.insert.await_args.args[0]]


class TestSaveSkipsTranslations(_SaveTestCase):
    async def test_a_translation_is_not_saved_or_linked(self):
        # Arrange
        data = [make_article("en", "Bitget launches Stock+"),
                make_article("zh", "Bitget 推出 Stock+，为加密货币原生投资者带来真实美股")]
        # Act
        inserted = await news.save_data(1, data)
        # Assert
        self.assertEqual(inserted, 1)
        self.assertEqual(self.saved_ids(), ["en"])
        self.assertEqual(self.linked_ids(), ["en"])

    async def test_all_english_saves_everything(self):
        # Arrange
        data = [make_article("a", "Earnings beat"), make_article("b", "Guidance raised")]
        # Act
        await news.save_data(1, data)
        # Assert
        self.assertEqual(self.saved_ids(), ["a", "b"])

    async def test_all_translations_save_nothing(self):
        # Arrange
        data = [make_article("ko", "Bitget, 암호화폐 업계 최초로 미국 주식 옵션 거래 서비스 출시")]
        # Act
        inserted = await news.save_data(1, data)
        # Assert
        self.assertEqual(inserted, 0)
        self.assertEqual(self.saved_ids(), [])


class TestCategorizingSaver(_SaveTestCase):
    async def test_saved_rows_carry_a_type_and_an_embedding(self):
        # Arrange
        saver = news._CategorizingSaver(batch_size=10, queue_max_batches=2)
        # Act
        await saver.save(1, [make_article("a", "Earnings beat")])
        await saver.close()
        # Assert
        self.assertEqual(
            [(row["id"], row["event_type"]) for row in self.all_saved_rows()],
            [("a", "earnings_guidance")],
        )
        self.embedding_dao.insert_embedding.assert_awaited_once()

    async def test_articles_are_classified_in_batches(self):
        # Arrange
        saver = news._CategorizingSaver(batch_size=2, queue_max_batches=4)
        # Act
        await saver.save(1, [make_article(str(i), f"Story {i}") for i in range(5)])
        await saver.close()
        # Assert
        self.assertEqual([len(call.args[0]) for call in self.classify.await_args_list], [2, 2, 1])
        self.assertEqual(len(self.all_saved_rows()), 5)

    async def test_save_returns_before_classification_finishes(self):
        # Arrange - classification waits until released.
        release = asyncio.Event()

        async def slow_classify(texts, model_name):
            await release.wait()
            return await self._fake_classify(texts, model_name)
        self.classify.side_effect = slow_classify
        saver = news._CategorizingSaver(batch_size=1, queue_max_batches=4)
        # Act
        await saver.save(1, [make_article("a", "First")])
        await saver.save(1, [make_article("b", "Second")])
        # Assert
        self.assertEqual(self.all_saved_rows(), [])
        release.set()
        await saver.close()
        self.assertEqual({row["id"] for row in self.all_saved_rows()}, {"a", "b"})

    async def test_translations_are_not_queued(self):
        # Arrange
        saver = news._CategorizingSaver(batch_size=10, queue_max_batches=2)
        # Act
        await saver.save(1, [make_article("ko", "암호화폐 업계 최초로 미국 주식 옵션")])
        await saver.close()
        # Assert
        self.classify.assert_not_awaited()

    async def test_a_worker_error_surfaces_on_close(self):
        # Arrange
        self.classify.side_effect = RuntimeError("encoder failed")
        saver = news._CategorizingSaver(batch_size=1, queue_max_batches=1)
        await saver.save(1, [make_article("a", "First")])
        # Act / Assert
        with self.assertRaises(RuntimeError):
            await saver.close()

    async def test_a_full_queue_does_not_hang_after_an_error(self):
        # Arrange
        self.classify.side_effect = RuntimeError("encoder failed")
        saver = news._CategorizingSaver(batch_size=1, queue_max_batches=1)
        # Act - more batches than the queue holds.
        for i in range(4):
            try:
                await asyncio.wait_for(saver.save(1, [make_article(str(i), "Story")]), 1)
            except RuntimeError:
                break
        # Assert
        with self.assertRaises(RuntimeError):
            await asyncio.wait_for(saver.close(), 1)


class TestFillMissingToggle(_SaveTestCase):
    def setUp(self):
        super().setUp()
        patcher = patch.object(news, "make_rest_client")
        patcher.start()
        self.addCleanup(patcher.stop)

    async def _fill(self, fake_fill_gaps, **kwargs) -> None:
        with patch.object(news, "fill_gaps", fake_fill_gaps):
            await news.fill_missing(**kwargs)

    async def test_off_saves_through_save_data(self):
        # Arrange
        fake = AsyncMock()
        # Act
        await self._fill(fake)
        # Assert
        self.assertIs(fake.await_args.args[4], news.save_data)

    async def test_on_saves_categorized_articles(self):
        # Arrange
        async def fake(client, table, load, get, save, *args, **kwargs):
            await save(1, [make_article("a", "Earnings beat")])
        # Act
        await self._fill(fake, categorize_events=True)
        # Assert
        self.assertEqual(self.all_saved_rows()[0]["event_type"], "earnings_guidance")

    async def test_a_cancelled_fill_still_saves_what_was_fetched(self):
        # Arrange
        async def fake(client, table, load, get, save, *args, **kwargs):
            await save(1, [make_article("a", "Earnings beat")])
            raise asyncio.CancelledError
        # Act
        await self._fill(fake, categorize_events=True)
        # Assert
        self.assertEqual([row["id"] for row in self.all_saved_rows()], ["a"])


if __name__ == "__main__":
    unittest.main()
