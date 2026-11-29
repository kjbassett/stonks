"""Unit tests for saving fetched news articles."""

import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from src.data_sources import news


def make_article(news_id: str, title: str, tickers=("AAA",)) -> SimpleNamespace:
    """A stand-in for the API's TickerNews object."""
    return SimpleNamespace(
        id=news_id, title=title, description="body", tickers=list(tickers), insights=[],
        publisher=SimpleNamespace(name="Source"), published_utc="2026-11-27T15:00:00Z",
    )


class _SaveTestCase(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.news_dao = SimpleNamespace(insert=AsyncMock(side_effect=len))
        self.link_dao = SimpleNamespace(insert=AsyncMock(return_value=0))
        for target, value in (
            ("news", self.news_dao),
            ("nc_link", self.link_dao),
            ("get_or_create_company", AsyncMock(return_value=1)),
        ):
            patcher = patch.object(news, target, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def saved_ids(self) -> list:
        return [row["id"] for row in self.news_dao.insert.await_args.args[0]]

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


if __name__ == "__main__":
    unittest.main()
