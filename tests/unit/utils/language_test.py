"""Unit tests for telling English titles from translations."""

import unittest

from src.utils.language import is_english


class TestIsEnglish(unittest.TestCase):
    def test_an_english_title_passes(self):
        self.assertTrue(is_english("Bitget launches Stock+ for crypto-native investors"))

    def test_a_chinese_translation_fails(self):
        self.assertFalse(is_english("Bitget 推出 Stock+，为加密货币原生投资者带来真实美股"))

    def test_latin_script_translations_fail(self):
        # Arrange
        titles = [
            "Aduro Clean Technologies gibt den Abschluss der LIFE-Emissionsrunde bekannt",
            "Renault Group lance futuREady et ouvre une nouvelle ère stratégique",
            "Nova Klúbburinn hf.: Nova og Dineout sameina krafta sína",
            "Datavault AI Terpilih untuk Mendukung Dream Bowl XIV Tokenisasi Pertama pada",
        ]
        # Act / Assert
        for title in titles:
            with self.subTest(title=title):
                self.assertFalse(is_english(title))

    def test_accented_names_in_an_english_title_pass(self):
        self.assertTrue(is_english(
            "Frist Art Museum Presents Surrealism Featuring Salvador Dalí, René Magritte, and Joan Miró"
        ))

    def test_names_that_spell_foreign_words_pass(self):
        # Arrange - SES, Las Vegas, Des Moines and Dan are not French, Spanish or Malay here.
        titles = [
            "SES Shareholder Alert: June 26, 2026 Lead Plaintiff Deadline in SES AI Corporation",
            "Las Vegas Sands Beats Estimates",
            "Des Moines Bank Names Dan Smith CEO",
        ]
        # Act / Assert
        for title in titles:
            with self.subTest(title=title):
                self.assertTrue(is_english(title))

    def test_one_foreign_word_is_not_enough(self):
        self.assertTrue(is_english("Schwab Stock Climbs As Clients Pour In $138 Billion"))

    def test_a_ligature_is_read_as_its_letters(self):
        self.assertTrue(is_english("CCUS Hub Study identiﬁes ﬁve Asia-Paciﬁc hub sites"))

    def test_just_below_the_ascii_threshold_fails(self):
        self.assertFalse(is_english("abcdefgh" + "éé"))

    def test_an_empty_or_missing_title_is_kept(self):
        self.assertTrue(is_english(""))
        self.assertTrue(is_english(None))
