"""Checks on the hand-labelled articles the event classifier learns from."""

import unittest

from src.data_sources.news_events import load_labels
from src.utils.news_event_types import EVENT_TYPES, LABELS_PATH

# Fewer examples than this and a type is barely learnable.
MIN_LABELS_PER_TYPE = 10


class TestHandLabels(unittest.TestCase):
    def setUp(self):
        self.labels = load_labels(LABELS_PATH)

    def test_every_event_type_has_enough_examples(self):
        counts = self.labels["event_type"].value_counts()
        for event_type in EVENT_TYPES:
            with self.subTest(event_type=event_type):
                self.assertGreaterEqual(counts.get(event_type, 0), MIN_LABELS_PER_TYPE)

    def test_each_article_is_labelled_once(self):
        self.assertFalse(self.labels["news_id"].duplicated().any())

    def test_every_article_has_a_title(self):
        self.assertTrue((self.labels["title"].str.strip() != "").all())
