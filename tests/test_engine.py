"""Unit tests for SQLite deduplication, velocity hot-radar math, RSS clustering, and dynamic config commands."""

from __future__ import annotations

import shutil
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from feedhub.config_store import ConfigStore
from feedhub.db import FeedDB
from feedhub.hot_engine import evaluate_hot_candidates
from feedhub.models import FeedItem

ROOT = Path(__file__).resolve().parent.parent


class TestFeedHubEngine(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="feedhub_test_"))
        self.db = FeedDB(self.tmp / "test.db")

    def tearDown(self) -> None:
        self.db.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_deduplication_by_id_url_and_title(self) -> None:
        self.assertFalse(self.db.is_seen("hn-top", "123", "https://example.com/a?utm=1", "Big AI Release Today"))
        self.db.mark_seen("hn-top", "tech-general", "123", "https://example.com/a", "Big AI Release Today")

        # Same feed+id
        self.assertTrue(self.db.is_seen("hn-top", "123", "https://other.com", "Different Title"))
        # Different feed, same canonical URL
        self.assertTrue(self.db.is_seen("ars-technica", "999", "https://example.com/a/", "Another Title"))
        # Different outlet, near-identical headline
        self.assertTrue(self.db.is_seen("bbc-world", "555", "https://bbc.co.uk/story", "Big AI Release Today!"))

    def test_velocity_spike_promotes_and_normalizes(self) -> None:
        now = time.time()
        pub_30m_ago = datetime.fromtimestamp(now - 1800, tz=timezone.utc)

        # HN item with 250 score + 100 comments in 0.5h => 450 interactions / 0.5h = 900/hr vs 120 baseline (7.5x!)
        hot_hn = FeedItem(
            feed_id="hn-top",
            source_name="Hacker News",
            channel_name="tech-general",
            category_name="TECH",
            item_id="hn-spike-1",
            title="Critical OpenSSH Zero-Day Found",
            url="https://example.com/ssh",
            score=250,
            comments=100,
            published_at=pub_30m_ago,
        )
        # Meme item with same 250 score + 100 comments => 900/hr vs 1800 meme baseline (0.5x -> should NOT trigger!)
        calm_meme = FeedItem(
            feed_id="reddit-memes",
            source_name="r/memes",
            channel_name="memes",
            category_name="MEMES",
            item_id="meme-calm-1",
            title="Normal everyday meme",
            url="https://reddit.com/r/memes/1",
            score=250,
            comments=100,
            published_at=pub_30m_ago,
        )

        alerts = evaluate_hot_candidates([hot_hn, calm_meme], self.db, now_ts=now)
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0].item.item_id, "hn-spike-1")
        self.assertGreaterEqual(alerts[0].spike_ratio, 3.0)

    def test_rss_cross_outlet_clustering(self) -> None:
        now = time.time()
        pub = datetime.fromtimestamp(now - 600, tz=timezone.utc)
        headlines = [
            ("bbc-world", "Typhoon Alpha makes landfall across Northern Metro Valley"),
            ("aljazeera-world", "Super Typhoon Alpha makes landfall in Northern Metro"),
            ("npr-world", "Typhoon Alpha landfall triggers evacuations in Northern Metro"),
        ]
        items = [
            FeedItem(
                feed_id=fid,
                source_name=fid,
                channel_name="world-news",
                category_name="NEWS",
                item_id=f"id-{i}",
                title=title,
                url=f"https://news.example/{i}",
                published_at=pub,
            )
            for i, (fid, title) in enumerate(headlines)
        ]

        alerts = evaluate_hot_candidates(items, self.db, rss_cluster_min_outlets=3, now_ts=now)
        self.assertEqual(len(alerts), 1)
        self.assertIn("3 independent outlets", alerts[0].reason)

    def test_dynamic_add_game_and_topic_and_remove(self) -> None:
        cfg_copy = self.tmp / "config.yaml"
        shutil.copy(ROOT / "config.yaml", cfg_copy)
        store = ConfigStore(cfg_copy)

        added_game = store.add_game("Wuthering Waves", subreddit="WutheringWaves")
        self.assertEqual(added_game["channel"]["name"], "wuthering-waves")
        self.assertIsNotNone(store.find_channel("wuthering-waves"))

        added_topic = store.add_topic("🏎️ MOTORSPORT", "formula-1", "reddit", "formula1")
        self.assertEqual(added_topic["channel"]["name"], "formula-1")

        added_feed = store.add_feed_to_channel("formula-1", "rss", "https://example.com/f1.xml")
        self.assertEqual(added_feed["channel"], "formula-1")

        store.remove_channel("wuthering-waves")
        self.assertIsNone(store.find_channel("wuthering-waves"))

        # Protected channel cannot be removed
        with self.assertRaises(ValueError):
            store.remove_channel("hot-now")

    def test_hot_skip_excludes_meme_api_items(self) -> None:
        now = time.time()
        meme = FeedItem(
            feed_id="reddit-memes",
            source_name="r/memes",
            channel_name="memes",
            category_name="MEMES",
            item_id="m-1",
            title="Huge viral meme",
            url="https://redd.it/m1",
            score=50000,
            published_at=datetime.fromtimestamp(now - 60, tz=timezone.utc),
            extra={"hot_skip": True},
        )
        alerts = evaluate_hot_candidates([meme], self.db, now_ts=now)
        self.assertEqual(alerts, [])


if __name__ == "__main__":
    unittest.main()
