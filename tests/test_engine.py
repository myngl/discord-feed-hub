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

    def test_sky_calendar_eclipse_match_and_embeds(self) -> None:
        from datetime import date
        from feedhub.sky_calendar import (
            _format_countdown,
            _format_mission_date,
            _is_eclipse_visible_in_ph,
            build_calendar_embeds,
            build_daily_pulse_embed,
        )

        # Feb 6 solar eclipse must NOT falsely match Feb 20 PH lunar eclipse
        vis_records = [("lunar", date(2027, 2, 20))]
        self.assertFalse(
            _is_eclipse_visible_in_ph("annular solar eclipse", date(2027, 2, 6), "", set(), vis_records)
        )
        self.assertTrue(
            _is_eclipse_visible_in_ph("penumbral lunar eclipse", date(2027, 2, 20), "", set(), vis_records)
        )
        self.assertTrue(
            _is_eclipse_visible_in_ph("penumbral lunar eclipse", date(2027, 2, 21), "", set(), vis_records)
        )

        # Countdown & precision formatting
        self.assertEqual(_format_countdown(0, "DAY"), "Today")
        self.assertEqual(_format_countdown(1, "DAY"), "Tomorrow")
        self.assertEqual(_format_countdown(4, "DAY"), "in 4d")
        self.assertEqual(_format_mission_date(date(2027, 1, 6), "DAY"), "Jan 6, 2027")
        self.assertEqual(_format_mission_date(date(2027, 6, 30), "M"), "Jun 2027")
        self.assertEqual(_format_mission_date(date(2028, 6, 30), "H1"), "H1 2028")

        events = [
            {
                "month_key": "December 2026",
                "date_iso": "2026-12-09",
                "date_label": "Dec 9",
                "days_away": 4,
                "name": "Micro New Moon",
                "icon": "🌑",
                "ph_status": "🌑 Dark-sky window",
                "pht_time": "8:51 AM PHT",
                "url": "https://example.com/moon",
                "desc": "",
            }
        ]
        lunar = [
            {
                "name": "NASA Artemis III",
                "date_iso": "2027-06-30",
                "date_label": "Jun 2027",
                "days_away": 207,
                "precision": "M",
                "countdown": "~7mo",
                "icon": "🚀",
                "note": "Crewed Orion + HLS LEO docking test",
                "url": "https://www.nasa.gov/mission/artemis-iii/",
                "achieved": False,
            }
        ]
        deep_space = [
            {
                "name": "Voyager 1 — 1 Light-Day from Earth",
                "date_iso": "2026-11-18",
                "date_label": "Nov 18, 2026",
                "days_away": -17,
                "precision": "DAY",
                "countdown": "✅ Achieved 17d ago",
                "icon": "📡",
                "note": "25.9B km · 24h one-way radio delay",
                "url": "https://science.nasa.gov/mission/voyager/",
                "achieved": True,
            }
        ]
        embeds = build_calendar_embeds(
            events,
            [{"date": "Feb 20, 2027", "type": "Penumbral Lunar Eclipse", "url": "https://example.com/ec"}],
            lunar_missions=lunar,
            deep_space_milestones=deep_space,
        )
        self.assertEqual(len(embeds), 3)
        self.assertIn("Lunar & Deep-Space Missions", embeds[1]["title"])
        pulse = build_daily_pulse_embed(events, lunar, deep_space)
        self.assertTrue(pulse["title"].startswith("🔭 Sky & Space Update"))

    def test_wave_window_strict_8am_8pm_and_last_run(self) -> None:
        from datetime import datetime
        from zoneinfo import ZoneInfo
        from feedhub.runner import check_wave_window

        tz = ZoneInfo("Asia/Manila")
        # Valid 8 AM & 8 PM window times
        self.assertTrue(check_wave_window([8, 20], "Asia/Manila", datetime(2026, 12, 18, 7, 57, tzinfo=tz))[0])
        self.assertTrue(check_wave_window([8, 20], "Asia/Manila", datetime(2026, 12, 18, 8, 0, tzinfo=tz))[0])
        self.assertTrue(check_wave_window([8, 20], "Asia/Manila", datetime(2026, 12, 18, 20, 24, tzinfo=tz))[0])
        self.assertTrue(check_wave_window([8, 20], "Asia/Manila", datetime(2026, 12, 18, 20, 45, tzinfo=tz))[0])
        # Off-hour times (like delayed GitHub Actions runs) must be rejected
        self.assertFalse(check_wave_window([8, 20], "Asia/Manila", datetime(2026, 12, 18, 9, 0, tzinfo=tz))[0])
        self.assertFalse(check_wave_window([8, 20], "Asia/Manila", datetime(2026, 12, 18, 13, 4, tzinfo=tz))[0])
        self.assertFalse(check_wave_window([8, 20], "Asia/Manila", datetime(2026, 12, 18, 1, 52, tzinfo=tz))[0])
        self.assertFalse(check_wave_window([8, 20], "Asia/Manila", datetime(2026, 12, 18, 21, 10, tzinfo=tz))[0])

        with tempfile.TemporaryDirectory() as tmp:
            db = FeedDB(Path(tmp) / "test.db")
            self.assertIsNone(db.last_run_at("wave"))
            db.record_run("wave", 12.3, 100, 20, 5, 0, 0)
            self.assertIsNotNone(db.last_run_at("wave"))
            self.assertIsNone(db.last_run_at("hot"))
            db.close()


if __name__ == "__main__":
    unittest.main()
