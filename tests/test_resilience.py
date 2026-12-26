"""Unit tests for 8AM/8PM slot catch-up, transient DNS/ConnectError retries, and slow-source timeout isolation."""

from __future__ import annotations

import asyncio
import shutil
import tempfile
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import AsyncMock, patch
from zoneinfo import ZoneInfo

import httpx
import yaml

from feedhub.bot import FeedHubBot
from feedhub.config_store import ConfigStore
from feedhub.db import FeedDB
from feedhub.discord_api import DiscordREST
from feedhub.fetchers import FETCHERS, fetch_feed
from feedhub.formatter import build_digest_embed
from feedhub.models import FeedItem
from feedhub.runner import (
    TransientNetworkError,
    fetch_all_channels,
    resolve_wave_slot,
    run_wave,
)

TZ = ZoneInfo("Asia/Manila")


def _make_item(feed_id: str, item_id: str, title: str, channel: str = "tech-general") -> FeedItem:
    return FeedItem(
        feed_id=feed_id,
        source_name="Test Source",
        channel_name=channel,
        category_name="TECH",
        item_id=item_id,
        title=title,
        url=f"https://example.com/{feed_id}/{item_id}",
        summary="Summary text for testing.",
        published_at=datetime(2026, 12, 26, 0, 0, tzinfo=timezone.utc),
    )


def _write_test_config(path: Path) -> Path:
    cfg = {
        "settings": {
            "timezone": "Asia/Manila",
            "wave_hours": [8, 20],
            "wave_early_minutes": 10,
            "wave_catchup_minutes": 540,
            "max_concurrent_feeds": 4,
            "source_timeout_sec": 5,
            "default_max_posts_per_wave": 4,
            "sky_calendar": {"enabled": False},
        },
        "categories": [
            {
                "name": "BRIEFINGS",
                "channels": [
                    {"name": "daily-digest", "persona": "Daily Brief", "role": "digest", "feeds": []},
                ],
            },
            {
                "name": "TECH",
                "channels": [
                    {
                        "name": "tech-general",
                        "persona": "Tech Wire",
                        "feeds": [{"id": "src-fast", "type": "rss", "name": "Fast", "url": "https://example.com/rss"}],
                    },
                ],
            },
            {
                "name": "CONTROL",
                "channels": [
                    {"name": "bot-logs", "persona": "FeedBot Ops", "role": "logs", "feeds": []},
                ],
            },
        ],
    }
    path.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")
    return path


class TestWaveCatchupAndResilience(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="feedhub_resilience_"))
        self.db_path = self.tmp / "test.db"
        self.cfg_path = _write_test_config(self.tmp / "config.yaml")

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_resolve_wave_slot_morning_and_evening_boundaries(self) -> None:
        cases = [
            # (now_local, expected_eligible, expected_hour, expected_key_prefix)
            (datetime(2026, 12, 26, 7, 50, tzinfo=TZ), True, 8, "2026-12-26T08:00"),
            (datetime(2026, 12, 26, 8, 0, tzinfo=TZ), True, 8, "2026-12-26T08:00"),
            (datetime(2026, 12, 26, 12, 15, tzinfo=TZ), True, 8, "2026-12-26T08:00"),
            (datetime(2026, 12, 26, 13, 29, tzinfo=TZ), True, 8, "2026-12-26T08:00"),
            (datetime(2026, 12, 26, 14, 30, tzinfo=TZ), True, 8, "2026-12-26T08:00"),
            (datetime(2026, 12, 26, 17, 0, tzinfo=TZ), True, 8, "2026-12-26T08:00"),
            (datetime(2026, 12, 26, 17, 1, tzinfo=TZ), False, 8, "2026-12-26T08:00"),
            (datetime(2026, 12, 26, 19, 50, tzinfo=TZ), True, 20, "2026-12-26T20:00"),
            (datetime(2026, 12, 26, 20, 0, tzinfo=TZ), True, 20, "2026-12-26T20:00"),
            (datetime(2026, 12, 26, 22, 57, tzinfo=TZ), True, 20, "2026-12-26T20:00"),
            (datetime(2026, 12, 27, 1, 50, tzinfo=TZ), True, 20, "2026-12-26T20:00"),
            (datetime(2026, 12, 27, 5, 1, tzinfo=TZ), False, 20, "2026-12-26T20:00"),
        ]
        for now, exp_eligible, exp_hour, exp_prefix in cases:
            with self.subTest(now=now.isoformat()):
                eligible, slot_key, _, _, slot_hour = resolve_wave_slot([8, 20], "Asia/Manila", now=now)
                self.assertEqual(eligible, exp_eligible)
                self.assertEqual(slot_hour, exp_hour)
                self.assertTrue(slot_key.startswith(exp_prefix), f"got {slot_key}")

    def test_digest_label_preserves_morning_wave_on_afternoon_catchup(self) -> None:
        embed = build_digest_embed([_make_item("src-fast", "1", "Morning Story")], slot_hour=8)
        self.assertIn("Morning Wave", embed["title"])
        eve_embed = build_digest_embed([_make_item("src-fast", "2", "Evening Story")], slot_hour=20)
        self.assertIn("Evening Wave", eve_embed["title"])

    async def test_run_wave_catches_up_missed_8am_and_dedupes_repeat(self) -> None:
        afternoon = datetime(2026, 12, 26, 13, 29, tzinfo=TZ)
        items_by_ch = {"tech-general": [_make_item("src-fast", "m1", "Morning Headline")]}
        posted_payloads: list[dict] = []

        async def fake_post(client, webhook_url, *, username, embeds, content=None, avatar_url=None):
            posted_payloads.append({"url": webhook_url, "username": username, "embeds": embeds})

        with (
            patch("feedhub.runner.fetch_all_channels", new=AsyncMock(return_value=(items_by_ch, []))),
            patch("feedhub.runner.resolve_channel_ids", new=AsyncMock(return_value={"daily-digest": "111", "tech-general": "222"})),
            patch("feedhub.runner.fetch_recent_discord_keys", new=AsyncMock(return_value=(set(), set(), None))),
            patch("feedhub.runner.enrich_batch", new=AsyncMock(side_effect=lambda c, items: items)),
            patch("feedhub.runner.DiscordREST.resolve_webhooks", new=AsyncMock(return_value={"tech-general": "https://wh/tech", "daily-digest": "https://wh/digest"})),
            patch("feedhub.runner.DiscordREST.post_webhook", new=AsyncMock(side_effect=fake_post)),
        ):
            first = await run_wave(
                config_path=self.cfg_path,
                db_path=self.db_path,
                scheduled=True,
                dry_run=False,
                now=afternoon,
            )
            self.assertEqual(first["posted"], 1)
            self.assertIsNone(first.get("skipped_reason"))
            digest_posts = [p for p in posted_payloads if p["url"] == "https://wh/digest"]
            self.assertEqual(len(digest_posts), 1)
            self.assertIn("Morning Wave", digest_posts[0]["embeds"][0]["title"])

            second = await run_wave(
                config_path=self.cfg_path,
                db_path=self.db_path,
                scheduled=True,
                dry_run=False,
                now=afternoon,
            )
            self.assertIn("already_ran_locally", second["skipped_reason"])

        db = FeedDB(self.db_path)
        try:
            self.assertTrue(db.has_completed_slot("2026-12-26T08:00+0800"))
        finally:
            db.close()

    async def test_run_wave_skips_when_discord_already_has_morning_digest(self) -> None:
        afternoon = datetime(2026, 12, 26, 13, 29, tzinfo=TZ)
        gh_digest_ts = datetime(2026, 12, 26, 12, 15, tzinfo=TZ).timestamp()
        fetch_mock = AsyncMock()

        with (
            patch("feedhub.runner.resolve_channel_ids", new=AsyncMock(return_value={"daily-digest": "111"})),
            patch("feedhub.runner.fetch_recent_discord_keys", new=AsyncMock(return_value=(set(), set(), gh_digest_ts))),
            patch("feedhub.runner.fetch_all_channels", new=fetch_mock),
        ):
            res = await run_wave(
                config_path=self.cfg_path,
                db_path=self.db_path,
                scheduled=True,
                dry_run=False,
                now=afternoon,
            )
        self.assertIn("already_posted_in_discord", res["skipped_reason"])
        fetch_mock.assert_not_awaited()

        db = FeedDB(self.db_path)
        try:
            self.assertTrue(db.has_completed_slot("2026-12-26T08:00+0800"))
        finally:
            db.close()

    async def test_single_channel_refresh_does_not_block_scheduled_morning_wave(self) -> None:
        morning = datetime(2026, 12, 26, 8, 5, tzinfo=TZ)
        items_by_ch = {"tech-general": [_make_item("src-fast", "c1", "Channel Story")]}

        with (
            patch("feedhub.runner.fetch_all_channels", new=AsyncMock(return_value=(items_by_ch, []))),
            patch("feedhub.runner.resolve_channel_ids", new=AsyncMock(return_value={"daily-digest": "111", "tech-general": "222"})),
            patch("feedhub.runner.fetch_recent_discord_keys", new=AsyncMock(return_value=(set(), set(), None))),
            patch("feedhub.runner.enrich_batch", new=AsyncMock(side_effect=lambda c, items: items)),
            patch("feedhub.runner.DiscordREST.resolve_webhooks", new=AsyncMock(return_value={"tech-general": "https://wh/tech", "daily-digest": "https://wh/digest"})),
            patch("feedhub.runner.DiscordREST.post_webhook", new=AsyncMock()),
        ):
            manual = await run_wave(
                config_path=self.cfg_path,
                db_path=self.db_path,
                only_channel="tech-general",
                dry_run=False,
                now=morning,
            )
            self.assertEqual(manual["posted"], 1)

            db = FeedDB(self.db_path)
            try:
                self.assertIsNone(db.last_run_at("wave"))
                self.assertIsNotNone(db.last_run_at("wave_channel"))
                self.assertFalse(db.has_completed_slot("2026-12-26T08:00+0800"))
            finally:
                db.close()

            items_by_ch["tech-general"] = [_make_item("src-fast", "c2", "Full Wave Story")]
            scheduled = await run_wave(
                config_path=self.cfg_path,
                db_path=self.db_path,
                scheduled=True,
                dry_run=False,
                now=morning,
            )
            self.assertEqual(scheduled["posted"], 1)
            self.assertIsNone(scheduled.get("skipped_reason"))

    async def test_run_wave_raises_on_total_fetch_outage_without_marking_slot(self) -> None:
        afternoon = datetime(2026, 12, 26, 13, 29, tzinfo=TZ)
        with (
            patch("feedhub.runner.resolve_channel_ids", new=AsyncMock(return_value={})),
            patch("feedhub.runner.fetch_all_channels", new=AsyncMock(return_value=({}, ["[src-fast] ConnectError: [Errno 11001] getaddrinfo failed"]))),
        ):
            with self.assertRaises(TransientNetworkError):
                await run_wave(
                    config_path=self.cfg_path,
                    db_path=self.db_path,
                    scheduled=True,
                    dry_run=False,
                    now=afternoon,
                )

        db = FeedDB(self.db_path)
        try:
            self.assertFalse(db.has_completed_slot("2026-12-26T08:00+0800"))
            self.assertIsNone(db.last_run_at("wave"))
        finally:
            db.close()

    async def test_discord_rest_retries_dns_connect_error_and_succeeds(self) -> None:
        rest = DiscordREST(bot_token="tok", guild_id="123")
        attempts = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            if attempts < 3:
                raise httpx.ConnectError("[Errno 11001] getaddrinfo failed", request=request)
            return httpx.Response(200, json={"ok": True})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            resp = await rest._request_with_retry(
                client,
                "GET",
                "https://discord.com/api/v10/guilds/123/channels",
                base_backoff=0.01,
                max_backoff=0.05,
            )
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(attempts, 3)

    async def test_fetch_feed_retries_transient_errors_and_succeeds(self) -> None:
        calls = 0

        async def flaky_fetcher(client, feed, ch, cat):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise httpx.ConnectError("[Errno 11001] getaddrinfo failed")
            if calls == 2:
                raise httpx.ReadTimeout("timed out")
            return [_make_item("flaky", "1", "Recovered")], None

        orig = FETCHERS.get("mock_flaky")
        FETCHERS["mock_flaky"] = lambda c, f, ch, cat: _unwrap_items(flaky_fetcher, c, f, ch, cat)
        try:
            async with httpx.AsyncClient() as client:
                items, err = await fetch_feed(
                    client,
                    {"id": "flaky", "type": "mock_flaky"},
                    "tech-general",
                    "TECH",
                    timeout_sec=2.0,
                    max_retries=2,
                    base_backoff=0.01,
                    max_backoff=0.05,
                )
        finally:
            if orig is None:
                FETCHERS.pop("mock_flaky", None)
            else:
                FETCHERS["mock_flaky"] = orig

        self.assertIsNone(err)
        self.assertEqual(len(items), 1)
        self.assertEqual(calls, 3)

    async def test_bot_retries_dns_error_and_recovers_on_resumed(self) -> None:
        bot = FeedHubBot(guild_id=123456, with_scheduler=True)
        bot.store = ConfigStore(self.cfg_path)
        fixed_now = datetime(2026, 12, 26, 13, 29, tzinfo=TZ)

        def _fake_db() -> FeedDB:
            return FeedDB(self.db_path)

        # Case 1: transient failure on attempt 1, success on attempt 2
        run_wave_mock = AsyncMock(
            side_effect=[
                httpx.ConnectError("[Errno 11001] getaddrinfo failed"),
                {"duration_sec": 1.2, "fetched": 10, "posted": 2, "skipped_dupes": 1, "errors": []},
            ]
        )
        with (
            patch("feedhub.bot.FeedDB", side_effect=_fake_db),
            patch(
                "feedhub.bot.resolve_wave_slot",
                return_value=resolve_wave_slot([8, 20], "Asia/Manila", now=fixed_now),
            ),
            patch("feedhub.bot.run_wave", new=run_wave_mock),
        ):
            await bot._run_scheduled_wave(trigger="cron", max_attempts=3, retry_delays=(0.01, 0.01))
        self.assertEqual(run_wave_mock.await_count, 2)
        self.assertIsNone(bot._pending_recovery_slot)

        # Case 2: all attempts fail -> sets _pending_recovery_slot; subsequent on_resumed recovers
        always_fail = AsyncMock(side_effect=httpx.ConnectError("[Errno 11001] getaddrinfo failed"))
        with (
            patch("feedhub.bot.FeedDB", side_effect=_fake_db),
            patch(
                "feedhub.bot.resolve_wave_slot",
                return_value=resolve_wave_slot([8, 20], "Asia/Manila", now=fixed_now),
            ),
            patch("feedhub.bot.run_wave", new=always_fail),
        ):
            await bot._run_scheduled_wave(trigger="cron", max_attempts=2, retry_delays=(0.01,))
        self.assertEqual(bot._pending_recovery_slot, "2026-12-26T08:00+0800")

        recover_mock = AsyncMock(
            return_value={"duration_sec": 1.0, "fetched": 5, "posted": 1, "skipped_dupes": 0, "errors": []}
        )
        with (
            patch("feedhub.bot.FeedDB", side_effect=_fake_db),
            patch(
                "feedhub.bot.resolve_wave_slot",
                return_value=resolve_wave_slot([8, 20], "Asia/Manila", now=fixed_now),
            ),
            patch("feedhub.bot.run_wave", new=recover_mock),
        ):
            bot._last_catchup_check_mono = 0.0
            await bot.on_resumed()
            await asyncio.sleep(0.05)
        self.assertEqual(recover_mock.await_count, 1)
        self.assertIsNone(bot._pending_recovery_slot)

        # Case 3: once slot is completed locally, on_resumed skips with zero network calls
        db = FeedDB(self.db_path)
        try:
            db.mark_wave_slot("2026-12-26T08:00+0800", "2026-12-26 08:00 PST", source="scheduled", posted=1)
        finally:
            db.close()

        noop_mock = AsyncMock()
        with (
            patch("feedhub.bot.FeedDB", side_effect=_fake_db),
            patch(
                "feedhub.bot.resolve_wave_slot",
                return_value=resolve_wave_slot([8, 20], "Asia/Manila", now=fixed_now),
            ),
            patch("feedhub.bot.run_wave", new=noop_mock),
        ):
            bot._last_catchup_check_mono = 0.0
            await bot.on_resumed()
            await asyncio.sleep(0.05)
        noop_mock.assert_not_awaited()

    async def test_slow_source_timeout_is_isolated(self) -> None:
        async def slow_fn(client, feed, ch, cat):
            await asyncio.sleep(5.0)
            return [_make_item("slow", "1", "Too Late")]

        async def fast_fn(client, feed, ch, cat):
            return [_make_item("fast", "1", "Fast Story")]

        FETCHERS["mock_slow"] = slow_fn
        FETCHERS["mock_fast"] = fast_fn
        try:
            async with httpx.AsyncClient() as client:
                t0 = time.monotonic()
                items, err = await fetch_feed(
                    client,
                    {"id": "slow-src", "type": "mock_slow"},
                    "tech-general",
                    "TECH",
                    timeout_sec=0.15,
                    max_retries=1,
                )
                elapsed = time.monotonic() - t0
            self.assertEqual(items, [])
            self.assertIn("TimeoutError", err or "")
            self.assertLess(elapsed, 1.0)

            cfg = {
                "settings": {"max_concurrent_feeds": 2, "source_timeout_sec": 0.15},
                "categories": [
                    {
                        "name": "TECH",
                        "channels": [
                            {
                                "name": "tech-general",
                                "feeds": [
                                    {"id": "slow-src", "type": "mock_slow"},
                                    {"id": "fast-src", "type": "mock_fast"},
                                ],
                            }
                        ],
                    }
                ],
            }
            t1 = time.monotonic()
            by_channel, errors = await fetch_all_channels(cfg)
            elapsed_all = time.monotonic() - t1
            self.assertLess(elapsed_all, 1.0)
            self.assertEqual(len(by_channel["tech-general"]), 1)
            self.assertEqual(by_channel["tech-general"][0].title, "Fast Story")
            self.assertEqual(len(errors), 1)
            self.assertIn("slow-src", errors[0])
        finally:
            FETCHERS.pop("mock_slow", None)
            FETCHERS.pop("mock_fast", None)


async def _unwrap_items(fn, c, f, ch, cat):
    items, _ = await fn(c, f, ch, cat)
    return items


if __name__ == "__main__":
    unittest.main()
