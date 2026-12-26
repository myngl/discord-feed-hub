"""Interactive Discord bot for dynamic /add-game, /add-topic, /add-feed, /refresh-now & 🔖 bookmarks."""

from __future__ import annotations

import argparse
import asyncio
import logging
from logging.handlers import RotatingFileHandler
import os
import shutil
import subprocess
import time
from pathlib import Path

import discord
import httpx
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger
from discord import app_commands
from dotenv import load_dotenv

from feedhub.config_store import ConfigStore, slugify_channel
from feedhub.db import FeedDB
from feedhub.discord_api import DiscordREST
from feedhub.runner import (
    PROJECT_ROOT,
    STATE_DIR,
    TransientNetworkError,
    resolve_wave_slot,
    run_hot_radar,
    run_wave,
)

BOOKMARK_EMOJI = "🔖"


def maybe_git_sync(commit_msg: str) -> str:
    """If AUTO_GIT_SYNC=true and repo has a remote, push config.yaml so GitHub Actions picks up changes."""
    if os.getenv("AUTO_GIT_SYNC", "false").lower() != "true":
        return ""
    git_exe = shutil.which("git") or os.getenv("GIT_EXE") or "git"
    try:
        subprocess.run([git_exe, "add", "config.yaml"], cwd=PROJECT_ROOT, check=True, capture_output=True)
        subprocess.run([git_exe, "commit", "-m", commit_msg], cwd=PROJECT_ROOT, check=True, capture_output=True)
        subprocess.run([git_exe, "push"], cwd=PROJECT_ROOT, check=True, capture_output=True)
        return " · Synced to GitHub"
    except Exception:
        return " · (Local saved; git push skipped)"


class FeedHubBot(discord.Client):
    def __init__(self, guild_id: int, with_scheduler: bool = False) -> None:
        intents = discord.Intents.default()
        intents.guilds = True
        intents.reactions = True
        super().__init__(intents=intents)
        self.guild_id = guild_id
        self.guild_obj = discord.Object(id=guild_id)
        self.tree = app_commands.CommandTree(self)
        self.store = ConfigStore()
        self.rest = DiscordREST()
        self.with_scheduler = with_scheduler
        self.scheduler: AsyncIOScheduler | None = None
        self._wave_lock = asyncio.Lock()
        self._hot_lock = asyncio.Lock()
        self._did_startup_catchup = False
        self._last_catchup_check_mono: float = 0.0
        self._pending_recovery_slot: str | None = None

    def _is_current_slot_pending_locally(self) -> tuple[bool, str, str]:
        cfg = self.store.load()
        settings = cfg.get("settings", {})
        tz_name = settings.get("timezone", "Asia/Manila")
        wave_hours = [int(h) for h in settings.get("wave_hours", [8, 20])]
        early_minutes = int(settings.get("wave_early_minutes", 10))
        catchup_minutes = int(settings.get("wave_catchup_minutes", 540))
        eligible, slot_key, slot_label, slot_ts, _ = resolve_wave_slot(
            wave_hours,
            tz_name=tz_name,
            early_minutes=early_minutes,
            late_minutes=catchup_minutes,
        )
        if not eligible:
            return False, slot_key, f"outside_wave_window (last slot {slot_label})"

        db = FeedDB()
        try:
            if db.has_completed_slot(slot_key):
                return False, slot_key, f"already_ran_locally ({slot_label})"
            last_local = db.last_run_at("wave")
            if last_local is not None and last_local >= slot_ts - 15 * 60:
                return False, slot_key, f"already_ran_locally ({slot_label})"
        finally:
            db.close()
        return True, slot_key, slot_label

    async def _run_scheduled_wave(
        self,
        trigger: str = "cron",
        *,
        max_attempts: int = 4,
        retry_delays: tuple[float, ...] = (15.0, 45.0, 120.0),
        quiet_skip: bool = False,
    ) -> None:
        logger = logging.getLogger("feedhub.bot")
        pending, slot_key, reason = self._is_current_slot_pending_locally()
        if not pending:
            if not quiet_skip:
                logger.info("Scheduled wave (%s) skipped: %s", trigger, reason)
            return
        if self._wave_lock.locked():
            if not quiet_skip:
                logger.info("Scheduled wave (%s) skipped: wave already running.", trigger)
            return
        async with self._wave_lock:
            pending, slot_key, reason = self._is_current_slot_pending_locally()
            if not pending:
                if not quiet_skip:
                    logger.info("Scheduled wave (%s) skipped: %s", trigger, reason)
                return
            for attempt in range(1, max_attempts + 1):
                try:
                    res = await run_wave(scheduled=True, dry_run=False)
                    self._pending_recovery_slot = None
                    skip_reason = res.get("skipped_reason")
                    if skip_reason:
                        if not quiet_skip or (
                            not skip_reason.startswith("outside_wave_window")
                            and not skip_reason.startswith("already_ran_locally")
                        ):
                            logger.info("Scheduled wave (%s) skipped: %s", trigger, skip_reason)
                    else:
                        logger.info(
                            "Scheduled wave (%s) done in %.1fs: fetched=%d posted=%d dupes=%d errors=%d",
                            trigger,
                            res["duration_sec"],
                            res["fetched"],
                            res["posted"],
                            res["skipped_dupes"],
                            len(res["errors"]),
                        )
                    return
                except (httpx.TransportError, OSError, TransientNetworkError) as exc:
                    self._pending_recovery_slot = slot_key
                    if attempt < max_attempts:
                        delay = retry_delays[min(attempt - 1, len(retry_delays) - 1)]
                        logger.warning(
                            "Scheduled wave (%s) transient network error (attempt %d/%d): %s; retrying in %.0fs",
                            trigger,
                            attempt,
                            max_attempts,
                            exc,
                            delay,
                        )
                        await asyncio.sleep(delay)
                    else:
                        logger.error(
                            "Scheduled wave (%s) failed after %d attempts (%s); pending recovery for slot %s on reconnect/watchdog.",
                            trigger,
                            max_attempts,
                            exc,
                            slot_key,
                        )
                        return
                except Exception as exc:
                    logger.exception("Scheduled wave (%s) failed: %s", trigger, exc)
                    return

    def _schedule_catchup(self, trigger: str) -> None:
        if not self.with_scheduler:
            return
        now_mono = time.monotonic()
        if trigger != "startup_catchup" and now_mono - self._last_catchup_check_mono < 45.0:
            return
        self._last_catchup_check_mono = now_mono
        asyncio.create_task(
            self._run_scheduled_wave(
                trigger=trigger,
                max_attempts=3,
                retry_delays=(15.0, 45.0),
                quiet_skip=(trigger != "startup_catchup"),
            )
        )

    async def _run_hot_radar_safe(self) -> None:
        logger = logging.getLogger("feedhub.bot")
        if self._hot_lock.locked():
            return
        async with self._hot_lock:
            try:
                await run_hot_radar(dry_run=False)
            except (httpx.TransportError, OSError) as exc:
                logger.warning("Hot Radar skipped due to transient network error: %s", exc)
            except Exception as exc:
                logger.exception("Hot Radar failed: %s", exc)

    async def setup_hook(self) -> None:
        self._register_commands()
        self.tree.copy_global_to(guild=self.guild_obj)
        await self.tree.sync(guild=self.guild_obj)

        if self.with_scheduler:
            cfg = self.store.load()
            settings = cfg.get("settings", {})
            tz = settings.get("timezone", "Asia/Manila")
            hours = settings.get("wave_hours", [8, 20])
            catchup_minutes = int(settings.get("wave_catchup_minutes", 540))
            hour_str = ",".join(str(int(h)) for h in hours)
            self.scheduler = AsyncIOScheduler(timezone=tz)
            self.scheduler.add_job(
                self._run_scheduled_wave,
                CronTrigger(hour=hour_str, minute=0, timezone=tz),
                kwargs={"trigger": "cron"},
                misfire_grace_time=max(2700, catchup_minutes * 60),
                coalesce=True,
                max_instances=1,
            )
            self.scheduler.add_job(
                self._run_scheduled_wave,
                IntervalTrigger(minutes=10),
                kwargs={
                    "trigger": "watchdog",
                    "max_attempts": 2,
                    "retry_delays": (20.0,),
                    "quiet_skip": True,
                },
                misfire_grace_time=300,
                coalesce=True,
                max_instances=1,
            )
            self.scheduler.add_job(
                self._run_hot_radar_safe,
                CronTrigger(hour="7-23", minute="15,45", timezone=tz),
                misfire_grace_time=600,
                coalesce=True,
                max_instances=1,
            )
            self.scheduler.add_job(
                self._run_hot_radar_safe,
                CronTrigger(hour="0-6", minute=15, timezone=tz),
                misfire_grace_time=600,
                coalesce=True,
                max_instances=1,
            )
            self.scheduler.start()

    async def on_ready(self) -> None:
        mode = "bot + local scheduler" if self.with_scheduler else "hybrid slash-command bot"
        msg = f"FeedHubBot online as {self.user} ({mode})"
        logging.getLogger("feedhub.bot").info(msg)
        print(msg)
        if self.with_scheduler:
            trig = "startup_catchup" if not self._did_startup_catchup else "reconnect_catchup"
            self._did_startup_catchup = True
            self._schedule_catchup(trig)

    async def on_resumed(self) -> None:
        logging.getLogger("feedhub.bot").info("FeedHubBot gateway session resumed.")
        if self.with_scheduler:
            self._schedule_catchup("resumed_catchup")

    async def on_disconnect(self) -> None:
        logging.getLogger("feedhub.bot").warning("FeedHubBot disconnected from Discord gateway.")

    async def on_raw_reaction_add(self, payload: discord.RawReactionActionEvent) -> None:
        """React with 🔖 on any message in the server to archive it into #saved-bookmarks."""
        if payload.guild_id != self.guild_id or str(payload.emoji) != BOOKMARK_EMOJI:
            return
        if self.user and payload.user_id == self.user.id:
            return

        guild = self.get_guild(self.guild_id)
        if not guild:
            return

        src_channel = guild.get_channel(payload.channel_id)
        if not isinstance(src_channel, discord.TextChannel):
            return

        bm_cfg = self.store.find_role_channel("bookmarks")
        bm_name = slugify_channel(bm_cfg["name"]) if bm_cfg else "saved-bookmarks"
        if src_channel.name == bm_name:
            return

        bm_channel = discord.utils.get(guild.text_channels, name=bm_name)
        if not bm_channel:
            return

        try:
            msg = await src_channel.fetch_message(payload.message_id)
        except Exception:
            return

        embed_title = f"Saved from #{src_channel.name}"
        embed_url = msg.jump_url
        embed_desc = msg.content[:350] if msg.content else ""
        embed_img = ""

        if msg.embeds:
            first = msg.embeds[0]
            if first.title:
                embed_title = first.title[:250]
            if first.url:
                embed_url = first.url
            if first.description:
                embed_desc = first.description[:350]
            if first.image and first.image.url:
                embed_img = first.image.url
            elif first.thumbnail and first.thumbnail.url:
                embed_img = first.thumbnail.url

        saved = discord.Embed(
            title=embed_title,
            url=embed_url,
            description=f"{embed_desc}\n\n[Jump to original message in #{src_channel.name}]({msg.jump_url})".strip(),
            color=0xF59E0B,
        )
        if embed_img:
            saved.set_image(url=embed_img)
        saved.set_footer(text=f"Bookmarked via 🔖 · #{src_channel.name}")
        await bm_channel.send(embed=saved)

    def _register_commands(self) -> None:
        @self.tree.command(name="add-game", description="Add a new game channel under GAMES and start tracking it.")
        @app_commands.describe(
            name="Display name of the game (e.g. Wuthering Waves, Honkai Star Rail)",
            subreddit="Optional subreddit without r/ (e.g. WutheringWaves)",
            rss_url="Optional official news RSS URL",
            min_score="Minimum Reddit upvotes (default 350)",
        )
        async def add_game_cmd(
            interaction: discord.Interaction,
            name: str,
            subreddit: str | None = None,
            rss_url: str | None = None,
            min_score: int = 350,
        ) -> None:
            await interaction.response.defer(thinking=True)
            try:
                added = self.store.add_game(name, subreddit=subreddit, rss_url=rss_url, min_score=min_score)
                await self.rest.provision_from_config(self.store.load(), STATE_DIR, dry_run=False)
                sync_note = maybe_git_sync(f"Add game channel: {name}")
                ch = added["channel"]
                feeds_str = ", ".join(f["name"] for f in ch["feeds"])
                embed = discord.Embed(
                    title=f"✅ Added Game: {name}",
                    description=(
                        f"Created **#{ch['name']}** under **{added['category']}**.\n"
                        f"**Feeds:** {feeds_str}\n"
                        f"Enrolled in 8 AM/8 PM waves + Hot Radar{sync_note}."
                    ),
                    color=0x22C55E,
                )
                await interaction.followup.send(embed=embed)
            except Exception as exc:
                await interaction.followup.send(f"❌ Could not add game: {exc}")

        @self.tree.command(name="add-topic", description="Create a new topic channel (or category) with a feed.")
        @app_commands.describe(
            category="Category name (existing or new, e.g. 🏎️ MOTORSPORT)",
            channel="Channel name (e.g. formula-1)",
            feed_type="Source type: rss, reddit, or hackernews",
            source="RSS URL or subreddit name",
            topic="Short channel description",
        )
        @app_commands.choices(
            feed_type=[
                app_commands.Choice(name="RSS / Atom URL", value="rss"),
                app_commands.Choice(name="Reddit Subreddit", value="reddit"),
                app_commands.Choice(name="Bluesky Handle (e.g. wario64.bsky.social)", value="bluesky"),
                app_commands.Choice(name="YouTube Channel ID (UC...)", value="youtube"),
                app_commands.Choice(name="Lemmy (community@instance)", value="lemmy"),
                app_commands.Choice(name="Hacker News", value="hackernews"),
            ]
        )
        async def add_topic_cmd(
            interaction: discord.Interaction,
            category: str,
            channel: str,
            feed_type: app_commands.Choice[str],
            source: str,
            topic: str = "",
        ) -> None:
            await interaction.response.defer(thinking=True)
            try:
                added = self.store.add_topic(category, channel, feed_type.value, source, topic=topic)
                await self.rest.provision_from_config(self.store.load(), STATE_DIR, dry_run=False)
                sync_note = maybe_git_sync(f"Add topic channel: {channel}")
                ch = added["channel"]
                await interaction.followup.send(
                    f"✅ Created **#{ch['name']}** under **{added['category']}** with `{feed_type.value}` source `{source}`{sync_note}."
                )
            except Exception as exc:
                await interaction.followup.send(f"❌ Could not add topic: {exc}")

        @self.tree.command(name="add-feed", description="Attach an extra RSS or Reddit source to an existing channel.")
        @app_commands.describe(
            channel="Existing channel name (e.g. tech-general, zzz)",
            feed_type="Source type",
            source="RSS URL or subreddit name",
            min_score="Minimum upvotes for Reddit/HN (default 200)",
        )
        @app_commands.choices(
            feed_type=[
                app_commands.Choice(name="RSS / Atom URL", value="rss"),
                app_commands.Choice(name="Reddit Subreddit", value="reddit"),
                app_commands.Choice(name="Bluesky Handle", value="bluesky"),
                app_commands.Choice(name="YouTube Channel ID", value="youtube"),
                app_commands.Choice(name="Lemmy (community@instance)", value="lemmy"),
            ]
        )
        async def add_feed_cmd(
            interaction: discord.Interaction,
            channel: str,
            feed_type: app_commands.Choice[str],
            source: str,
            min_score: int = 200,
        ) -> None:
            await interaction.response.defer(thinking=True)
            try:
                res = self.store.add_feed_to_channel(channel, feed_type.value, source, min_score=min_score)
                sync_note = maybe_git_sync(f"Add feed to #{res['channel']}")
                await interaction.followup.send(
                    f"✅ Attached **{res['feed']['name']}** (`{feed_type.value}`) to **#{res['channel']}**{sync_note}."
                )
            except Exception as exc:
                await interaction.followup.send(f"❌ {exc}")

        @self.tree.command(name="remove-channel", description="Stop tracking a game/topic channel and optionally delete it.")
        @app_commands.describe(channel="Channel name to remove", delete_from_discord="Also delete channel in Discord")
        async def remove_channel_cmd(
            interaction: discord.Interaction,
            channel: str,
            delete_from_discord: bool = False,
        ) -> None:
            await interaction.response.defer(thinking=True)
            try:
                removed = self.store.remove_channel(channel)
                ch_slug = slugify_channel(removed["channel"]["name"])
                deleted_note = ""
                if delete_from_discord and interaction.guild:
                    dc_ch = discord.utils.get(interaction.guild.text_channels, name=ch_slug)
                    if dc_ch:
                        await dc_ch.delete(reason="Removed via /remove-channel")
                        deleted_note = " and deleted from Discord"
                sync_note = maybe_git_sync(f"Remove channel #{ch_slug}")
                await interaction.followup.send(f"🗑️ Removed **#{ch_slug}** from config{deleted_note}{sync_note}.")
            except Exception as exc:
                await interaction.followup.send(f"❌ {exc}")

        @self.tree.command(name="refresh-now", description="Trigger an immediate feed wave (all channels or one channel).")
        @app_commands.describe(channel="Optional single channel name (leave blank for full wave)")
        async def refresh_now_cmd(interaction: discord.Interaction, channel: str | None = None) -> None:
            await interaction.response.defer(thinking=True)
            res = await run_wave(only_channel=channel, dry_run=False)
            await interaction.followup.send(
                f"✅ Refresh complete in **{res['duration_sec']}s** — "
                f"posted **{res['posted']}** new items ({res['skipped_dupes']} dupes skipped, {len(res['errors'])} errors)."
            )

        @self.tree.command(name="hot-check", description="Run the Hot Radar velocity scan right now.")
        async def hot_check_cmd(interaction: discord.Interaction) -> None:
            await interaction.response.defer(thinking=True)
            res = await run_hot_radar(dry_run=False)
            await interaction.followup.send(
                f"🔥 Hot Radar scanned **{res['scanned']}** items in **{res['duration_sec']}s** — "
                f"promoted **{res['promoted']}** spikes to `#hot-now`."
            )

        @self.tree.command(name="list-feeds", description="Show all configured categories, channels, and feed counts.")
        async def list_feeds_cmd(interaction: discord.Interaction) -> None:
            cfg = self.store.load()
            lines: list[str] = []
            for cat in cfg.get("categories", []):
                ch_parts = [f"`#{c['name']}` ({len(c.get('feeds', []))})" for c in cat.get("channels", [])]
                lines.append(f"**{cat['name']}**\n" + " · ".join(ch_parts))
            embed = discord.Embed(title="Configured Hub Channels & Feeds", description="\n\n".join(lines)[:4000], color=0x3B82F6)
            await interaction.response.send_message(embed=embed)

        @self.tree.command(name="status", description="Show FeedHub database stats and last run health.")
        async def status_cmd(interaction: discord.Interaction) -> None:
            db = FeedDB()
            st = db.stats()
            db.close()
            last = st["last_run"]
            last_str = (
                f"`{last['mode']}` · {last['duration_sec']:.1f}s · posted {last['posted']} · hot {last['hot_promoted']} · errors {last['errors']}"
                if last
                else "No runs recorded yet"
            )
            embed = discord.Embed(
                title="FeedHub Status",
                color=0x10B981,
                description=(
                    f"**Seen items cached:** {st['seen_items']:,}\n"
                    f"**Hot alerts fired:** {st['hot_alerts']:,}\n"
                    f"**Velocity baselines learned:** {st['tracked_sources']}\n"
                    f"**Last run:** {last_str}"
                ),
            )
            await interaction.response.send_message(embed=embed)


def _setup_file_logging() -> logging.Logger:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    log_path = STATE_DIR / "bot.log"
    logger = logging.getLogger("feedhub.bot")
    logger.setLevel(logging.INFO)
    if not logger.handlers:
        handler = RotatingFileHandler(log_path, maxBytes=512_000, backupCount=2, encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
        logger.addHandler(handler)
    return logger


def main() -> int:
    load_dotenv(PROJECT_ROOT / ".env")
    logger = _setup_file_logging()
    parser = argparse.ArgumentParser(description="Run Discord Feed Hub interactive bot")
    parser.add_argument(
        "--with-scheduler",
        action="store_true",
        help="Also run 8AM/8PM waves and Hot Radar inside this process (for local-only or VPS mode)",
    )
    args = parser.parse_args()

    token = os.getenv("DISCORD_BOT_TOKEN", "").strip()
    guild_id_str = os.getenv("DISCORD_GUILD_ID", "").strip()
    if not token or not guild_id_str.isdigit():
        msg = "ERROR: DISCORD_BOT_TOKEN and numeric DISCORD_GUILD_ID must be set in .env"
        logger.error(msg)
        print(msg)
        return 1

    backoff = 10
    while True:
        run_started = time.monotonic()
        try:
            logger.info("Starting FeedHubBot (with_scheduler=%s)", args.with_scheduler)
            bot = FeedHubBot(guild_id=int(guild_id_str), with_scheduler=args.with_scheduler)
            bot.run(token, log_handler=None)
            logger.info("FeedHubBot exited cleanly.")
            return 0
        except discord.LoginFailure as exc:
            logger.exception("Invalid Discord bot token: %s", exc)
            return 1
        except KeyboardInterrupt:
            logger.info("FeedHubBot stopped by user.")
            return 0
        except Exception as exc:
            if time.monotonic() - run_started > 120:
                backoff = 10
            logger.exception("FeedHubBot crashed (%s); retrying in %ss", exc, backoff)
            time.sleep(backoff)
            backoff = min(backoff * 2, 60)


if __name__ == "__main__":
    raise SystemExit(main())
