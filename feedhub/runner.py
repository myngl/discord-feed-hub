"""Main CLI runner for scheduled waves (8AM/8PM), 30m Hot Radar, and server provisioning."""

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timedelta
import time
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import httpx
from dotenv import load_dotenv

from feedhub.config_store import ConfigStore, slugify_channel
from feedhub.db import FeedDB, canonicalize_url, normalize_title_hash
from feedhub.discord_api import API_BASE, DiscordREST
from feedhub.enricher import enrich_batch
from feedhub.fetchers import USER_AGENT, fetch_feed
from feedhub.formatter import (
    avatar_for_persona,
    build_digest_embed,
    build_hot_alert_embed,
    build_item_embed,
)
from feedhub.hot_engine import evaluate_hot_candidates
from feedhub.models import FeedItem
from feedhub.sky_calendar import sync_sky_calendar_thread


async def fetch_recent_discord_keys(
    client: httpx.AsyncClient,
    rest: DiscordREST,
    channel_id: str,
    limit: int = 25,
) -> tuple[set[str], set[str], float | None]:
    """Read recent embed URLs, title hashes, and newest timestamp from a Discord channel for cross-runner dedupe."""
    urls: set[str] = set()
    title_hashes: set[str] = set()
    newest_ts: float | None = None
    if not rest.bot_token or not channel_id:
        return urls, title_hashes, newest_ts
    try:
        resp = await rest._request_with_retry(
            client,
            "GET",
            f"{API_BASE}/channels/{channel_id}/messages?limit={limit}",
            headers=rest._auth_headers(),
        )
        msgs = resp.json()
        for m in msgs:
            ts_str = m.get("timestamp")
            if ts_str and newest_ts is None:
                try:
                    from datetime import datetime
                    newest_ts = datetime.fromisoformat(ts_str.replace("Z", "+00:00")).timestamp()
                except Exception:
                    pass
            for emb in m.get("embeds", []):
                if emb.get("url"):
                    urls.add(canonicalize_url(emb["url"]))
                if emb.get("title"):
                    raw_t = emb["title"]
                    if "] " in raw_t[:30]:
                        raw_t = raw_t.split("] ", 1)[1]
                    title_hashes.add(normalize_title_hash(raw_t))
    except Exception:
        pass
    return urls, title_hashes, newest_ts


async def resolve_channel_ids(
    client: httpx.AsyncClient,
    rest: DiscordREST,
) -> dict[str, str]:
    if not rest.bot_token or not rest.guild_id:
        return {}
    try:
        resp = await rest._request_with_retry(
            client,
            "GET",
            f"{API_BASE}/guilds/{rest.guild_id}/channels",
            headers=rest._auth_headers(),
        )
        return {
            c["name"].strip().lower(): c["id"]
            for c in resp.json()
            if c.get("type") == 0
        }
    except Exception:
        return {}


def select_diverse_fresh(
    items: list[FeedItem],
    db: FeedDB,
    cap: int,
    extra_urls: set[str] | None = None,
    extra_title_hashes: set[str] | None = None,
) -> tuple[list[FeedItem], int]:
    """Round-robin across feeds in a channel so high-score APIs don't starve RSS feeds."""
    by_feed: dict[str, list[FeedItem]] = {}
    dupes = 0
    seen_urls = extra_urls or set()
    seen_hashes = extra_title_hashes or set()
    for it in items:
        if (
            db.is_seen(it.feed_id, it.item_id, it.url, it.title)
            or canonicalize_url(it.url) in seen_urls
            or normalize_title_hash(it.title) in seen_hashes
        ):
            dupes += 1
            continue
        by_feed.setdefault(it.feed_id, []).append(it)

    for bucket in by_feed.values():
        bucket.sort(key=lambda x: (x.interactions, x.published_at.timestamp()), reverse=True)

    # Order feeds by their top item's engagement/recency, then interleave round-robin
    feed_order = sorted(
        by_feed.keys(),
        key=lambda fid: (by_feed[fid][0].interactions, by_feed[fid][0].published_at.timestamp()),
        reverse=True,
    )
    selected: list[FeedItem] = []
    idx = 0
    while len(selected) < cap and feed_order:
        progressed = False
        for fid in list(feed_order):
            bucket = by_feed[fid]
            if idx < len(bucket):
                selected.append(bucket[idx])
                progressed = True
                if len(selected) >= cap:
                    break
        if not progressed:
            break
        idx += 1
    return selected, dupes

PROJECT_ROOT = Path(__file__).resolve().parent.parent
STATE_DIR = PROJECT_ROOT / "state"


def check_wave_window(
    wave_hours: list[int],
    tz_name: str = "Asia/Manila",
    now: datetime | None = None,
    early_minutes: int = 5,
    late_minutes: int = 45,
) -> tuple[bool, str, float]:
    """Return (in_window, slot_label, slot_start_ts) for the nearest scheduled wave hour."""
    tz = ZoneInfo(tz_name)
    current = now.astimezone(tz) if now else datetime.now(tz)
    hours = sorted({int(h) % 24 for h in (wave_hours or [8, 20])})

    best_slot: datetime | None = None
    best_delta = float("inf")
    for day_offset in (-1, 0, 1):
        base_day = (current + timedelta(days=day_offset)).date()
        for h in hours:
            slot = datetime(base_day.year, base_day.month, base_day.day, h, 0, tzinfo=tz)
            delta = (current - slot).total_seconds()
            if -early_minutes * 60 <= delta <= late_minutes * 60:
                return True, slot.strftime("%Y-%m-%d %H:%M %Z"), slot.timestamp()
            if abs(delta) < abs(best_delta):
                best_delta = delta
                best_slot = slot

    label = best_slot.strftime("%Y-%m-%d %H:%M %Z") if best_slot else current.strftime("%Y-%m-%d %H:%M %Z")
    ts = best_slot.timestamp() if best_slot else current.timestamp()
    return False, label, ts


async def fetch_all_channels(
    config: dict[str, Any],
    only_channel: str | None = None,
) -> tuple[dict[str, list[FeedItem]], list[str]]:
    store = ConfigStore()
    tasks: list[tuple[str, dict, asyncio.Task]] = []
    target_slug = slugify_channel(only_channel) if only_channel else None

    async with httpx.AsyncClient(
        timeout=18.0,
        headers={"User-Agent": USER_AGENT},
        follow_redirects=True,
    ) as client:
        for cat_name, ch in store.iter_channels(config):
            ch_name = slugify_channel(ch["name"])
            if target_slug and ch_name != target_slug:
                continue
            for feed in ch.get("feeds", []):
                tasks.append(
                    (
                        ch_name,
                        feed,
                        asyncio.create_task(fetch_feed(client, feed, ch_name, cat_name)),
                    )
                )

        by_channel: dict[str, list[FeedItem]] = {}
        errors: list[str] = []
        for ch_name, _, task in tasks:
            items, err = await task
            if err:
                errors.append(err)
            if items:
                by_channel.setdefault(ch_name, []).extend(items)

    return by_channel, errors


async def run_wave(
    *,
    config_path: Path | None = None,
    db_path: Path | None = None,
    only_channel: str | None = None,
    dry_run: bool = False,
    scheduled: bool = False,
) -> dict[str, Any]:
    t0 = time.perf_counter()
    store = ConfigStore(config_path)
    config = store.load()
    db = FeedDB(db_path)
    rest = DiscordREST()

    settings = config.get("settings", {})
    default_cap = int(settings.get("default_max_posts_per_wave", 4))
    tz_name = settings.get("timezone", "Asia/Manila")
    wave_hours = [int(h) for h in settings.get("wave_hours", [8, 20])]
    window_minutes = int(settings.get("wave_window_minutes", 45))

    if scheduled and not only_channel:
        in_window, slot_label, slot_ts = check_wave_window(
            wave_hours, tz_name=tz_name, early_minutes=5, late_minutes=window_minutes
        )
        if not in_window:
            db.close()
            return {
                "mode": "wave",
                "dry_run": dry_run,
                "duration_sec": round(time.perf_counter() - t0, 2),
                "fetched": 0,
                "posted": 0,
                "skipped_dupes": 0,
                "skipped_reason": f"outside_wave_window (nearest slot {slot_label})",
                "errors": [],
                "preview": [],
            }

        slot_cutoff = slot_ts - 15 * 60
        last_local = db.last_run_at("wave")
        if not dry_run and last_local and last_local >= slot_cutoff:
            db.close()
            return {
                "mode": "wave",
                "dry_run": dry_run,
                "duration_sec": round(time.perf_counter() - t0, 2),
                "fetched": 0,
                "posted": 0,
                "skipped_dupes": 0,
                "skipped_reason": f"already_ran_locally ({slot_label})",
                "errors": [],
                "preview": [],
            }

        if not dry_run:
            digest_ch = store.find_role_channel("digest", config)
            if digest_ch:
                d_name = slugify_channel(digest_ch["name"])
                async with httpx.AsyncClient(timeout=15.0) as check_client:
                    ch_ids = await resolve_channel_ids(check_client, rest)
                    if ch_ids.get(d_name):
                        _, _, newest_d_ts = await fetch_recent_discord_keys(
                            check_client, rest, ch_ids[d_name], limit=3
                        )
                        if newest_d_ts and newest_d_ts >= slot_cutoff:
                            db.close()
                            return {
                                "mode": "wave",
                                "dry_run": dry_run,
                                "duration_sec": round(time.perf_counter() - t0, 2),
                                "fetched": 0,
                                "posted": 0,
                                "skipped_dupes": 0,
                                "skipped_reason": f"already_posted_in_discord ({slot_label})",
                                "errors": [],
                                "preview": [],
                            }

    by_channel, errors = await fetch_all_channels(config, only_channel=only_channel)
    total_fetched = sum(len(v) for v in by_channel.values())
    total_posted = 0
    total_dupes = 0
    digest_highlights: list[FeedItem] = []
    preview_lines: list[str] = []

    async with httpx.AsyncClient(timeout=20.0) as client:
        webhooks = {} if dry_run else await rest.resolve_webhooks(client, STATE_DIR)
        channel_ids = {} if dry_run else await resolve_channel_ids(client, rest)

        for _, ch in store.iter_channels(config):
            ch_name = slugify_channel(ch["name"])
            if only_channel and ch_name != slugify_channel(only_channel):
                continue
            items = by_channel.get(ch_name, [])
            if not items:
                continue

            extra_urls: set[str] = set()
            extra_hashes: set[str] = set()
            if not dry_run and channel_ids.get(ch_name):
                extra_urls, extra_hashes, _ = await fetch_recent_discord_keys(
                    client, rest, channel_ids[ch_name], limit=25
                )

            cap = int(ch.get("max_posts", default_cap))
            fresh, dupes = select_diverse_fresh(
                items, db, cap, extra_urls=extra_urls, extra_title_hashes=extra_hashes
            )
            total_dupes += dupes
            if not fresh:
                continue

            # Enrich selected items concurrently with og:image banner + clean TL;DR
            await enrich_batch(client, fresh)

            digest_highlights.append(fresh[0])
            color = int(ch.get("color", 0x3B82F6))
            persona = ch.get("persona", "FeedBot")
            avatar_url = avatar_for_persona(persona)
            image_first = bool(ch.get("image_only", False))

            if dry_run:
                preview_lines.append(f"#{ch_name} ({persona}): {len(fresh)} new items")
                for it in fresh[:2]:
                    img_flag = "IMG" if it.image_url else "no-img"
                    preview_lines.append(f"  - [{it.source_name}|{img_flag}] {it.title[:75]} :: {it.summary[:70]}")
                total_posted += len(fresh)
                continue

            wh_url = webhooks.get(ch_name)
            if not wh_url:
                errors.append(f"No webhook found for #{ch_name}; run provision first.")
                continue

            for it in fresh:
                embed = build_item_embed(it, color=color, image_first=image_first)
                try:
                    await rest.post_webhook(
                        client,
                        wh_url,
                        username=persona,
                        avatar_url=avatar_url,
                        embeds=[embed],
                    )
                    db.mark_seen(it.feed_id, ch_name, it.item_id, it.url, it.title)
                    total_posted += 1
                    await asyncio.sleep(0.35)
                except Exception as exc:
                    errors.append(f"Post failed in #{ch_name}: {exc}")

        # Sync living PH Sky Calendar thread inside #astronomy on full wave or #astronomy refresh
        if (not only_channel or slugify_channel(only_channel) == "astronomy"):
            try:
                await sync_sky_calendar_thread(rest, config, dry_run=dry_run)
            except Exception as exc:
                errors.append(f"Sky calendar thread sync failed: {exc}")

        # Post unified daily digest when doing a full wave (skip if another runner posted one <3h ago)
        if not only_channel and digest_highlights:
            digest_ch = store.find_role_channel("digest", config)
            if digest_ch:
                d_name = slugify_channel(digest_ch["name"])
                recently_digested = False
                if not dry_run and channel_ids.get(d_name):
                    _, _, newest_d_ts = await fetch_recent_discord_keys(client, rest, channel_ids[d_name], limit=3)
                    if newest_d_ts and (time.time() - newest_d_ts) < 3 * 3600:
                        recently_digested = True
                digest_embed = build_digest_embed(
                    digest_highlights,
                    tz_name=tz_name,
                    total_posted=total_posted,
                    total_dupes=total_dupes,
                )
                if not dry_run and not recently_digested and webhooks.get(d_name):
                    d_persona = digest_ch.get("persona", "Daily Brief")
                    try:
                        await rest.post_webhook(
                            client,
                            webhooks[d_name],
                            username=d_persona,
                            avatar_url=avatar_for_persona(d_persona),
                            embeds=[digest_embed],
                        )
                    except Exception as exc:
                        errors.append(f"Digest post failed: {exc}")

        # Post concise run summary to #bot-logs
        duration = time.perf_counter() - t0
        if not dry_run:
            db.record_run("wave", duration, total_fetched, total_posted, total_dupes, 0, len(errors))
            db.prune_old_state()
            log_ch = store.find_role_channel("logs", config)
            if log_ch and webhooks.get(slugify_channel(log_ch["name"])):
                err_note = f"\nErrors ({len(errors)}): " + "; ".join(errors[:3]) if errors else ""
                summary_embed = {
                    "title": f"Wave Complete ({duration:.1f}s)",
                    "description": (
                        f"Fetched **{total_fetched}** · Posted **{total_posted}** · "
                        f"Dupes skipped **{total_dupes}** · Errors **{len(errors)}**{err_note}"
                    )[:3900],
                    "color": 0x10B981 if not errors else 0xF59E0B,
                }
                l_persona = log_ch.get("persona", "FeedBot Ops")
                try:
                    await rest.post_webhook(
                        client,
                        webhooks[slugify_channel(log_ch["name"])],
                        username=l_persona,
                        avatar_url=avatar_for_persona(l_persona),
                        embeds=[summary_embed],
                    )
                except Exception:
                    pass

    db.close()
    return {
        "mode": "wave",
        "dry_run": dry_run,
        "duration_sec": round(time.perf_counter() - t0, 2),
        "fetched": total_fetched,
        "posted": total_posted,
        "skipped_dupes": total_dupes,
        "errors": errors,
        "preview": preview_lines,
    }


async def run_hot_radar(
    *,
    config_path: Path | None = None,
    db_path: Path | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    t0 = time.perf_counter()
    store = ConfigStore(config_path)
    config = store.load()
    db = FeedDB(db_path)
    rest = DiscordREST()

    hot_cfg = config.get("settings", {}).get("hot_radar", {})
    if not hot_cfg.get("enabled", True):
        db.close()
        return {"mode": "hot", "enabled": False, "promoted": 0}

    by_channel, errors = await fetch_all_channels(config)
    all_items = [it for items in by_channel.values() for it in items]

    alerts = evaluate_hot_candidates(
        all_items,
        db,
        spike_multiplier=float(hot_cfg.get("spike_multiplier", 3.0)),
        min_interactions=int(hot_cfg.get("min_interactions", 120)),
        rss_cluster_min_outlets=int(hot_cfg.get("rss_cluster_min_outlets", 3)),
        rss_cluster_window_hours=int(hot_cfg.get("rss_cluster_window_hours", 2)),
        max_alerts=int(hot_cfg.get("max_alerts_per_run", 3)),
    )

    hot_channel_name = slugify_channel(hot_cfg.get("channel", "hot-now"))
    promoted = 0
    preview_lines: list[str] = []

    async with httpx.AsyncClient(timeout=20.0) as client:
        webhooks = {} if dry_run else await rest.resolve_webhooks(client, STATE_DIR)
        channel_ids = {} if dry_run else await resolve_channel_ids(client, rest)
        hot_urls: set[str] = set()
        hot_hashes: set[str] = set()
        if not dry_run and channel_ids.get(hot_channel_name):
            hot_urls, hot_hashes, _ = await fetch_recent_discord_keys(
                client, rest, channel_ids[hot_channel_name], limit=30
            )
        wh_url = webhooks.get(hot_channel_name)
        alerts = [
            a
            for a in alerts
            if canonicalize_url(a.item.url) not in hot_urls
            and normalize_title_hash(a.item.title) not in hot_hashes
        ]
        if alerts:
            await enrich_batch(client, [a.item for a in alerts])

        for alert in alerts:
            item_key = f"{alert.item.feed_id}:{alert.item.item_id}"
            if dry_run:
                preview_lines.append(
                    f"🔥 [{alert.item.channel_name}] {alert.item.title[:85]} ({alert.reason})"
                )
                promoted += 1
                continue

            if not wh_url:
                errors.append(f"No webhook found for #{hot_channel_name}")
                break

            embed = build_hot_alert_embed(alert)
            try:
                await rest.post_webhook(
                    client,
                    wh_url,
                    username="Hot Radar",
                    avatar_url=avatar_for_persona("Hot Radar"),
                    embeds=[embed],
                )
                db.mark_hot_alerted(
                    item_key,
                    alert.item.title,
                    alert.item.channel_name,
                    alert.reason,
                    alert.velocity_per_hour,
                )
                promoted += 1
                await asyncio.sleep(0.35)
            except Exception as exc:
                errors.append(f"Hot alert post failed: {exc}")

    duration = time.perf_counter() - t0
    if not dry_run:
        db.record_run("hot", duration, len(all_items), 0, 0, promoted, len(errors))
    db.close()

    return {
        "mode": "hot",
        "dry_run": dry_run,
        "duration_sec": round(duration, 2),
        "scanned": len(all_items),
        "promoted": promoted,
        "errors": errors,
        "preview": preview_lines,
    }


def main() -> int:
    load_dotenv(PROJECT_ROOT / ".env")
    parser = argparse.ArgumentParser(description="Discord Feed Hub Runner")
    parser.add_argument("--mode", choices=["wave", "hot", "provision"], required=True)
    parser.add_argument("--channel", default=None, help="Limit wave to a single channel name")
    parser.add_argument("--dry-run", action="store_true", help="Fetch and evaluate without posting to Discord")
    parser.add_argument(
        "--scheduled",
        action="store_true",
        help="Enforce configured 8AM/8PM wave window and skip if another runner already posted this wave",
    )
    args = parser.parse_args()

    if args.mode == "provision":
        store = ConfigStore()
        rest = DiscordREST()
        _, _, logs = asyncio.run(rest.provision_from_config(store.load(), STATE_DIR, dry_run=args.dry_run))
        for line in logs:
            print(line)
        return 0

    if args.mode == "wave":
        res = asyncio.run(run_wave(only_channel=args.channel, dry_run=args.dry_run, scheduled=args.scheduled))
    else:
        res = asyncio.run(run_hot_radar(dry_run=args.dry_run))

    skip_note = f" | skipped={res['skipped_reason']}" if res.get("skipped_reason") else ""
    print(
        f"[{res['mode'].upper()}] done in {res['duration_sec']}s | "
        + (
            f"fetched={res['fetched']} posted={res['posted']} dupes={res['skipped_dupes']}"
            if res["mode"] == "wave"
            else f"scanned={res['scanned']} hot_promoted={res['promoted']}"
        )
        + f"{skip_note} | errors={len(res['errors'])}"
    )
    for line in res.get("preview", []):
        print(line)
    for err in res.get("errors", [])[:10]:
        print(f"WARN: {err}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
