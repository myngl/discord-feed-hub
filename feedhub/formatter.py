"""Discord embed builders for rich panel cards (TL;DR + full-width banners), hot alerts, and digests."""

from __future__ import annotations

from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from feedhub.models import FeedItem, VelocityAlert

# Crisp Twemoji PNG avatars per persona so channels don't share the default blue Discord icon
PERSONA_AVATARS: dict[str, str] = {
    "Hot Radar": "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/1f525.png",
    "Daily Brief": "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/1f4cc.png",
    "Local Desk": "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/1f4f0.png",
    "Campus Desk": "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/1f393.png",
    "PH Hazard Watch": "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/1f300.png",
    "World Desk": "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/1f30d.png",
    "Tech Wire": "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/1f4bb.png",
    "AI Radar": "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/1f9e0.png",
    "Sec Intel": "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/1f6e1.png",
    "Scene Wire": "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/1f3f4-200d-2620-fe0f.png",
    "Repo Radar": "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/1f4e6.png",
    "Cosmos Feed": "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/1f30c.png",
    "Science Desk": "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/1f52c.png",
    "Game Pulse": "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/1f3ae.png",
    "Loot Finder": "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/1f381.png",
    "ZZZ Watch": "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/26a1.png",
    "Genshin Watch": "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/2728.png",
    "Valorant Watch": "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/1f3af.png",
    "osu! Watch": "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/1f3b5.png",
    "Otaku Wire": "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/1f38c.png",
    "Meme Dealer": "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/1f602.png",
    "Culture Pulse": "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/1f4c8.png",
    "FeedBot Ops": "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/1f916.png",
}


def avatar_for_persona(persona: str) -> str | None:
    return PERSONA_AVATARS.get(persona)


def build_item_embed(item: FeedItem, color: int = 0x3B82F6, image_first: bool = False) -> dict:
    domain = item.extra.get("domain") or ""
    favicon = item.extra.get("favicon") or ""
    hn_url = item.extra.get("hn_url") or (
        item.summary.replace("HN Discussion:", "").strip()
        if item.summary.startswith("HN Discussion:")
        else ""
    )

    author_name = f"{item.source_name} · {domain}" if domain and domain not in item.source_name.lower() else item.source_name
    author: dict = {"name": author_name[:120]}
    if favicon:
        author["icon_url"] = favicon

    embed: dict = {
        "author": author,
        "title": item.title[:250],
        "url": item.url,
        "color": color,
        "timestamp": item.published_at.astimezone(timezone.utc).isoformat(),
    }

    desc_parts: list[str] = []
    if item.summary and not image_first and not item.summary.startswith("HN Discussion:"):
        desc_parts.append(f"**TL;DR:** {item.summary[:320]}")

    link_pills: list[str] = []
    if hn_url:
        cmt_lbl = f"{item.comments:,} comments" if item.comments > 0 else "Discussion"
        link_pills.append(f"💬 [HN {cmt_lbl}]({hn_url})")
    ext_url = item.extra.get("external_url")
    if ext_url and ext_url != item.url and not image_first:
        link_pills.append(f"🔗 [Source link]({ext_url})")
    if link_pills:
        desc_parts.append(" · ".join(link_pills))

    if desc_parts:
        embed["description"] = "\n\n".join(desc_parts)[:4000]

    # Full-width panel banner image (looks clean on both mobile and desktop Discord)
    if item.image_url:
        embed["image"] = {"url": item.image_url}

    footer_parts = [item.source_name]
    if item.score > 0:
        footer_parts.append(f"▲ {item.score:,}")
    if item.comments > 0:
        footer_parts.append(f"💬 {item.comments:,}")
    flair = item.extra.get("flair")
    if flair:
        footer_parts.append(str(flair)[:40])
    embed["footer"] = {"text": " · ".join(footer_parts)}
    return embed


def build_hot_alert_embed(alert: VelocityAlert) -> dict:
    item = alert.item
    tag = item.channel_name.upper().replace("-", " ")
    tldr = (
        f"**TL;DR:** {item.summary[:240]}\n\n"
        if item.summary and not item.summary.startswith("HN Discussion:")
        else ""
    )
    embed: dict = {
        "author": {"name": f"🔥 HOT SPIKE · #{item.channel_name}"},
        "title": f"[{tag}] {item.title}"[:250],
        "url": item.url,
        "color": 0xEF4444,
        "timestamp": item.published_at.astimezone(timezone.utc).isoformat(),
        "description": f"{tldr}**Why it's hot:** {alert.reason}",
        "fields": [
            {"name": "Source", "value": item.source_name, "inline": True},
            {"name": "Channel", "value": f"#{item.channel_name}", "inline": True},
        ],
    }
    if item.score > 0 or item.comments > 0:
        embed["fields"].append(
            {
                "name": "Velocity",
                "value": f"▲ {item.score:,} · 💬 {item.comments:,} ({alert.velocity_per_hour:.0f}/hr)",
                "inline": True,
            }
        )
    if item.image_url:
        embed["image"] = {"url": item.image_url}
    embed["footer"] = {"text": "Hot Radar · Auto-Promoted"}
    return embed


def build_digest_embed(
    highlights: list[FeedItem],
    tz_name: str = "Asia/Manila",
    total_posted: int = 0,
    total_dupes: int = 0,
    slot_hour: int | None = None,
) -> dict:
    now_local = datetime.now(ZoneInfo(tz_name))
    eff_hour = slot_hour if slot_hour is not None else now_local.hour
    wave_label = "Morning Wave" if eff_hour < 14 else "Evening Wave"
    lines: list[str] = []
    for item in highlights[:10]:
        tag = item.channel_name.upper()[:14]
        title = item.title[:92] + ("…" if len(item.title) > 92 else "")
        lines.append(f"• **`{tag}`** [{title}]({item.url})")

    desc = "\n".join(lines) if lines else "Quiet wave — no brand-new highlights since the last refresh."
    return {
        "title": f"📌 {wave_label} — {now_local.strftime('%b %d, %I:%M %p')}",
        "description": desc[:4000],
        "color": 0x3B82F6,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "footer": {
            "text": f"{total_posted} new posts across your hub · {total_dupes} duplicates filtered"
        },
    }
