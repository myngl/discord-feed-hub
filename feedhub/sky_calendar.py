"""Maintain a living Discord thread calendar for upcoming celestial events with Philippines visibility."""

from __future__ import annotations

import asyncio
import re
from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

import httpx
from bs4 import BeautifulSoup

from feedhub.discord_api import API_BASE, DiscordREST
from feedhub.fetchers import clean_text

MONTH_MAP = {
    "jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
    "jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12,
}

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/126.0 Safari/537.36",
    "Accept-Language": "en-US,en;q=0.9",
}


def _utc_to_pht(text: str) -> str:
    m = re.search(r"\b(\d{1,2}):(\d{2})\s*UTC\b", text)
    if not m:
        return ""
    h, mi = int(m.group(1)), int(m.group(2))
    pht_h = (h + 8) % 24
    ampm = "AM" if pht_h < 12 else "PM"
    h12 = pht_h % 12 or 12
    next_day = "+1d" if h + 8 >= 24 else ""
    return f"{h12}:{mi:02d} {ampm} PHT{(' ' + next_day) if next_day else ''}"


def _event_icon(name_lower: str) -> str:
    if "eclipse" in name_lower:
        return "🌘"
    if "meteor" in name_lower:
        return "☄️"
    if "super" in name_lower or "full moon" in name_lower or "moon" in name_lower:
        return "🌑" if "new moon" in name_lower else "🌕"
    if any(p in name_lower for p in ("venus", "mars", "jupiter", "saturn", "mercury")):
        return "🪐"
    if "solstice" in name_lower or "equinox" in name_lower:
        return "☀️"
    return "🔭"


async def fetch_calendar_data(
    client: httpx.AsyncClient,
    *,
    country: str = "philippines",
    lookahead_days: int = 90,
) -> tuple[list[dict[str, Any]], list[dict[str, str]]]:
    sights_resp, eclipse_resp = await asyncio.gather(
        client.get("https://www.timeanddate.com/astronomy/sights-to-see.html", headers=HEADERS, follow_redirects=True),
        client.get(f"https://www.timeanddate.com/eclipse/in/{country}", headers=HEADERS, follow_redirects=True),
    )
    sights_resp.raise_for_status()

    visible_eclipse_slugs: set[str] = set()
    ph_eclipses: list[dict[str, str]] = []
    seen_eclipses: set[str] = set()

    if eclipse_resp.status_code == 200:
        esoup = BeautifulSoup(eclipse_resp.text, "html.parser")
        for a in esoup.select('a[href*="/eclipse/lunar/"], a[href*="/eclipse/solar/"]'):
            href = (a.get("href") or "").strip()
            href_low = href.lower()
            m_slug = re.search(r"/eclipse/(lunar|solar)/(\d{4})-([a-z]+)-(\d{1,2})", href_low)
            if not m_slug:
                continue
            visible_eclipse_slugs.add(href_low)
            if href_low in seen_eclipses:
                continue
            label = a.get_text(" ", strip=True)
            if not label or len(label) < 6:
                continue
            seen_eclipses.add(href_low)
            year, mon_name, day_str = m_slug.group(2), m_slug.group(3).title(), m_slug.group(4)
            ph_eclipses.append(
                {
                    "date": f"{mon_name[:3]} {day_str}, {year}",
                    "type": label,
                    "url": f"https://www.timeanddate.com{href}",
                }
            )
            if len(ph_eclipses) >= 5:
                break

    soup = BeautifulSoup(sights_resp.text, "html.parser")
    now_utc = datetime.now(timezone.utc)
    current_year = now_utc.year
    events: list[dict[str, Any]] = []

    for heading in soup.select("h2, h3"):
        htext = heading.get_text(" ", strip=True)
        if re.fullmatch(r"20\d{2}", htext):
            current_year = int(htext)
            continue

        m_date = re.match(r"^([A-Za-z]{3})\s+(\d{1,2})(?:/(\d{1,2}))?:\s*(.+)$", htext)
        if not m_date:
            continue
        mon = MONTH_MAP.get(m_date.group(1).lower())
        day = int(m_date.group(2))
        day_end = m_date.group(3)
        event_name = m_date.group(4).strip()
        if not mon:
            continue

        try:
            event_dt = datetime(current_year, mon, day, 12, 0, tzinfo=timezone.utc)
        except ValueError:
            continue

        days_away = (event_dt - now_utc).days
        if days_away < -1 or days_away > lookahead_days:
            continue

        p = heading.find_next_sibling("p")
        desc = clean_text(p.get_text(" ", strip=True), 170) if p else ""
        ev_link = "https://www.timeanddate.com/astronomy/sights-to-see.html"
        eclipse_href = ""
        if p:
            a_tag = p.find("a", href=True)
            if a_tag:
                href = a_tag["href"]
                ev_link = href if href.startswith("http") else f"https://www.timeanddate.com{href}"
                if "/eclipse/" in href.lower():
                    eclipse_href = href.lower()

        low = event_name.lower()
        if "eclipse" in low:
            is_vis = any(
                (eclipse_href and eclipse_href in slug)
                or f"/{current_year}-{event_dt.strftime('%B').lower()}-" in slug
                for slug in visible_eclipse_slugs
            )
            ph_status = "✅ Viewable in PH" if is_vis else "❌ Not visible in PH"
        elif "meteor" in low:
            ph_status = "✅ Viewable in PH (after midnight PHT)"
        elif "new moon" in low:
            ph_status = "🌑 Dark-sky window (best PH stargazing)"
        elif any(k in low for k in ("full moon", "super", "moon", "venus", "mars", "jupiter", "saturn", "mercury", "conjunction", "elongation", "opposition")):
            ph_status = "✅ Viewable in PH (clear skies)"
        else:
            ph_status = "🌐 Global sky milestone"

        date_lbl = f"{m_date.group(1)} {day}" + (f"–{day_end}" if day_end else "")
        events.append(
            {
                "month_key": event_dt.strftime("%B %Y"),
                "date_label": date_lbl,
                "days_away": days_away,
                "name": event_name,
                "icon": _event_icon(low),
                "ph_status": ph_status,
                "pht_time": _utc_to_pht(desc),
                "url": ev_link,
                "desc": desc,
            }
        )

    return events, ph_eclipses


def build_calendar_embeds(
    events: list[dict[str, Any]],
    ph_eclipses: list[dict[str, str]],
    *,
    tz_name: str = "Asia/Manila",
    country: str = "philippines",
) -> list[dict]:
    now_local = datetime.now(ZoneInfo(tz_name))
    by_month: dict[str, list[dict[str, Any]]] = {}
    for ev in events:
        by_month.setdefault(ev["month_key"], []).append(ev)

    fields: list[dict[str, Any]] = []
    for month_name, month_events in list(by_month.items())[:4]:
        lines: list[str] = []
        for ev in month_events[:8]:
            d = ev["days_away"]
            cd = "Today" if d <= 0 else (f"in {d}d")
            time_part = f" · `{ev['pht_time']}`" if ev["pht_time"] else ""
            lines.append(
                f"{ev['icon']} **{ev['date_label']}** *({cd})* — [{ev['name']}]({ev['url']}){time_part}\n"
                f"↳ {ev['ph_status']}"
            )
        fields.append({"name": f"📆 {month_name}", "value": "\n".join(lines)[:1024], "inline": False})

    main_embed = {
        "title": "📅 PH Sky Calendar — Upcoming Celestial Events",
        "url": "https://www.timeanddate.com/astronomy/sights-to-see.html",
        "description": (
            "Live auto-updating calendar from **timeanddate.com** with **Philippines visibility** "
            "and **PHT (UTC+8)** peak times. Refreshes automatically every 8 AM & 8 PM."
        ),
        "color": 0x6366F1,
        "fields": fields or [{"name": "Upcoming", "value": "No events found in lookahead window.", "inline": False}],
        "footer": {"text": f"Last updated {now_local.strftime('%b %d, %Y · %I:%M %p PHT')}"},
    }

    embeds = [main_embed]

    if ph_eclipses:
        ec_lines = [
            f"🌘 **{e['date']}** — [{e['type']}]({e['url']}) · ✅ Confirmed viewable in PH"
            for e in ph_eclipses
        ]
        embeds.append(
            {
                "title": "🌘 Next Confirmed Eclipses Viewable in the Philippines",
                "url": f"https://www.timeanddate.com/eclipse/in/{country}",
                "description": "\n".join(ec_lines),
                "color": 0x8B5CF6,
                "footer": {"text": "Source: timeanddate.com/eclipse/in/philippines"},
            }
        )

    return embeds


async def sync_sky_calendar_thread(
    rest: DiscordREST,
    config: dict[str, Any],
    *,
    dry_run: bool = False,
) -> dict[str, Any]:
    cal_cfg = config.get("settings", {}).get("sky_calendar", {})
    if not cal_cfg.get("enabled", True):
        return {"enabled": False}

    channel_name = str(cal_cfg.get("channel", "astronomy")).strip().lower()
    thread_name = str(cal_cfg.get("thread_name", "📅 PH Sky Calendar (Upcoming Events)")).strip()
    country = str(cal_cfg.get("country", "philippines")).strip().lower()
    lookahead_days = int(cal_cfg.get("lookahead_days", 90))
    tz_name = config.get("settings", {}).get("timezone", "Asia/Manila")

    async with httpx.AsyncClient(timeout=20.0) as client:
        events, ph_eclipses = await fetch_calendar_data(
            client, country=country, lookahead_days=lookahead_days
        )
        embeds = build_calendar_embeds(events, ph_eclipses, tz_name=tz_name, country=country)
        if dry_run:
            return {"events": len(events), "eclipses": len(ph_eclipses), "dry_run": True}

        headers = rest._auth_headers()
        ch_resp = await rest._request_with_retry(
            client, "GET", f"{API_BASE}/guilds/{rest.guild_id}/channels", headers=headers
        )
        parent = next(
            (c for c in ch_resp.json() if c.get("type") == 0 and c["name"].strip().lower() == channel_name),
            None,
        )
        if not parent:
            return {"error": f"Parent channel #{channel_name} not found"}
        parent_id = parent["id"]

        # 1. Find existing calendar thread (active or archived)
        thread_id = None
        active_resp = await rest._request_with_retry(
            client, "GET", f"{API_BASE}/guilds/{rest.guild_id}/threads/active", headers=headers
        )
        for th in active_resp.json().get("threads", []):
            if th.get("parent_id") == parent_id and th.get("name", "").strip().lower() == thread_name.lower():
                thread_id = th["id"]
                break

        if not thread_id:
            arch_resp = await rest._request_with_retry(
                client, "GET", f"{API_BASE}/channels/{parent_id}/threads/archived/public", headers=headers
            )
            for th in arch_resp.json().get("threads", []):
                if th.get("name", "").strip().lower() == thread_name.lower():
                    thread_id = th["id"]
                    # Unarchive so we can update it
                    await rest._request_with_retry(
                        client,
                        "PATCH",
                        f"{API_BASE}/channels/{thread_id}",
                        headers=headers,
                        json_body={"archived": False, "auto_archive_duration": 10080},
                    )
                    break

        # 2. Create public thread if missing
        created_thread = False
        if not thread_id:
            mk = await rest._request_with_retry(
                client,
                "POST",
                f"{API_BASE}/channels/{parent_id}/threads",
                headers=headers,
                json_body={
                    "name": thread_name[:100],
                    "type": 11,  # GUILD_PUBLIC_THREAD
                    "auto_archive_duration": 10080,  # 7 days
                },
            )
            thread_id = mk.json()["id"]
            created_thread = True

        # 3. Edit existing calendar message in place, or post & pin it
        me_resp = await rest._request_with_retry(client, "GET", f"{API_BASE}/users/@me", headers=headers)
        bot_id = me_resp.json()["id"]

        msgs_resp = await rest._request_with_retry(
            client, "GET", f"{API_BASE}/channels/{thread_id}/messages?limit=10", headers=headers
        )
        cal_msg = next(
            (
                m
                for m in msgs_resp.json()
                if m.get("author", {}).get("id") == bot_id
                and m.get("embeds")
                and str(m["embeds"][0].get("title", "")).startswith("📅 PH Sky Calendar")
            ),
            None,
        )

        if cal_msg:
            await rest._request_with_retry(
                client,
                "PATCH",
                f"{API_BASE}/channels/{thread_id}/messages/{cal_msg['id']}",
                headers=headers,
                json_body={"embeds": embeds},
            )
            action = "updated"
        else:
            posted = await rest._request_with_retry(
                client,
                "POST",
                f"{API_BASE}/channels/{thread_id}/messages",
                headers=headers,
                json_body={"embeds": embeds},
            )
            msg_id = posted.json()["id"]
            try:
                await rest._request_with_retry(
                    client, "PUT", f"{API_BASE}/channels/{thread_id}/pins/{msg_id}", headers=headers
                )
            except Exception:
                pass
            action = "created"

        return {
            "thread_id": thread_id,
            "thread_name": thread_name,
            "created_thread": created_thread,
            "action": action,
            "events": len(events),
            "eclipses": len(ph_eclipses),
        }
