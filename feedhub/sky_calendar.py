"""Maintain a living Discord thread calendar for PH celestial events, lunar missions & deep-space milestones."""

from __future__ import annotations

import asyncio
import json
import re
import time
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import httpx
from bs4 import BeautifulSoup

from feedhub.discord_api import API_BASE, DiscordREST
from feedhub.fetchers import clean_text

PROJECT_ROOT = Path(__file__).resolve().parent.parent
CACHE_FILE = PROJECT_ROOT / "state" / "space_missions_cache.json"
LL2_BASE = "https://ll.thespacedevs.com/2.2.0"
LL2_CACHE_TTL_SEC = 3 * 3600  # 3h cache keeps well under LL2's free 15 req/hr limit

MONTH_MAP = {
    "jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
    "jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12,
}

FULL_MONTH_MAP = {
    "january": 1, "february": 2, "march": 3, "april": 4, "may": 5, "june": 6,
    "july": 7, "august": 8, "september": 9, "october": 10, "november": 11, "december": 12,
}

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/126.0 Safari/537.36",
    "Accept-Language": "en-US,en;q=0.9",
}

# Curated landmark deep-space & lunar milestones (supplements live Launch Library 2 data;
# deduplicated automatically against live LL2 entries so schedule updates stay current).
DEFAULT_SPACE_MILESTONES: list[dict[str, Any]] = [
    {
        "id": "voyager-1-light-day-earth",
        "name": "Voyager 1 — 1 Light-Day from Earth",
        "date": "2026-11-18",
        "precision": "DAY",
        "category": "deep_space",
        "icon": "📡",
        "agency": "NASA",
        "note": "25.9B km (173 AU) · 24h one-way radio delay",
        "url": "https://science.nasa.gov/mission/voyager/",
        "keep_recent_days": 60,
    },
    {
        "id": "bepicolombo-mpo-mio-sep",
        "name": "BepiColombo — MPO & Mio Separation at Mercury",
        "date": "2026-12-09",
        "precision": "DAY",
        "category": "deep_space",
        "icon": "🪐",
        "agency": "ESA/JAXA",
        "note": "Twin orbiters separate in Mercury polar orbit",
        "url": "https://www.esa.int/Science_Exploration/Space_Science/BepiColombo",
    },
    {
        "id": "roman-science-start",
        "name": "Nancy Grace Roman Telescope — Science Ops Begin",
        "date": "2027-01-01",
        "precision": "DAY",
        "category": "deep_space",
        "icon": "🔭",
        "agency": "NASA",
        "note": "L2 wide-field dark-energy & exoplanet surveys",
        "url": "https://science.nasa.gov/mission/roman-space-telescope/",
    },
    {
        "id": "voyager-1-light-day-sun",
        "name": "Voyager 1 — 1 Light-Day from the Sun",
        "date": "2027-02-03",
        "precision": "DAY",
        "category": "deep_space",
        "icon": "📡",
        "agency": "NASA",
        "note": "1 light-day heliocentric distance milestone",
        "url": "https://science.nasa.gov/mission/voyager/",
    },
    {
        "id": "bepicolombo-science-start",
        "name": "BepiColombo — Mercury Primary Science Phase",
        "date": "2027-04-06",
        "precision": "DAY",
        "category": "deep_space",
        "icon": "🪐",
        "agency": "ESA/JAXA",
        "note": "High-res global Mercury mapping begins",
        "url": "https://www.esa.int/Science_Exploration/Space_Science/BepiColombo",
    },
    {
        "id": "tianwen-2-sample-return",
        "name": "Tianwen-2 — Asteroid Sample Return to Earth",
        "date": "2027-11-29",
        "precision": "DAY",
        "category": "deep_space",
        "icon": "☄️",
        "agency": "CNSA",
        "note": "Kamoʻoalewa sample capsule Earth drop-off",
        "url": "https://en.wikipedia.org/wiki/Tianwen-2",
    },
    # Fallback lunar entries (overridden automatically when Launch Library 2 returns live schedule)
    {
        "id": "griffin-1",
        "match_keys": ["griffin"],
        "name": "Griffin Mission One (Lunar South Pole Lander)",
        "date": "2027-01-06",
        "precision": "DAY",
        "category": "lunar",
        "icon": "🌕",
        "agency": "Astrobotic / NASA CLPS",
        "note": "Falcon Heavy · Mons Mouton lander + FLIP rover",
        "url": "https://www.astrobotic.com/lunar-delivery/missions/griffin-mission-one/",
        "fallback_only": True,
    },
    {
        "id": "blue-moon-mk1",
        "match_keys": ["blue moon pathfinder"],
        "name": "Blue Moon Mark 1 Pathfinder",
        "date": "2027-03-31",
        "precision": "Q1",
        "category": "lunar",
        "icon": "🌕",
        "agency": "Blue Origin",
        "note": "New Glenn · Heavy lunar cargo lander demo",
        "url": "https://www.blueorigin.com/blue-moon",
        "fallback_only": True,
    },
    {
        "id": "nova-c-im3",
        "match_keys": ["im-3", "im3"],
        "name": "Intuitive Machines Nova-C IM-3",
        "date": "2027-03-31",
        "precision": "Q1",
        "category": "lunar",
        "icon": "🌕",
        "agency": "Intuitive Machines / CLPS",
        "note": "Reiner Gamma magnetic swirl & relay orbiter",
        "url": "https://www.intuitivemachines.com/im-3",
        "fallback_only": True,
    },
    {
        "id": "artemis-iii",
        "match_keys": ["artemis iii"],
        "name": "NASA Artemis III (Crewed HLS LEO Docking Demo)",
        "date": "2027-06-30",
        "precision": "M",
        "category": "lunar",
        "icon": "🚀",
        "agency": "NASA",
        "note": "Crewed Orion rendezvous/docking with Starship & Blue Moon HLS",
        "url": "https://www.nasa.gov/mission/artemis-iii/",
        "fallback_only": True,
    },
    {
        "id": "viper-blue-moon",
        "match_keys": ["viper"],
        "name": "Blue Moon MK1-2 & NASA VIPER Lunar Rover",
        "date": "2027-12-31",
        "precision": "Y",
        "category": "lunar",
        "icon": "🌕",
        "agency": "NASA / Blue Origin",
        "note": "South Pole water-ice prospecting rover",
        "url": "https://science.nasa.gov/mission/viper/",
        "fallback_only": True,
    },
    {
        "id": "change-7",
        "match_keys": ["chang'e 7", "change 7"],
        "name": "CNSA Chang'e 7 (Lunar South Pole)",
        "date": "2027-12-31",
        "precision": "Y",
        "category": "lunar",
        "icon": "🌕",
        "agency": "CNSA",
        "note": "Orbiter, lander, rover & crater-hopping ice probe",
        "url": "https://en.wikipedia.org/wiki/Chang%27e_7",
        "fallback_only": True,
    },
    {
        "id": "artemis-iv",
        "match_keys": ["artemis iv"],
        "name": "NASA Artemis IV (First Crewed Lunar Landing)",
        "date": "2028-06-30",
        "precision": "H1",
        "category": "lunar",
        "icon": "👨‍🚀",
        "agency": "NASA",
        "note": "First crewed Moon landing since Apollo 17 (South Pole)",
        "url": "https://www.nasa.gov/humans-in-space/artemis/",
        "fallback_only": True,
    },
    {
        "id": "artemis-v",
        "match_keys": ["artemis v"],
        "name": "NASA Artemis V (Second Crewed Lunar Landing)",
        "date": "2028-12-31",
        "precision": "Y",
        "category": "lunar",
        "icon": "👨‍🚀",
        "agency": "NASA",
        "note": "Sustained lunar South Pole surface operations",
        "url": "https://www.nasa.gov/humans-in-space/artemis/",
        "fallback_only": True,
    },
]

# Short human notes to enrich live Launch Library 2 lunar/Artemis launches
MISSION_NOTES: list[tuple[str, str]] = [
    ("artemis iii", "Crewed Orion + HLS docking test in LEO"),
    ("artemis iv", "First crewed Lunar South Pole landing since Apollo 17"),
    ("artemis v", "Second crewed Lunar South Pole landing"),
    ("artemis vi", "Crewed Artemis lunar surface expedition"),
    ("griffin", "Mons Mouton South Pole lander + FLIP rover"),
    ("blue moon pathfinder mission 2", "Delivers NASA VIPER water-ice rover to South Pole"),
    ("viper", "NASA South Pole water-ice prospecting rover"),
    ("blue moon pathfinder", "Blue Origin MK1 heavy lunar cargo lander demo"),
    ("im-3", "Reiner Gamma lander + lunar data relay satellite"),
    ("im-4", "Lunar South Pole lander + 2 relay satellites"),
    ("blue ghost", "Firefly lunar far-side / orbital relay mission"),
    ("chang'e 7", "South Pole orbiter, lander, rover & crater hopper"),
    ("chang'e 8", "Lunar ISRU 3D-printing & ILRS precursor"),
    ("lupex", "JAXA/ISRO Lunar Polar Exploration rover"),
    ("turkish lunar", "Türkiye's first lunar orbit demonstrator"),
    ("hls leo demo", "SpaceX Starship HLS docking demonstrator"),
]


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


def _mission_icon(name_lower: str, category: str) -> str:
    if "voyager" in name_lower:
        return "📡"
    if "artemis iv" in name_lower or "artemis v" in name_lower:
        return "👨‍🚀"
    if "artemis" in name_lower:
        return "🚀"
    if "roman" in name_lower or "telescope" in name_lower:
        return "🔭"
    if "flyby" in name_lower or "bepicolombo" in name_lower or "juice" in name_lower or "europa" in name_lower:
        return "🪐"
    if "asteroid" in name_lower or "lucy" in name_lower or "tianwen" in name_lower or "hayabusa" in name_lower:
        return "☄️"
    if category == "lunar" or any(k in name_lower for k in ("lunar", "moon", "chang'e", "griffin", "nova-c", "viper", "lupex")):
        return "🌕"
    return "🛰️"


def _format_countdown(days_away: int, precision: str = "DAY") -> str:
    prec = (precision or "DAY").upper()
    if prec in ("SEC", "MIN", "HR", "DAY"):
        if days_away == 0:
            return "Today"
        if days_away == 1:
            return "Tomorrow"
        if days_away > 1:
            return f"in {days_away}d"
        return f"{abs(days_away)}d ago"
    if days_away <= 0:
        return "Soon"
    if days_away < 45:
        return f"~{days_away}d"
    months = max(1, round(days_away / 30.4))
    if months < 18:
        return f"~{months}mo"
    return f"~{days_away / 365.25:.1f}y"


def _format_mission_date(target_date: date, precision: str) -> str:
    prec = (precision or "DAY").upper()
    if prec in ("SEC", "MIN", "HR", "DAY"):
        return target_date.strftime("%b %d, %Y").replace(" 0", " ")
    if prec == "M":
        return target_date.strftime("%b %Y")
    if prec in ("Q1", "Q2", "Q3", "Q4", "H1", "H2"):
        return f"{prec} {target_date.year}"
    if prec == "Y":
        return str(target_date.year)
    return target_date.strftime("%b %Y")


def _join_lines_bounded(lines: list[str], limit: int = 1020) -> str:
    out: list[str] = []
    total = 0
    for line in lines:
        add_len = len(line) + (1 if out else 0)
        if total + add_len > limit:
            break
        out.append(line)
        total += add_len
    return "\n".join(out)


def _is_eclipse_visible_in_ph(
    event_name_lower: str,
    event_date: date,
    eclipse_href: str,
    visible_eclipse_slugs: set[str],
    visible_eclipse_records: list[tuple[str, date]],
) -> bool:
    if eclipse_href and eclipse_href in visible_eclipse_slugs:
        return True
    ev_kind = "lunar" if "lunar" in event_name_lower else ("solar" if "solar" in event_name_lower else "")
    for kind, ec_date in visible_eclipse_records:
        if ev_kind and kind != ev_kind:
            continue
        if abs((event_date - ec_date).days) <= 1:
            return True
    return False


async def fetch_calendar_data(
    client: httpx.AsyncClient,
    *,
    country: str = "philippines",
    lookahead_days: int = 90,
    tz_name: str = "Asia/Manila",
    today_local: date | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, str]]]:
    sights_resp, eclipse_resp = await asyncio.gather(
        client.get("https://www.timeanddate.com/astronomy/sights-to-see.html", headers=HEADERS, follow_redirects=True),
        client.get(f"https://www.timeanddate.com/eclipse/in/{country}", headers=HEADERS, follow_redirects=True),
    )
    sights_resp.raise_for_status()

    visible_eclipse_slugs: set[str] = set()
    visible_eclipse_records: list[tuple[str, date]] = []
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
            ec_kind = m_slug.group(1)
            ec_year = int(m_slug.group(2))
            ec_mon = FULL_MONTH_MAP.get(m_slug.group(3)) or MONTH_MAP.get(m_slug.group(3)[:3])
            ec_day = int(m_slug.group(4))
            visible_eclipse_slugs.add(href_low)
            if ec_mon:
                try:
                    visible_eclipse_records.append((ec_kind, date(ec_year, ec_mon, ec_day)))
                except ValueError:
                    pass
            if href_low in seen_eclipses:
                continue
            label = a.get_text(" ", strip=True)
            if not label or len(label) < 6:
                continue
            seen_eclipses.add(href_low)
            mon_name = m_slug.group(3).title()
            ph_eclipses.append(
                {
                    "date": f"{mon_name[:3]} {ec_day}, {ec_year}",
                    "type": label,
                    "url": f"https://www.timeanddate.com{href}",
                }
            )
            if len(ph_eclipses) >= 5:
                break

    soup = BeautifulSoup(sights_resp.text, "html.parser")
    ref_today = today_local or datetime.now(ZoneInfo(tz_name)).date()
    current_year = ref_today.year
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
            event_date = date(current_year, mon, day)
        except ValueError:
            continue

        days_away = (event_date - ref_today).days
        if days_away < 0 or days_away > lookahead_days:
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
            is_vis = _is_eclipse_visible_in_ph(
                low, event_date, eclipse_href, visible_eclipse_slugs, visible_eclipse_records
            )
            ph_status = "✅ Viewable in PH" if is_vis else "❌ Not visible in PH"
        elif "meteor" in low:
            ph_status = "✅ Viewable in PH (after midnight PHT)"
        elif "new moon" in low:
            ph_status = "🌑 Dark-sky window (best PH stargazing)"
        elif any(
            k in low
            for k in (
                "full moon",
                "super",
                "moon",
                "venus",
                "mars",
                "jupiter",
                "saturn",
                "mercury",
                "conjunction",
                "elongation",
                "opposition",
            )
        ):
            ph_status = "✅ Viewable in PH (clear skies)"
        else:
            ph_status = "🌐 Global sky milestone"

        date_lbl = f"{m_date.group(1)} {day}" + (f"–{day_end}" if day_end else "")
        events.append(
            {
                "month_key": event_date.strftime("%B %Y"),
                "date_iso": event_date.isoformat(),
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


def _load_ll2_cache() -> dict[str, Any] | None:
    if not CACHE_FILE.exists():
        return None
    try:
        data = json.loads(CACHE_FILE.read_text(encoding="utf-8"))
        if time.time() - float(data.get("fetched_at", 0)) < LL2_CACHE_TTL_SEC:
            return data
    except Exception:
        return None
    return None


def _save_ll2_cache(payload: dict[str, Any]) -> None:
    try:
        CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
        CACHE_FILE.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    except Exception:
        pass


def _enrich_mission_note(name: str, fallback_desc: str = "") -> str:
    low = name.lower()
    for key, note in MISSION_NOTES:
        if key in low:
            return note
    return clean_text(fallback_desc, 85) if fallback_desc else ""


def _parse_iso_date(raw: str) -> date | None:
    if not raw or len(raw) < 10:
        return None
    try:
        return date.fromisoformat(raw[:10])
    except ValueError:
        return None


async def fetch_space_missions(
    client: httpx.AsyncClient,
    *,
    tz_name: str = "Asia/Manila",
    custom_milestones: list[dict[str, Any]] | None = None,
    today_local: date | None = None,
    use_cache: bool = True,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Fetch upcoming lunar/Artemis launches and deep-space milestones from Launch Library 2 + curated milestones."""
    ref_today = today_local or datetime.now(ZoneInfo(tz_name)).date()
    live_launches: list[dict[str, Any]] = []
    live_events: list[dict[str, Any]] = []

    cached = _load_ll2_cache() if use_cache else None
    if cached:
        live_launches = cached.get("launches", [])
        live_events = cached.get("events", [])
    else:
        queries = [
            ("events", f"{LL2_BASE}/event/upcoming/?limit=20"),
            ("launches", f"{LL2_BASE}/launch/upcoming/?search=Artemis&limit=6"),
            ("launches", f"{LL2_BASE}/launch/upcoming/?search=lunar&limit=10"),
            ("launches", f"{LL2_BASE}/launch/upcoming/?search=Moon&limit=6"),
            ("launches", f"{LL2_BASE}/launch/upcoming/?search=Griffin&limit=3"),
            ("launches", f"{LL2_BASE}/launch/upcoming/?search=Nova-C&limit=4"),
            ("launches", f"{LL2_BASE}/launch/upcoming/?search=Chang%27e&limit=3"),
        ]
        seen_launch_ids: set[str] = set()
        seen_event_ids: set[str] = set()
        fetched_any = False

        for kind, url in queries:
            try:
                resp = await client.get(url, headers={"User-Agent": "DiscordFeedHub/0.3"})
                if resp.status_code == 429:
                    break
                if resp.status_code != 200:
                    continue
                fetched_any = True
                for item in resp.json().get("results", []):
                    iid = str(item.get("id") or "")
                    if kind == "launches":
                        if iid and iid in seen_launch_ids:
                            continue
                        seen_launch_ids.add(iid)
                        live_launches.append(item)
                    else:
                        if iid and iid in seen_event_ids:
                            continue
                        seen_event_ids.add(iid)
                        live_events.append(item)
                await asyncio.sleep(0.2)
            except Exception:
                continue

        if fetched_any:
            _save_ll2_cache(
                {
                    "fetched_at": time.time(),
                    "launches": live_launches,
                    "events": live_events,
                }
            )
        elif CACHE_FILE.exists():
            # Fall back to stale cache if LL2 was temporarily rate-limited
            try:
                stale = json.loads(CACHE_FILE.read_text(encoding="utf-8"))
                live_launches = stale.get("launches", [])
                live_events = stale.get("events", [])
            except Exception:
                pass

    lunar_items: list[dict[str, Any]] = []
    deep_space_items: list[dict[str, Any]] = []
    seen_names: set[str] = set()

    # 1. Process live LL2 lunar & Artemis launches
    for ln in live_launches:
        raw_name = str(ln.get("name") or "").strip()
        if not raw_name:
            continue
        # Clean "Rocket | Mission" -> keep mission title crisp
        parts = [p.strip() for p in raw_name.split("|", 1)]
        mission_name = parts[1] if len(parts) == 2 else raw_name
        rocket_name = parts[0] if len(parts) == 2 else ""

        dt = _parse_iso_date(str(ln.get("net") or ""))
        if not dt:
            continue
        days_away = (dt - ref_today).days
        if days_away < -1 or days_away > 900:
            continue

        # Only include lunar/Artemis launches (skip unrelated launches that happen to mention "moon")
        low = raw_name.lower()
        orbit_abbrev = str(((ln.get("mission") or {}).get("orbit") or {}).get("abbrev") or "").upper()
        is_lunar = (
            orbit_abbrev in ("LO", "TLI", "LLO")
            or any(k in low for k in ("artemis", "lunar", "moon", "griffin", "nova-c", "chang'e", "viper", "lupex", "blue ghost"))
        )
        if not is_lunar:
            continue

        norm_key = re.sub(r"[^a-z0-9]+", " ", mission_name.lower()).strip()
        if norm_key in seen_names:
            continue
        seen_names.add(norm_key)

        prec = str((ln.get("net_precision") or {}).get("abbrev") or "M").upper()
        slug = str(ln.get("slug") or "").strip()
        web_url = f"https://spacelaunchnow.me/launch/{slug}" if slug else "https://spacelaunchnow.me/launch/upcoming/"
        mission_desc = str((ln.get("mission") or {}).get("description") or "")
        note = _enrich_mission_note(mission_name, mission_desc)
        if rocket_name and rocket_name.lower() not in note.lower():
            note = f"{rocket_name} · {note}" if note else rocket_name

        lunar_items.append(
            {
                "name": mission_name,
                "date_iso": dt.isoformat(),
                "date_label": _format_mission_date(dt, prec),
                "days_away": days_away,
                "precision": prec,
                "countdown": _format_countdown(days_away, prec),
                "icon": _mission_icon(low, "lunar"),
                "note": note[:95],
                "url": web_url,
                "achieved": False,
                "source": "live",
            }
        )

    # 2. Process live LL2 deep-space & telescope events (skip routine ISS/Starliner/Dream Chaser noise)
    skip_event_terms = ("starliner", "dream chaser", "crs-", "progress", "soyuz", "crew-", "axiom")
    keep_event_types = ("flyby", "orbital insertion", "spacecraft landing", "press event", "spacecraft event")
    for ev in live_events:
        ev_name = str(ev.get("name") or "").strip()
        if not ev_name:
            continue
        low = ev_name.lower()
        if any(s in low for s in skip_event_terms):
            continue
        # Skip stale Europa Clipper 2026-12-31 placeholder (actual Earth flyby completed Dec 3, 2026)
        if "europa clipper earth flyby" in low and str(ev.get("date") or "").startswith("2026-12-31"):
            continue
        ev_type = str((ev.get("type") or {}).get("name") or "").lower()
        if ev_type and not any(k in ev_type for k in keep_event_types):
            continue

        dt = _parse_iso_date(str(ev.get("date") or ""))
        if not dt:
            continue
        days_away = (dt - ref_today).days
        if days_away < 0 or days_away > 900:
            continue

        norm_key = re.sub(r"[^a-z0-9]+", " ", low).strip()
        if norm_key in seen_names:
            continue
        seen_names.add(norm_key)

        slug = str(ev.get("slug") or "").strip()
        ev_url = (
            str(ev.get("news_url") or "").strip()
            or (f"https://spacelaunchnow.me/event/{slug}" if slug else "https://spacelaunchnow.me/event/upcoming/")
        )
        # Events on Dec 31 with 00:00:00Z in LL2 are usually year/month placeholders
        raw_dt_str = str(ev.get("date") or "")
        prec = "Y" if raw_dt_str.endswith("-12-31T00:00:00Z") else "DAY"
        desc = clean_text(str(ev.get("description") or ""), 90)
        deep_space_items.append(
            {
                "name": ev_name,
                "date_iso": dt.isoformat(),
                "date_label": _format_mission_date(dt, prec),
                "days_away": days_away,
                "precision": prec,
                "countdown": _format_countdown(days_away, prec),
                "icon": _mission_icon(low, "deep_space"),
                "note": desc,
                "url": ev_url,
                "achieved": False,
                "source": "live",
            }
        )

    # 3. Merge curated milestones (Voyager 1 1-light-day, BepiColombo, Roman, Tianwen-2 + lunar fallbacks)
    all_live_text = " ".join(m["name"].lower() for m in (lunar_items + deep_space_items))
    curated = list(DEFAULT_SPACE_MILESTONES) + list(custom_milestones or [])

    for cm in curated:
        dt = _parse_iso_date(str(cm.get("date") or ""))
        if not dt:
            continue
        days_away = (dt - ref_today).days
        keep_recent = int(cm.get("keep_recent_days", 0))
        if days_away < -keep_recent or days_away > 900:
            continue

        match_keys = [str(k).lower() for k in cm.get("match_keys", [])]
        if cm.get("fallback_only") and match_keys and any(k in all_live_text for k in match_keys):
            continue

        name = str(cm["name"]).strip()
        norm_key = re.sub(r"[^a-z0-9]+", " ", name.lower()).strip()
        if norm_key in seen_names:
            continue
        seen_names.add(norm_key)

        prec = str(cm.get("precision") or "DAY").upper()
        achieved = days_away < 0
        entry = {
            "name": name,
            "date_iso": dt.isoformat(),
            "date_label": _format_mission_date(dt, prec),
            "days_away": days_away,
            "precision": prec,
            "countdown": f"✅ Achieved {_format_countdown(days_away, prec)}" if achieved else _format_countdown(days_away, prec),
            "icon": str(cm.get("icon") or _mission_icon(name.lower(), str(cm.get("category", "deep_space")))),
            "note": str(cm.get("note") or ""),
            "url": str(cm.get("url") or "https://science.nasa.gov/"),
            "achieved": achieved,
            "source": "curated",
        }
        if str(cm.get("category", "")).lower() == "lunar":
            lunar_items.append(entry)
        else:
            deep_space_items.append(entry)

    # Sort: upcoming soonest first (exact dates before broad year placeholders on ties); recently achieved at top of deep-space
    prec_rank = {"SEC": 0, "MIN": 0, "HR": 0, "DAY": 0, "M": 1, "Q1": 2, "Q2": 2, "Q3": 2, "Q4": 2, "H1": 3, "H2": 3, "Y": 4}
    lunar_items.sort(key=lambda x: (x["date_iso"], prec_rank.get(x["precision"], 5)))
    deep_space_items.sort(key=lambda x: (0 if x["achieved"] else 1, x["date_iso"], prec_rank.get(x["precision"], 5)))

    return lunar_items[:8], deep_space_items[:8]


def _format_mission_line(m: dict[str, Any], max_note: int = 58) -> str:
    cd = m["countdown"]
    head = f"{m['icon']} **{m['date_label']}** *({cd})* — [{m['name']}]({m['url']})"
    note = clean_text(str(m.get("note") or ""), max_note)
    if note:
        return f"{head}\n↳ {note}"
    return head


def _embed_char_count(embed: dict[str, Any]) -> int:
    total = (
        len(str(embed.get("title") or ""))
        + len(str(embed.get("description") or ""))
        + len(str((embed.get("footer") or {}).get("text") or ""))
    )
    for f in embed.get("fields", []):
        total += len(str(f.get("name") or "")) + len(str(f.get("value") or ""))
    return total


def _enforce_total_budget(embeds: list[dict[str, Any]], max_total: int = 5600) -> list[dict[str, Any]]:
    """Guarantee total embed character count stays safely under Discord's 6000-char limit."""
    while sum(_embed_char_count(e) for e in embeds) > max_total:
        # Trim the longest field by removing its last item block (2 lines or 1 line)
        longest: tuple[int, dict[str, Any]] | None = None
        for emb in embeds:
            for f in emb.get("fields", []):
                val = str(f.get("value") or "")
                if "\n" in val and (longest is None or len(val) > longest[0]):
                    longest = (len(val), f)
        if not longest:
            break
        field = longest[1]
        lines = str(field["value"]).splitlines()
        if len(lines) <= 2:
            break
        # Drop last entry (if last line is a '↳ ' note, drop its header line too)
        if lines[-1].startswith("↳") and len(lines) >= 3:
            lines = lines[:-2]
        else:
            lines = lines[:-1]
        field["value"] = "\n".join(lines)
    return embeds


def build_calendar_embeds(
    events: list[dict[str, Any]],
    ph_eclipses: list[dict[str, str]],
    *,
    lunar_missions: list[dict[str, Any]] | None = None,
    deep_space_milestones: list[dict[str, Any]] | None = None,
    tz_name: str = "Asia/Manila",
    country: str = "philippines",
) -> list[dict]:
    now_local = datetime.now(ZoneInfo(tz_name))
    by_month: dict[str, list[dict[str, Any]]] = {}
    for ev in events:
        by_month.setdefault(ev["month_key"], []).append(ev)

    fields: list[dict[str, Any]] = []
    for month_name, month_events in list(by_month.items())[:3]:
        lines: list[str] = []
        for ev in month_events[:5]:
            cd = _format_countdown(ev["days_away"], "DAY")
            time_part = f" · `{ev['pht_time']}`" if ev["pht_time"] else ""
            lines.append(
                f"{ev['icon']} **{ev['date_label']}** *({cd})* — [{ev['name']}]({ev['url']}){time_part}\n"
                f"↳ {ev['ph_status']}"
            )
        fields.append({"name": f"📆 {month_name}", "value": _join_lines_bounded(lines, 780), "inline": False})

    main_embed = {
        "title": "📅 PH Sky & Space Calendar — Upcoming Celestial Events",
        "url": "https://www.timeanddate.com/astronomy/sights-to-see.html",
        "description": (
            "Live skywatch & spaceflight board with **PH visibility**, **PHT (UTC+8)** times, "
            "**Artemis/lunar missions**, and **deep-space milestones**. Refreshes 8 AM & 8 PM PHT."
        ),
        "color": 0x6366F1,
        "fields": fields or [{"name": "Upcoming", "value": "No events found in lookahead window.", "inline": False}],
        "footer": {"text": f"Last updated {now_local.strftime('%b %d, %Y · %I:%M %p PHT')}"},
    }

    embeds = [main_embed]

    # Embed 2: Upcoming Lunar, Artemis & Deep-Space Missions (split cleanly so Artemis & Voyager never get clipped)
    mission_fields: list[dict[str, Any]] = []
    if lunar_missions:
        artemis = [m for m in lunar_missions if "artemis" in m["name"].lower()]
        robotic_lunar = [m for m in lunar_missions if "artemis" not in m["name"].lower()]
        if artemis:
            mission_fields.append(
                {
                    "name": "👨‍🚀 Artemis Lunar Program",
                    "value": _join_lines_bounded([_format_mission_line(m, 58) for m in artemis[:4]], 760),
                    "inline": False,
                }
            )
        if robotic_lunar:
            mission_fields.append(
                {
                    "name": "🌕 Robotic Lunar Landers & Rovers",
                    "value": _join_lines_bounded([_format_mission_line(m, 54) for m in robotic_lunar[:5]], 920),
                    "inline": False,
                }
            )
    if deep_space_milestones:
        # Prioritize Voyager & upcoming deep-space milestones so Voyager 1 Sun milestone never gets dropped
        ds_top = list(deep_space_milestones[:5])
        for m in deep_space_milestones[5:]:
            if "voyager" in m["name"].lower() and m not in ds_top:
                ds_top[-1] = m
                break
        ds_lines = [_format_mission_line(m, 44) for m in ds_top]
        mission_fields.append(
            {
                "name": "🛰️ Deep-Space Milestones & Flybys",
                "value": _join_lines_bounded(ds_lines, 1015),
                "inline": False,
            }
        )
    if mission_fields:
        embeds.append(
            {
                "title": "🚀 Upcoming Lunar & Deep-Space Missions",
                "url": "https://spacelaunchnow.me/launch/upcoming/",
                "description": (
                    "Live schedule from **Launch Library 2** + **NASA / ESA / CNSA** deep-space milestones "
                    "(Artemis, CLPS lunar landers, Voyager 1, BepiColombo, Roman, Tianwen-2)."
                ),
                "color": 0x0EA5E9,
                "fields": mission_fields,
                "footer": {"text": f"Mission tracker synced {now_local.strftime('%b %d, %Y · %I:%M %p PHT')}"},
            }
        )

    # Embed 3: Next confirmed PH eclipses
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

    return _enforce_total_budget(embeds, max_total=5750)


def build_daily_pulse_embed(
    events: list[dict[str, Any]],
    lunar_missions: list[dict[str, Any]],
    deep_space_milestones: list[dict[str, Any]],
    *,
    tz_name: str = "Asia/Manila",
) -> dict[str, Any]:
    now_local = datetime.now(ZoneInfo(tz_name))
    today_label = now_local.strftime("%b %d, %Y")

    imminent_lines: list[str] = []
    for ev in events:
        if ev["days_away"] <= 1:
            cd = _format_countdown(ev["days_away"], "DAY")
            imminent_lines.append(f"🚨 **{cd}:** {ev['icon']} [{ev['name']}]({ev['url']}) — {ev['ph_status']}")
    for m in (lunar_missions + deep_space_milestones):
        if not m.get("achieved") and m.get("precision") in ("SEC", "MIN", "HR", "DAY") and 0 <= m["days_away"] <= 2:
            cd = _format_countdown(m["days_away"], "DAY")
            imminent_lines.append(f"🚨 **{cd}:** {m['icon']} [{m['name']}]({m['url']})")

    next_sky = [
        f"{ev['icon']} **{ev['date_label']}** *({_format_countdown(ev['days_away'], 'DAY')})* — [{ev['name']}]({ev['url']})"
        for ev in events[:3]
    ]
    upcoming_deep = [m for m in deep_space_milestones if not m.get("achieved")]
    upcoming_deep.sort(key=lambda x: x["date_iso"])
    upcoming_lunar = [m for m in lunar_missions if not m.get("achieved")]
    upcoming_lunar.sort(key=lambda x: x["date_iso"])

    next_space = [
        f"{m['icon']} **{m['date_label']}** *({m['countdown']})* — [{m['name']}]({m['url']})"
        for m in (upcoming_deep[:2] + upcoming_lunar[:2])
    ]
    # Add Voyager 1 next milestone if not already in top 2
    voyager_next = next((m for m in upcoming_deep if "voyager" in m["name"].lower()), None)
    if voyager_next and all(voyager_next["name"] not in line for line in next_space):
        next_space.append(
            f"{voyager_next['icon']} **{voyager_next['date_label']}** *({voyager_next['countdown']})* — [{voyager_next['name']}]({voyager_next['url']})"
        )
    artemis_next = next((m for m in upcoming_lunar if "artemis" in m["name"].lower()), None)
    if artemis_next and all(artemis_next["name"] not in line for line in next_space):
        next_space.append(
            f"{artemis_next['icon']} **{artemis_next['date_label']}** *({artemis_next['countdown']})* — [{artemis_next['name']}]({artemis_next['url']})"
        )

    fields: list[dict[str, Any]] = []
    if imminent_lines:
        fields.append({"name": "⚡ Happening Soon", "value": _join_lines_bounded(imminent_lines, 1000), "inline": False})
    if next_sky:
        fields.append({"name": "🌌 Next Up in PH Skies", "value": _join_lines_bounded(next_sky, 1000), "inline": False})
    if next_space:
        fields.append({"name": "🚀 Next Space & Lunar Milestones", "value": _join_lines_bounded(next_space, 1000), "inline": False})

    return {
        "title": f"🔭 Sky & Space Update — {today_label}",
        "description": "Pinned master schedule above has been refreshed with the latest PH skywatch dates, Artemis/lunar launches, and deep-space milestones.",
        "color": 0x10B981 if not imminent_lines else 0xF59E0B,
        "fields": fields,
        "footer": {"text": f"Synced {now_local.strftime('%b %d, %Y · %I:%M %p PHT')} · Next auto-refresh at 8 AM / 8 PM PHT"},
    }


def _thread_matches(thread_name_actual: str, desired_name: str) -> bool:
    a = thread_name_actual.strip().lower()
    d = desired_name.strip().lower()
    return a == d or a.startswith("📅 ph sky")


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
    thread_name = str(cal_cfg.get("thread_name", "📅 PH Sky & Space Calendar (Events & Missions)")).strip()
    country = str(cal_cfg.get("country", "philippines")).strip().lower()
    lookahead_days = int(cal_cfg.get("lookahead_days", 90))
    include_missions = bool(cal_cfg.get("include_space_missions", True))
    daily_pulse = bool(cal_cfg.get("daily_pulse", True))
    custom_milestones = cal_cfg.get("custom_milestones", []) or []
    tz_name = config.get("settings", {}).get("timezone", "Asia/Manila")

    async with httpx.AsyncClient(
        timeout=httpx.Timeout(connect=10.0, read=15.0, write=10.0, pool=10.0)
    ) as client:
        events, ph_eclipses = await fetch_calendar_data(
            client, country=country, lookahead_days=lookahead_days, tz_name=tz_name
        )
        lunar_missions: list[dict[str, Any]] = []
        deep_space: list[dict[str, Any]] = []
        if include_missions:
            lunar_missions, deep_space = await fetch_space_missions(
                client, tz_name=tz_name, custom_milestones=custom_milestones
            )

        embeds = build_calendar_embeds(
            events,
            ph_eclipses,
            lunar_missions=lunar_missions,
            deep_space_milestones=deep_space,
            tz_name=tz_name,
            country=country,
        )
        pulse_embed = build_daily_pulse_embed(
            events, lunar_missions, deep_space, tz_name=tz_name
        )

        if dry_run:
            return {
                "events": len(events),
                "eclipses": len(ph_eclipses),
                "lunar_missions": len(lunar_missions),
                "deep_space": len(deep_space),
                "dry_run": True,
            }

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
        existing_name = ""
        active_resp = await rest._request_with_retry(
            client, "GET", f"{API_BASE}/guilds/{rest.guild_id}/threads/active", headers=headers
        )
        for th in active_resp.json().get("threads", []):
            if th.get("parent_id") == parent_id and _thread_matches(th.get("name", ""), thread_name):
                thread_id = th["id"]
                existing_name = th.get("name", "")
                break

        if not thread_id:
            arch_resp = await rest._request_with_retry(
                client, "GET", f"{API_BASE}/channels/{parent_id}/threads/archived/public", headers=headers
            )
            for th in arch_resp.json().get("threads", []):
                if _thread_matches(th.get("name", ""), thread_name):
                    thread_id = th["id"]
                    existing_name = th.get("name", "")
                    await rest._request_with_retry(
                        client,
                        "PATCH",
                        f"{API_BASE}/channels/{thread_id}",
                        headers=headers,
                        json_body={
                            "name": thread_name[:100],
                            "archived": False,
                            "auto_archive_duration": 10080,
                        },
                    )
                    existing_name = thread_name[:100]
                    break

        # 2. Create public thread if missing, or rename existing thread if configured title evolved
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
        elif existing_name.strip() != thread_name[:100]:
            try:
                await rest._request_with_retry(
                    client,
                    "PATCH",
                    f"{API_BASE}/channels/{thread_id}",
                    headers=headers,
                    json_body={"name": thread_name[:100], "auto_archive_duration": 10080},
                )
            except Exception:
                pass

        # 3. Edit existing pinned master calendar message in place, or post & pin it
        me_resp = await rest._request_with_retry(client, "GET", f"{API_BASE}/users/@me", headers=headers)
        bot_id = me_resp.json()["id"]

        msgs_resp = await rest._request_with_retry(
            client, "GET", f"{API_BASE}/channels/{thread_id}/messages?limit=25", headers=headers
        )
        msgs = msgs_resp.json()
        cal_msg = next(
            (
                m
                for m in msgs
                if m.get("author", {}).get("id") == bot_id
                and m.get("embeds")
                and str(m["embeds"][0].get("title", "")).startswith("📅 PH Sky")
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

        # 4. Post/update a visible daily pulse reply so Discord bumps thread activity & never auto-archives
        pulse_action = "skipped"
        if daily_pulse:
            pulse_title = pulse_embed["title"]
            bot_pulses = [
                m
                for m in msgs
                if m.get("author", {}).get("id") == bot_id
                and m.get("embeds")
                and str(m["embeds"][0].get("title", "")).startswith("🔭 Sky & Space Update")
            ]
            today_pulse = next(
                (m for m in bot_pulses if m["embeds"][0].get("title") == pulse_title),
                None,
            )
            if today_pulse:
                await rest._request_with_retry(
                    client,
                    "PATCH",
                    f"{API_BASE}/channels/{thread_id}/messages/{today_pulse['id']}",
                    headers=headers,
                    json_body={"embeds": [pulse_embed]},
                )
                pulse_action = "updated_today"
            else:
                await rest._request_with_retry(
                    client,
                    "POST",
                    f"{API_BASE}/channels/{thread_id}/messages",
                    headers=headers,
                    json_body={"embeds": [pulse_embed]},
                )
                pulse_action = "posted_new"

                # Prune older bot pulse replies (keep latest 3 old ones + today's) so thread stays tidy
                for old_p in bot_pulses[3:]:
                    try:
                        await rest._request_with_retry(
                            client,
                            "DELETE",
                            f"{API_BASE}/channels/{thread_id}/messages/{old_p['id']}",
                            headers=headers,
                        )
                    except Exception:
                        pass

        return {
            "thread_id": thread_id,
            "thread_name": thread_name,
            "created_thread": created_thread,
            "action": action,
            "pulse_action": pulse_action,
            "events": len(events),
            "eclipses": len(ph_eclipses),
            "lunar_missions": len(lunar_missions),
            "deep_space": len(deep_space),
        }
