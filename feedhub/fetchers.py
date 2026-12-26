"""Modular async feed adapters for RSS, Reddit, HN, GitHub Trending, NASA APOD, Spaceflight, CISA KEV, HF Papers, USGS, and AniList."""

from __future__ import annotations

import asyncio
import html
import os
import random
import re
import xml.etree.ElementTree as ET
from calendar import timegm
from datetime import datetime, timedelta, timezone
from typing import Any

from urllib.parse import urljoin

import feedparser
import httpx
from bs4 import BeautifulSoup

from feedhub.models import FeedItem

USER_AGENT = "DiscordFeedHub/0.2 (+https://github.com/personal-feed-hub)"
IMAGE_EXT_RE = re.compile(r"\.(png|jpe?g|gif|webp)(\?.*)?$", re.IGNORECASE)
TAG_RE = re.compile(r"<[^>]+>")
FEED_WATERMARK_RE = re.compile(r"\s*\(Feed generated with FetchRSS\s*\)\s*", re.IGNORECASE)
DEAD_SOCIAL_POST_RE = re.compile(
    r"(this content isn['’]t available right now|when this happens, it['’]s usually because the owner|"
    r"log in or sign up to view|content not found)",
    re.IGNORECASE,
)
REDDIT_SEM = asyncio.Semaphore(2)
_REDDIT_OAUTH_TOKEN: tuple[str, float] | None = None
TRANSIENT_FETCH_ERRORS = (httpx.TransportError, OSError)
RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


async def _get_reddit_oauth_token(client: httpx.AsyncClient) -> str | None:
    global _REDDIT_OAUTH_TOKEN
    cid = os.getenv("REDDIT_CLIENT_ID", "").strip()
    csec = os.getenv("REDDIT_CLIENT_SECRET", "").strip()
    if not cid or not csec:
        return None
    now = datetime.now(timezone.utc).timestamp()
    if _REDDIT_OAUTH_TOKEN and _REDDIT_OAUTH_TOKEN[1] > now + 60:
        return _REDDIT_OAUTH_TOKEN[0]
    resp = await client.post(
        "https://www.reddit.com/api/v1/access_token",
        auth=(cid, csec),
        data={"grant_type": "client_credentials"},
        headers={"User-Agent": USER_AGENT},
    )
    if resp.status_code != 200:
        return None
    data = resp.json()
    tok = data.get("access_token")
    exp = now + float(data.get("expires_in", 3600))
    if tok:
        _REDDIT_OAUTH_TOKEN = (tok, exp)
    return tok


def clean_text(raw: str, max_len: int = 280) -> str:
    if not raw:
        return ""
    text = TAG_RE.sub(" ", html.unescape(raw))
    text = re.sub(r"\s+", " ", text).strip()
    if len(text) > max_len:
        return text[: max_len - 1].rstrip() + "…"
    return text


def parse_entry_time(entry: Any) -> datetime:
    for key in ("published_parsed", "updated_parsed"):
        val = entry.get(key)
        if val:
            try:
                return datetime.fromtimestamp(timegm(val), tz=timezone.utc)
            except Exception:
                pass
    return datetime.now(timezone.utc)


def extract_rss_image(entry: Any) -> str:
    for media in entry.get("media_content", []) or []:
        url = media.get("url", "")
        if url and (media.get("medium") == "image" or IMAGE_EXT_RE.search(url)):
            return url
    for thumb in entry.get("media_thumbnail", []) or []:
        if thumb.get("url"):
            return thumb["url"]
    for link in entry.get("links", []) or []:
        if str(link.get("type", "")).startswith("image/") and link.get("href"):
            return link["href"]
    return ""


async def fetch_rss(client: httpx.AsyncClient, feed: dict, channel_name: str, category_name: str) -> list[FeedItem]:
    url_raw = (feed.get("url") or "").strip()
    if not url_raw:
        return []
    resp = await client.get(url_raw, follow_redirects=True)
    resp.raise_for_status()
    parsed = feedparser.parse(resp.text)
    hot_kw = tuple(feed.get("hot_keywords", []))
    must_contain = [k.lower() for k in feed.get("must_contain", [])]
    items: list[FeedItem] = []

    for entry in parsed.entries[:16]:
        title = clean_text(entry.get("title", ""), 220)
        url = (entry.get("link") or "").strip()
        if not title or not url:
            continue
        raw_summary = entry.get("summary") or entry.get("description") or ""
        summary = FEED_WATERMARK_RE.sub("", clean_text(raw_summary, 340)).strip()
        if DEAD_SOCIAL_POST_RE.search(f"{title} {summary}"):
            continue
        # Replace generic social bridge titles like "Photos from Page's post" with first line of post body
        if summary and (title.lower().startswith("photos from ") or title.lower().endswith("'s post")):
            first_line = FEED_WATERMARK_RE.sub(
                "", clean_text(re.split(r"<br\s*/?>|\n", raw_summary, maxsplit=1)[0], 180)
            ).strip()
            if len(first_line) >= 12:
                title = first_line
        if must_contain:
            haystack = f"{title} {summary}".lower()
            if not any(k in haystack for k in must_contain):
                continue
        item_id = (entry.get("id") or entry.get("guid") or url)[:180]
        items.append(
            FeedItem(
                feed_id=feed["id"],
                source_name=feed.get("name", feed["id"]),
                channel_name=channel_name,
                category_name=category_name,
                item_id=item_id,
                title=title,
                url=url,
                summary=summary,
                image_url=extract_rss_image(entry),
                published_at=parse_entry_time(entry),
                hot_keywords=hot_kw,
            )
        )
        if len(items) >= 12:
            break
    return items


async def fetch_reddit(client: httpx.AsyncClient, feed: dict, channel_name: str, category_name: str) -> list[FeedItem]:
    sub = feed["subreddit"]
    min_score = int(feed.get("min_score", 100))
    image_only = bool(feed.get("image_only", False))
    hot_kw = tuple(feed.get("hot_keywords", []))

    async with REDDIT_SEM:
        # 1. Image-only meme subreddits: use fast, zero-key meme-api.com first
        if image_only:
            m_resp = await client.get(f"https://meme-api.com/gimme/{sub}/12", follow_redirects=True)
            if m_resp.status_code == 200:
                memes = m_resp.json().get("memes", [])
                items: list[FeedItem] = []
                for m in memes:
                    if m.get("nsfw") or m.get("spoiler"):
                        continue
                    ups = int(m.get("ups") or 0)
                    img_url = (m.get("url") or "").strip()
                    if not img_url or ups < min(min_score, 300):
                        continue
                    post_link = (m.get("postLink") or img_url).strip()
                    pid = post_link.rstrip("/").split("/")[-1]
                    items.append(
                        FeedItem(
                            feed_id=feed["id"],
                            source_name=feed.get("name", f"r/{sub}"),
                            channel_name=channel_name,
                            category_name=category_name,
                            item_id=pid,
                            title=clean_text(m.get("title", "Meme"), 230),
                            url=post_link,
                            image_url=img_url,
                            score=ups,
                            published_at=datetime.now(timezone.utc),
                            hot_keywords=hot_kw,
                            extra={"hot_skip": True},
                        )
                    )
                if items:
                    return items

        # 2. Optional official Reddit OAuth (if user adds free REDDIT_CLIENT_ID/SECRET)
        token = await _get_reddit_oauth_token(client)
        posts: list[dict] = []
        if token:
            o_resp = await client.get(
                f"https://oauth.reddit.com/r/{sub}/hot?limit=25&raw_json=1",
                headers={"Authorization": f"Bearer {token}", "User-Agent": USER_AGENT},
            )
            if o_resp.status_code == 200:
                posts = [c.get("data", {}) for c in o_resp.json().get("data", {}).get("children", [])]

        # 3. Default zero-key backend: Arctic Shift live Reddit index (real scores + comments)
        if not posts:
            after_ts = int((datetime.now(timezone.utc) - timedelta(hours=48)).timestamp())
            a_resp = None
            for attempt, params in enumerate(
                (
                    {"subreddit": sub, "after": after_ts, "limit": 60, "sort": "desc"},
                    {"subreddit": sub, "limit": 50, "sort": "desc"},
                    {"subreddit": sub, "limit": 30, "sort": "desc"},
                )
            ):
                a_resp = await client.get(
                    "https://arctic-shift.photon-reddit.com/api/posts/search",
                    params=params,
                )
                if a_resp.status_code == 200:
                    break
                if a_resp.status_code in (422, 429, 500, 502, 503):
                    await asyncio.sleep(0.8 * (attempt + 1))
            assert a_resp is not None
            a_resp.raise_for_status()
            posts = a_resp.json().get("data", [])
            posts.sort(key=lambda p: int(p.get("score") or 0), reverse=True)
            await asyncio.sleep(0.35)

    items = []
    exclude_flairs = {f.strip().lower() for f in feed.get("exclude_flairs", [])}
    for post in posts:
        if post.get("stickied") or post.get("over_18") or post.get("removed_by_category"):
            continue
        flair_raw = str(post.get("link_flair_text") or "").strip()
        if exclude_flairs and flair_raw.lower() in exclude_flairs:
            continue
        score = int(post.get("score") or 0)
        comments = int(post.get("num_comments") or 0)
        if score < min_score:
            continue

        direct_url = (post.get("url_overridden_by_dest") or post.get("url") or "").strip()
        permalink_path = post.get("permalink") or f"/r/{sub}/comments/{post.get('id', '')}/"
        permalink = (
            permalink_path
            if permalink_path.startswith("http")
            else f"https://www.reddit.com{permalink_path}"
        )

        image_url = ""
        if IMAGE_EXT_RE.search(direct_url):
            image_url = direct_url
        else:
            preview_imgs = (post.get("preview") or {}).get("images", [])
            if preview_imgs:
                image_url = html.unescape(preview_imgs[0].get("source", {}).get("url", ""))
            elif post.get("media_metadata"):
                for meta in (post.get("media_metadata") or {}).values():
                    if isinstance(meta, dict):
                        src_url = (meta.get("s") or {}).get("u") or ""
                        if src_url:
                            image_url = html.unescape(src_url)
                            break
            if not image_url:
                thumb = str(post.get("thumbnail") or "")
                if thumb.startswith("http"):
                    image_url = thumb

        if image_only and not image_url:
            continue

        created = float(post.get("created_utc") or datetime.now(timezone.utc).timestamp())
        selftext = clean_text(post.get("selftext") or "", 340)
        flair = post.get("link_flair_text") or ""

        items.append(
            FeedItem(
                feed_id=feed["id"],
                source_name=feed.get("name", f"r/{sub}"),
                channel_name=channel_name,
                category_name=category_name,
                item_id=str(post.get("id")),
                title=clean_text(post.get("title", ""), 230),
                url=permalink,
                summary=selftext,
                image_url=image_url,
                score=score,
                comments=comments,
                published_at=datetime.fromtimestamp(created, tz=timezone.utc),
                hot_keywords=hot_kw,
                extra={
                    "flair": flair,
                    "external_url": direct_url if direct_url != permalink else "",
                    "reddit_post_id": str(post.get("id") or ""),
                },
            )
        )
        if len(items) >= 12:
            break
    return items


async def fetch_hackernews(client: httpx.AsyncClient, feed: dict, channel_name: str, category_name: str) -> list[FeedItem]:
    min_score = int(feed.get("min_score", 150))
    top_resp = await client.get("https://hacker-news.firebaseio.com/v0/topstories.json")
    top_resp.raise_for_status()
    ids = top_resp.json()[:25]

    hn_sem = asyncio.Semaphore(6)

    async def get_one(story_id: int) -> dict | None:
        async with hn_sem:
            r = await client.get(f"https://hacker-news.firebaseio.com/v0/item/{story_id}.json")
            if r.status_code == 200:
                return r.json()
            return None

    stories = await asyncio.gather(*(get_one(i) for i in ids), return_exceptions=True)
    items: list[FeedItem] = []

    for st in stories:
        if not isinstance(st, dict) or st.get("type") != "story":
            continue
        score = int(st.get("score") or 0)
        if score < min_score:
            continue
        sid = str(st["id"])
        hn_link = f"https://news.ycombinator.com/item?id={sid}"
        url = (st.get("url") or hn_link).strip()
        created = float(st.get("time") or datetime.now(timezone.utc).timestamp())
        items.append(
            FeedItem(
                feed_id=feed["id"],
                source_name=feed.get("name", "Hacker News"),
                channel_name=channel_name,
                category_name=category_name,
                item_id=sid,
                title=clean_text(st.get("title", ""), 230),
                url=url,
                summary=f"HN Discussion: {hn_link}" if url != hn_link else "",
                score=score,
                comments=int(st.get("descendants") or 0),
                published_at=datetime.fromtimestamp(created, tz=timezone.utc),
            )
        )
    return items


async def fetch_github_trending(client: httpx.AsyncClient, feed: dict, channel_name: str, category_name: str) -> list[FeedItem]:
    since = feed.get("since", "daily")
    resp = await client.get(f"https://github.com/trending?since={since}", follow_redirects=True)
    resp.raise_for_status()
    soup = BeautifulSoup(resp.text, "html.parser")
    items: list[FeedItem] = []

    for article in soup.select("article.Box-row")[:10]:
        h2 = article.select_one("h2 a")
        if not h2:
            continue
        repo_path = "/".join(part.strip() for part in h2.get_text(" ", strip=True).split("/"))
        repo_url = "https://github.com" + h2.get("href", "").strip()
        desc_el = article.select_one("p")
        desc = clean_text(desc_el.get_text(" ", strip=True), 240) if desc_el else ""
        lang_el = article.select_one('[itemprop="programmingLanguage"]')
        lang = lang_el.get_text(strip=True) if lang_el else "Unknown"
        stars_today_el = article.select_one("span.d-inline-block.float-sm-right")
        stars_text = stars_today_el.get_text(" ", strip=True) if stars_today_el else ""
        stars_match = re.search(r"([\d,]+)", stars_text)
        stars_today = int(stars_match.group(1).replace(",", "")) if stars_match else 0

        items.append(
            FeedItem(
                feed_id=feed["id"],
                source_name=feed.get("name", "GitHub Trending"),
                channel_name=channel_name,
                category_name=category_name,
                item_id=repo_path.lower(),
                title=f"{repo_path} ({lang}) — {stars_text}" if stars_text else f"{repo_path} ({lang})",
                url=repo_url,
                summary=desc,
                score=stars_today,
                published_at=datetime.now(timezone.utc),
            )
        )
    return items


async def fetch_nasa_apod(client: httpx.AsyncClient, feed: dict, channel_name: str, category_name: str) -> list[FeedItem]:
    api_key = os.getenv("NASA_API_KEY", "DEMO_KEY").strip() or "DEMO_KEY"
    today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    try:
        resp = await client.get(f"https://api.nasa.gov/planetary/apod?api_key={api_key}", timeout=8.0)
        if resp.status_code != 200:
            raise RuntimeError(f"NASA APOD HTTP {resp.status_code}")
        data = resp.json()
        date_str = data.get("date", today_str)
        title = f"NASA APOD ({date_str}): {data.get('title', 'Astronomy Picture of the Day')}"
        img = data.get("url", "") if data.get("media_type") == "image" else data.get("thumbnail_url", "")
        apod_page = f"https://apod.nasa.gov/apod/ap{date_str.replace('-', '')[2:]}.html"
        summary = clean_text(data.get("explanation", ""), 320)
    except Exception:
        # Fallback to official NASA Science APOD web page when api.nasa.gov DEMO_KEY rate-limits
        page_resp = await client.get("https://science.nasa.gov/apod/", follow_redirects=True, timeout=12.0)
        page_resp.raise_for_status()
        soup = BeautifulSoup(page_resp.text, "html.parser")
        main_el = soup.select_one("main") or soup
        h2 = main_el.select_one("h2")
        apod_title = clean_text(h2.get_text(" ", strip=True), 180) if h2 else "Astronomy Picture of the Day"
        img = ""
        for im in main_el.select("img"):
            src = (im.get("src") or "").strip()
            if "/apod/" in src.lower() or "dynamicimage" in src.lower():
                img = src
                break
        summary = ""
        for p in main_el.select("p"):
            txt = p.get_text(" ", strip=True)
            if txt.lower().startswith("explanation:"):
                summary = clean_text(txt[len("explanation:"):].strip(), 320)
                break
        date_str = today_str
        title = f"NASA APOD ({date_str}): {apod_title}"
        apod_page = "https://science.nasa.gov/apod/"

    return [
        FeedItem(
            feed_id=feed["id"],
            source_name="NASA APOD",
            channel_name=channel_name,
            category_name=category_name,
            item_id=date_str,
            title=title,
            url=apod_page,
            summary=summary,
            image_url=img,
            published_at=datetime.now(timezone.utc),
        )
    ]


async def fetch_spaceflight_news(client: httpx.AsyncClient, feed: dict, channel_name: str, category_name: str) -> list[FeedItem]:
    resp = await client.get("https://api.spaceflightnewsapi.net/v4/articles/?limit=8")
    resp.raise_for_status()
    results = resp.json().get("results", [])
    items: list[FeedItem] = []
    for art in results:
        pub_str = art.get("published_at") or ""
        try:
            pub_dt = datetime.fromisoformat(pub_str.replace("Z", "+00:00"))
        except Exception:
            pub_dt = datetime.now(timezone.utc)
        items.append(
            FeedItem(
                feed_id=feed["id"],
                source_name=art.get("news_site") or "Spaceflight News",
                channel_name=channel_name,
                category_name=category_name,
                item_id=str(art.get("id")),
                title=clean_text(art.get("title", ""), 220),
                url=art.get("url", ""),
                summary=clean_text(art.get("summary", ""), 260),
                image_url=art.get("image_url") or "",
                published_at=pub_dt,
            )
        )
    return items


async def fetch_cisa_kev(client: httpx.AsyncClient, feed: dict, channel_name: str, category_name: str) -> list[FeedItem]:
    resp = await client.get("https://www.cisa.gov/sites/default/files/feeds/known_exploited_vulnerabilities.json")
    resp.raise_for_status()
    vulns = resp.json().get("vulnerabilities", [])
    vulns.sort(key=lambda v: v.get("dateAdded", ""), reverse=True)
    cutoff = (datetime.now(timezone.utc) - timedelta(days=7)).strftime("%Y-%m-%d")
    items: list[FeedItem] = []

    for v in vulns[:10]:
        added = v.get("dateAdded", "")
        if added < cutoff:
            continue
        cve = v.get("cveID", "CVE")
        try:
            pub_dt = datetime.strptime(added, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        except Exception:
            pub_dt = datetime.now(timezone.utc)
        items.append(
            FeedItem(
                feed_id=feed["id"],
                source_name="CISA KEV",
                channel_name=channel_name,
                category_name=category_name,
                item_id=cve,
                title=f"{cve}: {v.get('vendorProject', '')} {v.get('product', '')} — {v.get('vulnerabilityName', '')}",
                url=f"https://nvd.nist.gov/vuln/detail/{cve}",
                summary=clean_text(f"{v.get('shortDescription', '')} Action: {v.get('requiredAction', '')}", 300),
                published_at=pub_dt,
            )
        )
    return items


async def fetch_hf_papers(client: httpx.AsyncClient, feed: dict, channel_name: str, category_name: str) -> list[FeedItem]:
    min_score = int(feed.get("min_score", 15))
    resp = await client.get("https://huggingface.co/api/daily_papers")
    resp.raise_for_status()
    papers = resp.json()
    items: list[FeedItem] = []

    for entry in papers[:15]:
        paper = entry.get("paper", {})
        upvotes = int(paper.get("upvotes") or 0)
        if upvotes < min_score:
            continue
        pid = paper.get("id", "")
        pub_str = entry.get("publishedAt") or paper.get("publishedAt") or ""
        try:
            pub_dt = datetime.fromisoformat(pub_str.replace("Z", "+00:00"))
        except Exception:
            pub_dt = datetime.now(timezone.utc)
        items.append(
            FeedItem(
                feed_id=feed["id"],
                source_name="HuggingFace Daily Papers",
                channel_name=channel_name,
                category_name=category_name,
                item_id=pid,
                title=clean_text(entry.get("title") or paper.get("title") or "", 220),
                url=f"https://huggingface.co/papers/{pid}",
                summary=clean_text(entry.get("summary") or paper.get("summary") or "", 260),
                image_url=entry.get("thumbnail") or "",
                score=upvotes,
                comments=int(entry.get("numComments") or 0),
                published_at=pub_dt,
            )
        )
    return items


async def fetch_usgs_quakes(client: httpx.AsyncClient, feed: dict, channel_name: str, category_name: str) -> list[FeedItem]:
    start = (datetime.now(timezone.utc) - timedelta(days=3)).strftime("%Y-%m-%dT%H:%M:%S")
    params = {
        "format": "geojson",
        "starttime": start,
        "minmagnitude": feed.get("min_magnitude", 4.5),
        "minlatitude": feed.get("min_lat", 4.5),
        "maxlatitude": feed.get("max_lat", 21.5),
        "minlongitude": feed.get("min_lon", 116.0),
        "maxlongitude": feed.get("max_lon", 127.5),
        "orderby": "time",
        "limit": 10,
    }
    resp = await client.get("https://earthquake.usgs.gov/fdsnws/event/1/query", params=params)
    resp.raise_for_status()
    feats = resp.json().get("features", [])
    items: list[FeedItem] = []

    for f in feats:
        props = f.get("properties", {})
        coords = f.get("geometry", {}).get("coordinates", [0, 0, 0])
        mag = float(props.get("mag") or 0.0)
        place = props.get("place") or "Philippines Region"
        ts_ms = props.get("time")
        pub_dt = (
            datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)
            if ts_ms
            else datetime.now(timezone.utc)
        )
        depth_km = coords[2] if len(coords) > 2 else 0
        items.append(
            FeedItem(
                feed_id=feed["id"],
                source_name="USGS PH Earthquake Monitor",
                channel_name=channel_name,
                category_name=category_name,
                item_id=str(f.get("id")),
                title=f"M{mag:.1f} Earthquake — {place}",
                url=props.get("url") or "https://earthquake.usgs.gov/",
                summary=f"Depth: {depth_km:.1f} km · Coordinates: {coords[1]:.2f}°N, {coords[0]:.2f}°E",
                published_at=pub_dt,
                extra={"magnitude": mag, "depth_km": depth_km},
            )
        )
    return items


async def fetch_anilist_trending(client: httpx.AsyncClient, feed: dict, channel_name: str, category_name: str) -> list[FeedItem]:
    query = """
    query {
      Page(page: 1, perPage: 6) {
        media(type: ANIME, sort: TRENDING_DESC) {
          id
          siteUrl
          averageScore
          trending
          episodes
          title { english romaji }
          coverImage { large }
          nextAiringEpisode { episode }
        }
      }
    }
    """
    resp = await client.post("https://graphql.anilist.co", json={"query": query})
    resp.raise_for_status()
    media_list = resp.json().get("data", {}).get("Page", {}).get("media", [])
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    items: list[FeedItem] = []

    for m in media_list:
        title = m["title"].get("english") or m["title"].get("romaji") or "Anime"
        score_pct = m.get("averageScore") or 0
        trending = int(m.get("trending") or 0)
        ep_info = ""
        if m.get("nextAiringEpisode"):
            ep_info = f" · Next: Ep {m['nextAiringEpisode']['episode']}"
        items.append(
            FeedItem(
                feed_id=feed["id"],
                source_name="AniList Trending",
                channel_name=channel_name,
                category_name=category_name,
                item_id=f"{m['id']}-{today[:7]}",  # Avoid reposting same show every wave in same month
                title=f"Trending Anime: {title} ({score_pct}% score)",
                url=m.get("siteUrl", "https://anilist.co"),
                summary=f"AniList trending rank activity: {trending}{ep_info}",
                image_url=(m.get("coverImage") or {}).get("large", ""),
                score=trending,
                published_at=datetime.now(timezone.utc),
            )
        )
    return items


async def fetch_google_trends(client: httpx.AsyncClient, feed: dict, channel_name: str, category_name: str) -> list[FeedItem]:
    geo = feed.get("geo", "PH")
    url = feed.get("url") or f"https://trends.google.com/trending/rss?geo={geo}"
    resp = await client.get(url, follow_redirects=True)
    resp.raise_for_status()
    root = ET.fromstring(resp.text)
    ns = {"ht": "https://trends.google.com/trending/rss"}
    items: list[FeedItem] = []

    def _txt(el: ET.Element | None) -> str:
        return (el.text or "").strip() if el is not None else ""

    for node in root.findall("./channel/item")[:10]:
        term = clean_text(_txt(node.find("title")), 100)
        if not term:
            continue
        traffic = _txt(node.find("ht:approx_traffic", ns))
        picture = _txt(node.find("ht:picture", ns))

        news_item = node.find("ht:news_item", ns)
        news_title = ""
        news_url = ""
        news_snippet = ""
        news_source = ""
        if news_item is not None:
            news_title = clean_text(_txt(news_item.find("ht:news_item_title", ns)), 180)
            news_url = _txt(news_item.find("ht:news_item_url", ns))
            news_snippet = clean_text(_txt(news_item.find("ht:news_item_snippet", ns)), 280)
            news_source = clean_text(_txt(news_item.find("ht:news_item_source", ns)), 60)
            if not picture:
                picture = _txt(news_item.find("ht:news_item_picture", ns))

        display_title = f"Trending ({traffic}): {term} — {news_title}" if news_title else f"Trending ({traffic}): {term}"
        target_url = news_url or f"https://trends.google.com/trends/explore?q={term.replace(' ', '+')}&geo={geo}"
        items.append(
            FeedItem(
                feed_id=feed["id"],
                source_name=f"Google Trends ({geo})" + (f" · {news_source}" if news_source else ""),
                channel_name=channel_name,
                category_name=category_name,
                item_id=f"{geo}-{term.lower()}",
                title=display_title[:230],
                url=target_url,
                summary=news_snippet,
                image_url=picture,
                published_at=datetime.now(timezone.utc),
                extra={"external_url": news_url} if news_url else {},
            )
        )
    return items


async def fetch_youtube(client: httpx.AsyncClient, feed: dict, channel_name: str, category_name: str) -> list[FeedItem]:
    cid = feed["channel_id"].strip()
    resp = await client.get(f"https://www.youtube.com/feeds/videos.xml?channel_id={cid}", follow_redirects=True)
    resp.raise_for_status()
    parsed = feedparser.parse(resp.text)
    hot_kw = tuple(feed.get("hot_keywords", []))
    items: list[FeedItem] = []

    for entry in parsed.entries[:8]:
        title = clean_text(entry.get("title", ""), 220)
        url = (entry.get("link") or "").strip()
        vid = entry.get("yt_videoid") or ""
        if not title or not url:
            continue
        thumb = f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg" if vid else extract_rss_image(entry)
        desc = clean_text(entry.get("summary") or entry.get("media_description") or "", 300)
        items.append(
            FeedItem(
                feed_id=feed["id"],
                source_name=feed.get("name", "YouTube"),
                channel_name=channel_name,
                category_name=category_name,
                item_id=vid or url,
                title=f"▶ {title}",
                url=url,
                summary=desc,
                image_url=thumb,
                published_at=parse_entry_time(entry),
                hot_keywords=hot_kw,
                extra={"domain": "youtube.com", "favicon": "https://www.google.com/s2/favicons?domain=youtube.com&sz=64"},
            )
        )
    return items


async def fetch_bluesky(client: httpx.AsyncClient, feed: dict, channel_name: str, category_name: str) -> list[FeedItem]:
    actor = feed["actor"].strip().lstrip("@")
    min_likes = int(feed.get("min_score", 5))
    hot_kw = tuple(feed.get("hot_keywords", []))
    resp = await client.get(
        "https://public.api.bsky.app/xrpc/app.bsky.feed.getAuthorFeed",
        params={"actor": actor, "limit": 12, "filter": "posts_no_replies"},
    )
    resp.raise_for_status()
    entries = resp.json().get("feed", [])
    items: list[FeedItem] = []

    for entry in entries:
        if entry.get("reason"):  # Skip repost noise unless original post
            continue
        post = entry.get("post", {})
        rec = post.get("record", {})
        text = clean_text(rec.get("text", ""), 340)
        if not text:
            continue
        likes = int(post.get("likeCount") or 0)
        reposts = int(post.get("repostCount") or 0)
        replies = int(post.get("replyCount") or 0)
        if likes + reposts < min_likes:
            continue

        uri = post.get("uri", "")
        rkey = uri.rstrip("/").split("/")[-1]
        handle = (post.get("author") or {}).get("handle") or actor
        post_url = f"https://bsky.app/profile/{handle}/post/{rkey}"

        embed_data = post.get("embed") or {}
        img_url = ""
        ext_url = ""
        ext_title = ""
        ext_desc = ""
        if embed_data.get("images"):
            img_url = embed_data["images"][0].get("fullsize") or embed_data["images"][0].get("thumb") or ""
        elif embed_data.get("external"):
            ext = embed_data["external"]
            ext_url = ext.get("uri", "")
            ext_title = clean_text(ext.get("title", ""), 180)
            ext_desc = clean_text(ext.get("description", ""), 260)
            img_url = ext.get("thumb", "")
        elif embed_data.get("thumbnail"):
            img_url = embed_data.get("thumbnail", "")

        pub_str = rec.get("createdAt") or ""
        try:
            pub_dt = datetime.fromisoformat(pub_str.replace("Z", "+00:00"))
        except Exception:
            pub_dt = datetime.now(timezone.utc)

        title = ext_title or (text[:120] + ("…" if len(text) > 120 else ""))
        summary = text if ext_title else (ext_desc or text)
        items.append(
            FeedItem(
                feed_id=feed["id"],
                source_name=f"Bluesky · @{handle}",
                channel_name=channel_name,
                category_name=category_name,
                item_id=rkey,
                title=title,
                url=ext_url or post_url,
                summary=summary,
                image_url=img_url,
                score=likes + reposts,
                comments=replies,
                published_at=pub_dt,
                hot_keywords=hot_kw,
                extra={"external_url": ext_url, "bsky_url": post_url},
            )
        )
    return items


async def fetch_lemmy(client: httpx.AsyncClient, feed: dict, channel_name: str, category_name: str) -> list[FeedItem]:
    instance = feed.get("instance", "lemmy.dbzer0.com").strip().rstrip("/")
    community = feed["community"].strip()
    min_score = int(feed.get("min_score", 20))
    resp = await client.get(
        f"https://{instance}/api/v3/post/list",
        params={"community_name": community, "sort": "Hot", "limit": 12},
    )
    resp.raise_for_status()
    posts = resp.json().get("posts", [])
    items: list[FeedItem] = []

    for row in posts:
        p = row.get("post", {})
        counts = row.get("counts", {})
        if p.get("nsfw") or p.get("featured_community"):
            continue
        score = int(counts.get("score") or 0)
        comments = int(counts.get("comments") or 0)
        if score < min_score:
            continue
        ap_id = p.get("ap_id") or f"https://{instance}/post/{p.get('id')}"
        ext_url = (p.get("url") or "").strip()
        thumb = (p.get("thumbnail_url") or "").strip()
        body = clean_text(p.get("body") or "", 320)
        pub_str = p.get("published") or ""
        try:
            pub_dt = datetime.fromisoformat(pub_str.replace("Z", "+00:00"))
        except Exception:
            pub_dt = datetime.now(timezone.utc)
        items.append(
            FeedItem(
                feed_id=feed["id"],
                source_name=feed.get("name", f"Lemmy c/{community}"),
                channel_name=channel_name,
                category_name=category_name,
                item_id=str(p.get("id")),
                title=clean_text(p.get("name", ""), 230),
                url=ap_id,
                summary=body,
                image_url=thumb,
                score=score,
                comments=comments,
                published_at=pub_dt,
                extra={"external_url": ext_url if ext_url != ap_id else ""},
            )
        )
    return items


async def fetch_timeanddate_astronomy(
    client: httpx.AsyncClient,
    feed: dict,
    channel_name: str,
    category_name: str,
) -> list[FeedItem]:
    """Fetch upcoming celestial events from timeanddate.com with Philippines visibility checks."""
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/126.0 Safari/537.36",
        "Accept-Language": "en-US,en;q=0.9",
    }
    country = feed.get("country", "philippines").strip().lower()
    lookahead_days = int(feed.get("lookahead_days", 30))

    sights_resp, eclipse_resp = await asyncio.gather(
        client.get("https://www.timeanddate.com/astronomy/sights-to-see.html", headers=headers, follow_redirects=True),
        client.get(f"https://www.timeanddate.com/eclipse/in/{country}", headers=headers, follow_redirects=True),
    )
    sights_resp.raise_for_status()

    # Collect confirmed country-visible eclipse paths (e.g. /eclipse/lunar/2027-february-20)
    visible_eclipse_slugs: set[str] = set()
    next_ph_eclipse: tuple[str, str] | None = None
    if eclipse_resp.status_code == 200:
        esoup = BeautifulSoup(eclipse_resp.text, "html.parser")
        for a in esoup.select('a[href*="/eclipse/lunar/"], a[href*="/eclipse/solar/"]'):
            href = (a.get("href") or "").strip().lower()
            if re.search(r"/eclipse/(lunar|solar)/\d{4}-", href):
                visible_eclipse_slugs.add(href)
                if not next_ph_eclipse:
                    label = a.get_text(" ", strip=True)
                    if label:
                        next_ph_eclipse = (label, f"https://www.timeanddate.com{a.get('href')}")

    soup = BeautifulSoup(sights_resp.text, "html.parser")
    now_utc = datetime.now(timezone.utc)
    month_map = {
        "jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
        "jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12,
    }

    current_year = now_utc.year
    items: list[FeedItem] = []

    def _utc_to_pht_note(text: str) -> str:
        m = re.search(r"\b(\d{1,2}):(\d{2})\s*UTC\b", text)
        if not m:
            return ""
        h, mi = int(m.group(1)), int(m.group(2))
        pht_h = (h + 8) % 24
        ampm = "AM" if pht_h < 12 else "PM"
        h12 = pht_h % 12 or 12
        next_day = " (+1 day)" if h + 8 >= 24 else ""
        return f" (~{h12}:{mi:02d} {ampm} PHT{next_day})"

    for heading in soup.select("h2, h3"):
        htext = heading.get_text(" ", strip=True)
        if re.fullmatch(r"20\d{2}", htext):
            current_year = int(htext)
            continue

        m_date = re.match(r"^([A-Za-z]{3})\s+(\d{1,2})(?:/\d{1,2})?:\s*(.+)$", htext)
        if not m_date:
            continue
        mon = month_map.get(m_date.group(1).lower())
        day = int(m_date.group(2))
        event_name = m_date.group(3).strip()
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
        desc = clean_text(p.get_text(" ", strip=True), 230) if p else ""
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
            # Cross-check against timeanddate.com/eclipse/in/philippines
            is_vis = any(
                (eclipse_href and eclipse_href in slug)
                or f"/{current_year}-{event_dt.strftime('%B').lower()}-" in slug
                for slug in visible_eclipse_slugs
            )
            vis_line = (
                "🇵🇭 **PH Visibility:** ✅ Viewable in the Philippines (confirmed via timeanddate.com)"
                if is_vis
                else "🇵🇭 **PH Visibility:** ❌ Not visible from the Philippines"
            )
        elif "meteor" in low:
            vis_line = "🇵🇭 **PH Visibility:** ✅ Viewable in the Philippines (best after midnight–pre-dawn PHT, dark skies)"
        elif any(k in low for k in ("full moon", "super", "moon", "venus", "mars", "jupiter", "saturn", "mercury", "conjunction", "elongation", "opposition")):
            if "new moon" in low:
                vis_line = "🇵🇭 **PH Visibility:** 🌑 Dark-sky window (best night in PH for stargazing/Milky Way)"
            else:
                vis_line = "🇵🇭 **PH Visibility:** ✅ Viewable nationwide in the Philippines (weather permitting)"
        else:
            vis_line = "🇵🇭 **PH Visibility:** 🌐 Astronomical milestone (observable seasonal shift)"

        pht_note = _utc_to_pht_note(desc)
        countdown = "Today!" if days_away <= 0 else (f"In {days_away} day" if days_away == 1 else f"In {days_away} days")
        slug = re.sub(r"[^a-z0-9]+", "-", f"{current_year}-{mon:02d}-{day:02d}-{low}").strip("-")

        items.append(
            FeedItem(
                feed_id=feed["id"],
                source_name="timeanddate.com · Sky Events",
                channel_name=channel_name,
                category_name=category_name,
                item_id=slug,
                title=f"🔭 Upcoming ({countdown}): {htext}",
                url=ev_link,
                summary=f"{vis_line}\n{desc}{pht_note}".strip(),
                published_at=now_utc,
                hot_keywords=("eclipse", "meteor", "super"),
                extra={"domain": "timeanddate.com", "favicon": "https://www.google.com/s2/favicons?domain=timeanddate.com&sz=64"},
            )
        )

    # Also include the next confirmed Philippines-viewable eclipse so the user always sees it coming
    if next_ph_eclipse:
        e_label, e_url = next_ph_eclipse
        e_slug = e_url.rstrip("/").split("/")[-1]
        items.append(
            FeedItem(
                feed_id=feed["id"],
                source_name="timeanddate.com · PH Eclipses",
                channel_name=channel_name,
                category_name=category_name,
                item_id=f"next-ph-eclipse-{e_slug}",
                title=f"🌘 Next Eclipse Viewable in the Philippines: {e_label} ({e_slug})",
                url=f"https://www.timeanddate.com/eclipse/in/{country}",
                summary=(
                    f"🇵🇭 **PH Visibility:** ✅ Confirmed viewable in the Philippines on timeanddate.com.\n"
                    f"Check exact local start/peak/end times in PHT on the interactive visibility map."
                ),
                published_at=now_utc,
                extra={"domain": "timeanddate.com", "favicon": "https://www.google.com/s2/favicons?domain=timeanddate.com&sz=64"},
            )
        )

    return items[:6]


async def fetch_html_news(client: httpx.AsyncClient, feed: dict, channel_name: str, category_name: str) -> list[FeedItem]:
    """Generic HTML news-listing scraper (configured via private env vars)."""
    url_raw = (feed.get("url") or "").strip()
    if not url_raw:
        return []
    link_contains = (feed.get("link_contains") or "/news/").lower()
    hot_kw = tuple(feed.get("hot_keywords", []))
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/126.0 Safari/537.36"}
    resp = await client.get(url_raw, headers=headers, follow_redirects=True)
    resp.raise_for_status()
    soup = BeautifulSoup(resp.text, "html.parser")
    base_url = str(resp.url)

    items: list[FeedItem] = []
    seen_urls: set[str] = set()
    for heading in soup.select("h2, h3, h4, h5"):
        a = heading.find("a", href=True) or heading.find_parent("a", href=True)
        if not a:
            continue
        href = urljoin(base_url, a["href"].strip())
        if link_contains and link_contains not in href.lower():
            continue
        if href in seen_urls:
            continue
        title = clean_text(heading.get_text(" ", strip=True), 220)
        if len(title) < 18:
            continue
        seen_urls.add(href)

        # Let enricher.py fetch each article's real og:image instead of grabbing site header banners
        items.append(
            FeedItem(
                feed_id=feed["id"],
                source_name=feed.get("name", "Campus News"),
                channel_name=channel_name,
                category_name=category_name,
                item_id=href[-120:],
                title=title,
                url=href,
                image_url="",
                published_at=datetime.now(timezone.utc),
                hot_keywords=hot_kw,
            )
        )
        if len(items) >= 10:
            break
    return items


FETCHERS = {
    "rss": fetch_rss,
    "html_news": fetch_html_news,
    "reddit": fetch_reddit,
    "hackernews": fetch_hackernews,
    "github_trending": fetch_github_trending,
    "nasa_apod": fetch_nasa_apod,
    "spaceflight_news": fetch_spaceflight_news,
    "cisa_kev": fetch_cisa_kev,
    "hf_papers": fetch_hf_papers,
    "usgs_quakes": fetch_usgs_quakes,
    "anilist_trending": fetch_anilist_trending,
    "google_trends": fetch_google_trends,
    "youtube": fetch_youtube,
    "bluesky": fetch_bluesky,
    "lemmy": fetch_lemmy,
    "timeanddate_astronomy": fetch_timeanddate_astronomy,
}


async def fetch_feed(
    client: httpx.AsyncClient,
    feed: dict,
    channel_name: str,
    category_name: str,
    *,
    timeout_sec: float | None = None,
    max_retries: int = 2,
    base_backoff: float = 1.0,
    max_backoff: float = 6.0,
) -> tuple[list[FeedItem], str | None]:
    ftype = feed.get("type", "rss")
    fn = FETCHERS.get(ftype)
    if not fn:
        return [], f"Unknown feed type '{ftype}' for {feed.get('id')}"
    eff_timeout = float(feed.get("timeout_sec") or timeout_sec or 25.0)

    async def _run_with_retries() -> list[FeedItem]:
        for attempt in range(max_retries + 1):
            try:
                return await fn(client, feed, channel_name, category_name)
            except TRANSIENT_FETCH_ERRORS:
                if attempt < max_retries:
                    delay = min(base_backoff * (2 ** attempt) + random.uniform(0.0, 0.35), max_backoff)
                    await asyncio.sleep(delay)
                    continue
                raise
            except httpx.HTTPStatusError as exc:
                status = exc.response.status_code if exc.response is not None else 0
                if status in RETRYABLE_STATUS_CODES and attempt < max_retries:
                    delay = min(base_backoff * (2 ** attempt) + random.uniform(0.0, 0.35), max_backoff)
                    await asyncio.sleep(delay)
                    continue
                raise
        return []

    try:
        items = await asyncio.wait_for(_run_with_retries(), timeout=eff_timeout)
        return items, None
    except asyncio.TimeoutError:
        return [], f"[{feed.get('id', ftype)}] TimeoutError: exceeded {eff_timeout:.0f}s"
    except Exception as exc:
        return [], f"[{feed.get('id', ftype)}] {type(exc).__name__}: {exc}"
