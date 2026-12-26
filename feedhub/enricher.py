"""Deep content enricher: extracts og:image/article banners, real content TL;DRs, and Reddit top-reply context."""

from __future__ import annotations

import asyncio
import html
import re
from urllib.parse import urljoin, urlparse

import httpx
from bs4 import BeautifulSoup

from feedhub.models import FeedItem

ENRICH_SEM = asyncio.Semaphore(5)
ENRICH_ITEM_TIMEOUT = 10.0
BOILERPLATE_RE = re.compile(
    r"(enable javascript|cookies|subscribe to continue|sign up for our newsletter|all rights reserved|"
    r"accept all|privacy policy|terms of service|log in to continue|read more at|click here to)",
    re.IGNORECASE,
)
SENTENCE_SPLIT_RE = re.compile(r"(?<=[.!?])\s+")
WORD_RE = re.compile(r"[a-z0-9]{3,}")


def _domain_of(url: str) -> str:
    try:
        return urlparse(url).netloc.lower().removeprefix("www.")
    except Exception:
        return ""


def _trim_tldr(text: str, max_len: int = 330) -> str:
    text = re.sub(r"\s+", " ", html.unescape(text or "")).strip()
    if not text:
        return ""
    if len(text) <= max_len:
        return text
    sentences = SENTENCE_SPLIT_RE.split(text)
    out = ""
    for s in sentences:
        candidate = f"{out} {s}".strip() if out else s
        if len(candidate) <= max_len:
            out = candidate
        else:
            break
    if len(out) >= 80:
        return out
    return text[: max_len - 1].rsplit(" ", 1)[0].rstrip(",;:") + "…"


def _is_just_repeating_title(title: str, summary: str) -> bool:
    if not summary or len(summary) < 70:
        return True
    t_words = set(WORD_RE.findall(title.lower()))
    s_words = set(WORD_RE.findall(summary.lower()))
    if not s_words:
        return True
    # If >75% of the summary's words are already in the title, it adds no real context
    new_words = s_words - t_words
    return len(new_words) < 6


def _is_usable_image(url: str) -> bool:
    if not url or not url.startswith(("http://", "https://")):
        return False
    low = url.lower()
    bad_markers = (
        "favicon", "1x1", "pixel", "spacer", "logo-small", ".svg", "gravatar.com",
        "googleusercontent.com/lh3", "google.com/images", "gstatic.com/images/branding",
    )
    return not any(m in low for m in bad_markers)


async def _fetch_reddit_top_reply(client: httpx.AsyncClient, post_id: str) -> str:
    if not post_id:
        return ""
    try:
        resp = await client.get(
            "https://arctic-shift.photon-reddit.com/api/comments/search",
            params={"link_id": post_id, "limit": 12},
            timeout=6.0,
        )
        if resp.status_code != 200:
            return ""
        comments = resp.json().get("data", [])
        comments.sort(key=lambda c: int(c.get("score") or 0), reverse=True)
        for c in comments:
            author = str(c.get("author") or "").lower()
            body = re.sub(r"\s+", " ", str(c.get("body") or "")).strip()
            if author in ("automoderator", "[deleted]") or body in ("[deleted]", "[removed]"):
                continue
            if len(body) >= 35:
                return _trim_tldr(body, 280)
    except Exception:
        return ""
    return ""


async def enrich_item(client: httpx.AsyncClient, item: FeedItem) -> FeedItem:
    """Fetch page banner art + content TL;DR (or Reddit top-reply context for vague posts)."""
    target_url = item.extra.get("external_url") or item.url
    domain = _domain_of(target_url)
    item.extra["domain"] = domain
    if domain:
        item.extra["favicon"] = f"https://www.google.com/s2/favicons?domain={domain}&sz=64"

    # Preserve HN link separately before replacing summary with real article TL;DR
    if item.summary.startswith("HN Discussion:"):
        item.extra["hn_url"] = item.summary.replace("HN Discussion:", "").strip()

    # Pure image memes don't need article scraping
    if item.extra.get("hot_skip"):
        return item

    # Reddit internal discussion/image posts with no body -> grab top comment so vague titles make sense
    if domain.endswith(("reddit.com", "redd.it", "imgur.com")):
        if not item.summary or _is_just_repeating_title(item.title, item.summary):
            top_reply = await _fetch_reddit_top_reply(client, item.extra.get("reddit_post_id", ""))
            if top_reply:
                item.summary = f"Top comment context: {top_reply}"
        return item

    # Skip Google News opaque redirect tokens if they don't resolve cleanly; still try quick HTML fetch otherwise
    needs_img = not item.image_url or "encrypted-tbn" in item.image_url
    needs_tldr = _is_just_repeating_title(item.title, item.summary) or item.summary.startswith("HN Discussion:")
    if not needs_img and not needs_tldr:
        return item

    if not target_url or domain.endswith("news.google.com"):
        return item

    async with ENRICH_SEM:
        try:
            headers = {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36",
                "Accept": "text/html,application/xhtml+xml",
            }
            async with client.stream("GET", target_url, headers=headers, timeout=6.5, follow_redirects=True) as resp:
                if resp.status_code >= 400:
                    return item
                ctype = (resp.headers.get("content-type") or "").lower()
                if "html" not in ctype:
                    return item
                chunks: list[bytes] = []
                total = 0
                async for chunk in resp.aiter_bytes():
                    chunks.append(chunk)
                    total += len(chunk)
                    if total >= 163840:  # Read up to 160 KB
                        break
                raw_html = b"".join(chunks).decode(resp.encoding or "utf-8", errors="ignore")
                final_url = str(resp.url)
        except Exception:
            return item

    soup = BeautifulSoup(raw_html, "html.parser")

    # 1. Banner image: og:image -> twitter:image -> first large <article> image
    if needs_img:
        found_img = ""
        for attr_name, attr_val in (
            ("property", "og:image"),
            ("name", "twitter:image"),
            ("property", "twitter:image"),
            ("name", "twitter:image:src"),
        ):
            tag = soup.find("meta", attrs={attr_name: attr_val})
            if tag and tag.get("content"):
                candidate = urljoin(final_url, tag["content"].strip())
                if _is_usable_image(candidate):
                    found_img = candidate
                    break
        if not found_img:
            container = soup.find("article") or soup.find("main")
            if container:
                for img in container.find_all("img", limit=6):
                    src = img.get("src") or img.get("data-src") or ""
                    cand = urljoin(final_url, src.strip())
                    if _is_usable_image(cand):
                        found_img = cand
                        break
        if found_img:
            item.image_url = found_img

    # 2. Content TL;DR: prefer real lead article paragraphs when meta description is vague or repeats title
    if needs_tldr:
        meta_desc = ""
        for attr_name, attr_val in (
            ("property", "og:description"),
            ("name", "twitter:description"),
            ("name", "description"),
        ):
            tag = soup.find("meta", attrs={attr_name: attr_val})
            if tag and tag.get("content"):
                cand = tag["content"].strip()
                if len(cand) >= 45 and not BOILERPLATE_RE.search(cand):
                    meta_desc = cand
                    break

        body_paras: list[str] = []
        container = soup.find("article") or soup.find("main") or soup.body
        if container:
            for p in container.find_all("p", limit=14):
                txt = re.sub(r"\s+", " ", p.get_text(" ", strip=True)).strip()
                if len(txt) >= 65 and not BOILERPLATE_RE.search(txt):
                    body_paras.append(txt)
                if sum(len(x) for x in body_paras) >= 340:
                    break
        body_tldr = _trim_tldr(" ".join(body_paras), 330)

        # Pick whichever gives richer actual content (not just echoing the title)
        chosen = ""
        if body_tldr and not _is_just_repeating_title(item.title, body_tldr):
            chosen = body_tldr
        elif meta_desc and not _is_just_repeating_title(item.title, meta_desc):
            chosen = _trim_tldr(meta_desc, 330)
        elif body_tldr:
            chosen = body_tldr
        elif meta_desc:
            chosen = _trim_tldr(meta_desc, 330)

        if chosen:
            item.summary = chosen

    return item


async def enrich_batch(client: httpx.AsyncClient, items: list[FeedItem]) -> list[FeedItem]:
    if not items:
        return items
    await asyncio.gather(
        *(asyncio.wait_for(enrich_item(client, it), timeout=ENRICH_ITEM_TIMEOUT) for it in items),
        return_exceptions=True,
    )
    return items
