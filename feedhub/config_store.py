"""YAML config loader and safe mutator for dynamic channels/games/feeds."""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any

import yaml

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parent.parent / "config.yaml"
ENV_VAR_RE = re.compile(r"\$\{([A-Z0-9_]+)(?::-(.*?))?\}")


def _expand_env(obj: Any) -> Any:
    if isinstance(obj, str):
        return ENV_VAR_RE.sub(lambda m: os.getenv(m.group(1), m.group(2) or ""), obj)
    if isinstance(obj, list):
        return [_expand_env(v) for v in obj]
    if isinstance(obj, dict):
        out = {k: _expand_env(v) for k, v in obj.items()}
        # Optional comma-separated list from env var (e.g. must_contain_env: LOCAL_NEWS_KEYWORDS)
        env_list_key = out.get("must_contain_env")
        if isinstance(env_list_key, str) and env_list_key:
            raw_val = os.getenv(env_list_key, "").strip()
            if raw_val:
                out["must_contain"] = [x.strip() for x in raw_val.split(",") if x.strip()]
        return out
    return obj


def slugify_channel(name: str) -> str:
    slug = re.sub(r"[^a-z0-9\-]+", "-", name.strip().lower())
    slug = re.sub(r"-{2,}", "-", slug).strip("-")
    return slug[:90] or "new-channel"


class ConfigStore:
    def __init__(self, path: Path | None = None) -> None:
        self.path = path or DEFAULT_CONFIG_PATH

    def load_raw(self) -> dict[str, Any]:
        """Load YAML without expanding ${ENV_VAR} placeholders (safe for edits/saves)."""
        if not self.path.exists():
            raise FileNotFoundError(f"Config not found: {self.path}")
        return yaml.safe_load(self.path.read_text(encoding="utf-8")) or {}

    def load(self) -> dict[str, Any]:
        """Load YAML with ${ENV_VAR} placeholders resolved for runtime use."""
        return _expand_env(self.load_raw())

    def save(self, data: dict[str, Any]) -> None:
        self.path.write_text(
            yaml.safe_dump(data, sort_keys=False, allow_unicode=True, width=110),
            encoding="utf-8",
        )

    def iter_channels(self, data: dict[str, Any] | None = None):
        cfg = data if data is not None else self.load()
        for cat in cfg.get("categories", []):
            cat_name = cat["name"]
            for ch in cat.get("channels", []):
                yield cat_name, ch

    def find_channel(self, channel_name: str, data: dict[str, Any] | None = None) -> tuple[str, dict[str, Any]] | None:
        target = slugify_channel(channel_name)
        for cat_name, ch in self.iter_channels(data):
            if slugify_channel(ch["name"]) == target:
                return cat_name, ch
        return None

    def find_role_channel(self, role: str, data: dict[str, Any] | None = None) -> dict[str, Any] | None:
        for _, ch in self.iter_channels(data):
            if ch.get("role") == role:
                return ch
        return None

    def add_game(
        self,
        game_name: str,
        subreddit: str | None = None,
        rss_url: str | None = None,
        min_score: int = 350,
    ) -> dict[str, Any]:
        cfg = self.load_raw()
        ch_slug = slugify_channel(game_name)
        if self.find_channel(ch_slug, cfg):
            raise ValueError(f"Channel #{ch_slug} already exists in config.yaml")

        games_cat = next(
            (c for c in cfg.get("categories", []) if c.get("dynamic_games_category") or "game" in c["name"].lower()),
            None,
        )
        if not games_cat:
            games_cat = {"name": "🎮 GAMES", "dynamic_games_category": True, "channels": []}
            cfg.setdefault("categories", []).append(games_cat)

        feeds: list[dict[str, Any]] = []
        if subreddit:
            clean_sub = subreddit.strip().removeprefix("r/").removeprefix("/")
            feeds.append(
                {
                    "id": f"reddit-{ch_slug}",
                    "type": "reddit",
                    "name": f"r/{clean_sub}",
                    "subreddit": clean_sub,
                    "min_score": min_score,
                    "hot_keywords": ["patch", "update", "code", "redeem", "release", "trailer"],
                }
            )
        if rss_url:
            feeds.append(
                {
                    "id": f"rss-{ch_slug}",
                    "type": "rss",
                    "name": f"{game_name} News",
                    "url": rss_url.strip(),
                }
            )
        if not feeds:
            # Default fallback: Google News RSS query for the game
            query = "+".join(game_name.strip().split()) + "+game+news"
            feeds.append(
                {
                    "id": f"gnews-{ch_slug}",
                    "type": "rss",
                    "name": f"{game_name} News",
                    "url": f"https://news.google.com/rss/search?q={query}+when:3d&hl=en-US&gl=US&ceid=US:en",
                }
            )

        ch_entry = {
            "name": ch_slug,
            "topic": f"{game_name} — updates, news, patches & top community threads.",
            "persona": f"{game_name} Watch",
            "color": 0x38BDF8,
            "max_posts": 3,
            "game": True,
            "feeds": feeds,
        }
        games_cat.setdefault("channels", []).append(ch_entry)
        self.save(cfg)
        return {"category": games_cat["name"], "channel": ch_entry}

    def add_topic(
        self,
        category_name: str,
        channel_name: str,
        feed_type: str,
        source: str,
        topic: str = "",
        min_score: int = 200,
    ) -> dict[str, Any]:
        cfg = self.load_raw()
        ch_slug = slugify_channel(channel_name)
        if self.find_channel(ch_slug, cfg):
            raise ValueError(f"Channel #{ch_slug} already exists. Use /add-feed to attach another feed to it.")

        cat_obj = next(
            (c for c in cfg.get("categories", []) if c["name"].strip().lower() == category_name.strip().lower()),
            None,
        )
        if not cat_obj:
            cat_obj = {"name": category_name.strip(), "channels": []}
            # Insert before Control Room if present
            cats = cfg.setdefault("categories", [])
            ctrl_idx = next((i for i, c in enumerate(cats) if "control" in c["name"].lower()), len(cats))
            cats.insert(ctrl_idx, cat_obj)

        feed_spec = self._build_feed_spec(ch_slug, feed_type, source, min_score)
        ch_entry = {
            "name": ch_slug,
            "topic": topic or f"Automated updates for {channel_name}.",
            "persona": f"{channel_name.strip().title()} Wire",
            "color": 0x10B981,
            "max_posts": 4,
            "feeds": [feed_spec],
        }
        cat_obj.setdefault("channels", []).append(ch_entry)
        self.save(cfg)
        return {"category": cat_obj["name"], "channel": ch_entry}

    def add_feed_to_channel(
        self,
        channel_name: str,
        feed_type: str,
        source: str,
        min_score: int = 200,
    ) -> dict[str, Any]:
        cfg = self.load_raw()
        found = self.find_channel(channel_name, cfg)
        if not found:
            raise ValueError(f"Channel #{slugify_channel(channel_name)} not found in config.yaml")
        cat_name, ch = found
        feeds = ch.setdefault("feeds", [])
        feed_spec = self._build_feed_spec(f"{ch['name']}-{len(feeds) + 1}", feed_type, source, min_score)
        feeds.append(feed_spec)
        self.save(cfg)
        return {"category": cat_name, "channel": ch["name"], "feed": feed_spec}

    def remove_channel(self, channel_name: str) -> dict[str, Any]:
        cfg = self.load_raw()
        target = slugify_channel(channel_name)
        for cat in cfg.get("categories", []):
            channels = cat.get("channels", [])
            for idx, ch in enumerate(channels):
                if slugify_channel(ch["name"]) == target:
                    if ch.get("role") in ("hot", "digest", "commands", "bookmarks", "logs"):
                        raise ValueError(f"Cannot remove protected system channel #{target}")
                    removed = channels.pop(idx)
                    self.save(cfg)
                    return {"category": cat["name"], "channel": removed}
        raise ValueError(f"Channel #{target} not found in config.yaml")

    @staticmethod
    def _build_feed_spec(slug: str, feed_type: str, source: str, min_score: int) -> dict[str, Any]:
        ft = feed_type.strip().lower()
        src = source.strip()
        if ft == "reddit":
            clean_sub = src.removeprefix("r/").removeprefix("/")
            return {
                "id": f"reddit-{slugify_channel(clean_sub)}",
                "type": "reddit",
                "name": f"r/{clean_sub}",
                "subreddit": clean_sub,
                "min_score": min_score,
            }
        if ft == "rss":
            return {
                "id": f"rss-{slugify_channel(slug)}",
                "type": "rss",
                "name": slug.replace("-", " ").title(),
                "url": src,
            }
        if ft == "hackernews":
            return {
                "id": f"hn-{slugify_channel(slug)}",
                "type": "hackernews",
                "name": "Hacker News",
                "min_score": min_score,
            }
        if ft == "bluesky":
            handle = src.lstrip("@")
            return {
                "id": f"bsky-{slugify_channel(handle)}",
                "type": "bluesky",
                "name": f"Bluesky @{handle}",
                "actor": handle,
                "min_score": min(min_score, 10),
            }
        if ft == "youtube":
            return {
                "id": f"yt-{slugify_channel(slug)}",
                "type": "youtube",
                "name": f"YouTube ({slug})",
                "channel_id": src,
            }
        if ft == "lemmy":
            parts = src.split("@")
            comm = parts[0].removeprefix("c/")
            inst = parts[1] if len(parts) > 1 else "lemmy.world"
            return {
                "id": f"lemmy-{slugify_channel(comm)}",
                "type": "lemmy",
                "name": f"Lemmy c/{comm}",
                "instance": inst,
                "community": comm,
                "min_score": min(min_score, 25),
            }
        raise ValueError(f"Unsupported feed_type '{feed_type}'. Use: rss, reddit, bluesky, youtube, lemmy, hackernews")
