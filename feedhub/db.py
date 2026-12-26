"""SQLite persistence for deduplication, velocity snapshots, source baselines, and run stats."""

from __future__ import annotations

import hashlib
import re
import sqlite3
import time
from pathlib import Path
from urllib.parse import urlparse, urlunparse

DEFAULT_DB_PATH = Path(__file__).resolve().parent.parent / "state" / "feedhub.db"

STOPWORDS = {
    "the", "and", "for", "that", "with", "from", "this", "have", "will", "into",
    "over", "after", "about", "amid", "says", "said", "more", "than", "news",
    "update", "video", "watch", "live", "today", "report", "reports",
}


def canonicalize_url(url: str) -> str:
    parsed = urlparse(url.strip())
    # Strip tracking query parameters while keeping core path
    clean = parsed._replace(fragment="")
    if parsed.netloc.endswith("reddit.com") or parsed.netloc.endswith("redd.it"):
        clean = clean._replace(query="")
    return urlunparse(clean).rstrip("/").lower()


def normalize_title_hash(title: str) -> str:
    tokens = re.findall(r"[a-z0-9]+", title.lower())
    filtered = [t for t in tokens if len(t) > 2 and t not in STOPWORDS]
    key = " ".join(filtered[:12]) if filtered else " ".join(tokens)
    return hashlib.sha256(key.encode("utf-8")).hexdigest()[:24]


def extract_topic_tokens(title: str) -> set[str]:
    tokens = re.findall(r"[a-z0-9]{4,}", title.lower())
    return {t for t in tokens if t not in STOPWORDS}


class FeedDB:
    def __init__(self, path: Path | None = None) -> None:
        self.path = path or DEFAULT_DB_PATH
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.path)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def close(self) -> None:
        self.conn.close()

    def _init_schema(self) -> None:
        self.conn.executescript(
            """
            PRAGMA journal_mode=WAL;

            CREATE TABLE IF NOT EXISTS seen_items (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                feed_id TEXT NOT NULL,
                channel_name TEXT NOT NULL,
                item_id TEXT NOT NULL,
                url_norm TEXT NOT NULL,
                title_hash TEXT NOT NULL,
                title TEXT NOT NULL,
                posted_at REAL NOT NULL,
                UNIQUE(feed_id, item_id)
            );

            CREATE INDEX IF NOT EXISTS idx_seen_url ON seen_items(url_norm);
            CREATE INDEX IF NOT EXISTS idx_seen_title_hash ON seen_items(title_hash);
            CREATE INDEX IF NOT EXISTS idx_seen_posted_at ON seen_items(posted_at);

            CREATE TABLE IF NOT EXISTS hot_alerts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                item_key TEXT UNIQUE NOT NULL,
                title_hash TEXT NOT NULL,
                channel_name TEXT NOT NULL,
                reason TEXT NOT NULL,
                velocity REAL NOT NULL,
                alerted_at REAL NOT NULL
            );

            CREATE TABLE IF NOT EXISTS velocity_snapshots (
                item_key TEXT PRIMARY KEY,
                feed_id TEXT NOT NULL,
                score INTEGER NOT NULL,
                comments INTEGER NOT NULL,
                interactions REAL NOT NULL,
                first_seen_at REAL NOT NULL,
                last_seen_at REAL NOT NULL
            );

            CREATE TABLE IF NOT EXISTS source_baselines (
                feed_id TEXT PRIMARY KEY,
                ema_velocity REAL NOT NULL,
                sample_count INTEGER NOT NULL,
                updated_at REAL NOT NULL
            );

            CREATE TABLE IF NOT EXISTS recent_rss_headlines (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                feed_id TEXT NOT NULL,
                channel_name TEXT NOT NULL,
                title TEXT NOT NULL,
                title_hash TEXT NOT NULL,
                tokens TEXT NOT NULL,
                url TEXT NOT NULL,
                seen_at REAL NOT NULL,
                UNIQUE(feed_id, title_hash)
            );

            CREATE TABLE IF NOT EXISTS run_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                mode TEXT NOT NULL,
                started_at REAL NOT NULL,
                duration_sec REAL NOT NULL,
                fetched INTEGER NOT NULL,
                posted INTEGER NOT NULL,
                skipped_dupes INTEGER NOT NULL,
                hot_promoted INTEGER NOT NULL,
                errors INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS wave_slots (
                slot_key TEXT PRIMARY KEY,
                slot_label TEXT NOT NULL,
                completed_at REAL NOT NULL,
                source TEXT NOT NULL,
                posted INTEGER NOT NULL DEFAULT 0
            );
            """
        )
        self.conn.commit()

    def is_seen(self, feed_id: str, item_id: str, url: str, title: str, lookback_days: int = 14) -> bool:
        cutoff = time.time() - lookback_days * 86400
        url_norm = canonicalize_url(url)
        t_hash = normalize_title_hash(title)
        row = self.conn.execute(
            """
            SELECT 1 FROM seen_items
            WHERE (feed_id = ? AND item_id = ?)
               OR (url_norm = ? AND posted_at >= ?)
               OR (title_hash = ? AND posted_at >= ?)
            LIMIT 1
            """,
            (feed_id, item_id, url_norm, cutoff, t_hash, cutoff),
        ).fetchone()
        return row is not None

    def mark_seen(self, feed_id: str, channel_name: str, item_id: str, url: str, title: str) -> None:
        self.conn.execute(
            """
            INSERT OR IGNORE INTO seen_items
                (feed_id, channel_name, item_id, url_norm, title_hash, title, posted_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                feed_id,
                channel_name,
                item_id,
                canonicalize_url(url),
                normalize_title_hash(title),
                title,
                time.time(),
            ),
        )
        self.conn.commit()

    def is_hot_alerted(self, item_key: str, title: str, cooldown_hours: int = 24) -> bool:
        cutoff = time.time() - cooldown_hours * 3600
        t_hash = normalize_title_hash(title)
        row = self.conn.execute(
            """
            SELECT 1 FROM hot_alerts
            WHERE item_key = ? OR (title_hash = ? AND alerted_at >= ?)
            LIMIT 1
            """,
            (item_key, t_hash, cutoff),
        ).fetchone()
        return row is not None

    def mark_hot_alerted(self, item_key: str, title: str, channel_name: str, reason: str, velocity: float) -> None:
        self.conn.execute(
            """
            INSERT OR IGNORE INTO hot_alerts
                (item_key, title_hash, channel_name, reason, velocity, alerted_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (item_key, normalize_title_hash(title), channel_name, reason, velocity, time.time()),
        )
        self.conn.commit()

    def get_snapshot(self, item_key: str) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM velocity_snapshots WHERE item_key = ?", (item_key,)
        ).fetchone()

    def upsert_snapshot(self, item_key: str, feed_id: str, score: int, comments: int, interactions: float, now: float) -> None:
        existing = self.get_snapshot(item_key)
        if existing:
            self.conn.execute(
                """
                UPDATE velocity_snapshots
                SET score = ?, comments = ?, interactions = ?, last_seen_at = ?
                WHERE item_key = ?
                """,
                (score, comments, interactions, now, item_key),
            )
        else:
            self.conn.execute(
                """
                INSERT INTO velocity_snapshots
                    (item_key, feed_id, score, comments, interactions, first_seen_at, last_seen_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (item_key, feed_id, score, comments, interactions, now, now),
            )
        self.conn.commit()

    def get_source_baseline(self, feed_id: str) -> tuple[float, int]:
        row = self.conn.execute(
            "SELECT ema_velocity, sample_count FROM source_baselines WHERE feed_id = ?",
            (feed_id,),
        ).fetchone()
        if not row:
            return 0.0, 0
        return float(row["ema_velocity"]), int(row["sample_count"])

    def update_source_baseline(self, feed_id: str, velocity: float, alpha: float = 0.15) -> float:
        old_ema, count = self.get_source_baseline(feed_id)
        if count == 0:
            new_ema = max(velocity, 10.0)
        else:
            # Cap outlier influence so a huge viral spike doesn't distort future baselines
            capped = min(velocity, old_ema * 2.5)
            new_ema = (1.0 - alpha) * old_ema + alpha * capped
        self.conn.execute(
            """
            INSERT INTO source_baselines (feed_id, ema_velocity, sample_count, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(feed_id) DO UPDATE SET
                ema_velocity = excluded.ema_velocity,
                sample_count = excluded.sample_count,
                updated_at = excluded.updated_at
            """,
            (feed_id, new_ema, count + 1, time.time()),
        )
        self.conn.commit()
        return new_ema

    def record_rss_headline(self, feed_id: str, channel_name: str, title: str, url: str, now: float | None = None) -> None:
        ts = now if now is not None else time.time()
        tokens = ",".join(sorted(extract_topic_tokens(title)))
        self.conn.execute(
            """
            INSERT OR IGNORE INTO recent_rss_headlines
                (feed_id, channel_name, title, title_hash, tokens, url, seen_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (feed_id, channel_name, title, normalize_title_hash(title), tokens, url, ts),
        )
        self.conn.commit()

    def count_matching_rss_outlets(self, title: str, window_hours: int = 2, now: float | None = None) -> int:
        ts = now if now is not None else time.time()
        cutoff = ts - window_hours * 3600
        target_tokens = extract_topic_tokens(title)
        if len(target_tokens) < 2:
            return 1
        rows = self.conn.execute(
            "SELECT feed_id, tokens FROM recent_rss_headlines WHERE seen_at >= ?",
            (cutoff,),
        ).fetchall()
        matched_feeds: set[str] = set()
        for r in rows:
            other = set(r["tokens"].split(",")) if r["tokens"] else set()
            overlap = target_tokens & other
            if len(overlap) >= 3 or (len(overlap) >= 2 and len(overlap) / max(1, min(len(target_tokens), len(other))) >= 0.5):
                matched_feeds.add(r["feed_id"])
        return len(matched_feeds)

    def prune_old_state(self, days: int = 45) -> None:
        now = time.time()
        self.conn.execute("DELETE FROM seen_items WHERE posted_at < ?", (now - days * 86400,))
        self.conn.execute("DELETE FROM velocity_snapshots WHERE last_seen_at < ?", (now - 3 * 86400,))
        self.conn.execute("DELETE FROM recent_rss_headlines WHERE seen_at < ?", (now - 12 * 3600,))
        self.conn.execute("DELETE FROM wave_slots WHERE completed_at < ?", (now - days * 86400,))
        self.conn.commit()

    def has_completed_slot(self, slot_key: str) -> bool:
        row = self.conn.execute(
            "SELECT 1 FROM wave_slots WHERE slot_key = ? LIMIT 1",
            (slot_key,),
        ).fetchone()
        return row is not None

    def mark_wave_slot(
        self,
        slot_key: str,
        slot_label: str,
        source: str = "local",
        posted: int = 0,
        completed_at: float | None = None,
    ) -> None:
        self.conn.execute(
            """
            INSERT OR REPLACE INTO wave_slots (slot_key, slot_label, completed_at, source, posted)
            VALUES (?, ?, ?, ?, ?)
            """,
            (slot_key, slot_label, completed_at if completed_at is not None else time.time(), source, posted),
        )
        self.conn.commit()

    def record_run(
        self,
        mode: str,
        duration_sec: float,
        fetched: int,
        posted: int,
        skipped_dupes: int,
        hot_promoted: int,
        errors: int,
    ) -> None:
        self.conn.execute(
            """
            INSERT INTO run_history
                (mode, started_at, duration_sec, fetched, posted, skipped_dupes, hot_promoted, errors)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (mode, time.time(), duration_sec, fetched, posted, skipped_dupes, hot_promoted, errors),
        )
        self.conn.commit()

    def last_run_at(self, mode: str) -> float | None:
        row = self.conn.execute(
            "SELECT started_at FROM run_history WHERE mode = ? ORDER BY id DESC LIMIT 1",
            (mode,),
        ).fetchone()
        return float(row["started_at"]) if row else None

    def stats(self) -> dict:
        seen_count = self.conn.execute("SELECT COUNT(*) FROM seen_items").fetchone()[0]
        hot_count = self.conn.execute("SELECT COUNT(*) FROM hot_alerts").fetchone()[0]
        baseline_count = self.conn.execute("SELECT COUNT(*) FROM source_baselines").fetchone()[0]
        last_run = self.conn.execute(
            "SELECT * FROM run_history ORDER BY id DESC LIMIT 1"
        ).fetchone()
        return {
            "seen_items": seen_count,
            "hot_alerts": hot_count,
            "tracked_sources": baseline_count,
            "last_run": dict(last_run) if last_run else None,
        }
