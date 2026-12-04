"""Per-source normalized velocity & cross-outlet spike detector for #hot-now."""

from __future__ import annotations

import time
from datetime import datetime, timezone

from feedhub.db import FeedDB, extract_topic_tokens
from feedhub.models import FeedItem, VelocityAlert

# Sensible initial velocity baselines (weighted interactions/hr) before enough live samples accumulate
DEFAULT_SOURCE_BASELINES: dict[str, float] = {
    "hn-top": 120.0,
    "reddit-worldnews": 650.0,
    "reddit-localllama": 140.0,
    "reddit-ml": 120.0,
    "reddit-netsec": 80.0,
    "reddit-piracy": 240.0,
    "reddit-crackwatch": 200.0,
    "reddit-fmhy": 100.0,
    "reddit-selfhosted": 120.0,
    "reddit-space": 500.0,
    "reddit-science": 750.0,
    "reddit-games": 320.0,
    "reddit-freegames": 140.0,
    "reddit-gamedeals": 220.0,
    "reddit-zzz": 350.0,
    "reddit-genshin": 500.0,
    "reddit-valorant": 300.0,
    "reddit-anime": 400.0,
    "reddit-manga": 320.0,
    "reddit-memes": 1800.0,
    "reddit-dankmemes": 1400.0,
    "reddit-prog-humor": 900.0,
    "reddit-ootl": 260.0,
    "reddit-popculture": 500.0,
    "hf-daily-papers": 25.0,
    "github-trending": 3500.0,
    "anilist-trending": 5000.0,
}


def evaluate_hot_candidates(
    items: list[FeedItem],
    db: FeedDB,
    spike_multiplier: float = 3.0,
    min_interactions: int = 120,
    rss_cluster_min_outlets: int = 3,
    rss_cluster_window_hours: int = 2,
    max_alerts: int = 3,
    now_ts: float | None = None,
) -> list[VelocityAlert]:
    """Evaluate items for abnormal engagement velocity, hazard alerts, or cross-outlet RSS clustering."""
    now = now_ts if now_ts is not None else time.time()
    candidates: list[VelocityAlert] = []

    for item in items:
        if item.extra.get("hot_skip") or item.feed_id in ("github-trending", "anilist-trending"):
            continue
        item_key = f"{item.feed_id}:{item.item_id}"
        if db.is_hot_alerted(item_key, item.title):
            continue

        # 1. Immediate high-priority hazard / earthquake triggers (M5.5+ in PH)
        mag = item.extra.get("magnitude")
        if isinstance(mag, (int, float)) and mag >= 5.5:
            candidates.append(
                VelocityAlert(
                    item=item,
                    reason=f"PH Earthquake M{mag:.1f}",
                    velocity_per_hour=float(mag * 100),
                    spike_ratio=float(mag),
                )
            )
            continue

        # 2. Keyword-boosted triggers (e.g. PAGASA Signal No., ZZZ/Genshin redeem codes, zero-day CVEs)
        title_lower = item.title.lower()
        matched_kw = next((kw for kw in item.hot_keywords if kw.lower() in title_lower), None)

        # 3. Engagement-based velocity (HN, Reddit, HF Papers, etc.)
        if item.interactions > 0:
            prev = db.get_snapshot(item_key)
            age_hours = max(0.35, (now - item.published_at.timestamp()) / 3600.0)

            # Use delta velocity when we have a prior snapshot >= 15 min ago; else average age velocity
            if prev and (now - float(prev["last_seen_at"])) >= 900:
                dt_hours = (now - float(prev["last_seen_at"])) / 3600.0
                delta = max(0.0, item.interactions - float(prev["interactions"]))
                velocity = delta / dt_hours
            else:
                velocity = item.interactions / age_hours

            db.upsert_snapshot(item_key, item.feed_id, item.score, item.comments, item.interactions, now)

            learned_ema, sample_count = db.get_source_baseline(item.feed_id)
            default_base = DEFAULT_SOURCE_BASELINES.get(item.feed_id, 200.0)
            baseline = learned_ema if sample_count >= 12 else default_base
            db.update_source_baseline(item.feed_id, velocity)

            ratio = velocity / max(baseline, 1.0)
            eff_multiplier = spike_multiplier * 0.65 if matched_kw else spike_multiplier
            eff_floor = int(min_interactions * 0.5) if matched_kw else min_interactions

            # Only alert fresh stories (< 10h old) that cross both ratio and interaction floor
            if age_hours <= 10.0 and item.interactions >= eff_floor and ratio >= eff_multiplier:
                tag = f"{ratio:.1f}x baseline" + (f" + keyword '{matched_kw}'" if matched_kw else "")
                candidates.append(
                    VelocityAlert(
                        item=item,
                        reason=tag,
                        velocity_per_hour=velocity,
                        spike_ratio=ratio,
                    )
                )
            continue

        # 4. RSS / News fallback: cross-outlet clustering OR PAGASA/CISA urgent alerts
        if item.feed_id == "cisa-kev":
            # New CISA Known Exploited Vulnerability added today
            age_hours = (now - item.published_at.timestamp()) / 3600.0
            if age_hours <= 24.0:
                candidates.append(
                    VelocityAlert(
                        item=item,
                        reason="New CISA Actively Exploited Vulnerability",
                        velocity_per_hour=500.0,
                        spike_ratio=4.0,
                    )
                )
            continue

        db.record_rss_headline(item.feed_id, item.channel_name, item.title, item.url, now=now)

        if matched_kw and item.channel_name in ("typhoon-and-quakes", "campus-updates"):
            age_hours = (now - item.published_at.timestamp()) / 3600.0
            if age_hours <= 12.0:
                label = "Campus Advisory" if item.channel_name == "campus-updates" else "PAGASA / Hazard alert"
                candidates.append(
                    VelocityAlert(
                        item=item,
                        reason=f"{label} ('{matched_kw}')",
                        velocity_per_hour=600.0,
                        spike_ratio=4.5,
                    )
                )
            continue

        outlets = db.count_matching_rss_outlets(
            item.title,
            window_hours=rss_cluster_window_hours,
            now=now,
        )
        if outlets >= rss_cluster_min_outlets:
            candidates.append(
                VelocityAlert(
                    item=item,
                    reason=f"Breaking across {outlets} independent outlets",
                    velocity_per_hour=float(outlets * 150),
                    spike_ratio=float(outlets),
                )
            )

    # Sort strongest spikes first, deduplicate near-identical topics in the same run, and cap alerts
    candidates.sort(key=lambda a: (a.spike_ratio, a.velocity_per_hour), reverse=True)
    selected: list[VelocityAlert] = []
    seen_token_sets: list[set[str]] = []
    for cand in candidates:
        tokens = extract_topic_tokens(cand.item.title)
        if any(len(tokens & prev) >= 2 for prev in seen_token_sets):
            continue
        selected.append(cand)
        seen_token_sets.append(tokens)
        if len(selected) >= max_alerts:
            break
    return selected
