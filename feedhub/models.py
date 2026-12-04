"""Core data models for Discord Feed Hub."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone


@dataclass(slots=True)
class FeedItem:
    """Normalized item emitted by any feed adapter."""

    feed_id: str
    source_name: str
    channel_name: str
    category_name: str
    item_id: str
    title: str
    url: str
    summary: str = ""
    image_url: str = ""
    score: int = 0
    comments: int = 0
    published_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    hot_keywords: tuple[str, ...] = ()
    extra: dict = field(default_factory=dict)

    @property
    def interactions(self) -> float:
        """Comment-weighted engagement score."""
        return float(self.score) + 2.0 * float(self.comments)


@dataclass(slots=True)
class VelocityAlert:
    """An item promoted to #hot-now due to abnormal engagement velocity or clustering."""

    item: FeedItem
    reason: str
    velocity_per_hour: float
    spike_ratio: float
