"""Adapter registry for collector-worker."""

from __future__ import annotations

from src.adapters.base import BaseAdapter, FetchResult, SourceContext, TransientUpstreamError
from src.adapters.reddit import RedditAdapter
from src.adapters.rss import RssAdapter
from src.adapters.x_bridge import XBridgeAdapter
from src.adapters.youtube import YouTubeAdapter
from src.config import Settings


def build_adapters(settings: Settings) -> dict[str, BaseAdapter]:
    """Instantiate all platform adapters with runtime settings."""
    return {
        "rss": RssAdapter(max_response_bytes=settings.max_response_bytes),
        "youtube": YouTubeAdapter(max_response_bytes=settings.max_response_bytes),
        "reddit": RedditAdapter(
            user_agent=settings.reddit_user_agent,
            max_response_bytes=settings.max_response_bytes,
        ),
        "x_bridge": XBridgeAdapter(
            bridge_url=settings.x_bridge_url,
            max_response_bytes=settings.max_response_bytes,
        ),
    }


__all__ = [
    "BaseAdapter",
    "FetchResult",
    "RedditAdapter",
    "RssAdapter",
    "SourceContext",
    "TransientUpstreamError",
    "XBridgeAdapter",
    "YouTubeAdapter",
    "build_adapters",
]
