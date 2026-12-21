"""YouTube Atom feed adapter (feeds/videos.xml) with video_id & thumbnail metadata."""

from __future__ import annotations

import re
from typing import Any
from urllib.parse import parse_qs, urlsplit

import feedparser
import httpx

from src.adapters.base import BaseAdapter, FetchResult, SourceContext, build_conditional_headers, fetch_bytes_limited
from src.adapters.rss import DEFAULT_USER_AGENT
from src.normalizer import NormalizedItem, normalize_item, validate_media_url

_YT_ID_PREFIX = "yt:video:"
_SHORTS_RE = re.compile(r"/shorts/([A-Za-z0-9_-]{6,})")


def extract_youtube_video_id(entry: Any) -> str | None:
    vid = entry.get("yt_videoid")
    if vid:
        return str(vid).strip()

    entry_id = str(entry.get("id") or "")
    if entry_id.startswith(_YT_ID_PREFIX):
        return entry_id[len(_YT_ID_PREFIX) :].strip()

    link = str(entry.get("link") or "")
    if link:
        parts = urlsplit(link)
        qs = parse_qs(parts.query)
        if "v" in qs and qs["v"]:
            return qs["v"][0].strip()
        match = _SHORTS_RE.search(parts.path)
        if match:
            return match.group(1)
    return None


def parse_youtube_atom(payload: bytes) -> list[NormalizedItem]:
    parsed = feedparser.parse(payload)
    feed_channel_id = getattr(parsed, "feed", {}).get("yt_channelid") if getattr(parsed, "feed", None) else None
    feed_title = getattr(parsed, "feed", {}).get("title") if getattr(parsed, "feed", None) else None

    items: list[NormalizedItem] = []
    for entry in getattr(parsed, "entries", []):
        video_id = extract_youtube_video_id(entry)
        raw_link = entry.get("link")
        if video_id:
            item_url = f"https://www.youtube.com/watch?v={video_id}"
        elif raw_link:
            item_url = str(raw_link)
        else:
            continue

        thumbnail_url: str | None = None
        thumbs = entry.get("media_thumbnail") or []
        for thumb in thumbs:
            if isinstance(thumb, dict):
                candidate = validate_media_url(thumb.get("url"))
                if candidate:
                    thumbnail_url = candidate
                    break
        if not thumbnail_url and video_id:
            thumbnail_url = f"https://i.ytimg.com/vi/{video_id}/hqdefault.jpg"

        summary = entry.get("media_description") or entry.get("summary")
        published = (
            entry.get("published_parsed")
            or entry.get("updated_parsed")
            or entry.get("published")
            or entry.get("updated")
        )
        channel_id = entry.get("yt_channelid") or feed_channel_id
        meta = {
            "video_id": video_id,
            "thumbnail_url": thumbnail_url,
            "channel_id": str(channel_id) if channel_id else None,
            "feed_title": feed_title,
        }

        normalized = normalize_item(
            platform="youtube",
            url=item_url,
            title=entry.get("title"),
            author=entry.get("author") or feed_title,
            summary=str(summary) if summary else None,
            media_url=thumbnail_url,
            published_at=published,
            meta=meta,
        )
        if normalized is not None:
            items.append(normalized)
    return items


class YouTubeAdapter(BaseAdapter):
    """Collects YouTube channel/playlist Atom feeds without downloading media files."""

    platform = "youtube"

    def __init__(self, *, max_response_bytes: int = 5 * 1024 * 1024, user_agent: str = DEFAULT_USER_AGENT) -> None:
        self.max_response_bytes = max_response_bytes
        self.user_agent = user_agent

    async def fetch(self, source: SourceContext, client: httpx.AsyncClient) -> FetchResult:
        headers = build_conditional_headers(source, user_agent=self.user_agent)
        status, resp_headers, payload = await fetch_bytes_limited(
            client,
            source.url,
            headers=headers,
            max_bytes=self.max_response_bytes,
        )
        etag = resp_headers.get("ETag")
        last_modified = resp_headers.get("Last-Modified")

        if status == 304:
            return FetchResult(status="not_modified", etag=etag, last_modified=last_modified)

        items = parse_youtube_atom(payload)
        return FetchResult(status="ok", items=items, etag=etag, last_modified=last_modified)
