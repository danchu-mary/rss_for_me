"""Reddit .rss adapter with mandatory User-Agent and 429/5xx backoff handling."""

from __future__ import annotations

from urllib.parse import urlsplit, urlunsplit

import feedparser
import httpx

from src.adapters.base import BaseAdapter, FetchResult, SourceContext, build_conditional_headers, fetch_bytes_limited
from src.normalizer import NormalizedItem, extract_first_image_url, normalize_item, validate_media_url


def ensure_reddit_rss_url(url: str) -> str:
    """Append .rss to standard reddit.com listing URLs when not already present."""
    parts = urlsplit(url.strip())
    host = (parts.hostname or "").lower()
    if host.endswith("reddit.com") and not parts.path.lower().endswith(".rss"):
        path = parts.path.rstrip("/")
        if path and not path.endswith(".xml"):
            path = f"{path}.rss"
            return urlunsplit((parts.scheme, parts.netloc, path, parts.query, ""))
    return url.strip()


def parse_reddit_rss(payload: bytes) -> list[NormalizedItem]:
    parsed = feedparser.parse(payload)
    feed_title = getattr(parsed, "feed", {}).get("title") if getattr(parsed, "feed", None) else None

    items: list[NormalizedItem] = []
    for entry in getattr(parsed, "entries", []):
        link = entry.get("link") or entry.get("id")
        if not link:
            continue

        content_raw = None
        content_list = entry.get("content") or []
        if isinstance(content_list, list) and content_list and isinstance(content_list[0], dict):
            content_raw = str(content_list[0].get("value") or "")
        if not content_raw:
            content_raw = str(entry.get("summary") or "")

        media_url: str | None = None
        thumbs = entry.get("media_thumbnail") or []
        for thumb in thumbs:
            if isinstance(thumb, dict):
                candidate = validate_media_url(thumb.get("url"))
                if candidate:
                    media_url = candidate
                    break
        if not media_url:
            media_url = extract_first_image_url(content_raw)

        tags = []
        for tag in entry.get("tags") or []:
            if isinstance(tag, dict) and tag.get("term"):
                tags.append(str(tag["term"]).strip())

        published = (
            entry.get("published_parsed")
            or entry.get("updated_parsed")
            or entry.get("published")
            or entry.get("updated")
        )
        meta = {
            "feed_title": feed_title,
            "subreddit": tags[0] if tags else None,
            "entry_id": entry.get("id"),
        }

        normalized = normalize_item(
            platform="reddit",
            url=str(link),
            title=entry.get("title"),
            author=entry.get("author"),
            summary=content_raw,
            media_url=media_url,
            published_at=published,
            meta=meta,
        )
        if normalized is not None:
            items.append(normalized)
    return items


class RedditAdapter(BaseAdapter):
    """Collects Reddit .rss feeds while sending the required custom User-Agent.

    HTTP 429 and 5xx responses raise TransientUpstreamError inside fetch_bytes_limited,
    which causes the scheduler to increment error_count and apply exponential backoff.
    """

    platform = "reddit"

    def __init__(self, *, user_agent: str, max_response_bytes: int = 5 * 1024 * 1024) -> None:
        if not user_agent or not user_agent.strip():
            raise ValueError("REDDIT_USER_AGENT must be set for RedditAdapter")
        self.user_agent = user_agent.strip()
        self.max_response_bytes = max_response_bytes

    async def fetch(self, source: SourceContext, client: httpx.AsyncClient) -> FetchResult:
        target_url = ensure_reddit_rss_url(source.url)
        headers = build_conditional_headers(source, user_agent=self.user_agent)
        status, resp_headers, payload = await fetch_bytes_limited(
            client,
            target_url,
            headers=headers,
            max_bytes=self.max_response_bytes,
        )
        etag = resp_headers.get("ETag")
        last_modified = resp_headers.get("Last-Modified")

        if status == 304:
            return FetchResult(status="not_modified", etag=etag, last_modified=last_modified)

        items = parse_reddit_rss(payload)
        return FetchResult(status="ok", items=items, etag=etag, last_modified=last_modified)
