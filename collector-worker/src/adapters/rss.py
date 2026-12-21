"""Generic RSS / Atom / JSON Feed adapter using feedparser and stdlib json."""

from __future__ import annotations

import json
from typing import Any

import feedparser
import httpx

from src.adapters.base import BaseAdapter, FetchResult, SourceContext, build_conditional_headers, fetch_bytes_limited
from src.normalizer import NormalizedItem, extract_first_image_url, normalize_item, validate_media_url

DEFAULT_USER_AGENT = "FeedHub-Collector/0.1 (+https://github.com/feedhub)"


def _extract_entry_media_url(entry: Any, raw_summary: str | None) -> str | None:
    thumbs = entry.get("media_thumbnail") or []
    for thumb in thumbs:
        if isinstance(thumb, dict):
            url = validate_media_url(thumb.get("url"))
            if url:
                return url

    contents = entry.get("media_content") or []
    for media in contents:
        if isinstance(media, dict):
            url = validate_media_url(media.get("url"))
            if url:
                return url

    enclosures = entry.get("enclosures") or []
    for enc in enclosures:
        if isinstance(enc, dict):
            url = validate_media_url(enc.get("href") or enc.get("url"))
            if url:
                return url

    return extract_first_image_url(raw_summary)


def _extract_entry_summary(entry: Any) -> str | None:
    content_list = entry.get("content") or []
    if isinstance(content_list, list):
        for part in content_list:
            if isinstance(part, dict) and part.get("value"):
                return str(part["value"])
    summary = entry.get("summary") or entry.get("description")
    return str(summary) if summary else None


def _extract_entry_author(entry: Any) -> str | None:
    author = entry.get("author")
    if author:
        return str(author)
    detail = entry.get("author_detail")
    if isinstance(detail, dict) and detail.get("name"):
        return str(detail["name"])
    return None


def _extract_entry_tags(entry: Any) -> list[str]:
    tags = entry.get("tags") or []
    result: list[str] = []
    for tag in tags:
        if isinstance(tag, dict) and tag.get("term"):
            term = str(tag["term"]).strip()
            if term:
                result.append(term)
    return result


def is_json_feed(content_type: str | None, payload: bytes) -> bool:
    ct = (content_type or "").lower()
    if "feed+json" in ct or "application/json" in ct:
        return True
    stripped = payload.lstrip()[:1]
    return stripped == b"{"


def parse_json_feed(payload: bytes, *, platform: str) -> list[NormalizedItem]:
    """Parse JSON Feed 1.0/1.1 into NormalizedItem objects."""
    try:
        doc = json.loads(payload.decode("utf-8", errors="replace"))
    except json.JSONDecodeError:
        return []
    if not isinstance(doc, dict):
        return []
    raw_items = doc.get("items")
    if not isinstance(raw_items, list):
        return []

    feed_title = doc.get("title")
    items: list[NormalizedItem] = []
    for entry in raw_items:
        if not isinstance(entry, dict):
            continue
        url = entry.get("url") or entry.get("external_url") or entry.get("id")
        if not isinstance(url, str):
            continue

        author_name: str | None = None
        authors = entry.get("authors")
        if isinstance(authors, list) and authors and isinstance(authors[0], dict):
            author_name = authors[0].get("name")
        elif isinstance(entry.get("author"), dict):
            author_name = entry["author"].get("name")

        summary_raw = entry.get("summary") or entry.get("content_text") or entry.get("content_html")
        media_url = entry.get("image") or entry.get("banner_image")
        if not media_url:
            attachments = entry.get("attachments") or []
            if isinstance(attachments, list):
                for att in attachments:
                    if isinstance(att, dict) and att.get("url"):
                        media_url = att["url"]
                        break
        if not media_url and isinstance(entry.get("content_html"), str):
            media_url = extract_first_image_url(entry["content_html"])

        published = entry.get("date_published") or entry.get("date_modified")
        meta: dict[str, Any] = {
            "feed_title": feed_title,
            "external_url": entry.get("external_url"),
            "tags": entry.get("tags") if isinstance(entry.get("tags"), list) else None,
            "entry_id": entry.get("id"),
        }

        normalized = normalize_item(
            platform=platform,
            url=url,
            title=entry.get("title"),
            author=author_name,
            summary=str(summary_raw) if summary_raw else None,
            media_url=str(media_url) if media_url else None,
            published_at=published,
            meta=meta,
        )
        if normalized is not None:
            items.append(normalized)
    return items


def parse_xml_feed(payload: bytes, *, platform: str) -> list[NormalizedItem]:
    """Parse RSS / Atom XML using feedparser into NormalizedItem objects."""
    parsed = feedparser.parse(payload)
    feed_title = None
    if getattr(parsed, "feed", None):
        feed_title = parsed.feed.get("title")

    items: list[NormalizedItem] = []
    for entry in getattr(parsed, "entries", []):
        link = entry.get("link") or entry.get("id")
        if not link:
            continue
        summary_raw = _extract_entry_summary(entry)
        media_url = _extract_entry_media_url(entry, summary_raw)
        published = (
            entry.get("published_parsed")
            or entry.get("updated_parsed")
            or entry.get("published")
            or entry.get("updated")
        )
        meta: dict[str, Any] = {
            "feed_title": feed_title,
            "tags": _extract_entry_tags(entry),
            "entry_id": entry.get("id"),
        }
        normalized = normalize_item(
            platform=platform,
            url=str(link),
            title=entry.get("title"),
            author=_extract_entry_author(entry),
            summary=summary_raw,
            media_url=media_url,
            published_at=published,
            meta=meta,
        )
        if normalized is not None:
            items.append(normalized)
    return items


def parse_feed_payload(payload: bytes, *, content_type: str | None, platform: str) -> list[NormalizedItem]:
    if is_json_feed(content_type, payload):
        json_items = parse_json_feed(payload, platform=platform)
        if json_items:
            return json_items
    return parse_xml_feed(payload, platform=platform)


class RssAdapter(BaseAdapter):
    """Collects standard RSS, Atom, and JSON Feeds with conditional GET support."""

    platform = "rss"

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

        items = parse_feed_payload(
            payload,
            content_type=resp_headers.get("Content-Type"),
            platform=self.platform,
        )
        return FetchResult(status="ok", items=items, etag=etag, last_modified=last_modified)
