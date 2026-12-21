"""Normalization helpers: URL canonicalization, guid_hash, HTML stripping, timestamps."""

from __future__ import annotations

import calendar
import hashlib
import html
import json
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

TRACKING_QUERY_PARAMS = frozenset(
    {
        "fbclid",
        "gclid",
        "igshid",
        "mc_cid",
        "mc_eid",
        "ref",
        "ref_src",
        "ref_url",
        "si",
        "spm",
        "yclid",
        "_openstat",
    }
)

VALID_PLATFORMS = frozenset({"rss", "youtube", "reddit", "x_bridge"})

_WHITESPACE_RE = re.compile(r"\s+")
_IMG_SRC_RE = re.compile(r"""<img[^>]+src=["']([^"']+)["']""", re.IGNORECASE)


@dataclass(frozen=True)
class NormalizedItem:
    guid_hash: str
    canonical_url: str
    title: str
    author: str | None
    summary: str | None
    media_url: str | None
    published_at: int
    meta_json: str | None


class _TextExtractor(HTMLParser):
    """Lightweight stdlib HTML-to-text sanitizer (zero external dependencies)."""

    _IGNORED_TAGS = frozenset({"script", "style", "noscript", "svg", "template"})
    _BLOCK_TAGS = frozenset(
        {"p", "br", "div", "li", "ul", "ol", "h1", "h2", "h3", "h4", "h5", "h6", "blockquote", "tr", "pre"}
    )

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._parts: list[str] = []
        self._skip_depth = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        lowered = tag.lower()
        if lowered in self._IGNORED_TAGS:
            self._skip_depth += 1
        elif self._skip_depth == 0 and lowered in self._BLOCK_TAGS:
            self._parts.append(" ")

    def handle_endtag(self, tag: str) -> None:
        lowered = tag.lower()
        if lowered in self._IGNORED_TAGS and self._skip_depth > 0:
            self._skip_depth -= 1
        elif self._skip_depth == 0 and lowered in self._BLOCK_TAGS:
            self._parts.append(" ")

    def handle_data(self, data: str) -> None:
        if self._skip_depth == 0 and data:
            self._parts.append(data)

    def get_text(self) -> str:
        return "".join(self._parts)


def clean_html_to_text(raw: str | None, *, max_len: int = 1000) -> str | None:
    """Strip HTML tags, decode entities, collapse whitespace, and truncate safely."""
    if not raw:
        return None
    parser = _TextExtractor()
    try:
        parser.feed(raw)
        parser.close()
        text = parser.get_text()
    except Exception:
        text = re.sub(r"<[^>]+>", " ", raw)
    text = html.unescape(text)
    text = _WHITESPACE_RE.sub(" ", text).strip()
    if not text:
        return None
    if len(text) > max_len:
        text = text[: max_len - 1].rstrip() + "…"
    return text


def extract_first_image_url(raw_html: str | None) -> str | None:
    """Extract the first http(s) image src URL from an HTML snippet, without downloading it."""
    if not raw_html:
        return None
    match = _IMG_SRC_RE.search(raw_html)
    if not match:
        return None
    return validate_media_url(html.unescape(match.group(1)))


def validate_http_url(url: str | None) -> str | None:
    """Return stripped URL if it is a valid http/https URL with a host, else None."""
    if not url:
        return None
    candidate = url.strip()
    if not candidate:
        return None
    try:
        parts = urlsplit(candidate)
    except ValueError:
        return None
    if parts.scheme.lower() not in {"http", "https"} or not parts.hostname:
        return None
    return candidate


def validate_media_url(url: str | None) -> str | None:
    """Validate media URL without ever fetching or storing binary assets."""
    return validate_http_url(url)


def validate_feed_url(url: str, *, allow_x_bridge_scheme: bool = False) -> str:
    """Validate a source URL submitted to POST /sources."""
    candidate = url.strip()
    if not candidate:
        raise ValueError("Source URL must not be empty")
    if allow_x_bridge_scheme and candidate.lower().startswith("x_bridge://"):
        if candidate[len("x_bridge://") :].strip():
            return candidate
        raise ValueError("x_bridge:// URL must include a path")

    try:
        parts = urlsplit(candidate)
    except ValueError as exc:
        raise ValueError(f"Invalid URL: {url!r}") from exc

    scheme = parts.scheme.lower()
    if scheme not in {"http", "https"} or not parts.hostname:
        raise ValueError("Source URL must use http or https scheme with a valid host")
    return candidate


def canonicalize_url(url: str) -> str:
    """Canonicalize an item URL by normalizing scheme/host, stripping fragments and trackers."""
    candidate = url.strip()
    parts = urlsplit(candidate)
    scheme = parts.scheme.lower()
    if scheme not in {"http", "https"} or not parts.hostname:
        return candidate

    hostname = parts.hostname.lower()
    try:
        port = parts.port
    except ValueError:
        port = None

    if ":" in hostname and not hostname.startswith("["):
        netloc = f"[{hostname}]"
    else:
        netloc = hostname

    if port is not None and not ((scheme == "http" and port == 80) or (scheme == "https" and port == 443)):
        netloc = f"{netloc}:{port}"

    path = parts.path or "/"
    if len(path) > 1 and path.endswith("/"):
        path = path.rstrip("/")

    # Keep deterministic non-tracking query parameters.
    filtered_query = []
    for k, v in parse_qsl(parts.query, keep_blank_values=False):
        kl = k.lower()
        if kl.startswith("utm_"):
            continue
        if kl in TRACKING_QUERY_PARAMS:
            # Keep `s` or `t` on non-tracking contexts? Skip only common analytics keys.
            continue
        filtered_query.append((k, v))
    filtered_query.sort()
    query = urlencode(filtered_query, doseq=True)

    return urlunsplit((scheme, netloc, path, query, ""))


def compute_guid_hash(platform: str, canonical_url: str) -> str:
    """Compute SHA256(platform + ':' + canonical_url) as lowercase hex."""
    payload = f"{platform}:{canonical_url}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def parse_timestamp(value: Any, *, fallback_ts: int | None = None) -> int:
    """Convert struct_time, ISO-8601, RFC-2822, or epoch number into UTC Unix seconds."""
    now_ts = int(time.time()) if fallback_ts is None else int(fallback_ts)
    if value is None:
        return now_ts

    if isinstance(value, time.struct_time):
        return int(calendar.timegm(value))

    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return int(value.astimezone(timezone.utc).timestamp())

    if isinstance(value, (int, float)):
        ts = float(value)
        # Guard against millisecond timestamps.
        if ts > 1e12:
            ts /= 1000.0
        return int(ts)

    if isinstance(value, str):
        raw = value.strip()
        if not raw:
            return now_ts
        try:
            iso = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
            dt = datetime.fromisoformat(iso)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return int(dt.astimezone(timezone.utc).timestamp())
        except ValueError:
            pass
        try:
            dt = parsedate_to_datetime(raw)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return int(dt.astimezone(timezone.utc).timestamp())
        except (TypeError, ValueError):
            pass

    return now_ts


def normalize_item(
    *,
    platform: str,
    url: str,
    title: str | None,
    author: str | None = None,
    summary: str | None = None,
    media_url: str | None = None,
    published_at: Any = None,
    meta: dict[str, Any] | None = None,
    fallback_ts: int | None = None,
) -> NormalizedItem | None:
    """Build a canonicalized, deduplication-ready NormalizedItem."""
    if not validate_http_url(url):
        return None
    canonical = canonicalize_url(url)
    clean_title = clean_html_to_text(title, max_len=300) or canonical
    clean_author = clean_html_to_text(author, max_len=200)
    clean_summary = clean_html_to_text(summary, max_len=1000)
    valid_media = validate_media_url(media_url)
    pub_ts = parse_timestamp(published_at, fallback_ts=fallback_ts)
    guid_hash = compute_guid_hash(platform, canonical)

    meta_json: str | None = None
    if meta:
        compact_meta = {k: v for k, v in meta.items() if v is not None and v != "" and v != []}
        if compact_meta:
            meta_json = json.dumps(compact_meta, ensure_ascii=False, separators=(",", ":"))

    return NormalizedItem(
        guid_hash=guid_hash,
        canonical_url=canonical,
        title=clean_title,
        author=clean_author,
        summary=clean_summary,
        media_url=valid_media,
        published_at=pub_ts,
        meta_json=meta_json,
    )
