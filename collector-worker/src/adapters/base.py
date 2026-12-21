"""Base adapter interface and shared helpers for FeedHub collectors."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Literal

import httpx

from src.normalizer import NormalizedItem

FetchStatus = Literal["ok", "not_modified", "skipped"]


class TransientUpstreamError(Exception):
    """Raised on temporary HTTP failures (429, 5xx) that warrant backoff."""

    def __init__(self, message: str, *, status_code: int | None = None, retry_after_sec: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.retry_after_sec = retry_after_sec


class PayloadTooLargeError(Exception):
    """Raised when an upstream response exceeds max_response_bytes."""


@dataclass(frozen=True)
class SourceContext:
    id: int
    type: str
    name: str
    url: str
    etag: str | None = None
    last_modified: str | None = None
    poll_interval_sec: int = 900
    error_count: int = 0


@dataclass(frozen=True)
class FetchResult:
    status: FetchStatus
    items: list[NormalizedItem] = field(default_factory=list)
    etag: str | None = None
    last_modified: str | None = None
    note: str | None = None


def build_conditional_headers(source: SourceContext, *, user_agent: str | None = None) -> dict[str, str]:
    headers: dict[str, str] = {
        "Accept": "application/atom+xml, application/rss+xml, application/feed+json, application/xml, text/xml, application/json;q=0.9, */*;q=0.5",
    }
    if user_agent:
        headers["User-Agent"] = user_agent
    if source.etag:
        headers["If-None-Match"] = source.etag
    if source.last_modified:
        headers["If-Modified-Since"] = source.last_modified
    return headers


def parse_retry_after(value: str | None) -> int | None:
    if not value:
        return None
    raw = value.strip()
    if raw.isdigit():
        return int(raw)
    return None


async def fetch_bytes_limited(
    client: httpx.AsyncClient,
    url: str,
    *,
    headers: dict[str, str],
    max_bytes: int,
) -> tuple[int, httpx.Headers, bytes]:
    """Stream an HTTP GET response while enforcing a hard byte cap to protect RAM."""
    async with client.stream("GET", url, headers=headers) as response:
        status = response.status_code
        resp_headers = response.headers

        if status == 304:
            return status, resp_headers, b""

        if status == 429 or 500 <= status <= 599:
            retry_after = parse_retry_after(resp_headers.get("Retry-After"))
            raise TransientUpstreamError(
                f"Upstream HTTP {status} for {url}",
                status_code=status,
                retry_after_sec=retry_after,
            )

        response.raise_for_status()

        content_length = resp_headers.get("Content-Length")
        if content_length and content_length.isdigit() and int(content_length) > max_bytes:
            raise PayloadTooLargeError(f"Response exceeds {max_bytes} bytes ({content_length} reported)")

        chunks: list[bytes] = []
        total = 0
        async for chunk in response.aiter_bytes():
            total += len(chunk)
            if total > max_bytes:
                raise PayloadTooLargeError(f"Response exceeded {max_bytes} bytes while streaming")
            chunks.append(chunk)

        return status, resp_headers, b"".join(chunks)


def compute_backoff_seconds(error_count: int, base_interval_sec: int, *, max_backoff_sec: int = 21600) -> int:
    """Exponential backoff capped at max_backoff_sec (default 6h)."""
    if error_count <= 0:
        return max(30, base_interval_sec)
    multiplier = 2 ** min(error_count, 6)
    return min(max(30, base_interval_sec) * multiplier, max_backoff_sec)


class BaseAdapter(ABC):
    """Abstract async feed adapter interface."""

    platform: str

    @abstractmethod
    async def fetch(self, source: SourceContext, client: httpx.AsyncClient) -> FetchResult:
        """Fetch and normalize entries for a single source."""
