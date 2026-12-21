"""Custom X bridge adapter that skips safely when X_BRIDGE_URL is unset."""

from __future__ import annotations

from urllib.parse import urljoin

import httpx

from src.adapters.base import BaseAdapter, FetchResult, SourceContext, build_conditional_headers, fetch_bytes_limited
from src.adapters.rss import DEFAULT_USER_AGENT, parse_feed_payload


def resolve_x_bridge_url(bridge_base_url: str, source_url: str) -> str:
    """Resolve logical x_bridge:// or relative URLs against X_BRIDGE_URL."""
    trimmed = source_url.strip()
    if trimmed.startswith("x_bridge://"):
        rel = trimmed[len("x_bridge://") :].lstrip("/")
        base = bridge_base_url.rstrip("/") + "/"
        return urljoin(base, rel)
    if trimmed.startswith("http://") or trimmed.startswith("https://"):
        return trimmed
    base = bridge_base_url.rstrip("/") + "/"
    return urljoin(base, trimmed.lstrip("/"))


class XBridgeAdapter(BaseAdapter):
    """Collects feeds from an external custom X bridge endpoint.

    When X_BRIDGE_URL is empty/unset, fetch() immediately returns status='skipped'
    without making any network request or incrementing source error_count.
    """

    platform = "x_bridge"

    def __init__(
        self,
        *,
        bridge_url: str | None,
        max_response_bytes: int = 5 * 1024 * 1024,
        user_agent: str = DEFAULT_USER_AGENT,
    ) -> None:
        self.bridge_url = bridge_url.strip() if bridge_url and bridge_url.strip() else None
        self.max_response_bytes = max_response_bytes
        self.user_agent = user_agent

    async def fetch(self, source: SourceContext, client: httpx.AsyncClient) -> FetchResult:
        if not self.bridge_url:
            return FetchResult(status="skipped", items=[], note="X_BRIDGE_URL is not configured")

        target_url = resolve_x_bridge_url(self.bridge_url, source.url)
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

        items = parse_feed_payload(
            payload,
            content_type=resp_headers.get("Content-Type"),
            platform=self.platform,
        )
        return FetchResult(status="ok", items=items, etag=etag, last_modified=last_modified)
