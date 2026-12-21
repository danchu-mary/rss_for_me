"""Comprehensive verification tests for collector-worker."""

from __future__ import annotations

import asyncio
import json
import tempfile
import time
import unittest
from pathlib import Path

import httpx
from fastapi.testclient import TestClient

from src.adapters import RedditAdapter, RssAdapter, SourceContext, XBridgeAdapter, YouTubeAdapter, build_adapters
from src.config import Settings
from src.db import Database
from src.main import create_app, poll_single_source, run_scheduler_cycle
from src.normalizer import canonicalize_url, clean_html_to_text, compute_guid_hash

SAMPLE_RSS = b"""<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:media="http://search.yahoo.com/mrss/">
  <channel>
    <title>Example Tech Blog</title>
    <link>https://example.com</link>
    <description>Updates</description>
    <item>
      <title>Hello &amp; Welcome</title>
      <link>https://Example.COM/posts/hello/?utm_source=rss&amp;fbclid=abc#section</link>
      <author>Alice</author>
      <description>&lt;p&gt;First &lt;b&gt;post&lt;/b&gt; summary.&lt;/p&gt;&lt;script&gt;evil()&lt;/script&gt;</description>
      <pubDate>Mon, 01 Dec 2025 12:00:00 GMT</pubDate>
      <media:thumbnail url="https://cdn.example.com/thumb.jpg" />
    </item>
    <item>
      <title>Hello Duplicate</title>
      <link>https://example.com/posts/hello</link>
      <description>Same canonical URL with no trackers</description>
      <pubDate>Mon, 01 Dec 2025 12:00:00 GMT</pubDate>
    </item>
  </channel>
</rss>
"""

SAMPLE_JSON_FEED = json.dumps(
    {
        "version": "https://jsonfeed.org/version/1.1",
        "title": "Sample JSON Feed",
        "items": [
            {
                "id": "jf-1",
                "url": "https://jsonfeed.example/post/1?utm_medium=email",
                "title": "JSON Feed Item",
                "content_html": "<p>Clean <em>JSON</em> content</p>",
                "authors": [{"name": "Bob"}],
                "date_published": "2025-12-02T10:30:00Z",
                "image": "https://jsonfeed.example/cover.png",
                "tags": ["rust", "rss"],
            }
        ],
    }
).encode("utf-8")

SAMPLE_YOUTUBE_ATOM = b"""<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns:yt="http://www.youtube.com/xml/schemas/2015"
      xmlns:media="http://search.yahoo.com/mrss/"
      xmlns="http://www.w3.org/2005/Atom">
  <title>Demo Channel</title>
  <yt:channelId>UC1234567890</yt:channelId>
  <entry>
    <id>yt:video:dQw4w9WgXcQ</id>
    <yt:videoId>dQw4w9WgXcQ</yt:videoId>
    <title>Demo Video</title>
    <link rel="alternate" href="https://www.youtube.com/watch?v=dQw4w9WgXcQ"/>
    <author><name>Demo Creator</name></author>
    <published>2025-12-03T08:00:00+00:00</published>
    <media:group>
      <media:description>Video description here.</media:description>
      <media:thumbnail url="https://i.ytimg.com/vi/dQw4w9WgXcQ/hqdefault.jpg" width="480" height="360"/>
    </media:group>
  </entry>
</feed>
"""

SAMPLE_REDDIT_RSS = b"""<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom" xmlns:media="http://search.yahoo.com/mrss/">
  <title>rust</title>
  <entry>
    <id>t3_abc123</id>
    <title>New Rust release discussion</title>
    <link href="https://www.reddit.com/r/rust/comments/abc123/new_rust_release/"/>
    <author><name>/u/ferris</name></author>
    <category term="rust"/>
    <updated>2025-12-04T09:15:00+00:00</updated>
    <content type="html">&lt;img src="https://preview.redd.it/sample.jpg" /&gt;&lt;p&gt;Great release!&lt;/p&gt;</content>
  </entry>
</feed>
"""


def _make_settings(tmp_dir: Path, *, api_token: str = "test-secret", x_bridge_url: str | None = None) -> Settings:
    return Settings(
        api_token=api_token,
        data_dir=tmp_dir / "data",
        db_path=tmp_dir / "data" / "server.db",
        host="127.0.0.1",
        port=8080,
        retention_days=60,
        default_poll_interval_sec=900,
        reddit_user_agent="linux:feedhub-test:0.1 (by /u/tester)",
        x_bridge_url=x_bridge_url,
        disable_scheduler=True,
    )


class NormalizerTests(unittest.TestCase):
    def test_canonicalize_and_guid_hash(self) -> None:
        a = canonicalize_url("https://Example.COM:443/posts/hello/?utm_source=x&b=2&a=1&fbclid=123#frag")
        b = canonicalize_url("https://example.com/posts/hello?a=1&b=2")
        self.assertEqual(a, "https://example.com/posts/hello?a=1&b=2")
        self.assertEqual(a, b)
        self.assertEqual(compute_guid_hash("rss", a), compute_guid_hash("rss", b))
        self.assertNotEqual(compute_guid_hash("rss", a), compute_guid_hash("reddit", a))

    def test_html_sanitizer_strips_scripts(self) -> None:
        cleaned = clean_html_to_text("<p>Hello &amp; <b>world</b></p><script>alert(1)</script><style>a{}</style>")
        self.assertEqual(cleaned, "Hello & world")


class ApiAndDbTests(unittest.TestCase):
    def test_auth_required_and_empty_token_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            app_empty = create_app(_make_settings(Path(td), api_token=""))
            with TestClient(app_empty) as client:
                r = client.get("/health", headers={"Authorization": "Bearer anything"})
                self.assertEqual(r.status_code, 503)

            app = create_app(_make_settings(Path(td), api_token="secret-123"))
            with TestClient(app) as client:
                self.assertEqual(client.get("/health").status_code, 401)
                self.assertEqual(
                    client.get("/health", headers={"Authorization": "Bearer wrong"}).status_code,
                    401,
                )
                self.assertEqual(client.get("/sources").status_code, 401)
                self.assertEqual(client.get("/sync/items").status_code, 401)
                ok = client.get("/health", headers={"Authorization": "Bearer secret-123"})
                self.assertEqual(ok.status_code, 200)
                body = ok.json()
                for key in ("status", "db_size_mb", "last_polled_at", "source_error_count", "total_items", "retention_days"):
                    self.assertIn(key, body)
                self.assertEqual(body["status"], "ok")
                self.assertEqual(body["retention_days"], 60)

    def test_sources_crud_and_sync_dedup_pagination(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            settings = _make_settings(Path(td))
            app = create_app(settings)
            headers = {"Authorization": "Bearer test-secret"}
            with TestClient(app) as client:
                # Create source
                r = client.post(
                    "/sources",
                    headers=headers,
                    json={"type": "rss", "name": "Example Blog", "url": "https://example.com/feed.xml", "poll_interval_sec": 600},
                )
                self.assertEqual(r.status_code, 201)
                src = r.json()
                self.assertEqual(src["poll_interval_sec"], 600)
                self.assertTrue(src["enabled"])

                # Duplicate URL rejected with 409
                dup = client.post(
                    "/sources",
                    headers=headers,
                    json={"type": "rss", "name": "Dup", "url": "https://example.com/feed.xml"},
                )
                self.assertEqual(dup.status_code, 409)

                # Invalid URL rejected with 422
                bad = client.post(
                    "/sources",
                    headers=headers,
                    json={"type": "rss", "name": "Bad", "url": "javascript:alert(1)"},
                )
                self.assertEqual(bad.status_code, 422)

                # Logical x_bridge:// URL accepted only for x_bridge source type
                xb_wrong = client.post(
                    "/sources",
                    headers=headers,
                    json={"type": "rss", "name": "Wrong", "url": "x_bridge://list/main.json"},
                )
                self.assertEqual(xb_wrong.status_code, 422)
                xb_ok = client.post(
                    "/sources",
                    headers=headers,
                    json={"type": "x_bridge", "name": "X List", "url": "x_bridge://list/main.json"},
                )
                self.assertEqual(xb_ok.status_code, 201)

                # Patch source
                patched = client.patch(
                    f"/sources/{src['id']}",
                    headers=headers,
                    json={"enabled": False, "poll_interval_sec": 1200},
                )
                self.assertEqual(patched.status_code, 200)
                self.assertFalse(patched.json()["enabled"])
                self.assertEqual(patched.json()["poll_interval_sec"], 1200)

                # List sources
                listed = client.get("/sources", headers=headers)
                self.assertEqual(listed.status_code, 200)
                self.assertEqual(len(listed.json()), 2)

                # Insert items with duplicate guid_hash and same fetched_at tie-breaking
                db: Database = app.state.db
                from src.normalizer import normalize_item

                same_ts = 1700000100
                norm_items = [
                    normalize_item(platform="rss", url="https://example.com/1?utm_source=a", title="Item 1"),
                    normalize_item(platform="rss", url="https://example.com/1", title="Item 1 Dup"),
                    normalize_item(platform="rss", url="https://example.com/2", title="Item 2"),
                    normalize_item(platform="rss", url="https://example.com/3", title="Item 3"),
                ]
                inserted, skipped = db.upsert_items(src["id"], [i for i in norm_items if i], fetched_at=same_ts)
                self.assertEqual(inserted, 3)
                self.assertEqual(skipped, 1)

                # Paginate 2 then 1 using after_id tie-break
                page1 = client.get("/sync/items?since=0&limit=2", headers=headers).json()
                self.assertEqual(len(page1["items"]), 2)
                self.assertTrue(page1["has_more"])
                self.assertEqual(page1["next_cursor"], same_ts)

                page2 = client.get(
                    f"/sync/items?since={page1['next_cursor']}&after_id={page1['next_after_id']}&limit=2",
                    headers=headers,
                ).json()
                self.assertEqual(len(page2["items"]), 1)
                self.assertFalse(page2["has_more"])
                self.assertEqual(page2["items"][0]["title"], "Item 3")

    def test_retention_prune_and_vacuum(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db = Database(Path(td) / "server.db")
            db.init_db()
            src = db.create_source(source_type="rss", name="Old", url="https://old.example/rss", poll_interval_sec=900)
            from src.normalizer import normalize_item

            now = int(time.time())
            old_ts = now - (90 * 86400)
            old_item = normalize_item(platform="rss", url="https://old.example/1", title="Expired")
            new_item = normalize_item(platform="rss", url="https://old.example/2", title="Fresh")
            assert old_item and new_item
            db.upsert_items(src["id"], [old_item], fetched_at=old_ts)
            db.upsert_items(src["id"], [new_item], fetched_at=now)
            deleted = db.prune_old_items(60, now_ts=now, vacuum=True)
            self.assertEqual(deleted, 1)
            stats = db.get_health_stats(retention_days=60)
            self.assertEqual(stats["total_items"], 1)


class AdapterAndSchedulerTests(unittest.IsolatedAsyncioTestCase):
    async def test_rss_and_json_feed_and_304(self) -> None:
        seen_headers: list[dict[str, str]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen_headers.append(dict(request.headers))
            if request.url.path == "/rss.xml":
                if request.headers.get("if-none-match") == '"v1"':
                    return httpx.Response(304, headers={"ETag": '"v1"'})
                return httpx.Response(
                    200,
                    content=SAMPLE_RSS,
                    headers={"Content-Type": "application/rss+xml", "ETag": '"v1"', "Last-Modified": "Mon, 01 Dec 2025 12:00:00 GMT"},
                )
            if request.url.path == "/feed.json":
                return httpx.Response(200, content=SAMPLE_JSON_FEED, headers={"Content-Type": "application/feed+json"})
            return httpx.Response(404)

        adapter = RssAdapter()
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            src = SourceContext(id=1, type="rss", name="Blog", url="https://example.com/rss.xml")
            res = await adapter.fetch(src, client)
            self.assertEqual(res.status, "ok")
            self.assertEqual(res.etag, '"v1"')
            self.assertEqual(len(res.items), 2)
            # Both items normalize to the same canonical URL & guid_hash
            self.assertEqual(res.items[0].guid_hash, res.items[1].guid_hash)
            self.assertEqual(res.items[0].summary, "First post summary.")
            self.assertEqual(res.items[0].media_url, "https://cdn.example.com/thumb.jpg")

            # Conditional GET returns 304
            src_cached = SourceContext(id=1, type="rss", name="Blog", url="https://example.com/rss.xml", etag='"v1"')
            res304 = await adapter.fetch(src_cached, client)
            self.assertEqual(res304.status, "not_modified")

            # JSON Feed parsing
            src_json = SourceContext(id=2, type="rss", name="JF", url="https://example.com/feed.json")
            res_json = await adapter.fetch(src_json, client)
            self.assertEqual(res_json.status, "ok")
            self.assertEqual(len(res_json.items), 1)
            self.assertEqual(res_json.items[0].canonical_url, "https://jsonfeed.example/post/1")
            self.assertEqual(res_json.items[0].author, "Bob")

    async def test_youtube_adapter_extracts_video_id_and_thumbnail(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, content=SAMPLE_YOUTUBE_ATOM, headers={"Content-Type": "application/atom+xml"})

        adapter = YouTubeAdapter()
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            src = SourceContext(id=1, type="youtube", name="YT", url="https://www.youtube.com/feeds/videos.xml?channel_id=UC1234567890")
            res = await adapter.fetch(src, client)
            self.assertEqual(res.status, "ok")
            self.assertEqual(len(res.items), 1)
            meta = json.loads(res.items[0].meta_json or "{}")
            self.assertEqual(meta["video_id"], "dQw4w9WgXcQ")
            self.assertEqual(meta["thumbnail_url"], "https://i.ytimg.com/vi/dQw4w9WgXcQ/hqdefault.jpg")
            self.assertEqual(res.items[0].media_url, meta["thumbnail_url"])

    async def test_reddit_sends_user_agent_and_handles_429(self) -> None:
        captured_ua: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            captured_ua.append(request.headers.get("user-agent", ""))
            if "limited" in str(request.url):
                return httpx.Response(429, headers={"Retry-After": "120"})
            return httpx.Response(200, content=SAMPLE_REDDIT_RSS, headers={"Content-Type": "application/atom+xml"})

        ua = "linux:feedhub-test:0.1 (by /u/tester)"
        adapter = RedditAdapter(user_agent=ua)
        with tempfile.TemporaryDirectory() as td:
            db = Database(Path(td) / "server.db")
            db.init_db()
            src_ok = db.create_source(source_type="reddit", name="r/rust", url="https://www.reddit.com/r/rust", poll_interval_sec=900)
            src_429 = db.create_source(source_type="reddit", name="r/limited", url="https://www.reddit.com/r/limited.rss", poll_interval_sec=900)

            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                r1 = await poll_single_source(db=db, adapter=adapter, source_row=src_ok, client=client)
                r2 = await poll_single_source(db=db, adapter=adapter, source_row=src_429, client=client)

            self.assertEqual(captured_ua, [ua, ua])
            self.assertEqual(r1["status"], "ok")
            self.assertEqual(r1["inserted"], 1)
            self.assertEqual(r2["status"], "error")
            failed_row = db.get_source(src_429["id"])
            self.assertEqual(failed_row["error_count"], 1)
            self.assertIn("429", failed_row["last_error"] or "")

    async def test_x_bridge_skips_when_unset_and_fetches_when_set(self) -> None:
        called = False

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal called
            called = True
            return httpx.Response(200, content=SAMPLE_JSON_FEED, headers={"Content-Type": "application/feed+json"})

        with tempfile.TemporaryDirectory() as td:
            db = Database(Path(td) / "server.db")
            db.init_db()
            src = db.create_source(source_type="x_bridge", name="X Feed", url="x_bridge://list/main.json", poll_interval_sec=900)
            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                unset_adapter = XBridgeAdapter(bridge_url=None)
                skipped = await poll_single_source(db=db, adapter=unset_adapter, source_row=src, client=client)
                self.assertEqual(skipped["status"], "skipped")
                self.assertFalse(called)
                row = db.get_source(src["id"])
                self.assertEqual(row["error_count"], 0)

                set_adapter = XBridgeAdapter(bridge_url="https://bridge.internal/feeds")
                ok = await poll_single_source(db=db, adapter=set_adapter, source_row=row, client=client)
                self.assertEqual(ok["status"], "ok")
                self.assertTrue(called)
                self.assertEqual(ok["inserted"], 1)

    async def test_scheduler_fault_isolation(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            if "broken" in str(request.url):
                raise httpx.ConnectTimeout("timed out")
            return httpx.Response(200, content=SAMPLE_RSS, headers={"Content-Type": "application/rss+xml"})

        with tempfile.TemporaryDirectory() as td:
            settings = _make_settings(Path(td))
            db = Database(settings.db_path)
            db.init_db()
            s_bad = db.create_source(source_type="rss", name="Broken", url="https://broken.example/rss", poll_interval_sec=900)
            s_good = db.create_source(source_type="rss", name="Good", url="https://good.example/rss", poll_interval_sec=900)
            adapters = build_adapters(settings)

            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                results = await run_scheduler_cycle(db=db, adapters=adapters, client=client)

            by_id = {r["source_id"]: r for r in results}
            self.assertEqual(by_id[s_bad["id"]]["status"], "error")
            self.assertEqual(by_id[s_good["id"]]["status"], "ok")
            # Duplicate entry inside SAMPLE_RSS is deduplicated to 1 inserted + 1 skipped
            self.assertEqual(by_id[s_good["id"]]["inserted"], 1)
            self.assertEqual(by_id[s_good["id"]]["skipped"], 1)
            self.assertEqual(db.get_source(s_bad["id"])["error_count"], 1)
            self.assertEqual(db.get_source(s_good["id"])["error_count"], 0)


if __name__ == "__main__":
    unittest.main()
