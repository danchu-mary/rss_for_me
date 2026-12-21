"""FastAPI entrypoint and fault-isolated background scheduler for collector-worker."""

from __future__ import annotations

import asyncio
import hmac
import logging
import time
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Literal

import httpx
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Security, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, Field

from src.adapters import BaseAdapter, SourceContext, TransientUpstreamError, build_adapters
from src.config import Settings, load_settings
from src.db import Database, DuplicateSourceError, SourceNotFoundError
from src.normalizer import validate_feed_url

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("feedhub.collector")

SourceType = Literal["rss", "youtube", "reddit", "x_bridge"]
_bearer_scheme = HTTPBearer(auto_error=False)


class CreateSourceRequest(BaseModel):
    type: SourceType
    name: str = Field(..., min_length=1, max_length=200)
    url: str = Field(..., min_length=1, max_length=2048)
    poll_interval_sec: int | None = Field(default=None, ge=30, le=86400)


class PatchSourceRequest(BaseModel):
    enabled: bool | None = None
    poll_interval_sec: int | None = Field(default=None, ge=30, le=86400)


class SourceResponse(BaseModel):
    id: int
    type: SourceType
    name: str
    url: str
    etag: str | None = None
    last_modified: str | None = None
    poll_interval_sec: int
    last_polled_at: int | None = None
    error_count: int
    last_error: str | None = None
    enabled: bool


class HealthResponse(BaseModel):
    status: str
    db_size_mb: float
    last_polled_at: int | None
    source_error_count: int
    total_items: int
    retention_days: int


class SyncItemResponse(BaseModel):
    id: int
    source_id: int
    guid_hash: str
    canonical_url: str
    title: str
    author: str | None = None
    summary: str | None = None
    media_url: str | None = None
    published_at: int
    fetched_at: int
    meta_json: str | None = None
    source_type: str | None = None
    source_name: str | None = None


class SyncResponse(BaseModel):
    items: list[SyncItemResponse]
    next_cursor: int
    next_after_id: int | None = None
    has_more: bool


async def poll_single_source(
    *,
    db: Database,
    adapter: BaseAdapter,
    source_row: dict[str, Any],
    client: httpx.AsyncClient,
) -> dict[str, Any]:
    """Poll one source with full fault isolation so errors never abort the loop."""
    now_ts = int(time.time())
    ctx = SourceContext(
        id=int(source_row["id"]),
        type=str(source_row["type"]),
        name=str(source_row["name"]),
        url=str(source_row["url"]),
        etag=source_row.get("etag"),
        last_modified=source_row.get("last_modified"),
        poll_interval_sec=int(source_row["poll_interval_sec"]),
        error_count=int(source_row["error_count"]),
    )

    try:
        result = await adapter.fetch(ctx, client)
    except TransientUpstreamError as exc:
        msg = f"{exc}"
        if exc.retry_after_sec:
            msg = f"{msg} (retry-after={exc.retry_after_sec}s)"
        logger.warning("Transient error polling source %s (%s): %s", ctx.id, ctx.name, msg)
        db.record_poll_error(ctx.id, polled_at=now_ts, error_message=msg)
        return {"source_id": ctx.id, "status": "error", "error": msg}
    except Exception as exc:
        msg = f"{type(exc).__name__}: {exc}"
        logger.warning("Failed polling source %s (%s): %s", ctx.id, ctx.name, msg)
        db.record_poll_error(ctx.id, polled_at=now_ts, error_message=msg)
        return {"source_id": ctx.id, "status": "error", "error": msg}

    if result.status == "skipped":
        reason = result.note or "Skipped"
        logger.info("Skipped source %s (%s): %s", ctx.id, ctx.name, reason)
        db.record_poll_skipped(ctx.id, polled_at=now_ts, reason=reason)
        return {"source_id": ctx.id, "status": "skipped", "note": reason}

    if result.status == "not_modified":
        db.record_poll_not_modified(
            ctx.id,
            polled_at=now_ts,
            etag=result.etag,
            last_modified=result.last_modified,
        )
        return {"source_id": ctx.id, "status": "not_modified", "inserted": 0, "skipped": 0}

    inserted, skipped = db.upsert_items(ctx.id, result.items, fetched_at=now_ts)
    db.record_poll_success(
        ctx.id,
        polled_at=now_ts,
        etag=result.etag,
        last_modified=result.last_modified,
    )
    logger.info("Polled source %s (%s): inserted=%d skipped=%d", ctx.id, ctx.name, inserted, skipped)
    return {"source_id": ctx.id, "status": "ok", "inserted": inserted, "skipped": skipped}


async def run_scheduler_cycle(
    *,
    db: Database,
    adapters: dict[str, BaseAdapter],
    client: httpx.AsyncClient,
    max_concurrent_polls: int = 2,
) -> list[dict[str, Any]]:
    """Run one scheduling pass across all due sources with bounded concurrency."""
    due_sources = db.get_due_sources()
    if not due_sources:
        return []

    sem = asyncio.Semaphore(max(1, max_concurrent_polls))

    async def _worker(src: dict[str, Any]) -> dict[str, Any]:
        adapter = adapters.get(src["type"])
        if adapter is None:
            now_ts = int(time.time())
            msg = f"Unsupported source type: {src['type']}"
            db.record_poll_error(int(src["id"]), polled_at=now_ts, error_message=msg)
            return {"source_id": src["id"], "status": "error", "error": msg}
        async with sem:
            return await poll_single_source(db=db, adapter=adapter, source_row=src, client=client)

    results = await asyncio.gather(*(_worker(src) for src in due_sources), return_exceptions=False)
    return list(results)


async def _scheduler_loop(app: FastAPI) -> None:
    settings: Settings = app.state.settings
    db: Database = app.state.db
    adapters: dict[str, BaseAdapter] = app.state.adapters
    client: httpx.AsyncClient = app.state.http_client

    last_maintenance_at = 0.0
    logger.info(
        "Scheduler started (tick=%ds, retention=%dd, x_bridge=%s)",
        settings.scheduler_tick_sec,
        settings.retention_days,
        "enabled" if settings.x_bridge_url else "disabled",
    )

    try:
        while True:
            try:
                await run_scheduler_cycle(
                    db=db,
                    adapters=adapters,
                    client=client,
                    max_concurrent_polls=settings.max_concurrent_polls,
                )
            except Exception:
                logger.exception("Unexpected error in scheduler cycle")

            now_mono = time.monotonic()
            if now_mono - last_maintenance_at >= settings.maintenance_interval_sec:
                try:
                    deleted = db.prune_old_items(settings.retention_days, vacuum=True)
                    if deleted > 0:
                        logger.info("Maintenance pruned %d expired items and ran VACUUM", deleted)
                except Exception:
                    logger.exception("Unexpected error during retention maintenance")
                last_maintenance_at = now_mono

            await asyncio.sleep(settings.scheduler_tick_sec)
    except asyncio.CancelledError:
        logger.info("Scheduler stopped cleanly")
        raise


def create_app(settings: Settings | None = None) -> FastAPI:
    """Create and configure the FastAPI application."""
    cfg = settings if settings is not None else load_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        cfg.ensure_directories()
        db = Database(cfg.db_path)
        db.init_db()

        if not cfg.api_token:
            logger.warning("API_TOKEN is empty! All requests will be rejected until API_TOKEN is configured.")
        elif cfg.api_token == "change-me":
            logger.warning("API_TOKEN is still set to the default placeholder 'change-me'. Change it before deployment.")

        limits = httpx.Limits(max_connections=10, max_keepalive_connections=5)
        client = httpx.AsyncClient(
            timeout=httpx.Timeout(cfg.http_timeout_sec),
            follow_redirects=True,
            limits=limits,
        )

        app.state.settings = cfg
        app.state.db = db
        app.state.adapters = build_adapters(cfg)
        app.state.http_client = client

        scheduler_task: asyncio.Task[None] | None = None
        if not cfg.disable_scheduler:
            scheduler_task = asyncio.create_task(_scheduler_loop(app))

        try:
            yield
        finally:
            if scheduler_task is not None:
                scheduler_task.cancel()
                try:
                    await scheduler_task
                except asyncio.CancelledError:
                    pass
            await client.aclose()

    app = FastAPI(title="FeedHub Collector Worker", version="0.1.0", lifespan=lifespan)

    def require_bearer_token(
        request: Request,
        credentials: HTTPAuthorizationCredentials | None = Security(_bearer_scheme),
    ) -> None:
        expected = request.app.state.settings.api_token
        if not expected:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Server API_TOKEN is not configured",
            )
        if credentials is None or credentials.scheme.lower() != "bearer":
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Missing Bearer token",
                headers={"WWW-Authenticate": "Bearer"},
            )
        if not hmac.compare_digest(credentials.credentials, expected):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid Bearer token",
                headers={"WWW-Authenticate": "Bearer"},
            )

    @app.get("/health", response_model=HealthResponse, dependencies=[Depends(require_bearer_token)])
    async def health(request: Request) -> dict[str, Any]:
        db: Database = request.app.state.db
        current_cfg: Settings = request.app.state.settings
        return db.get_health_stats(retention_days=current_cfg.retention_days)

    @app.get("/sync/items", response_model=SyncResponse, dependencies=[Depends(require_bearer_token)])
    async def sync_items(
        request: Request,
        since: int = Query(default=0, ge=0),
        limit: int = Query(default=200, ge=1, le=500),
        after_id: int | None = Query(default=None, ge=0),
    ) -> dict[str, Any]:
        db: Database = request.app.state.db
        return db.get_sync_items(since=since, limit=limit, after_id=after_id)

    @app.get("/sources", response_model=list[SourceResponse], dependencies=[Depends(require_bearer_token)])
    async def list_sources(request: Request) -> list[dict[str, Any]]:
        db: Database = request.app.state.db
        return db.list_sources()

    @app.post(
        "/sources",
        response_model=SourceResponse,
        status_code=status.HTTP_201_CREATED,
        dependencies=[Depends(require_bearer_token)],
    )
    async def create_source(payload: CreateSourceRequest, request: Request) -> dict[str, Any]:
        db: Database = request.app.state.db
        current_cfg: Settings = request.app.state.settings
        try:
            validated_url = validate_feed_url(
                payload.url,
                allow_x_bridge_scheme=(payload.type == "x_bridge"),
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

        poll_interval = (
            payload.poll_interval_sec
            if payload.poll_interval_sec is not None
            else current_cfg.default_poll_interval_sec
        )
        try:
            return db.create_source(
                source_type=payload.type,
                name=payload.name,
                url=validated_url,
                poll_interval_sec=poll_interval,
            )
        except DuplicateSourceError as exc:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc

    @app.patch("/sources/{source_id}", response_model=SourceResponse, dependencies=[Depends(require_bearer_token)])
    async def patch_source(
        source_id: int,
        payload: PatchSourceRequest,
        request: Request,
    ) -> dict[str, Any]:
        db: Database = request.app.state.db
        try:
            return db.update_source(
                source_id,
                enabled=payload.enabled,
                poll_interval_sec=payload.poll_interval_sec,
            )
        except SourceNotFoundError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc

    return app


app = create_app()
