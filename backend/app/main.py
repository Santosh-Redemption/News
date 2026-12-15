"""FastAPI application entrypoint, CORS, error handlers, TTLCache, and LISTEN fan-out."""

import asyncio
import contextlib
import json
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg
from cachetools import TTLCache
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from app.api import ApiException, SseHub, SseOutboxEvent
from app.api.admin_events import router as admin_events_router
from app.api.alerts import router as alerts_router
from app.api.clusters import router as clusters_router
from app.api.events import router as events_router
from app.api.filters_meta import router as filters_meta_router
from app.api.pins import router as pins_router
from app.api.search import router as search_router
from app.api.stream import router as stream_router
from app.config import settings
from app.db.session import engine
from app.schemas.map_contract import ApiErrorDetail, ApiErrorResponse

logger = logging.getLogger(__name__)


def _error_response(
    status_code: int,
    code: str,
    message: str,
    details: dict | None = None,
) -> JSONResponse:
    body = ApiErrorResponse(
        error=ApiErrorDetail(code=code, message=message, details=details)
    ).model_dump(exclude_none=True)
    return JSONResponse(status_code=status_code, content=body)


def _evict_day_slice_cache(cache: TTLCache, affected_dates: list[str]) -> None:
    if not affected_dates:
        cache.clear()
        return
    date_set = set(affected_dates)
    for key in list(cache.keys()):
        if key[0] in date_set:
            cache.pop(key, None)


async def _outbox_listener_loop(app: FastAPI) -> None:
    """Listen on PostgreSQL NOTIFY 'news_events', evict TTLCache, and fan out to SSE."""
    notify_queue: asyncio.Queue[int] = asyncio.Queue()
    last_seq = 0

    while True:
        conn: asyncpg.Connection | None = None
        try:
            conn = await asyncpg.connect(settings.PG_DSN)
            if last_seq == 0:
                max_seq = await conn.fetchval(
                    "SELECT COALESCE(MAX(seq), 0) FROM realtime_outbox"
                )
                last_seq = int(max_seq or 0)

            def _on_notify(
                _connection: asyncpg.Connection,
                _pid: int,
                _channel: str,
                payload: str,
            ) -> None:
                if payload.isdigit():
                    notify_queue.put_nowait(int(payload))
                else:
                    notify_queue.put_nowait(-1)

            await conn.add_listener("news_events", _on_notify)

            while True:
                await notify_queue.get()
                while not notify_queue.empty():
                    notify_queue.get_nowait()

                rows = await conn.fetch(
                    """
                    SELECT seq, event_type, district_id, affected_dates, payload
                    FROM realtime_outbox
                    WHERE seq > $1
                    ORDER BY seq ASC
                    """,
                    last_seq,
                )
                for row in rows:
                    seq = int(row["seq"])
                    affected_dates = list(row["affected_dates"] or [])
                    payload_val = row["payload"]
                    if isinstance(payload_val, str):
                        payload_json = payload_val
                    else:
                        payload_json = json.dumps(
                            payload_val, separators=(",", ":"), ensure_ascii=False
                        )

                    event_type = row["event_type"]
                    if event_type in ("alert_upserted", "alert_expired"):
                        alerts_cache = getattr(app.state, "alerts_overlay_cache", None)
                        if alerts_cache is not None:
                            alerts_cache.clear()
                    elif event_type in (
                        "developing_event_upserted",
                        "developing_event_retired",
                    ):
                        dev_cache = getattr(app.state, "developing_events_cache", None)
                        if dev_cache is not None:
                            dev_cache.clear()
                        clusters_cache = getattr(app.state, "clusters_cache", None)
                        if clusters_cache is not None:
                            clusters_cache.clear()
                        trace_cache = getattr(app.state, "cluster_trace_cache", None)
                        if trace_cache is not None:
                            trace_cache.clear()
                    else:
                        _evict_day_slice_cache(app.state.day_slice_cache, affected_dates)
                        search_cache = getattr(app.state, "search_cache", None)
                        if search_cache is not None:
                            search_cache.clear()
                        facets_cache = getattr(app.state, "facets_cache", None)
                        if facets_cache is not None:
                            facets_cache.clear()
                        clusters_cache = getattr(app.state, "clusters_cache", None)
                        if clusters_cache is not None:
                            clusters_cache.clear()
                        trace_cache = getattr(app.state, "cluster_trace_cache", None)
                        if trace_cache is not None:
                            trace_cache.clear()
                    app.state.sse_hub.publish(
                        SseOutboxEvent(
                            seq=seq,
                            event_type=event_type,
                            district_id=row["district_id"],
                            affected_dates=affected_dates,
                            payload_json=payload_json,
                        )
                    )
                    last_seq = seq
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Postgres LISTEN loop interrupted (%s); reconnecting...", exc)
            await asyncio.sleep(1.0)
        finally:
            if conn is not None:
                with contextlib.suppress(Exception):
                    await conn.close()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Initialize day_slice/alerts TTLCaches, SSE hub, and asyncpg LISTEN background task."""
    app.state.day_slice_cache = TTLCache(maxsize=256, ttl=60)
    app.state.alerts_overlay_cache = TTLCache(maxsize=128, ttl=60)
    app.state.search_cache = TTLCache(maxsize=256, ttl=60)
    app.state.facets_cache = TTLCache(maxsize=256, ttl=30)
    app.state.developing_events_cache = TTLCache(maxsize=64, ttl=30)
    app.state.clusters_cache = TTLCache(maxsize=256, ttl=60)
    app.state.cluster_trace_cache = TTLCache(maxsize=256, ttl=60)
    app.state.sse_hub = SseHub()
    listener_task = asyncio.create_task(_outbox_listener_loop(app))
    try:
        yield
    finally:
        listener_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await listener_task
        await engine.dispose()


app = FastAPI(
    title="Aparajeyo News Intelligence & Map Contract API",
    version="2.5.0",
    lifespan=lifespan,
    telemetry={
        "tracing": False,
        "metrics": False,
        "logs": False,
        "operation_spans": False,
    },
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins_list,
    allow_credentials=True,
    allow_methods=["GET", "POST", "PATCH", "OPTIONS"],
    allow_headers=["If-None-Match", "Last-Event-ID", "*"],
    expose_headers=["ETag", "X-Query-Time"],
)


@app.exception_handler(ApiException)
async def api_exception_handler(_request: Request, exc: ApiException) -> JSONResponse:
    """Serialize structured ApiException into ApiErrorResponse."""
    return _error_response(exc.status_code, exc.code, exc.message, exc.details)


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(
    _request: Request, exc: RequestValidationError
) -> JSONResponse:
    """Map validation errors to 400 for date/ID params or standard ApiErrorResponse."""
    errors = exc.errors()
    locs = {".".join(str(part) for part in err.get("loc", ())) for err in errors}
    if any("date" in loc for loc in locs):
        return _error_response(
            400, "INVALID_DATE", "Invalid date parameter. Expected YYYY-MM-DD."
        )
    if any("id" in loc for loc in locs):
        return _error_response(400, "INVALID_ID", "Invalid UUID identifier.")
    return _error_response(
        400,
        "INVALID_PARAMETER",
        "Request parameter validation failed.",
        details={"errors": errors},
    )


@app.exception_handler(StarletteHTTPException)
async def http_exception_handler(
    _request: Request, exc: StarletteHTTPException
) -> JSONResponse:
    """Serialize Starlette HTTP exceptions into ApiErrorResponse."""
    code = "CLUSTER_NOT_FOUND" if exc.status_code == 404 else "HTTP_ERROR"
    return _error_response(exc.status_code, code, str(exc.detail))


@app.exception_handler(Exception)
async def unhandled_exception_handler(_request: Request, exc: Exception) -> JSONResponse:
    """Catch-all handler returning standard 500 ApiErrorResponse."""
    logger.exception("Unhandled exception in API request: %s", exc)
    return _error_response(500, "INTERNAL_ERROR", "An internal server error occurred.")


@app.get("/health")
async def health_check() -> dict[str, str]:
    """Liveness check endpoint."""
    return {"status": "ok"}


app.include_router(pins_router)
app.include_router(alerts_router)
app.include_router(events_router)
app.include_router(admin_events_router)
app.include_router(clusters_router)
app.include_router(filters_meta_router)
app.include_router(search_router)
app.include_router(stream_router)
