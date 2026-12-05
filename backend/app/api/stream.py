"""Server-Sent Events endpoint for real-time cluster push and Last-Event-ID replay."""

import asyncio
import json
from collections.abc import AsyncGenerator

from fastapi import APIRouter, Header, Query, Request
from fastapi.responses import StreamingResponse
from sqlalchemy import select

from app.api import ApiException, SseHub, SseOutboxEvent
from app.db.models import RealtimeOutbox
from app.db.session import AsyncSessionLocal

router = APIRouter(prefix="/api/v1/events", tags=["stream"])

_HEARTBEAT_INTERVAL_SECONDS = 25.0


def parse_last_event_id(raw: str | None) -> int | None:
    """Safely parse numeric seq prefix from Last-Event-ID (e.g. '42' or '1795660200-1')."""
    if not raw:
        return None
    prefix = str(raw).strip().split("-")[0]
    if prefix.isdigit():
        return int(prefix)
    return None


def _parse_channels(raw_channels: str) -> tuple[bool, set[str]]:
    """Parse comma-separated channels into (has_breaking, district_pcodes)."""
    tokens = [tok.strip() for tok in raw_channels.split(",") if tok.strip()]
    if not tokens:
        return True, set()

    has_breaking = False
    districts: set[str] = set()
    for tok in tokens:
        if tok == "news:breaking":
            has_breaking = True
        elif tok.startswith("district:") and len(tok) > len("district:"):
            districts.add(tok.split(":", 1)[1])
        else:
            raise ApiException(
                status_code=400,
                code="INVALID_PARAMETER",
                message=f"Unsupported SSE channel '{tok}'.",
            )
    return has_breaking, districts


def _matches_channel(
    district_id: str | None, has_breaking: bool, district_filters: set[str]
) -> bool:
    if has_breaking:
        return True
    return district_id is not None and district_id in district_filters


def _format_sse_frame(seq: int, event_type: str, payload_json: str) -> str:
    return f"id: {seq}\nevent: {event_type}\ndata: {payload_json}\n\n"


@router.get("/stream")
async def stream_events(
    request: Request,
    channels: str = Query(default="news:breaking"),
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
) -> StreamingResponse:
    """Stream real-time News/Map SSE events with replay and 25s heartbeats."""
    has_breaking, district_filters = _parse_channels(channels)
    last_seq = parse_last_event_id(last_event_id)
    hub: SseHub | None = getattr(request.app.state, "sse_hub", None)

    async def event_generator() -> AsyncGenerator[str, None]:
        yield ": connected\n\n"

        seen_seqs: set[int] = set()
        queue = hub.subscribe() if hub is not None else asyncio.Queue()

        try:
            if last_seq is not None:
                async with AsyncSessionLocal() as session:
                    res = await session.execute(
                        select(RealtimeOutbox)
                        .where(RealtimeOutbox.seq > last_seq)
                        .order_by(RealtimeOutbox.seq.asc())
                    )
                    for row in res.scalars().all():
                        if row.seq in seen_seqs:
                            continue
                        if _matches_channel(row.district_id, has_breaking, district_filters):
                            seen_seqs.add(row.seq)
                            payload_json = json.dumps(
                                row.payload, separators=(",", ":"), ensure_ascii=False
                            )
                            yield _format_sse_frame(row.seq, row.event_type, payload_json)

            while True:
                if await request.is_disconnected():
                    break
                try:
                    event: SseOutboxEvent = await asyncio.wait_for(
                        queue.get(), timeout=_HEARTBEAT_INTERVAL_SECONDS
                    )
                except TimeoutError:
                    yield ": heartbeat\n\n"
                    continue

                if event.seq in seen_seqs:
                    continue
                if _matches_channel(event.district_id, has_breaking, district_filters):
                    seen_seqs.add(event.seq)
                    yield _format_sse_frame(event.seq, event.event_type, event.payload_json)
        except asyncio.CancelledError:
            raise
        finally:
            if hub is not None:
                hub.unsubscribe(queue)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
