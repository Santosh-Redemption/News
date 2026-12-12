"""Server-Sent Events endpoint for real-time cluster push and Last-Event-ID replay."""

import asyncio
import json
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from typing import Any

from fastapi import APIRouter, Header, Query, Request
from fastapi.responses import StreamingResponse
from sqlalchemy import select

from app.api import ApiException, SseHub, SseOutboxEvent
from app.db.models import RealtimeOutbox
from app.db.session import AsyncSessionLocal

router = APIRouter(prefix="/api/v1/events", tags=["stream"])

_HEARTBEAT_INTERVAL_SECONDS = 25.0
_NEWS_CLUSTER_EVENT_TYPES = frozenset(
    {"cluster_upserted", "national_cluster_upserted", "cluster_removed"}
)
_DEVELOPING_EVENT_TYPES = frozenset(
    {"developing_event_upserted", "developing_event_retired"}
)


@dataclass(frozen=True)
class ChannelSubscription:
    """Parsed SSE channel subscription flags and district filters."""

    has_breaking: bool
    districts: frozenset[str]
    has_alerts_high: bool
    has_alerts_all: bool
    has_events_developing: bool = False


def parse_last_event_id(raw: str | None) -> int | None:
    """Safely parse numeric seq prefix from Last-Event-ID (e.g. '42' or '1795660200-1')."""
    if not raw:
        return None
    prefix = str(raw).strip().split("-")[0]
    if prefix.isdigit():
        return int(prefix)
    return None


def _parse_channels(raw_channels: str) -> ChannelSubscription:
    """Parse comma-separated channels into news/district and alert subscriptions."""
    tokens = [tok.strip() for tok in raw_channels.split(",") if tok.strip()]
    if not tokens:
        return ChannelSubscription(
            has_breaking=True,
            districts=frozenset(),
            has_alerts_high=False,
            has_alerts_all=False,
        )

    has_breaking = False
    districts: set[str] = set()
    has_alerts_high = False
    has_alerts_all = False
    has_events_developing = False
    for tok in tokens:
        if tok == "news:breaking":
            has_breaking = True
        elif tok == "events:developing":
            has_events_developing = True
        elif tok.startswith("district:") and len(tok) > len("district:"):
            districts.add(tok.split(":", 1)[1])
        elif tok == "alerts:high":
            has_alerts_high = True
        elif tok == "alerts:all":
            has_alerts_all = True
        else:
            raise ApiException(
                status_code=400,
                code="INVALID_PARAMETER",
                message=f"Unsupported SSE channel '{tok}'.",
            )
    return ChannelSubscription(
        has_breaking=has_breaking,
        districts=frozenset(districts),
        has_alerts_high=has_alerts_high,
        has_alerts_all=has_alerts_all,
        has_events_developing=has_events_developing,
    )


def _extract_is_high_priority(payload: dict[str, Any] | str | None) -> bool:
    """Extract boolean is_high_priority flag from an alert_upserted payload."""
    if isinstance(payload, dict):
        return payload.get("is_high_priority") is True
    if isinstance(payload, str):
        try:
            parsed = json.loads(payload)
        except (json.JSONDecodeError, TypeError):
            return False
        if isinstance(parsed, dict):
            return parsed.get("is_high_priority") is True
    return False


def _matches_channel(
    event_type: str,
    district_id: str | None,
    payload: dict[str, Any] | str | None,
    subs: ChannelSubscription,
) -> bool:
    """Match an outbox or live SSE event strictly against subscribed channels."""
    if event_type in _NEWS_CLUSTER_EVENT_TYPES:
        if subs.has_breaking:
            return True
        return district_id is not None and district_id in subs.districts
    if event_type in _DEVELOPING_EVENT_TYPES:
        return subs.has_breaking or subs.has_events_developing
    if event_type == "alert_expired":
        return subs.has_alerts_all or subs.has_alerts_high
    if event_type == "alert_upserted":
        if subs.has_alerts_all:
            return True
        if subs.has_alerts_high:
            return _extract_is_high_priority(payload)
        return False
    return False


def _format_sse_frame(seq: int, event_type: str, payload_json: str) -> str:
    return f"id: {seq}\nevent: {event_type}\ndata: {payload_json}\n\n"


@router.get("/stream")
async def stream_events(
    request: Request,
    channels: str = Query(default="news:breaking"),
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
) -> StreamingResponse:
    """Stream real-time News/Map and Official Alerts SSE events with replay and heartbeats."""
    subs = _parse_channels(channels)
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
                        if _matches_channel(row.event_type, row.district_id, row.payload, subs):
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
                if _matches_channel(
                    event.event_type, event.district_id, event.payload_json, subs
                ):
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
