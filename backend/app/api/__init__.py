"""Shared API helpers: BST formatting, validation, per-route ETag, detail hydration, and SSE hub."""

import asyncio
import hashlib
import re
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any
from uuid import UUID
from zoneinfo import ZoneInfo

from fastapi import Request, Response
from pydantic import BaseModel
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db.models import DevelopingEvent, District, NewsArticle, NewsCluster, Outlet, Upazila
from app.schemas.map_contract import (
    ArticleSource,
    CoverageBreakdown,
    FactAttribution,
    NewsPinDetail,
)

BST = ZoneInfo("Asia/Dhaka")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


class ApiException(Exception):
    """Structured API error mapped to ApiErrorResponse JSON."""

    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.details = details


def today_bst() -> date:
    """Return the current calendar date in Asia/Dhaka (+06:00)."""
    return datetime.now(BST).date()


def parse_bst_date(raw_date: str | None, *, default_today: bool = True) -> date | None:
    """Parse a strict YYYY-MM-DD date string or raise HTTP 400 INVALID_DATE."""
    if raw_date is None:
        return today_bst() if default_today else None
    cleaned = raw_date.strip()
    if not _DATE_RE.match(cleaned):
        raise ApiException(
            status_code=400,
            code="INVALID_DATE",
            message=f"Invalid date '{raw_date}'. Expected YYYY-MM-DD in Asia/Dhaka.",
        )
    try:
        return date.fromisoformat(cleaned)
    except ValueError as exc:
        raise ApiException(
            status_code=400,
            code="INVALID_DATE",
            message=f"Invalid calendar date '{raw_date}'. Expected YYYY-MM-DD.",
        ) from exc


def parse_uuid(raw_id: str) -> UUID:
    """Parse a UUID string or raise HTTP 400 INVALID_ID."""
    try:
        return UUID(raw_id)
    except (ValueError, AttributeError) as exc:
        raise ApiException(
            status_code=400,
            code="INVALID_ID",
            message=f"Invalid UUID '{raw_id}'.",
        ) from exc


def to_bst_iso(dt: datetime) -> str:
    """Format an aware datetime in Asia/Dhaka ISO 8601 (+06:00) at second precision."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=BST)
    return dt.astimezone(BST).isoformat(timespec="seconds")


def to_epoch(dt: datetime) -> int:
    """Convert an aware datetime to integer Unix epoch seconds."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=BST)
    return int(dt.timestamp())


def compute_etag(body_bytes: bytes) -> str:
    """Compute a quoted strong SHA-256 ETag from serialized JSON bytes."""
    digest = hashlib.sha256(body_bytes).hexdigest()
    return f'"{digest}"'


def _normalize_tag(tag: str) -> str:
    cleaned = tag.strip()
    if cleaned.startswith("W/"):
        cleaned = cleaned[2:].strip()
    if len(cleaned) >= 2 and cleaned.startswith('"') and cleaned.endswith('"'):
        cleaned = cleaned[1:-1]
    return cleaned


def etag_matches(if_none_match: str | None, etag: str) -> bool:
    """Check whether an If-None-Match header matches the computed ETag."""
    if not if_none_match:
        return False
    target = _normalize_tag(etag)
    for candidate in if_none_match.split(","):
        norm = _normalize_tag(candidate)
        if norm == "*" or norm == target:
            return True
    return False


def build_etag_json_response(
    model: BaseModel,
    request: Request,
    *,
    status_code: int = 200,
    extra_headers: dict[str, str] | None = None,
) -> Response:
    """Serialize a Pydantic model to UTF-8 JSON bytes and apply per-route ETag/304."""
    body_bytes = model.model_dump_json().encode("utf-8")
    return etag_response_from_bytes(
        body_bytes,
        request,
        status_code=status_code,
        extra_headers=extra_headers,
    )


def etag_response_from_bytes(
    body_bytes: bytes,
    request: Request,
    *,
    etag: str | None = None,
    status_code: int = 200,
    extra_headers: dict[str, str] | None = None,
) -> Response:
    """Return 304 Not Modified or 200 JSON Response with SHA-256 ETag."""
    resolved_etag = etag or compute_etag(body_bytes)
    headers: dict[str, str] = {"ETag": resolved_etag}
    if extra_headers:
        headers.update(extra_headers)
    if etag_matches(request.headers.get("if-none-match"), resolved_etag):
        return Response(status_code=304, headers=headers)
    return Response(
        content=body_bytes,
        status_code=status_code,
        media_type="application/json; charset=utf-8",
        headers=headers,
    )


def strip_fact_attributions(raw_items: list[dict[str, Any]]) -> list[FactAttribution]:
    """Strip internal evidence arrays from stored fact_attributions JSONB."""
    return [
        FactAttribution(
            claim_en=item["claim_en"],
            claim_bn=item["claim_bn"],
            outlet_ids=list(item.get("outlet_ids", [])),
        )
        for item in raw_items
    ]


def build_portal_url(cluster_id: UUID | str) -> str:
    """Build canonical Standalone News Portal URL for a cluster."""
    base = settings.NEWS_PORTAL_BASE_URL.rstrip("/")
    return f"{base}/cluster/{cluster_id}"


ClusterRowTuple = tuple[
    NewsCluster, str | None, str | None, str | None, str | None, float | None, float | None
]


async def hydrate_pin_details(
    session: AsyncSession,
    cluster_rows: list[ClusterRowTuple],
) -> list[NewsPinDetail]:
    """Batch-hydrate NewsPinDetail models for an ordered list of cluster query tuples."""
    if not cluster_rows:
        return []

    cluster_ids = [row[0].id for row in cluster_rows]
    art_stmt = (
        select(NewsArticle, Outlet)
        .join(Outlet, NewsArticle.outlet_id == Outlet.id)
        .where(
            NewsArticle.cluster_id.in_(cluster_ids),
            NewsArticle.is_wire_duplicate.is_(False),
        )
        .order_by(NewsArticle.published_time.asc(), NewsArticle.id.asc())
    )
    art_res = await session.execute(art_stmt)
    sources_by_cluster: dict[UUID, list[ArticleSource]] = {cid: [] for cid in cluster_ids}
    for article, outlet in art_res.all():
        if article.cluster_id is None:
            continue
        sources_by_cluster[article.cluster_id].append(
            ArticleSource(
                outlet_id=outlet.id,
                outlet_name_en=outlet.name_en,
                outlet_name_bn=outlet.name_bn,
                outlet_scope=outlet.scope,  # type: ignore[arg-type]
                language=article.language,  # type: ignore[arg-type]
                is_wire_duplicate=article.is_wire_duplicate,
                title=article.title,
                url=article.url,
                published_time=to_bst_iso(article.published_time),
            )
        )

    event_ids = {
        row[0].developing_event_id
        for row in cluster_rows
        if row[0].developing_event_id is not None
    }
    events_by_id: dict[UUID, tuple[str, str]] = {}
    if event_ids:
        ev_res = await session.execute(
            select(
                DevelopingEvent.id,
                DevelopingEvent.title_en,
                DevelopingEvent.title_bn,
            ).where(DevelopingEvent.id.in_(event_ids))
        )
        for eid, title_en, title_bn in ev_res.all():
            events_by_id[eid] = (title_en, title_bn)

    details: list[NewsPinDetail] = []
    for cluster, dist_en, dist_bn, upz_en, upz_bn, lon, lat in cluster_rows:
        coords = (
            (float(lon), float(lat))
            if lon is not None and lat is not None and cluster.location_precision != "National"
            else None
        )
        dev_event_id = cluster.developing_event_id
        dev_titles = events_by_id.get(dev_event_id) if dev_event_id is not None else None
        details.append(
            NewsPinDetail(
                id=str(cluster.id),
                pin_type="news",
                district_id=cluster.district_id,
                district_name_en=dist_en,
                district_name_bn=dist_bn,
                upazila_id=cluster.upazila_id,
                upazila_name_en=upz_en,
                upazila_name_bn=upz_bn,
                locality_name_en=getattr(cluster, "locality_name_en", None),
                locality_name_bn=getattr(cluster, "locality_name_bn", None),
                location_precision=cluster.location_precision,  # type: ignore[arg-type]
                resolved_landmark=cluster.resolved_landmark,
                coordinates=coords,
                category=cluster.category,  # type: ignore[arg-type]
                subcategory=getattr(cluster, "subcategory", None),
                is_travel_alert=cluster.is_travel_alert,
                event_time=to_bst_iso(cluster.event_time),
                event_time_epoch=to_epoch(cluster.event_time),
                event_time_confidence=cluster.event_time_confidence,  # type: ignore[arg-type]
                event_time_evidence=getattr(cluster, "event_time_evidence", None),
                published_time=to_bst_iso(cluster.published_time),
                headline_en=cluster.headline_en,
                headline_bn=cluster.headline_bn,
                summary_en=cluster.summary_en,
                summary_bn=cluster.summary_bn,
                corroboration_index=float(cluster.corroboration_index),
                coverage_breakdown=CoverageBreakdown(**cluster.coverage_breakdown),
                fact_attributions=strip_fact_attributions(cluster.fact_attributions),
                sources=sources_by_cluster.get(cluster.id, []),
                portal_url=build_portal_url(cluster.id),
                developing_event_id=(
                    str(dev_event_id)
                    if dev_event_id is not None and dev_titles is not None
                    else None
                ),
                developing_event_title_en=dev_titles[0] if dev_titles is not None else None,
                developing_event_title_bn=dev_titles[1] if dev_titles is not None else None,
            )
        )
    return details


def cluster_detail_select():
    """Return base SQLAlchemy select tuple for NewsPinDetail hydration."""
    return (
        select(
            NewsCluster,
            District.name_en,
            District.name_bn,
            Upazila.name_en,
            Upazila.name_bn,
            func.ST_X(NewsCluster.geom),
            func.ST_Y(NewsCluster.geom),
        )
        .outerjoin(District, NewsCluster.district_id == District.id)
        .outerjoin(Upazila, NewsCluster.upazila_id == Upazila.id)
    )


@dataclass(frozen=True)
class SseOutboxEvent:
    """In-memory event fanned out from Postgres LISTEN to active SSE subscribers."""

    seq: int
    event_type: str
    district_id: str | None
    affected_dates: list[str]
    payload_json: str


class SseHub:
    """Pub/sub hub fanning out realtime_outbox events to connected SSE clients."""

    def __init__(self) -> None:
        self._subscribers: set[asyncio.Queue[SseOutboxEvent]] = set()

    def subscribe(self) -> asyncio.Queue[SseOutboxEvent]:
        """Register and return a bounded queue for an SSE client."""
        queue: asyncio.Queue[SseOutboxEvent] = asyncio.Queue(maxsize=256)
        self._subscribers.add(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue[SseOutboxEvent]) -> None:
        """Remove an SSE client queue on disconnect."""
        self._subscribers.discard(queue)

    def publish(self, event: SseOutboxEvent) -> None:
        """Broadcast an outbox event to all active SSE subscribers without blocking."""
        for queue in list(self._subscribers):
            if queue.full():
                try:
                    queue.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                queue.put_nowait(event)
            except asyncio.QueueFull:
                pass
