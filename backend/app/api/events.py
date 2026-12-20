"""Public Developing Events API endpoints (Contract v2.5)."""

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request, Response
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import defer

from app.api import (
    BST,
    ApiException,
    compute_etag,
    etag_response_from_bytes,
    hydrate_pin_details,
    parse_uuid,
    strip_fact_attributions,
    to_bst_iso,
    to_epoch,
)
from app.config import settings
from app.db.models import DevelopingEvent, District, NewsArticle, NewsCluster, Outlet
from app.db.repositories import (
    get_developing_event_with_clusters,
    list_active_developing_events,
)
from app.db.session import get_db
from app.schemas.map_contract import (
    ArticleSource,
    CoverageBreakdown,
    DevelopingEventDetail,
    DevelopingEventDevelopmentItem,
    DevelopingEventListResponse,
    DevelopingEventStepPreview,
    DevelopingEventSummary,
)

router = APIRouter(prefix="/api/v1/news/events", tags=["events"])

_CACHE_HEADERS = {"Cache-Control": "public, max-age=30"}


def build_event_portal_url(event_id: UUID | str) -> str:
    """Build canonical Standalone News Portal URL for a DevelopingEvent."""
    base = settings.NEWS_PORTAL_BASE_URL.rstrip("/")
    return f"{base}/events/{event_id}"


def _safe_coverage_breakdown(raw: dict[str, Any] | None) -> CoverageBreakdown:
    data = raw or {}
    return CoverageBreakdown(
        international_count=int(data.get("international_count", 0)),
        national_count=int(data.get("national_count", 0)),
        local_count=int(data.get("local_count", 0)),
        unique_original_count=int(data.get("unique_original_count", 0)),
        syndicated_duplicate_count=int(data.get("syndicated_duplicate_count", 0)),
    )


def _select_recent_step_indices(count: int, clusters: list[NewsCluster]) -> list[int]:
    """Select up to 3 milestone indices (root, highest-corroboration middle, latest)."""
    if count <= 3:
        return list(range(count))
    middle_indices = range(1, count - 1)
    best_mid = max(
        middle_indices,
        key=lambda idx: (float(clusters[idx].corroboration_index), idx),
    )
    return [0, best_mid, count - 1]


def _source_field(src: ArticleSource | Mapping[str, Any], field: str) -> str:
    val = src.get(field) if isinstance(src, Mapping) else getattr(src, field, None)
    return str(val or "")


def partition_cited_sources[SourceT: (ArticleSource, Mapping[str, Any])](
    event: DevelopingEvent,
    sources: Sequence[SourceT],
    *,
    deduplicate: bool = False,
) -> tuple[list[SourceT], list[SourceT]]:
    """Partition sources into (cited, uncited) using summary brackets and fact attributions."""
    summary_text = (
        f"{event.situation_summary_en or ''} {event.situation_summary_bn or ''}"
    ).lower()
    claim_outlet_ids: set[str] = {
        str(oid).lower()
        for item in (event.fact_attributions or [])
        for oid in (item.get("outlet_ids") or [])
    }
    cited: list[SourceT] = []
    uncited: list[SourceT] = []
    seen_outlets: set[str] = set()

    for src in sources:
        oid_raw = _source_field(src, "outlet_id")
        if deduplicate:
            if oid_raw in seen_outlets:
                continue
            seen_outlets.add(oid_raw)
        oid = oid_raw.lower()
        name_en = _source_field(src, "outlet_name_en").lower()
        name_bn = _source_field(src, "outlet_name_bn").lower()
        is_cited = (
            (bool(oid) and oid in claim_outlet_ids)
            or (bool(oid) and f"[{oid}]" in summary_text)
            or (bool(name_en) and f"[{name_en}]" in summary_text)
            or (bool(name_bn) and f"[{name_bn}]" in summary_text)
        )
        if is_cited:
            cited.append(src)
        else:
            uncited.append(src)

    return cited, uncited


def _pick_summary_sources(
    event: DevelopingEvent,
    candidate_sources: list[ArticleSource],
    *,
    max_sources: int = 12,
) -> list[ArticleSource]:
    """Deduplicate original member sources, prioritizing outlets cited in summary/claims."""
    cited, uncited = partition_cited_sources(event, candidate_sources, deduplicate=True)
    return (cited + uncited)[:max_sources]


async def build_developing_event_summaries(
    session: AsyncSession,
    events: list[DevelopingEvent],
) -> list[DevelopingEventSummary]:
    """Batch-hydrate DevelopingEventSummary payloads for an ordered list of DevelopingEvent rows."""
    if not events:
        return []

    event_ids = [ev.id for ev in events]

    clusters_res = await session.execute(
        select(NewsCluster)
        .where(NewsCluster.developing_event_id.in_(event_ids))
        .order_by(
            NewsCluster.event_time.asc(),
            NewsCluster.created_at.asc(),
            NewsCluster.id.asc(),
        )
    )
    clusters_by_event: dict[UUID, list[NewsCluster]] = {eid: [] for eid in event_ids}
    all_clusters: list[NewsCluster] = []
    for cl in clusters_res.scalars().all():
        if cl.developing_event_id is not None:
            clusters_by_event[cl.developing_event_id].append(cl)
            all_clusters.append(cl)

    district_ids: set[str] = {
        ev.primary_district_id for ev in events if ev.primary_district_id is not None
    }
    district_ids.update(
        cl.district_id for cl in all_clusters if cl.district_id is not None
    )
    districts_by_id: dict[str, tuple[str, str]] = {}
    if district_ids:
        dist_res = await session.execute(
            select(District.id, District.name_en, District.name_bn).where(
                District.id.in_(district_ids)
            )
        )
        for did, name_en, name_bn in dist_res.all():
            districts_by_id[did] = (name_en, name_bn)

    sources_by_event: dict[UUID, list[ArticleSource]] = {eid: [] for eid in event_ids}
    cluster_ids = [cl.id for cl in all_clusters]
    if cluster_ids:
        cluster_to_event = {
            cl.id: cl.developing_event_id
            for cl in all_clusters
            if cl.developing_event_id is not None
        }
        art_res = await session.execute(
            select(NewsArticle, Outlet)
            .join(Outlet, NewsArticle.outlet_id == Outlet.id)
            .options(
                defer(NewsArticle.body),
                defer(NewsArticle.body_norm),
                defer(NewsArticle.raw_html_zstd),
                defer(NewsArticle.minhash_sig),
                defer(NewsArticle.dense_embedding),
                defer(NewsArticle.title_embedding),
            )
            .where(
                NewsArticle.cluster_id.in_(cluster_ids),
                NewsArticle.is_wire_duplicate.is_(False),
            )
            .order_by(
                NewsArticle.published_time.asc(),
                NewsArticle.id.asc(),
            )
        )
        for article, outlet in art_res.all():
            if article.cluster_id is None:
                continue
            eid = cluster_to_event.get(article.cluster_id)
            if eid is None:
                continue
            sources_by_event[eid].append(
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

    summaries: list[DevelopingEventSummary] = []
    for ev in events:
        ev_clusters = clusters_by_event.get(ev.id, [])
        earliest_time = min((cl.event_time for cl in ev_clusters), default=ev.started_at)
        started_bst_date = earliest_time.astimezone(BST).date()
        selected_indices = _select_recent_step_indices(len(ev_clusters), ev_clusters)
        recent_steps: list[DevelopingEventStepPreview] = []
        for idx in selected_indices:
            cl = ev_clusters[idx]
            cl_bst_date = cl.event_time.astimezone(BST).date()
            day_number = max(1, (cl_bst_date - started_bst_date).days + 1)
            dist_pair = (
                districts_by_id.get(cl.district_id) if cl.district_id is not None else None
            )
            cl_cb = cl.coverage_breakdown or {}
            recent_steps.append(
                DevelopingEventStepPreview(
                    cluster_id=str(cl.id),
                    step_no=idx + 1,
                    day_number=day_number,
                    bst_date=cl_bst_date.isoformat(),
                    headline_en=cl.headline_en,
                    headline_bn=cl.headline_bn,
                    location_precision=cl.location_precision,  # type: ignore[arg-type]
                    district_name_en=dist_pair[0] if dist_pair else None,
                    district_name_bn=dist_pair[1] if dist_pair else None,
                    original_sources_count=int(cl_cb.get("unique_original_count", 0)),
                    corroboration_index=float(cl.corroboration_index),
                )
            )

        primary_dist = (
            districts_by_id.get(ev.primary_district_id)
            if ev.primary_district_id is not None
            else None
        )
        summaries.append(
            DevelopingEventSummary(
                id=str(ev.id),
                status=ev.status,  # type: ignore[arg-type]
                sensitivity_tier=ev.sensitivity_tier,  # type: ignore[arg-type]
                is_pinned_spotlight=bool(ev.is_pinned_spotlight),
                primary_category=ev.primary_category,  # type: ignore[arg-type]
                alert_category=ev.alert_category,  # type: ignore[arg-type]
                title_en=ev.title_en,
                title_bn=ev.title_bn,
                situation_summary_en=ev.situation_summary_en,
                situation_summary_bn=ev.situation_summary_bn,
                primary_district_id=ev.primary_district_id,
                primary_district_name_en=primary_dist[0] if primary_dist else None,
                primary_district_name_bn=primary_dist[1] if primary_dist else None,
                affected_district_ids=list(ev.affected_district_ids or []),
                cluster_count=int(ev.cluster_count),
                distinct_bst_days=int(ev.distinct_bst_days),
                unique_original_sources_count=int(ev.unique_original_sources_count),
                coverage_breakdown=_safe_coverage_breakdown(ev.coverage_breakdown),
                max_corroboration_index=float(ev.max_corroboration_index),
                spotlight_score=float(ev.spotlight_score),
                started_at=to_bst_iso(ev.started_at),
                started_at_epoch=to_epoch(ev.started_at),
                last_development_at=to_bst_iso(ev.last_development_at),
                last_development_at_epoch=to_epoch(ev.last_development_at),
                recent_steps=recent_steps,
                sources=_pick_summary_sources(ev, sources_by_event.get(ev.id, [])),
                portal_url=build_event_portal_url(ev.id),
            )
        )
    return summaries


@router.get("")
async def list_developing_events(
    request: Request,
    include_recent: bool = Query(default=False),
    limit: int = Query(default=20, ge=1, le=50),
    tier: Literal["crisis", "trending"] | None = Query(default=None),
    session: AsyncSession = Depends(get_db),
) -> Response:
    """List primary spotlight event, concurrent active events, and optional recent history."""
    cache = getattr(request.app.state, "developing_events_cache", None)
    cache_key = ("list", bool(include_recent), int(limit), tier)
    if cache is not None and cache_key in cache:
        cached_bytes, cached_etag = cache[cache_key]
        return etag_response_from_bytes(
            cached_bytes, request, etag=cached_etag, extra_headers=_CACHE_HEADERS
        )

    active_events, recent_events = await list_active_developing_events(
        session, include_recent=include_recent, limit=limit, tier=tier
    )
    all_summaries = await build_developing_event_summaries(
        session, [*active_events, *recent_events]
    )
    active_count = len(active_events)
    active_summaries = all_summaries[:active_count]
    recent_summaries = all_summaries[active_count:]

    payload = DevelopingEventListResponse(
        timezone="Asia/Dhaka",
        generated_at=to_bst_iso(datetime.now(BST)),
        spotlight_event=active_summaries[0] if active_summaries else None,
        other_active_events=active_summaries[1:],
        recent_events=recent_summaries,
    )
    body_bytes = payload.model_dump_json().encode("utf-8")
    etag = compute_etag(body_bytes)
    if cache is not None:
        cache[cache_key] = (body_bytes, etag)
    return etag_response_from_bytes(
        body_bytes, request, etag=etag, extra_headers=_CACHE_HEADERS
    )


@router.get("/{event_id}")
async def get_developing_event_detail(
    event_id: str,
    request: Request,
    session: AsyncSession = Depends(get_db),
) -> Response:
    """Return full DevelopingEventDetail with chronologically ordered member clusters."""
    eid = parse_uuid(event_id)
    cache = getattr(request.app.state, "developing_events_cache", None)
    cache_key = ("detail", str(eid))
    if cache is not None and cache_key in cache:
        cached_bytes, cached_etag = cache[cache_key]
        return etag_response_from_bytes(
            cached_bytes, request, etag=cached_etag, extra_headers=_CACHE_HEADERS
        )

    result = await get_developing_event_with_clusters(session, eid)
    if result is None:
        raise ApiException(
            status_code=404,
            code="EVENT_NOT_FOUND",
            message="No developing event found for the given ID.",
        )

    event, cluster_rows = result
    summary = (await build_developing_event_summaries(session, [event]))[0]
    pin_details = await hydrate_pin_details(session, cluster_rows)

    earliest_time = min(
        (row_tuple[0].event_time for row_tuple in cluster_rows),
        default=event.started_at,
    )
    started_bst_date = earliest_time.astimezone(BST).date()
    developments: list[DevelopingEventDevelopmentItem] = []
    for idx, (row_tuple, pin_detail) in enumerate(zip(cluster_rows, pin_details, strict=True)):
        cluster_obj = row_tuple[0]
        cl_bst_date = cluster_obj.event_time.astimezone(BST).date()
        day_number = max(1, (cl_bst_date - started_bst_date).days + 1)
        developments.append(
            DevelopingEventDevelopmentItem(
                step_no=idx + 1,
                day_number=day_number,
                bst_date=cl_bst_date.isoformat(),
                cluster=pin_detail,
            )
        )

    detail = DevelopingEventDetail(
        **summary.model_dump(),
        fact_attributions=strip_fact_attributions(list(event.fact_attributions or [])),
        developments=developments,
    )
    body_bytes = detail.model_dump_json().encode("utf-8")
    etag = compute_etag(body_bytes)
    if cache is not None:
        cache[cache_key] = (body_bytes, etag)
    return etag_response_from_bytes(
        body_bytes, request, etag=etag, extra_headers=_CACHE_HEADERS
    )
