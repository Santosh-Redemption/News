"""Operator override API endpoints for Developing Events (ADMIN_API_KEY gated)."""

import hmac
from collections import Counter
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, Header, Request, Response, status
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.api import BST, ApiException, parse_uuid, strip_fact_attributions
from app.api.events import build_developing_event_summaries
from app.config import settings
from app.db.models import DevelopingEvent, NewsArticle, NewsCluster, Outlet
from app.db.repositories import insert_outbox_event
from app.db.session import get_db
from app.pipeline.alerts.news_extractor import retire_incident_alerts_for_refs
from app.schemas.map_contract import DevelopingEventStatus, DevelopingEventTier

router = APIRouter(prefix="/api/v1/admin/news/events", tags=["admin-events"])


class CreateDevelopingEventRequest(BaseModel):
    """Request body for POST /api/v1/admin/news/events."""

    model_config = ConfigDict(extra="forbid")

    cluster_ids: list[UUID] = Field(min_length=1)
    sensitivity_tier: DevelopingEventTier
    is_pinned_spotlight: bool = False
    title_en: str | None = None
    title_bn: str | None = None
    situation_summary_en: str | None = None
    situation_summary_bn: str | None = None


class PatchDevelopingEventRequest(BaseModel):
    """Partial operator override body for PATCH /api/v1/admin/news/events/{event_id}."""

    model_config = ConfigDict(extra="forbid")

    is_pinned_spotlight: bool | None = None
    status: DevelopingEventStatus | None = None
    is_force_retired: bool | None = None
    sensitivity_tier: DevelopingEventTier | None = None
    title_en: str | None = None
    title_bn: str | None = None
    situation_summary_en: str | None = None
    situation_summary_bn: str | None = None
    attach_cluster_ids: list[UUID] | None = None
    detach_cluster_ids: list[UUID] | None = None


def _require_admin_auth(authorization: str | None = Header(default=None)) -> None:
    """Fail-closed static Bearer authentication against settings.ADMIN_API_KEY."""
    configured = settings.ADMIN_API_KEY
    if not configured:
        raise ApiException(
            status_code=503,
            code="ADMIN_DISABLED",
            message="Admin event overrides are disabled (ADMIN_API_KEY is not configured).",
        )
    if not authorization:
        raise ApiException(
            status_code=401,
            code="UNAUTHORIZED",
            message="Missing Authorization Bearer token.",
        )
    parts = authorization.strip().split(None, 1)
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1]:
        raise ApiException(
            status_code=401,
            code="UNAUTHORIZED",
            message="Invalid Authorization header format.",
        )
    if not hmac.compare_digest(parts[1], configured):
        raise ApiException(
            status_code=401,
            code="UNAUTHORIZED",
            message="Invalid admin Bearer token.",
        )


def _compute_spotlight_score(
    *,
    status_val: str,
    sensitivity_tier: str,
    unique_original_sources_count: int,
    scopes_present: int,
    distinct_bst_days: int,
    max_corroboration_index: float,
    quiet_hours: float,
) -> float:
    """Pure-Python deterministic spotlight ranking score without outlet prestige bias."""
    if status_val not in ("developing", "monitoring"):
        return 0.0
    base_weights = {
        ("developing", "crisis"): 1000.0,
        ("developing", "trending"): 500.0,
        ("monitoring", "crisis"): 420.0,
        ("monitoring", "trending"): 150.0,
    }
    base = base_weights.get((status_val, sensitivity_tier), 0.0)
    corroboration = (
        min(max(0, unique_original_sources_count), 40) * 3.5
        + min(max(0, scopes_present), 3) * 20.0
        + min(max(0, distinct_bst_days), 10) * 12.0
        + float(max_corroboration_index) * 0.5
    )
    decay = max(0.0, quiet_hours - 12.0) * 1.5
    return round(max(0.0, base + corroboration - decay), 2)


async def _recompute_event_aggregates_sql(
    session: AsyncSession,
    event: DevelopingEvent,
    *,
    now_utc: datetime,
) -> None:
    """Recompute DevelopingEvent stats and spotlight_score purely via SQLAlchemy."""
    cl_res = await session.execute(
        select(NewsCluster)
        .where(NewsCluster.developing_event_id == event.id)
        .order_by(
            NewsCluster.event_time.asc(),
            NewsCluster.created_at.asc(),
            NewsCluster.id.asc(),
        )
    )
    clusters = list(cl_res.scalars().all())
    if not clusters:
        event.cluster_count = 0
        event.distinct_bst_days = 0
        event.unique_original_sources_count = 0
        event.coverage_breakdown = {
            "international_count": 0,
            "national_count": 0,
            "local_count": 0,
            "unique_original_count": 0,
            "syndicated_duplicate_count": 0,
        }
        event.max_corroboration_index = Decimal("0.00")
        event.spotlight_score = Decimal("0.00")
        event.root_cluster_id = None
        event.latest_cluster_id = None
        event.primary_district_id = None
        event.affected_district_ids = []
        return

    event.cluster_count = len(clusters)
    event.root_cluster_id = clusters[0].id
    event.latest_cluster_id = clusters[-1].id
    event.started_at = clusters[0].event_time
    event.last_development_at = clusters[-1].event_time
    event.distinct_bst_days = len({c.event_time.astimezone(BST).date() for c in clusters})
    event.max_corroboration_index = max(
        (Decimal(str(c.corroboration_index)) for c in clusters), default=Decimal("0.00")
    )

    category_counts = Counter(c.category for c in clusters)
    event.primary_category = category_counts.most_common(1)[0][0]

    district_counts: Counter[str] = Counter(
        c.district_id for c in clusters if c.district_id is not None
    )
    event.primary_district_id = (
        district_counts.most_common(1)[0][0] if district_counts else None
    )

    affected: list[str] = []
    seen_dist: set[str] = set()
    for c in clusters:
        for did in [c.district_id, *(c.mentioned_district_ids or [])]:
            if did and did not in seen_dist:
                seen_dist.add(did)
                affected.append(did)
    event.affected_district_ids = affected

    cluster_ids = [c.id for c in clusters]
    art_res = await session.execute(
        select(NewsArticle.outlet_id, Outlet.scope, NewsArticle.is_wire_duplicate)
        .join(Outlet, NewsArticle.outlet_id == Outlet.id)
        .where(NewsArticle.cluster_id.in_(cluster_ids))
    )
    original_outlets: dict[str, str] = {}
    syndicated_dups = 0
    for outlet_id, scope, is_dup in art_res.all():
        if is_dup:
            syndicated_dups += 1
        elif outlet_id not in original_outlets:
            original_outlets[outlet_id] = str(scope)

    intl = sum(1 for sc in original_outlets.values() if sc == "international")
    nat = sum(1 for sc in original_outlets.values() if sc == "national")
    loc = sum(1 for sc in original_outlets.values() if sc == "local")
    unique_orig = len(original_outlets)
    scopes_present = int(intl > 0) + int(nat > 0) + int(loc > 0)

    event.unique_original_sources_count = unique_orig
    event.coverage_breakdown = {
        "international_count": intl,
        "national_count": nat,
        "local_count": loc,
        "unique_original_count": unique_orig,
        "syndicated_duplicate_count": syndicated_dups,
    }

    if not event.fact_attributions:
        combined_fa: list[dict[str, Any]] = []
        for candidate in (clusters[0], clusters[-1]):
            for fa in strip_fact_attributions(list(candidate.fact_attributions or [])):
                combined_fa.append(fa.model_dump())
                if len(combined_fa) >= 5:
                    break
            if len(combined_fa) >= 5:
                break
        event.fact_attributions = combined_fa

    quiet_hours = max(
        0.0, (now_utc - event.last_development_at).total_seconds() / 3600.0
    )
    score = _compute_spotlight_score(
        status_val=event.status,
        sensitivity_tier=event.sensitivity_tier,
        unique_original_sources_count=unique_orig,
        scopes_present=scopes_present,
        distinct_bst_days=event.distinct_bst_days,
        max_corroboration_index=float(event.max_corroboration_index),
        quiet_hours=quiet_hours,
    )
    event.spotlight_score = Decimal(f"{score:.2f}")


def _invalidate_events_cache(request: Request) -> None:
    for attr in ("developing_events_cache", "clusters_cache", "cluster_trace_cache"):
        cache = getattr(request.app.state, attr, None)
        if cache is not None:
            cache.clear()


async def _load_clusters_or_404(
    session: AsyncSession, cluster_ids: list[UUID]
) -> list[NewsCluster]:
    unique_ids = list(dict.fromkeys(cluster_ids))
    res = await session.execute(
        select(NewsCluster)
        .where(NewsCluster.id.in_(unique_ids))
        .order_by(NewsCluster.event_time.asc(), NewsCluster.id.asc())
    )
    clusters = list(res.scalars().all())
    if len(clusters) != len(unique_ids):
        found = {c.id for c in clusters}
        missing = [str(cid) for cid in unique_ids if cid not in found]
        raise ApiException(
            status_code=404,
            code="CLUSTER_NOT_FOUND",
            message=f"Unknown cluster_id(s): {', '.join(missing)}",
        )
    return clusters


@router.post("", status_code=status.HTTP_201_CREATED)
async def create_developing_event_admin(
    payload: CreateDevelopingEventRequest,
    request: Request,
    _: None = Depends(_require_admin_auth),
    session: AsyncSession = Depends(get_db),
) -> Response:
    """Manually promote/create a DevelopingEvent from one or more NewsClusters."""
    now_utc = datetime.now(UTC)
    clusters = await _load_clusters_or_404(session, payload.cluster_ids)
    root_cl, latest_cl = clusters[0], clusters[-1]

    default_summary_en = (
        root_cl.summary_en
        if len(clusters) == 1
        else f"{root_cl.summary_en} {latest_cl.summary_en}"
    )
    default_summary_bn = (
        root_cl.summary_bn
        if len(clusters) == 1
        else f"{root_cl.summary_bn} {latest_cl.summary_bn}"
    )

    if payload.is_pinned_spotlight:
        await session.execute(
            update(DevelopingEvent)
            .where(DevelopingEvent.is_pinned_spotlight.is_(True))
            .values(is_pinned_spotlight=False, pinned_at=None)
        )

    event = DevelopingEvent(
        status="developing",
        sensitivity_tier=payload.sensitivity_tier,
        primary_category=latest_cl.category,
        alert_category=None,
        title_en=payload.title_en or latest_cl.headline_en,
        title_bn=payload.title_bn or latest_cl.headline_bn,
        situation_summary_en=payload.situation_summary_en or default_summary_en,
        situation_summary_bn=payload.situation_summary_bn or default_summary_bn,
        fact_attributions=[],
        primary_district_id=latest_cl.district_id,
        affected_district_ids=[],
        started_at=root_cl.event_time,
        last_development_at=latest_cl.event_time,
        entity_anchors=[],
        is_pinned_spotlight=bool(payload.is_pinned_spotlight),
        pinned_at=now_utc if payload.is_pinned_spotlight else None,
        is_force_retired=False,
        is_manual_title=bool(payload.title_en or payload.title_bn),
        is_manual_summary=bool(
            payload.situation_summary_en or payload.situation_summary_bn
        ),
        current_revision_no=1,
    )
    session.add(event)
    await session.flush()

    await session.execute(
        update(NewsCluster)
        .where(NewsCluster.id.in_([c.id for c in clusters]))
        .values(developing_event_id=event.id, event_membership_locked=True)
    )
    await session.flush()
    await _recompute_event_aggregates_sql(session, event, now_utc=now_utc)
    await session.flush()

    summary = (await build_developing_event_summaries(session, [event]))[0]
    affected_dates = sorted({c.event_time.astimezone(BST).date().isoformat() for c in clusters})
    await insert_outbox_event(
        session,
        event_type="developing_event_upserted",
        district_id=event.primary_district_id,
        affected_dates=affected_dates,
        payload=summary.model_dump(),
    )
    await session.commit()
    _invalidate_events_cache(request)

    return Response(
        content=summary.model_dump_json(),
        status_code=status.HTTP_201_CREATED,
        media_type="application/json; charset=utf-8",
    )


@router.patch("/{event_id}")
async def patch_developing_event_admin(
    event_id: str,
    payload: PatchDevelopingEventRequest,
    request: Request,
    _: None = Depends(_require_admin_auth),
    session: AsyncSession = Depends(get_db),
) -> Response:
    """Apply operator overrides (pin, retire, tier, manual text, attach/detach clusters)."""
    eid = parse_uuid(event_id)
    now_utc = datetime.now(UTC)

    ev_res = await session.execute(
        select(DevelopingEvent).where(DevelopingEvent.id == eid)
    )
    event = ev_res.scalar_one_or_none()
    if event is None:
        raise ApiException(
            status_code=404,
            code="EVENT_NOT_FOUND",
            message="No developing event found for the given ID.",
        )

    fields_set = payload.model_fields_set

    if "is_pinned_spotlight" in fields_set and payload.is_pinned_spotlight is not None:
        if payload.is_pinned_spotlight:
            await session.execute(
                update(DevelopingEvent)
                .where(
                    DevelopingEvent.is_pinned_spotlight.is_(True),
                    DevelopingEvent.id != eid,
                )
                .values(is_pinned_spotlight=False, pinned_at=None)
            )
            event.is_pinned_spotlight = True
            event.pinned_at = now_utc
        else:
            event.is_pinned_spotlight = False
            event.pinned_at = None

    if "sensitivity_tier" in fields_set and payload.sensitivity_tier is not None:
        event.sensitivity_tier = payload.sensitivity_tier

    if "status" in fields_set and payload.status is not None:
        event.status = payload.status

    if "is_force_retired" in fields_set and payload.is_force_retired is not None:
        event.is_force_retired = payload.is_force_retired
        if payload.is_force_retired and event.status in ("developing", "monitoring"):
            event.status = "archived"

    title_keys = {"title_en", "title_bn"} & fields_set
    if title_keys:
        if any(getattr(payload, k) is None for k in title_keys) and all(
            getattr(payload, k) is None for k in title_keys
        ):
            event.is_manual_title = False
        else:
            if payload.title_en is not None:
                event.title_en = payload.title_en
            if payload.title_bn is not None:
                event.title_bn = payload.title_bn
            event.is_manual_title = True

    summary_keys = {"situation_summary_en", "situation_summary_bn"} & fields_set
    if summary_keys:
        if all(getattr(payload, k) is None for k in summary_keys):
            event.is_manual_summary = False
        else:
            if payload.situation_summary_en is not None:
                event.situation_summary_en = payload.situation_summary_en
            if payload.situation_summary_bn is not None:
                event.situation_summary_bn = payload.situation_summary_bn
            event.is_manual_summary = True

    if payload.attach_cluster_ids:
        attached = await _load_clusters_or_404(session, payload.attach_cluster_ids)
        await session.execute(
            update(NewsCluster)
            .where(NewsCluster.id.in_([c.id for c in attached]))
            .values(developing_event_id=eid, event_membership_locked=True)
        )

    if payload.detach_cluster_ids:
        await session.execute(
            update(NewsCluster)
            .where(
                NewsCluster.id.in_(payload.detach_cluster_ids),
                NewsCluster.developing_event_id == eid,
            )
            .values(developing_event_id=None, event_membership_locked=True)
        )

    await session.flush()
    await _recompute_event_aggregates_sql(session, event, now_utc=now_utc)
    event.current_revision_no = int(event.current_revision_no) + 1
    event.updated_at = now_utc
    await session.flush()

    summary = (await build_developing_event_summaries(session, [event]))[0]
    affected_dates = [event.last_development_at.astimezone(BST).date().isoformat()]

    if event.status in ("resolved", "archived") or event.is_force_retired:
        await retire_incident_alerts_for_refs(
            session,
            [f"event:{event.id}"],
            now_utc=now_utc,
        )

    if event.status in ("resolved", "archived"):
        await insert_outbox_event(
            session,
            event_type="developing_event_retired",
            district_id=event.primary_district_id,
            affected_dates=affected_dates,
            payload={"id": str(event.id), "status": event.status},
        )
    else:
        await insert_outbox_event(
            session,
            event_type="developing_event_upserted",
            district_id=event.primary_district_id,
            affected_dates=affected_dates,
            payload=summary.model_dump(),
        )

    await session.commit()
    _invalidate_events_cache(request)

    return Response(
        content=summary.model_dump_json(),
        status_code=status.HTTP_200_OK,
        media_type="application/json; charset=utf-8",
    )
