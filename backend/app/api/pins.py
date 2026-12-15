"""Map pin endpoints: day_slice GeoJSON and Rich Pin Card detail."""

from datetime import datetime, timedelta

from fastapi import APIRouter, Depends, Query, Request, Response
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api import (
    BST,
    ApiException,
    build_etag_json_response,
    cluster_detail_select,
    compute_etag,
    etag_response_from_bytes,
    hydrate_pin_details,
    parse_bst_date,
    parse_uuid,
    to_bst_iso,
    to_epoch,
)
from app.api.alerts import build_alerts_overlay_response
from app.db.models import NewsCluster
from app.db.repositories import resolve_merged_cluster_id
from app.db.session import get_db
from app.schemas.map_contract import (
    GeoJsonPoint,
    NewsDaySliceFeatureCollection,
    NewsDaySliceMetadata,
    NewsPinFeature,
    NewsPinProperties,
)

router = APIRouter(prefix="/api/v1/pins", tags=["pins"])


@router.get("")
async def get_pins_day_slice(
    request: Request,
    overlay: str = Query(...),
    mode: str = Query("day_slice"),
    date: str | None = Query(default=None),
    district_id: str | None = Query(default=None),
    travel_alerts_only: bool = Query(default=False),
    high_priority_only: bool = Query(default=True),
    category: str | None = Query(default=None),
    severity: str | None = Query(default=None),
    session: AsyncSession = Depends(get_db),
) -> Response:
    """Return 24h BST day_slice GeoJSON FeatureCollection for news or active alerts overlay."""
    if overlay == "alerts":
        if mode != "day_slice":
            raise ApiException(
                status_code=400,
                code="INVALID_PARAMETER",
                message=f"Unsupported mode '{mode}'. Expected 'day_slice'.",
            )
        return await build_alerts_overlay_response(
            request=request,
            session=session,
            high_priority_only=high_priority_only,
            district_id=district_id,
            category=category,
            severity=severity,
        )
    if overlay != "news":
        raise ApiException(
            status_code=400,
            code="INVALID_PARAMETER",
            message=f"Unsupported overlay '{overlay}'. Expected 'news' or 'alerts'.",
        )
    if mode != "day_slice":
        raise ApiException(
            status_code=400,
            code="INVALID_PARAMETER",
            message=f"Unsupported mode '{mode}'. Expected 'day_slice'.",
        )

    target_date = parse_bst_date(date, default_today=True)
    assert target_date is not None
    date_str = target_date.isoformat()
    norm_district = district_id.strip() if district_id and district_id.strip() else None

    cache = getattr(request.app.state, "day_slice_cache", None)
    cache_key = (date_str, norm_district, bool(travel_alerts_only))
    if cache is not None and cache_key in cache:
        cached_bytes, cached_etag = cache[cache_key]
        return etag_response_from_bytes(
            cached_bytes,
            request,
            etag=cached_etag,
            extra_headers={"Cache-Control": "public, max-age=30, stale-while-revalidate=60"},
        )

    day_start = datetime(
        target_date.year, target_date.month, target_date.day, 0, 0, 0, tzinfo=BST
    )
    day_end = day_start + timedelta(days=1)
    lookback_start = day_start - timedelta(hours=2)

    stmt = (
        select(
            NewsCluster,
            func.ST_X(NewsCluster.geom),
            func.ST_Y(NewsCluster.geom),
        )
        .where(
            NewsCluster.content_type == "news",
            NewsCluster.location_precision != "National",
            NewsCluster.geom.is_not(None),
            NewsCluster.district_id.is_not(None),
            NewsCluster.event_time >= lookback_start,
            NewsCluster.event_time < day_end,
        )
        .order_by(NewsCluster.event_time.asc(), NewsCluster.id.asc())
    )
    if norm_district is not None:
        stmt = stmt.where(NewsCluster.district_id == norm_district)
    if travel_alerts_only:
        stmt = stmt.where(NewsCluster.is_travel_alert.is_(True))

    result = await session.execute(stmt)
    features: list[NewsPinFeature] = []
    for cluster, lon, lat in result.all():
        if lon is None or lat is None or cluster.district_id is None:
            continue
        cid = str(cluster.id)
        features.append(
            NewsPinFeature(
                type="Feature",
                id=cid,
                geometry=GeoJsonPoint(
                    type="Point",
                    coordinates=(float(lon), float(lat)),
                ),
                properties=NewsPinProperties(
                    id=cid,
                    pin_type="news",
                    district_id=cluster.district_id,
                    upazila_id=cluster.upazila_id,
                    location_precision=cluster.location_precision,  # type: ignore[arg-type]
                    corroboration_index=float(cluster.corroboration_index),
                    category=cluster.category,  # type: ignore[arg-type]
                    is_travel_alert=cluster.is_travel_alert,
                    event_time=to_bst_iso(cluster.event_time),
                    event_time_epoch=to_epoch(cluster.event_time),
                    headline_en=cluster.headline_en,
                    headline_bn=cluster.headline_bn,
                ),
            )
        )

    payload = NewsDaySliceFeatureCollection(
        type="FeatureCollection",
        metadata=NewsDaySliceMetadata(
            overlay="news",
            date=date_str,
            timezone="Asia/Dhaka",
            window_default_minutes=60,
            decay_tail_minutes=60,
            lookback_start_epoch=int(lookback_start.timestamp()),
        ),
        features=features,
    )
    body_bytes = payload.model_dump_json().encode("utf-8")
    etag = compute_etag(body_bytes)
    if cache is not None:
        cache[cache_key] = (body_bytes, etag)
    return etag_response_from_bytes(
        body_bytes,
        request,
        etag=etag,
        extra_headers={"Cache-Control": "public, max-age=30, stale-while-revalidate=60"},
    )


@router.get("/news/{cluster_id}")
async def get_news_pin_detail(
    cluster_id: str,
    request: Request,
    session: AsyncSession = Depends(get_db),
) -> Response:
    """Return full Rich Pin Card payload (NewsPinDetail) for a news cluster."""
    cid = parse_uuid(cluster_id)
    stmt = cluster_detail_select().where(
        NewsCluster.id == cid,
        NewsCluster.content_type == "news",
    )
    row = (await session.execute(stmt)).first()
    if row is None:
        resolved_cid = await resolve_merged_cluster_id(session, cid)
        if resolved_cid != cid:
            row = (
                await session.execute(
                    cluster_detail_select().where(
                        NewsCluster.id == resolved_cid,
                        NewsCluster.content_type == "news",
                    )
                )
            ).first()
    if row is None:
        raise ApiException(
            status_code=404,
            code="CLUSTER_NOT_FOUND",
            message="No news cluster found for the given ID.",
        )

    details = await hydrate_pin_details(session, [row])
    return build_etag_json_response(
        details[0],
        request,
        extra_headers={"Cache-Control": "public, max-age=30, stale-while-revalidate=60"},
    )
