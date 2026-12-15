"""Official Alerts API endpoints and Alerts map overlay builder."""

from typing import get_args

from fastapi import APIRouter, Depends, Query, Request, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.api import (
    ApiException,
    build_etag_json_response,
    compute_etag,
    etag_response_from_bytes,
    parse_uuid,
    to_bst_iso,
    to_epoch,
)
from app.db.models import Alert, AlertSource
from app.db.repositories import get_alert_by_id, list_active_alerts
from app.db.session import get_db
from app.schemas.alerts_api import (
    AlertCategory,
    AlertDetail,
    AlertListResponse,
    AlertOverlayFeatureCollection,
    AlertOverlayMetadata,
    AlertPinFeature,
    AlertPinProperties,
    AlertSeverity,
)
from app.schemas.map_contract import GeoJsonPoint

router = APIRouter(prefix="/api/v1/alerts", tags=["alerts"])

_VALID_ALERT_CATEGORIES = frozenset(get_args(AlertCategory))
_VALID_ALERT_SEVERITIES = frozenset(get_args(AlertSeverity))

AlertRowTuple = tuple[Alert, AlertSource, float | None, float | None]


def validate_alert_filters(
    district_id: str | None,
    category: str | None,
    severity: str | None,
) -> tuple[str | None, str | None, str | None]:
    """Normalize and validate alert query filters, raising HTTP 400 on invalid enums."""
    norm_district = district_id.strip() if district_id and district_id.strip() else None
    norm_category = category.strip() if category and category.strip() else None
    norm_severity = severity.strip() if severity and severity.strip() else None

    if norm_category is not None and norm_category not in _VALID_ALERT_CATEGORIES:
        raise ApiException(
            status_code=400,
            code="INVALID_PARAMETER",
            message=f"Invalid alert category '{norm_category}'.",
        )
    if norm_severity is not None and norm_severity not in _VALID_ALERT_SEVERITIES:
        raise ApiException(
            status_code=400,
            code="INVALID_PARAMETER",
            message=f"Invalid alert severity '{norm_severity}'.",
        )
    return norm_district, norm_category, norm_severity


def alert_row_to_detail(row: AlertRowTuple) -> AlertDetail:
    """Convert an (Alert, AlertSource, lon, lat) row tuple into AlertDetail."""
    alert, source, lon, lat = row
    coords = (
        (float(lon), float(lat))
        if lon is not None and lat is not None and alert.location_precision != "National"
        else None
    )
    return AlertDetail(
        id=str(alert.id),
        pin_type="alert",
        source_id=alert.source_id,
        external_id=alert.external_id,
        source_name_en=source.name_en,
        source_name_bn=source.name_bn,
        agency_en=source.agency_en,
        agency_bn=source.agency_bn,
        domain=source.domain,
        priority_tier=source.priority_tier,  # type: ignore[arg-type]
        alert_category=alert.alert_category,  # type: ignore[arg-type]
        severity=alert.severity,  # type: ignore[arg-type]
        urgency=alert.urgency,  # type: ignore[arg-type]
        certainty=alert.certainty,  # type: ignore[arg-type]
        is_high_priority=bool(alert.is_high_priority),
        headline_en=alert.headline_en,
        headline_bn=alert.headline_bn,
        summary_en=alert.summary_en,
        summary_bn=alert.summary_bn,
        instruction_en=alert.instruction_en,
        instruction_bn=alert.instruction_bn,
        source_url=alert.source_url,
        primary_district_id=alert.primary_district_id,
        affected_district_ids=list(alert.affected_district_ids or []),
        location_precision=alert.location_precision,  # type: ignore[arg-type]
        coordinates=coords,
        issued_at=to_bst_iso(alert.issued_at),
        issued_at_epoch=to_epoch(alert.issued_at),
        expires_at=to_bst_iso(alert.expires_at) if alert.expires_at is not None else None,
        is_active=bool(alert.is_active),
        updated_at=to_bst_iso(alert.updated_at),
    )


async def build_alerts_overlay_response(
    *,
    request: Request,
    session: AsyncSession,
    high_priority_only: bool,
    district_id: str | None,
    category: str | None,
    severity: str | None,
) -> Response:
    """Build cached GeoJSON FeatureCollection response for GET /api/v1/pins?overlay=alerts."""
    norm_district, norm_category, norm_severity = validate_alert_filters(
        district_id, category, severity
    )

    cache = getattr(request.app.state, "alerts_overlay_cache", None)
    cache_key = (bool(high_priority_only), norm_district, norm_category, norm_severity)
    if cache is not None and cache_key in cache:
        cached_bytes, cached_etag = cache[cache_key]
        return etag_response_from_bytes(
            cached_bytes,
            request,
            etag=cached_etag,
            extra_headers={"Cache-Control": "public, max-age=30, stale-while-revalidate=60"},
        )

    rows = await list_active_alerts(
        session,
        high_priority_only=high_priority_only,
        district_id=norm_district,
        alert_category=norm_category,
        severity=norm_severity,
        exclude_national=True,
        limit=200,
    )

    features: list[AlertPinFeature] = []
    for alert, source, lon, lat in rows:
        if lon is None or lat is None or alert.location_precision == "National":
            continue
        aid = str(alert.id)
        features.append(
            AlertPinFeature(
                type="Feature",
                id=aid,
                geometry=GeoJsonPoint(
                    type="Point",
                    coordinates=(float(lon), float(lat)),
                ),
                properties=AlertPinProperties(
                    id=aid,
                    pin_type="alert",
                    source_id=alert.source_id,
                    agency_en=source.agency_en,
                    agency_bn=source.agency_bn,
                    alert_category=alert.alert_category,  # type: ignore[arg-type]
                    severity=alert.severity,  # type: ignore[arg-type]
                    urgency=alert.urgency,  # type: ignore[arg-type]
                    certainty=alert.certainty,  # type: ignore[arg-type]
                    is_high_priority=bool(alert.is_high_priority),
                    priority_tier=source.priority_tier,  # type: ignore[arg-type]
                    district_id=alert.primary_district_id,
                    affected_district_ids=list(alert.affected_district_ids or []),
                    location_precision=alert.location_precision,  # type: ignore[arg-type]
                    issued_at=to_bst_iso(alert.issued_at),
                    issued_at_epoch=to_epoch(alert.issued_at),
                    expires_at=(
                        to_bst_iso(alert.expires_at) if alert.expires_at is not None else None
                    ),
                    headline_en=alert.headline_en,
                    headline_bn=alert.headline_bn,
                ),
            )
        )

    payload = AlertOverlayFeatureCollection(
        type="FeatureCollection",
        metadata=AlertOverlayMetadata(
            overlay="alerts",
            timezone="Asia/Dhaka",
            high_priority_only=bool(high_priority_only),
            total_count=len(features),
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


@router.get("")
async def list_alerts(
    request: Request,
    high_priority_only: bool = Query(default=False),
    district_id: str | None = Query(default=None),
    category: str | None = Query(default=None),
    severity: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    session: AsyncSession = Depends(get_db),
) -> Response:
    """List active official alerts including National alerts with null coordinates."""
    norm_district, norm_category, norm_severity = validate_alert_filters(
        district_id, category, severity
    )
    rows = await list_active_alerts(
        session,
        high_priority_only=high_priority_only,
        district_id=norm_district,
        alert_category=norm_category,
        severity=norm_severity,
        limit=limit,
    )
    items = [alert_row_to_detail(row) for row in rows]
    payload = AlertListResponse(
        timezone="Asia/Dhaka",
        total_count=len(items),
        items=items,
    )
    return build_etag_json_response(
        payload,
        request,
        extra_headers={"Cache-Control": "public, max-age=30, stale-while-revalidate=60"},
    )


@router.get("/{alert_id}")
async def get_alert_detail(
    alert_id: str,
    request: Request,
    session: AsyncSession = Depends(get_db),
) -> Response:
    """Return full AlertDetail payload for a single official alert."""
    aid = parse_uuid(alert_id)
    row = await get_alert_by_id(session, aid)
    if row is None:
        raise ApiException(
            status_code=404,
            code="ALERT_NOT_FOUND",
            message="No alert found for the given ID.",
        )
    return build_etag_json_response(
        alert_row_to_detail(row),
        request,
        extra_headers={"Cache-Control": "public, max-age=30, stale-while-revalidate=60"},
    )
