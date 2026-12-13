"""Pydantic v2 response schemas for Official Alerts Overlay and /api/v1/alerts APIs."""

from typing import Literal

from pydantic import BaseModel, ConfigDict

from app.schemas.map_contract import AlertPriorityTier, GeoJsonPoint, LngLat

AlertCategory = Literal[
    "weather_cyclone",
    "flood",
    "earthquake",
    "agriculture",
    "health",
    "cyber",
    "power",
    "transport",
    "fact_check",
    "unrest",
    "law_enforcement",
    "multi_hazard",
]

AlertSeverity = Literal["extreme", "severe", "moderate", "minor"]
AlertUrgency = Literal["immediate", "expected", "future", "past", "unknown"]
AlertCertainty = Literal["observed", "likely", "possible", "unlikely", "unknown"]
AlertLocationPrecision = Literal["Exact", "District-wide", "National"]


class AlertPinProperties(BaseModel):
    """GeoJSON Feature properties for a localized official alert pin on the Map."""

    model_config = ConfigDict(extra="forbid")

    id: str
    pin_type: Literal["alert"] = "alert"
    source_id: str
    agency_en: str
    agency_bn: str
    alert_category: AlertCategory
    severity: AlertSeverity
    urgency: AlertUrgency
    certainty: AlertCertainty
    is_high_priority: bool
    priority_tier: AlertPriorityTier
    district_id: str | None = None
    affected_district_ids: list[str]
    location_precision: AlertLocationPrecision
    issued_at: str
    issued_at_epoch: int
    expires_at: str | None = None
    headline_en: str
    headline_bn: str


class AlertPinFeature(BaseModel):
    """GeoJSON Feature for GET /api/v1/pins?overlay=alerts."""

    model_config = ConfigDict(extra="forbid")

    type: Literal["Feature"] = "Feature"
    id: str
    geometry: GeoJsonPoint
    properties: AlertPinProperties


class AlertOverlayMetadata(BaseModel):
    """Metadata block for the official alerts GeoJSON FeatureCollection."""

    model_config = ConfigDict(extra="forbid")

    overlay: Literal["alerts"] = "alerts"
    timezone: Literal["Asia/Dhaka"] = "Asia/Dhaka"
    high_priority_only: bool = True
    total_count: int


class AlertOverlayFeatureCollection(BaseModel):
    """Response model for GET /api/v1/pins?overlay=alerts."""

    model_config = ConfigDict(extra="forbid")

    type: Literal["FeatureCollection"] = "FeatureCollection"
    metadata: AlertOverlayMetadata
    features: list[AlertPinFeature]


class AlertDetail(BaseModel):
    """Detailed alert payload for GET /api/v1/alerts and GET /api/v1/alerts/{alert_id}."""

    model_config = ConfigDict(extra="forbid")

    id: str
    pin_type: Literal["alert"] = "alert"
    source_id: str
    external_id: str
    source_name_en: str
    source_name_bn: str
    agency_en: str
    agency_bn: str
    domain: str
    priority_tier: AlertPriorityTier
    alert_category: AlertCategory
    severity: AlertSeverity
    urgency: AlertUrgency
    certainty: AlertCertainty
    is_high_priority: bool
    headline_en: str
    headline_bn: str
    summary_en: str
    summary_bn: str
    instruction_en: str | None = None
    instruction_bn: str | None = None
    source_url: str | None = None
    primary_district_id: str | None = None
    affected_district_ids: list[str]
    location_precision: AlertLocationPrecision
    coordinates: LngLat | None = None
    issued_at: str
    issued_at_epoch: int
    expires_at: str | None = None
    is_active: bool
    updated_at: str


class AlertListResponse(BaseModel):
    """Response envelope for GET /api/v1/alerts."""

    model_config = ConfigDict(extra="forbid")

    timezone: Literal["Asia/Dhaka"] = "Asia/Dhaka"
    total_count: int
    items: list[AlertDetail]


class AlertUpsertedPayload(BaseModel):
    """SSE payload for alert_upserted events matching Contract v2.2 types.ts."""

    model_config = ConfigDict(extra="forbid")

    id: str
    source_id: str
    external_id: str
    alert_category: AlertCategory
    severity: AlertSeverity
    urgency: AlertUrgency
    certainty: AlertCertainty
    is_high_priority: bool
    headline_en: str
    headline_bn: str
    summary_en: str
    summary_bn: str
    instruction_en: str | None = None
    instruction_bn: str | None = None
    source_url: str | None = None
    district_id: str | None = None
    affected_district_ids: list[str]
    location_precision: AlertLocationPrecision
    coordinates: LngLat | None = None
    issued_at: str
    expires_at: str | None = None
    is_active: bool


class AlertExpiredPayload(BaseModel):
    """SSE payload for alert_expired events matching Contract v2.2 types.ts."""

    model_config = ConfigDict(extra="forbid")

    id: str
    source_id: str
    alert_category: AlertCategory
    severity: AlertSeverity
    is_high_priority: bool
    district_id: str | None = None
