"""Exact 1:1 Pydantic v2 models matching master_plan/contracts/news_map/types.ts."""

from typing import Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SerializerFunctionWrapHandler,
    model_serializer,
)

NewsCategory = Literal[
    "transport",
    "weather_disaster",
    "civic",
    "crime",
    "economy",
    "politics",
    "health",
    "education",
    "other",
]

LocalizedPrecision = Literal["Exact", "Upazila", "District-wide"]
LocationPrecision = Literal["Exact", "Upazila", "District-wide", "National"]

EventTimeConfidence = Literal["high", "medium", "fallback"]
OutletScope = Literal["international", "national", "local"]
AlertPriorityTier = Literal[1, 2, 3]
LanguageCode = Literal["bn", "en"]
NewsSearchSort = Literal["relevance", "recent"]
NewsSearchRetrievalMode = Literal["lexical_hybrid", "dense_hybrid", "lexical_fallback"]
DevelopingEventStatus = Literal["developing", "monitoring", "resolved", "archived"]
DevelopingEventTier = Literal["crisis", "trending"]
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

LngLat = tuple[float, float]


class NewsPinProperties(BaseModel):
    """GeoJSON Feature properties for a localized news pin on the Map time-bar."""

    model_config = ConfigDict(extra="forbid")

    id: str
    pin_type: Literal["news"] = "news"
    district_id: str
    upazila_id: str | None = None
    location_precision: LocalizedPrecision
    corroboration_index: float
    category: NewsCategory
    is_travel_alert: bool
    event_time: str
    event_time_epoch: int
    headline_en: str
    headline_bn: str


class GeoJsonPoint(BaseModel):
    """GeoJSON Point geometry in [longitude, latitude] (SRID 4326)."""

    model_config = ConfigDict(extra="forbid")

    type: Literal["Point"] = "Point"
    coordinates: LngLat


class NewsPinFeature(BaseModel):
    """GeoJSON Feature for GET /api/v1/pins and SSE cluster_upserted events."""

    model_config = ConfigDict(extra="forbid")

    type: Literal["Feature"] = "Feature"
    id: str
    geometry: GeoJsonPoint
    properties: NewsPinProperties


class NewsDaySliceMetadata(BaseModel):
    """Metadata block for the 24h BST day_slice GeoJSON FeatureCollection."""

    model_config = ConfigDict(extra="forbid")

    overlay: Literal["news"] = "news"
    date: str
    timezone: Literal["Asia/Dhaka"] = "Asia/Dhaka"
    window_default_minutes: int = 60
    decay_tail_minutes: int = 60
    lookback_start_epoch: int


class NewsDaySliceFeatureCollection(BaseModel):
    """Response model for GET /api/v1/pins?overlay=news&mode=day_slice."""

    model_config = ConfigDict(extra="forbid")

    type: Literal["FeatureCollection"] = "FeatureCollection"
    metadata: NewsDaySliceMetadata
    features: list[NewsPinFeature]


class CoverageBreakdown(BaseModel):
    """Source scope counts and wire-duplicate summary for a cluster."""

    model_config = ConfigDict(extra="forbid")

    international_count: int
    national_count: int
    local_count: int
    unique_original_count: int
    syndicated_duplicate_count: int


class FactAttribution(BaseModel):
    """Structured claim-to-outlet attribution without internal evidence quotes."""

    model_config = ConfigDict(extra="forbid")

    claim_en: str
    claim_bn: str
    outlet_ids: list[str]


class ArticleSource(BaseModel):
    """Outbound original article source entry in NewsPinDetail."""

    model_config = ConfigDict(extra="forbid")

    outlet_id: str
    outlet_name_en: str
    outlet_name_bn: str
    outlet_scope: OutletScope
    language: LanguageCode
    is_wire_duplicate: bool
    title: str
    url: str
    published_time: str


class NewsPinDetail(BaseModel):
    """Detailed cluster payload for GET /api/v1/pins/news/{id} and cluster lists."""

    model_config = ConfigDict(extra="forbid")

    id: str
    pin_type: Literal["news"] = "news"
    district_id: str | None = None
    district_name_en: str | None = None
    district_name_bn: str | None = None
    upazila_id: str | None = None
    upazila_name_en: str | None = None
    upazila_name_bn: str | None = None
    locality_name_en: str | None = None
    locality_name_bn: str | None = None
    location_precision: LocationPrecision
    resolved_landmark: str | None = None
    coordinates: LngLat | None = None
    category: NewsCategory
    subcategory: str | None = None
    is_travel_alert: bool
    event_time: str
    event_time_epoch: int
    event_time_confidence: EventTimeConfidence
    event_time_evidence: str | None = None
    published_time: str
    headline_en: str
    headline_bn: str
    summary_en: str
    summary_bn: str
    corroboration_index: float
    coverage_breakdown: CoverageBreakdown
    fact_attributions: list[FactAttribution]
    sources: list[ArticleSource]
    portal_url: str
    developing_event_id: str | None = None
    developing_event_title_en: str | None = None
    developing_event_title_bn: str | None = None

    @model_serializer(mode="wrap")
    def _serialize_news_pin_detail(
        self, handler: SerializerFunctionWrapHandler
    ) -> dict[str, Any]:
        data = handler(self)
        if self.developing_event_id is None:
            data.pop("developing_event_id", None)
            data.pop("developing_event_title_en", None)
            data.pop("developing_event_title_bn", None)
        return data


class NewsClusterListResponse(BaseModel):
    """Paginated response envelope for GET /api/v1/news/clusters."""

    model_config = ConfigDict(extra="forbid")

    date: str
    timezone: Literal["Asia/Dhaka"] = "Asia/Dhaka"
    total_count: int
    next_cursor: str | None = None
    items: list[NewsPinDetail]


class ClusterRemovedPayload(BaseModel):
    """SSE payload for cluster_removed events."""

    model_config = ConfigDict(extra="forbid")

    id: str
    merged_into_id: str | None = None
    date: str


class ApiErrorDetail(BaseModel):
    """Error detail object inside ApiErrorResponse."""

    model_config = ConfigDict(extra="forbid")

    code: str
    message: str
    details: dict[str, Any] | None = None


class ApiErrorResponse(BaseModel):
    """Standard error envelope returned on 4xx/5xx responses."""

    model_config = ConfigDict(extra="forbid")

    error: ApiErrorDetail


class NewsSearchEcho(BaseModel):
    """Normalized query parameters echoed by GET /api/v1/news/search."""

    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    q: str
    q_alt: str | None = None
    lang: LanguageCode
    division_id: str | None = None
    district_id: str | None = None
    include_mentioned_districts: bool = True
    upazila_id: str | None = None
    category: list[NewsCategory]
    from_date: str = Field(alias="from")
    to: str
    precision: list[LocationPrecision]
    min_corroboration: float | None = None
    travel_alerts_only: bool = False
    include_claims: bool = False
    sort: NewsSearchSort = "relevance"
    limit: int = 5


class NewsSearchItem(BaseModel):
    """Single search hit returned by GET /api/v1/news/search (v2.4)."""

    model_config = ConfigDict(extra="forbid")

    id: str
    pin_type: Literal["news"] = "news"
    district_id: str | None = None
    district_name_en: str | None = None
    district_name_bn: str | None = None
    upazila_id: str | None = None
    upazila_name_en: str | None = None
    upazila_name_bn: str | None = None
    locality_name_en: str | None = None
    locality_name_bn: str | None = None
    location_precision: LocationPrecision
    resolved_landmark: str | None = None
    coordinates: LngLat | None = None
    category: NewsCategory
    subcategory: str | None = None
    is_travel_alert: bool
    event_time: str
    event_time_epoch: int
    event_time_confidence: EventTimeConfidence
    event_time_evidence: str | None = None
    published_time: str
    headline_en: str
    headline_bn: str
    summary_en: str
    summary_bn: str
    corroboration_index: float
    coverage_breakdown: CoverageBreakdown
    fact_attributions: list[FactAttribution] | None = None
    sources: list[ArticleSource]
    portal_url: str
    cluster_languages: list[LanguageCode]
    score: float


class NewsSearchResponse(BaseModel):
    """Response envelope for GET /api/v1/news/search (v2.4)."""

    model_config = ConfigDict(extra="forbid")

    query: NewsSearchEcho
    timezone: Literal["Asia/Dhaka"] = "Asia/Dhaka"
    retrieval_mode: NewsSearchRetrievalMode
    total_count: int
    items: list[NewsSearchItem]


class DevelopingEventStepPreview(BaseModel):
    """Compact step preview embedded in DevelopingEventSummary.recent_steps (v2.5)."""

    model_config = ConfigDict(extra="forbid")

    cluster_id: str
    step_no: int
    day_number: int
    bst_date: str
    headline_en: str
    headline_bn: str
    location_precision: LocationPrecision
    district_name_en: str | None = None
    district_name_bn: str | None = None
    original_sources_count: int
    corroboration_index: float


class DevelopingEventSummary(BaseModel):
    """Summary dossier for an active or archived Developing Event (v2.6)."""

    model_config = ConfigDict(extra="forbid")

    id: str
    status: DevelopingEventStatus
    sensitivity_tier: DevelopingEventTier
    is_pinned_spotlight: bool
    primary_category: NewsCategory
    alert_category: AlertCategory | None = None
    title_en: str
    title_bn: str
    situation_summary_en: str
    situation_summary_bn: str
    primary_district_id: str | None = None
    primary_district_name_en: str | None = None
    primary_district_name_bn: str | None = None
    affected_district_ids: list[str]
    cluster_count: int
    distinct_bst_days: int
    unique_original_sources_count: int
    coverage_breakdown: CoverageBreakdown
    max_corroboration_index: float
    spotlight_score: float
    started_at: str
    started_at_epoch: int
    last_development_at: str
    last_development_at_epoch: int
    recent_steps: list[DevelopingEventStepPreview]
    sources: list[ArticleSource]
    portal_url: str


class DevelopingEventListResponse(BaseModel):
    """Response envelope for GET /api/v1/news/events (v2.5)."""

    model_config = ConfigDict(extra="forbid")

    timezone: Literal["Asia/Dhaka"] = "Asia/Dhaka"
    generated_at: str
    spotlight_event: DevelopingEventSummary | None = None
    other_active_events: list[DevelopingEventSummary]
    recent_events: list[DevelopingEventSummary]


class DevelopingEventDevelopmentItem(BaseModel):
    """Single chronological cluster step in DevelopingEventDetail.developments (v2.5)."""

    model_config = ConfigDict(extra="forbid")

    step_no: int
    day_number: int
    bst_date: str
    cluster: NewsPinDetail


class DevelopingEventDetail(DevelopingEventSummary):
    """Full chronological progression for GET /api/v1/news/events/{id} (v2.5)."""

    model_config = ConfigDict(extra="forbid")

    fact_attributions: list[FactAttribution]
    developments: list[DevelopingEventDevelopmentItem]


class DevelopingEventRetiredPayload(BaseModel):
    """SSE payload for developing_event_retired events (v2.5)."""

    model_config = ConfigDict(extra="forbid")

    id: str
    status: Literal["resolved", "archived"]
