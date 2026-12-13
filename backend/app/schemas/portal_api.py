"""Pydantic v2 models matching portal/src/types/trace.ts."""

from pydantic import BaseModel, ConfigDict

from app.schemas.map_contract import (
    CoverageBreakdown,
    DevelopingEventStatus,
    DevelopingEventTier,
    FactAttribution,
    LanguageCode,
    LocationPrecision,
    NewsCategory,
    NewsPinDetail,
    OutletScope,
)


class TraceEvidenceQuote(BaseModel):
    """Verbatim quote provenance backing a claim in a cluster."""

    model_config = ConfigDict(extra="forbid")

    article_id: str
    outlet_id: str
    outlet_name_en: str
    outlet_name_bn: str
    outlet_scope: OutletScope
    verbatim_quote: str
    article_url: str
    published_time: str


class TraceFactAttribution(BaseModel):
    """Fact attribution with full verbatim evidence quotes for Portal Traceback."""

    model_config = ConfigDict(extra="forbid")

    claim_en: str
    claim_bn: str
    outlet_ids: list[str]
    evidence: list[TraceEvidenceQuote]


class ClusterRevisionItem(BaseModel):
    """Append-only revision snapshot in ClusterTraceResponse."""

    model_config = ConfigDict(extra="forbid")

    revision_no: int
    created_at: str
    trigger_article_ids: list[str]
    what_changed_en: str
    what_changed_bn: str
    headline_en: str
    headline_bn: str
    summary_en: str
    summary_bn: str
    corroboration_index: float
    coverage_breakdown: CoverageBreakdown
    fact_attributions: list[FactAttribution]


class TraceArticleItem(BaseModel):
    """Article record (original or wire duplicate) in ClusterTraceResponse."""

    model_config = ConfigDict(extra="forbid")

    id: str
    outlet_id: str
    outlet_name_en: str
    outlet_name_bn: str
    outlet_scope: OutletScope
    language: LanguageCode
    title: str
    url: str
    published_time: str
    is_wire_duplicate: bool
    duplicate_of_article_id: str | None = None


class RelatedClusterSummary(BaseModel):
    """Compact summary for parent/followup cluster threading."""

    model_config = ConfigDict(extra="forbid")

    id: str
    headline_en: str
    headline_bn: str
    event_time: str
    corroboration_index: float
    location_precision: LocationPrecision
    district_name_en: str | None = None
    district_name_bn: str | None = None


class RelatedDevelopingEventSummary(BaseModel):
    """Compact parent Developing Event summary embedded in ClusterTraceResponse (v2.5)."""

    model_config = ConfigDict(extra="forbid")

    id: str
    status: DevelopingEventStatus
    sensitivity_tier: DevelopingEventTier
    title_en: str
    title_bn: str
    cluster_count: int
    distinct_bst_days: int


class ClusterTraceResponse(BaseModel):
    """Response model for GET /api/v1/news/clusters/{id}/trace."""

    model_config = ConfigDict(extra="forbid")

    cluster: NewsPinDetail
    fact_attributions_detailed: list[TraceFactAttribution]
    revisions: list[ClusterRevisionItem]
    all_articles: list[TraceArticleItem]
    parent_cluster: RelatedClusterSummary | None = None
    followup_clusters: list[RelatedClusterSummary]
    developing_event: RelatedDevelopingEventSummary | None = None


class ClusterSearchFilters(BaseModel):
    """Query parameter model for GET /api/v1/news/clusters."""

    precision: LocationPrecision | None = None
    date: str | None = None
    division_id: str | None = None
    district_id: str | None = None
    upazila_id: str | None = None
    category: NewsCategory | None = None
    min_corroboration: float | None = None
    local_only: bool = False
    travel_alerts_only: bool = False
    q: str | None = None
    limit: int = 20
    cursor: str | None = None
