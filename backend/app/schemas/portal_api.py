"""Pydantic v2 models matching portal/src/types/trace.ts."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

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

ContentType = Literal["news", "opinion", "editorial", "feature", "analysis"]
FilterLanguage = Literal["bn", "en", "bilingual"]
CoverageScopeFilter = Literal["international", "national", "local", "local_only"]
ClusterSortMode = Literal["newest", "oldest", "corroboration", "sources", "relevance"]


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
    thread_clusters: list[RelatedClusterSummary] = Field(
        default_factory=list,
        description=(
            "Chronologically ordered connected story thread (including cluster.id "
            "when connected via parent_cluster_id lineage or developing_event_id "
            "siblings; empty [] for standalone clusters)."
        ),
    )
    developing_event: RelatedDevelopingEventSummary | None = None


class FacetBucket(BaseModel):
    """Single facet bucket value and matching cluster count."""

    model_config = ConfigDict(extra="forbid")

    value: str
    count: int


class NewsFacetsResponse(BaseModel):
    """Disjunctive facet counts and total matched clusters for GET /api/v1/news/facets."""

    model_config = ConfigDict(extra="forbid")

    total_count: int
    categories: list[FacetBucket]
    divisions: list[FacetBucket]
    precisions: list[FacetBucket]
    content_types: list[FacetBucket]
    languages: list[FacetBucket]
    coverage_scopes: list[FacetBucket]


class FilterOptionOutlet(BaseModel):
    """Active news outlet metadata for filter pickers."""

    model_config = ConfigDict(extra="forbid")

    id: str
    name_en: str
    name_bn: str
    scope: OutletScope
    language: LanguageCode
    district_id: str | None = None


class FilterOptionUpazila(BaseModel):
    """Upazila or city corporation metadata for geo filter pickers."""

    model_config = ConfigDict(extra="forbid")

    id: str
    district_id: str
    division_id: str
    type: Literal["upazila", "city_corporation"]
    name_en: str
    name_bn: str


class NewsFilterOptionsResponse(BaseModel):
    """Cached outlet and upazila options for GET /api/v1/news/filter-options."""

    model_config = ConfigDict(extra="forbid")

    outlets: list[FilterOptionOutlet]
    upazilas: list[FilterOptionUpazila]


class ClusterSearchFilters(BaseModel):
    """Query parameter model for GET /api/v1/news/clusters."""

    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    precision: LocationPrecision | None = None
    precisions: list[LocationPrecision] | None = None
    date: str | None = None
    date_from: str | None = Field(default=None, alias="from")
    date_to: str | None = Field(default=None, alias="to")
    all_dates: bool = False
    division_id: str | None = None
    district_id: str | None = None
    upazila_id: str | None = None
    include_mentioned_districts: bool = False
    exclude_national: bool = False
    category: NewsCategory | None = None
    categories: list[NewsCategory] | None = None
    content_type: ContentType | None = None
    content_types: list[ContentType] | None = None
    min_corroboration: float | None = None
    min_sources: int | None = None
    coverage_scope: CoverageScopeFilter | None = None
    local_only: bool = False
    travel_alerts_only: bool = False
    developing_only: bool = False
    language: FilterLanguage | None = None
    outlet_id: str | None = None
    outlet_ids: list[str] | None = None
    q: str | None = None
    sort: ClusterSortMode | None = None
    limit: int = 20
    cursor: str | None = None
