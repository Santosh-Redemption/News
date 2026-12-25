"""SQLAlchemy 2.0 + GeoAlchemy2 + pgvector ORM models for Aparajeyo News."""

import uuid
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from geoalchemy2 import Geometry
from pgvector.sqlalchemy import HALFVEC, Vector
from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    Double,
    ForeignKey,
    Index,
    Integer,
    LargeBinary,
    Numeric,
    SmallInteger,
    String,
    Text,
    UniqueConstraint,
    desc,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    """Declarative base for all news database models."""


class Division(Base):
    """Bangladesh ADM1 division from HDX COD-AB geo_codes.json."""

    __tablename__ = "divisions"

    id: Mapped[str] = mapped_column(String(4), primary_key=True)
    name_en: Mapped[str] = mapped_column(Text, nullable=False)
    name_bn: Mapped[str] = mapped_column(Text, nullable=False)
    name_bn_norm: Mapped[str] = mapped_column(Text, nullable=False)
    centroid: Mapped[Any] = mapped_column(
        Geometry("POINT", srid=4326, spatial_index=False), nullable=False
    )


class District(Base):
    """Bangladesh ADM2 district from HDX COD-AB geo_codes.json."""

    __tablename__ = "districts"

    id: Mapped[str] = mapped_column(String(6), primary_key=True)
    division_id: Mapped[str] = mapped_column(
        String(4), ForeignKey("divisions.id"), nullable=False
    )
    name_en: Mapped[str] = mapped_column(Text, nullable=False)
    name_bn: Mapped[str] = mapped_column(Text, nullable=False)
    name_bn_norm: Mapped[str] = mapped_column(Text, nullable=False)
    centroid: Mapped[Any] = mapped_column(
        Geometry("POINT", srid=4326, spatial_index=False), nullable=False
    )
    dc_office_geom: Mapped[Any] = mapped_column(
        Geometry("POINT", srid=4326, spatial_index=False), nullable=False
    )
    area_sqkm: Mapped[Decimal | None] = mapped_column(Numeric(10, 2), nullable=True)


class Upazila(Base):
    """Bangladesh ADM3 upazila or city corporation from HDX COD-AB geo_codes.json."""

    __tablename__ = "upazilas"
    __table_args__ = (
        CheckConstraint(
            "type IN ('upazila','city_corporation')",
            name="ck_upazilas_type",
        ),
    )

    id: Mapped[str] = mapped_column(String(10), primary_key=True)
    district_id: Mapped[str] = mapped_column(
        String(6), ForeignKey("districts.id"), nullable=False
    )
    division_id: Mapped[str] = mapped_column(
        String(4), ForeignKey("divisions.id"), nullable=False
    )
    type: Mapped[str] = mapped_column(String(20), nullable=False)
    name_en: Mapped[str] = mapped_column(Text, nullable=False)
    name_bn: Mapped[str] = mapped_column(Text, nullable=False)
    name_bn_norm: Mapped[str] = mapped_column(Text, nullable=False)
    centroid: Mapped[Any] = mapped_column(
        Geometry("POINT", srid=4326, spatial_index=False), nullable=False
    )
    area_sqkm: Mapped[Decimal | None] = mapped_column(Numeric(10, 2), nullable=True)


class UnionArea(Base):
    """Bangladesh ADM4 union parishad mapped to Upazila/District/Division P-codes."""

    __tablename__ = "unions"

    id: Mapped[str] = mapped_column(String(16), primary_key=True)
    upazila_id: Mapped[str] = mapped_column(
        String(10), ForeignKey("upazilas.id"), nullable=False
    )
    district_id: Mapped[str] = mapped_column(
        String(6), ForeignKey("districts.id"), nullable=False
    )
    division_id: Mapped[str] = mapped_column(
        String(4), ForeignKey("divisions.id"), nullable=False
    )
    name_en: Mapped[str] = mapped_column(Text, nullable=False)
    name_bn: Mapped[str] = mapped_column(Text, nullable=False)
    name_bn_norm: Mapped[str] = mapped_column(Text, nullable=False)
    centroid: Mapped[Any] = mapped_column(
        Geometry("POINT", srid=4326, spatial_index=False), nullable=False
    )


class GazetteerLandmark(Base):
    """ODbL-1.0 / CC-BY-4.0 attributed landmarks for Exact-precision geocoding."""

    __tablename__ = "gazetteer_landmarks"
    __table_args__ = (
        CheckConstraint(
            "license IN ('ODbL-1.0','CC-BY-4.0')",
            name="ck_gazetteer_landmarks_license",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    osm_id: Mapped[str | None] = mapped_column(Text, nullable=True)
    district_id: Mapped[str] = mapped_column(
        String(6), ForeignKey("districts.id"), nullable=False
    )
    upazila_id: Mapped[str | None] = mapped_column(
        String(10), ForeignKey("upazilas.id"), nullable=True
    )
    landmark_type: Mapped[str] = mapped_column(String(24), nullable=False)
    name_en: Mapped[str] = mapped_column(Text, nullable=False)
    name_bn: Mapped[str] = mapped_column(Text, nullable=False)
    aliases_norm: Mapped[list[str]] = mapped_column(ARRAY(Text), nullable=False)
    geom: Mapped[Any] = mapped_column(
        Geometry("POINT", srid=4326, spatial_index=False), nullable=False
    )
    license: Mapped[str] = mapped_column(
        String(24), nullable=False, server_default="ODbL-1.0"
    )


_ALERT_CATEGORY_CHECK = (
    "alert_category IN ('weather_cyclone','flood','earthquake','agriculture',"
    "'health','cyber','power','transport','fact_check','unrest','law_enforcement','multi_hazard')"
)


class Outlet(Base):
    """Bangladeshi news outlet metadata and poller state."""

    __tablename__ = "outlets"
    __table_args__ = (
        CheckConstraint(
            "feed_type IN ('rss','sitemap','gnews_rss')",
            name="ck_outlets_feed_type",
        ),
        CheckConstraint("language IN ('bn','en')", name="ck_outlets_language"),
        CheckConstraint(
            "scope IN ('international','national','local')",
            name="ck_outlets_scope",
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    name_en: Mapped[str] = mapped_column(Text, nullable=False)
    name_bn: Mapped[str] = mapped_column(Text, nullable=False)
    domain: Mapped[str] = mapped_column(Text, nullable=False)
    feed_url: Mapped[str] = mapped_column(Text, nullable=False)
    feed_type: Mapped[str] = mapped_column(String(16), nullable=False)
    language: Mapped[str] = mapped_column(String(2), nullable=False)
    scope: Mapped[str] = mapped_column(
        String(16), nullable=False, default="national", server_default="national"
    )
    district_id: Mapped[str | None] = mapped_column(
        String(6), ForeignKey("districts.id"), nullable=True
    )
    division_id: Mapped[str | None] = mapped_column(
        String(4), ForeignKey("divisions.id"), nullable=True
    )
    poll_interval_minutes: Mapped[int] = mapped_column(
        Integer, nullable=False, default=15, server_default="15"
    )
    rate_limit_rpm: Mapped[int] = mapped_column(
        Integer, nullable=False, default=10, server_default="10"
    )
    last_polled_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_etag: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_modified: Mapped[str | None] = mapped_column(Text, nullable=True)
    consecutive_failures: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    is_active: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default="true"
    )


class AlertSource(Base):
    """Official alert feed/bulletin registry and conditional polling state."""

    __tablename__ = "alert_sources"
    __table_args__ = (
        CheckConstraint(
            "adapter_type IN ('cap_xml','json_api','rss_alert','html_bulletin','news_derived')",
            name="ck_alert_sources_adapter_type",
        ),
        CheckConstraint(
            _ALERT_CATEGORY_CHECK,
            name="ck_alert_sources_alert_category",
        ),
        CheckConstraint("priority_tier IN (1,2,3)", name="ck_alert_sources_priority_tier"),
        CheckConstraint(
            "default_severity IN ('extreme','severe','moderate','minor')",
            name="ck_alert_sources_default_severity",
        ),
        CheckConstraint("language IN ('bn','en')", name="ck_alert_sources_language"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    name_en: Mapped[str] = mapped_column(Text, nullable=False)
    name_bn: Mapped[str] = mapped_column(Text, nullable=False)
    agency_en: Mapped[str] = mapped_column(Text, nullable=False)
    agency_bn: Mapped[str] = mapped_column(Text, nullable=False)
    domain: Mapped[str] = mapped_column(Text, nullable=False)
    source_url: Mapped[str] = mapped_column(Text, nullable=False)
    adapter_type: Mapped[str] = mapped_column(String(24), nullable=False)
    alert_category: Mapped[str] = mapped_column(String(32), nullable=False)
    priority_tier: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    default_severity: Mapped[str] = mapped_column(String(16), nullable=False)
    language: Mapped[str] = mapped_column(String(2), nullable=False)
    poll_interval_minutes: Mapped[int] = mapped_column(
        Integer, nullable=False, default=15, server_default="15"
    )
    rate_limit_rpm: Mapped[int] = mapped_column(
        Integer, nullable=False, default=10, server_default="10"
    )
    adapter_config: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    last_polled_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_etag: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_modified: Mapped[str | None] = mapped_column(Text, nullable=True)
    consecutive_failures: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    is_active: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default="true"
    )


class Alert(Base):
    """Normalized official disaster, civic, cyber, or fact-check alert."""

    __tablename__ = "alerts"
    __table_args__ = (
        UniqueConstraint("source_id", "external_id", name="uq_alerts_source_external"),
        CheckConstraint(
            _ALERT_CATEGORY_CHECK,
            name="ck_alerts_alert_category",
        ),
        CheckConstraint(
            "severity IN ('extreme','severe','moderate','minor')",
            name="ck_alerts_severity",
        ),
        CheckConstraint(
            "urgency IN ('immediate','expected','future','past','unknown')",
            name="ck_alerts_urgency",
        ),
        CheckConstraint(
            "certainty IN ('observed','likely','possible','unlikely','unknown')",
            name="ck_alerts_certainty",
        ),
        CheckConstraint(
            "location_precision IN ('Exact','District-wide','National')",
            name="ck_alerts_location_precision",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    source_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("alert_sources.id"), nullable=False
    )
    external_id: Mapped[str] = mapped_column(Text, nullable=False)
    alert_category: Mapped[str] = mapped_column(String(32), nullable=False)
    severity: Mapped[str] = mapped_column(String(16), nullable=False)
    urgency: Mapped[str] = mapped_column(String(16), nullable=False)
    certainty: Mapped[str] = mapped_column(String(16), nullable=False)
    is_high_priority: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default="false"
    )
    headline_en: Mapped[str] = mapped_column(Text, nullable=False)
    headline_bn: Mapped[str] = mapped_column(Text, nullable=False)
    summary_en: Mapped[str] = mapped_column(Text, nullable=False)
    summary_bn: Mapped[str] = mapped_column(Text, nullable=False)
    instruction_en: Mapped[str | None] = mapped_column(Text, nullable=True)
    instruction_bn: Mapped[str | None] = mapped_column(Text, nullable=True)
    source_url: Mapped[str | None] = mapped_column(Text, nullable=True)
    affected_district_ids: Mapped[list[str]] = mapped_column(
        ARRAY(Text), nullable=False, default=list, server_default="{}"
    )
    primary_district_id: Mapped[str | None] = mapped_column(
        String(6), ForeignKey("districts.id"), nullable=True
    )
    location_precision: Mapped[str] = mapped_column(String(20), nullable=False)
    geom: Mapped[Any | None] = mapped_column(
        Geometry("POINT", srid=4326, spatial_index=False), nullable=True
    )
    issued_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    is_active: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default="true"
    )
    raw_payload: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class DevelopingEventPolicy(Base):
    """Singleton publishing policy controlling manual/autopilot/open event visibility."""

    __tablename__ = "developing_event_policy"
    __table_args__ = (
        CheckConstraint("id = 1", name="ck_developing_event_policy_singleton"),
        CheckConstraint(
            "mode IN ('manual','autopilot','open')",
            name="ck_developing_event_policy_mode",
        ),
        CheckConstraint(
            "min_corroboration >= 0 AND min_corroboration <= 100",
            name="ck_developing_event_policy_min_corroboration",
        ),
        CheckConstraint(
            "min_sources >= 1 AND min_sources <= 50",
            name="ck_developing_event_policy_min_sources",
        ),
        CheckConstraint(
            "max_auto_live >= 1 AND max_auto_live <= 50",
            name="ck_developing_event_policy_max_auto_live",
        ),
    )

    id: Mapped[int] = mapped_column(
        SmallInteger, primary_key=True, default=1, server_default="1"
    )
    mode: Mapped[str] = mapped_column(
        String(16), nullable=False, default="manual", server_default="manual"
    )
    allow_crisis: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default="true"
    )
    allow_trending: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default="false"
    )
    min_corroboration: Mapped[Decimal] = mapped_column(
        Numeric(5, 2),
        nullable=False,
        default=Decimal("75.00"),
        server_default="75.00",
    )
    min_sources: Mapped[int] = mapped_column(
        Integer, nullable=False, default=4, server_default="4"
    )
    max_auto_live: Mapped[int] = mapped_column(
        Integer, nullable=False, default=5, server_default="5"
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class DevelopingEvent(Base):
    """Multi-day high-profile or sensitive developing storyline grouping related clusters."""

    __tablename__ = "developing_events"
    __table_args__ = (
        CheckConstraint(
            "status IN ('developing','monitoring','resolved','archived')",
            name="ck_developing_events_status",
        ),
        CheckConstraint(
            "sensitivity_tier IN ('crisis','trending')",
            name="ck_developing_events_sensitivity_tier",
        ),
        Index(
            "ix_developing_events_status_spotlight",
            "status",
            desc("is_pinned_spotlight"),
            desc("spotlight_score"),
            desc("last_development_at"),
        ),
        Index("ix_developing_events_last_dev", desc("last_development_at")),
        Index(
            "ix_developing_events_public_spotlight",
            "is_approved",
            "is_force_retired",
            "status",
            desc("is_pinned_spotlight"),
            desc("spotlight_score"),
            desc("last_development_at"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    status: Mapped[str] = mapped_column(
        String(16), nullable=False, default="developing", server_default="developing"
    )
    sensitivity_tier: Mapped[str] = mapped_column(String(16), nullable=False)
    primary_category: Mapped[str] = mapped_column(String(32), nullable=False)
    alert_category: Mapped[str | None] = mapped_column(String(32), nullable=True)
    title_en: Mapped[str] = mapped_column(Text, nullable=False)
    title_bn: Mapped[str] = mapped_column(Text, nullable=False)
    situation_summary_en: Mapped[str] = mapped_column(Text, nullable=False)
    situation_summary_bn: Mapped[str] = mapped_column(Text, nullable=False)
    fact_attributions: Mapped[list[dict[str, Any]]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb")
    )
    primary_district_id: Mapped[str | None] = mapped_column(
        String(6), ForeignKey("districts.id"), nullable=True
    )
    affected_district_ids: Mapped[list[str]] = mapped_column(
        ARRAY(Text), nullable=False, default=list, server_default="{}"
    )
    root_cluster_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(
            "news_clusters.id",
            ondelete="SET NULL",
            use_alter=True,
            name="fk_developing_events_root_cluster_id",
        ),
        nullable=True,
    )
    latest_cluster_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(
            "news_clusters.id",
            ondelete="SET NULL",
            use_alter=True,
            name="fk_developing_events_latest_cluster_id",
        ),
        nullable=True,
    )
    cluster_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    distinct_bst_days: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    unique_original_sources_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    coverage_breakdown: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    max_corroboration_index: Mapped[Decimal] = mapped_column(
        Numeric(5, 2), nullable=False, default=Decimal("0"), server_default="0"
    )
    spotlight_score: Mapped[Decimal] = mapped_column(
        Numeric(8, 2), nullable=False, default=Decimal("0"), server_default="0"
    )
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    last_development_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    centroid_embedding: Mapped[Any | None] = mapped_column(Vector(1024), nullable=True)
    entity_anchors: Mapped[list[str]] = mapped_column(
        ARRAY(Text), nullable=False, default=list, server_default="{}"
    )
    is_pinned_spotlight: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default="false"
    )
    pinned_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    is_force_retired: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default="false"
    )
    is_approved: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default="false"
    )
    approved_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    is_manual_title: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default="false"
    )
    is_manual_summary: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default="false"
    )
    current_revision_no: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default="1"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class NewsCluster(Base):
    """Clustered bilingual news event with equal-weight Corroboration Index and provenance."""

    __tablename__ = "news_clusters"
    __table_args__ = (
        CheckConstraint(
            "location_precision IN ('Exact','Upazila','District-wide','National')",
            name="ck_news_clusters_location_precision",
        ),
        CheckConstraint(
            "category IN ('transport','weather_disaster','civic','crime',"
            "'economy','politics','health','education','other')",
            name="ck_news_clusters_category",
        ),
        CheckConstraint(
            "event_time_confidence IN ('high','medium','fallback')",
            name="ck_news_clusters_event_time_confidence",
        ),
        CheckConstraint(
            "(location_precision = 'National' AND district_id IS NULL "
            "AND upazila_id IS NULL AND resolved_landmark IS NULL AND geom IS NULL) "
            "OR (location_precision != 'National' AND district_id IS NOT NULL "
            "AND geom IS NOT NULL)",
            name="ck_news_clusters_national_vs_localized",
        ),
        CheckConstraint(
            "(location_precision = 'Exact') = (resolved_landmark IS NOT NULL)",
            name="ck_news_clusters_exact_landmark",
        ),
        CheckConstraint(
            "content_type IN ('news','opinion','editorial','feature','analysis')",
            name="ck_news_clusters_content_type",
        ),
        CheckConstraint(
            "summary_status IN "
            "('pending_llm','in_progress','llm_ready','extractive_only','failed')",
            name="ck_news_clusters_summary_status",
        ),
        Index("ix_news_clusters_developing_event_id", "developing_event_id"),
        Index(
            "ix_news_clusters_summary_pending",
            "updated_at",
            "id",
            postgresql_where=text("summary_status IN ('pending_llm', 'in_progress')"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    parent_cluster_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("news_clusters.id", ondelete="SET NULL"),
        nullable=True,
    )
    developing_event_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("developing_events.id", ondelete="SET NULL"),
        nullable=True,
    )
    event_membership_locked: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default="false"
    )
    district_id: Mapped[str | None] = mapped_column(
        String(6), ForeignKey("districts.id"), nullable=True
    )
    upazila_id: Mapped[str | None] = mapped_column(
        String(10), ForeignKey("upazilas.id"), nullable=True
    )
    locality_name_en: Mapped[str | None] = mapped_column(Text, nullable=True)
    locality_name_bn: Mapped[str | None] = mapped_column(Text, nullable=True)
    location_precision: Mapped[str] = mapped_column(String(20), nullable=False)
    resolved_landmark: Mapped[str | None] = mapped_column(Text, nullable=True)
    geom: Mapped[Any | None] = mapped_column(
        Geometry("POINT", srid=4326, spatial_index=False), nullable=True
    )
    category: Mapped[str] = mapped_column(String(32), nullable=False)
    subcategory: Mapped[str | None] = mapped_column(String(32), nullable=True)
    content_type: Mapped[str] = mapped_column(
        String(20), nullable=False, default="news", server_default="news"
    )
    is_travel_alert: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default="false"
    )
    event_time: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    event_time_confidence: Mapped[str] = mapped_column(String(16), nullable=False)
    event_time_evidence: Mapped[str | None] = mapped_column(Text, nullable=True)
    published_time: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    last_article_time: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    headline_en: Mapped[str] = mapped_column(Text, nullable=False)
    headline_bn: Mapped[str] = mapped_column(Text, nullable=False)
    summary_en: Mapped[str] = mapped_column(Text, nullable=False)
    summary_bn: Mapped[str] = mapped_column(Text, nullable=False)
    corroboration_index: Mapped[Decimal] = mapped_column(Numeric(5, 2), nullable=False)
    coverage_breakdown: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    fact_attributions: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False)
    centroid_embedding: Mapped[Any | None] = mapped_column(Vector(1024), nullable=True)
    title_centroid_embedding: Mapped[Any | None] = mapped_column(Vector(1024), nullable=True)
    cluster_languages: Mapped[list[str]] = mapped_column(
        ARRAY(Text), nullable=False, default=list, server_default="{}"
    )
    mentioned_district_ids: Mapped[list[str]] = mapped_column(
        ARRAY(Text), nullable=False, default=list, server_default="{}"
    )
    is_seeded_mock: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default="false"
    )
    current_revision_no: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default="1"
    )
    summary_status: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        default="extractive_only",
        server_default="extractive_only",
    )
    summary_attempts: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    summary_last_error_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_revised_max_update_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class NewsClusterVector(Base):
    """Vertically partitioned halfvec(1024) cluster embeddings to preserve HOT updates."""

    __tablename__ = "news_cluster_vectors"
    __table_args__ = (
        Index(
            "ix_cluster_vectors_centroid_hnsw",
            "centroid_embedding",
            postgresql_using="hnsw",
            postgresql_ops={"centroid_embedding": "halfvec_cosine_ops"},
            postgresql_with={"m": 16, "ef_construction": 64},
        ),
        Index(
            "ix_cluster_vectors_title_hnsw",
            "title_centroid_embedding",
            postgresql_using="hnsw",
            postgresql_ops={"title_centroid_embedding": "halfvec_cosine_ops"},
            postgresql_with={"m": 16, "ef_construction": 64},
        ),
    )

    cluster_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("news_clusters.id", ondelete="CASCADE"),
        primary_key=True,
    )
    centroid_embedding: Mapped[Any | None] = mapped_column(HALFVEC(1024), nullable=True)
    title_centroid_embedding: Mapped[Any | None] = mapped_column(
        HALFVEC(1024), nullable=True
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class NewsArticle(Base):
    """Ingested raw article with zstd HTML archive, MinHash signature, and embedding."""

    __tablename__ = "news_articles"
    __table_args__ = (
        CheckConstraint(
            "pipeline_status IN "
            "('ingested','embedded','completed','failed','filtered','transient_error')",
            name="ck_news_articles_pipeline_status",
        ),
        CheckConstraint(
            "body_quality IN ('full','snippet')",
            name="ck_news_articles_body_quality",
        ),
        CheckConstraint(
            "content_type IN ('news','opinion','editorial','feature','analysis')",
            name="ck_news_articles_content_type",
        ),
        Index(
            "ix_news_articles_duplicate_of",
            "duplicate_of_article_id",
            postgresql_where=text("duplicate_of_article_id IS NOT NULL"),
        ),
        Index(
            "ix_news_articles_prune_completed",
            "published_time",
            postgresql_where=text("pipeline_status = 'completed'"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    outlet_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("outlets.id"), nullable=False
    )
    url: Mapped[str] = mapped_column(Text, unique=True, nullable=False)
    title: Mapped[str] = mapped_column(Text, nullable=False)
    title_norm: Mapped[str] = mapped_column(Text, nullable=False)
    title_clean_norm: Mapped[str | None] = mapped_column(Text, nullable=True)
    body: Mapped[str] = mapped_column(Text, nullable=False)
    body_norm: Mapped[str] = mapped_column(Text, nullable=False)
    body_quality: Mapped[str] = mapped_column(
        String(16), nullable=False, default="full", server_default="full"
    )
    rss_categories: Mapped[list[str]] = mapped_column(
        ARRAY(Text), nullable=False, default=list, server_default="{}"
    )
    content_type: Mapped[str] = mapped_column(
        String(20), nullable=False, default="news", server_default="news"
    )
    subcategory: Mapped[str | None] = mapped_column(String(32), nullable=True)
    article_category: Mapped[str | None] = mapped_column(String(32), nullable=True)
    article_subcategory: Mapped[str | None] = mapped_column(String(32), nullable=True)
    article_cls_confidence: Mapped[float | None] = mapped_column(Double, nullable=True)
    raw_html_zstd: Mapped[bytes | None] = mapped_column(LargeBinary, nullable=True)
    language: Mapped[str] = mapped_column(String(2), nullable=False)
    published_time: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    minhash_sig: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)
    dense_embedding: Mapped[Any | None] = mapped_column(Vector(1024), nullable=True)
    title_embedding: Mapped[Any | None] = mapped_column(Vector(1024), nullable=True)
    content_updated_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    update_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    extracted_district_ids: Mapped[list[str]] = mapped_column(
        ARRAY(Text), nullable=False, server_default="{}"
    )
    primary_district_id: Mapped[str | None] = mapped_column(
        String(6), ForeignKey("districts.id"), nullable=True
    )
    primary_upazila_id: Mapped[str | None] = mapped_column(
        String(10), ForeignKey("upazilas.id"), nullable=True
    )
    primary_landmark_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("gazetteer_landmarks.id"), nullable=True
    )
    extracted_event_time: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    extracted_time_conf: Mapped[str | None] = mapped_column(String(16), nullable=True)
    extracted_event_time_evidence: Mapped[str | None] = mapped_column(Text, nullable=True)
    extracted_locality_en: Mapped[str | None] = mapped_column(Text, nullable=True)
    extracted_locality_bn: Mapped[str | None] = mapped_column(Text, nullable=True)
    cluster_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("news_clusters.id", ondelete="SET NULL"),
        nullable=True,
    )
    is_wire_duplicate: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default="false"
    )
    duplicate_of_article_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("news_articles.id", ondelete="SET NULL"),
        nullable=True,
    )
    pipeline_status: Mapped[str] = mapped_column(
        String(20), nullable=False, server_default="ingested"
    )
    retry_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class ClusterRevision(Base):
    """Append-only event traceback ledger recording how cluster facts evolved."""

    __tablename__ = "cluster_revisions"
    __table_args__ = (
        UniqueConstraint("cluster_id", "revision_no", name="uq_cluster_revisions_cluster_rev"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    cluster_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("news_clusters.id", ondelete="CASCADE"),
        nullable=False,
    )
    revision_no: Mapped[int] = mapped_column(Integer, nullable=False)
    trigger_article_ids: Mapped[list[uuid.UUID]] = mapped_column(
        ARRAY(UUID(as_uuid=True)), nullable=False
    )
    what_changed_en: Mapped[str] = mapped_column(Text, nullable=False)
    what_changed_bn: Mapped[str] = mapped_column(Text, nullable=False)
    headline_en: Mapped[str] = mapped_column(Text, nullable=False)
    headline_bn: Mapped[str] = mapped_column(Text, nullable=False)
    summary_en: Mapped[str] = mapped_column(Text, nullable=False)
    summary_bn: Mapped[str] = mapped_column(Text, nullable=False)
    corroboration_index: Mapped[Decimal] = mapped_column(Numeric(5, 2), nullable=False)
    coverage_breakdown: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    fact_attributions: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class ClusterMerge(Base):
    """Redirect/audit mapping from absorbed split clusters to their surviving cluster."""

    __tablename__ = "cluster_merges"

    absorbed_cluster_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True
    )
    survivor_cluster_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("news_clusters.id", ondelete="CASCADE"),
        nullable=False,
    )
    merged_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class RealtimeOutbox(Base):
    """Transactional outbox table triggering pg_notify('news_events', seq)."""

    __tablename__ = "realtime_outbox"
    __table_args__ = (
        CheckConstraint(
            "event_type IN ('cluster_upserted','national_cluster_upserted',"
            "'cluster_removed','alert_upserted','alert_expired',"
            "'developing_event_upserted','developing_event_retired')",
            name="ck_realtime_outbox_event_type",
        ),
        Index("ix_realtime_outbox_created_at", "created_at"),
    )

    seq: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    event_type: Mapped[str] = mapped_column(String(32), nullable=False)
    district_id: Mapped[str | None] = mapped_column(String(6), nullable=True)
    affected_dates: Mapped[list[str]] = mapped_column(ARRAY(Text), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class LlmUsageLedger(Base):
    """Daily Asia/Dhaka LLM spend cap ledger."""

    __tablename__ = "llm_usage_ledger"

    usage_date: Mapped[date] = mapped_column(Date, primary_key=True)
    calls: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    prompt_tokens: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default="0"
    )
    completion_tokens: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default="0"
    )
    cost_usd: Mapped[Decimal] = mapped_column(
        Numeric(8, 4), nullable=False, server_default="0"
    )


class LlmModelDailyUsage(Base):
    """Daily America/Los_Angeles per-model RPD and exhaustion quota ledger."""

    __tablename__ = "llm_model_daily_usage"

    usage_date_pt: Mapped[date] = mapped_column(Date, primary_key=True)
    profile: Mapped[str] = mapped_column(Text, primary_key=True)
    key_fingerprint: Mapped[str] = mapped_column(Text, primary_key=True)
    model: Mapped[str] = mapped_column(Text, primary_key=True)
    calls: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    prompt_tokens: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    completion_tokens: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    exhausted_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class SeenUrl(Base):
    """Lightweight SHA-256 URL tombstone suppressing re-fetches for 90 days."""

    __tablename__ = "seen_urls"
    __table_args__ = (Index("ix_seen_urls_seen_at", "seen_at"),)

    url_hash: Mapped[bytes] = mapped_column(LargeBinary, primary_key=True)
    outlet_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("outlets.id", ondelete="CASCADE"), nullable=False
    )
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class FeedFrontier(Base):
    """Durable per-outlet URL discovery queue decoupling feed polls from HTML fetches."""

    __tablename__ = "feed_frontier"
    __table_args__ = (
        CheckConstraint(
            "status IN ('queued','fetched','failed')",
            name="ck_feed_frontier_status",
        ),
        Index(
            "ix_feed_frontier_queued",
            "outlet_id",
            "next_retry_at",
            "discovered_at",
            postgresql_where=text("status = 'queued'"),
        ),
    )

    url_hash: Mapped[bytes] = mapped_column(LargeBinary, primary_key=True)
    outlet_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("outlets.id", ondelete="CASCADE"), nullable=False
    )
    url: Mapped[str] = mapped_column(Text, nullable=False)
    title: Mapped[str | None] = mapped_column(Text, nullable=True)
    published_hint: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    lastmod_hint: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    rss_categories: Mapped[list[str]] = mapped_column(
        ARRAY(Text), nullable=False, default=list, server_default="{}"
    )
    status: Mapped[str] = mapped_column(
        String(16), nullable=False, default="queued", server_default="queued"
    )
    attempts: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    discovered_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    next_retry_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
