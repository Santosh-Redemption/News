"""Initial schema: extensions, 10 core tables, indexes, BM25, and NOTIFY trigger.

Revision ID: 0001
Revises:
Create Date: 2026-12-05 00:00:00.000000

"""
from collections.abc import Sequence

import sqlalchemy as sa
from geoalchemy2 import Geometry
from pgvector.sqlalchemy import Vector
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "0001"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Enable required extensions and create all 10 tables, indexes, and triggers."""
    op.execute("CREATE EXTENSION IF NOT EXISTS postgis")
    op.execute("CREATE EXTENSION IF NOT EXISTS vector")
    op.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")
    op.execute("CREATE EXTENSION IF NOT EXISTS pg_search")

    op.create_table(
        "divisions",
        sa.Column("id", sa.String(length=4), primary_key=True),
        sa.Column("name_en", sa.Text(), nullable=False),
        sa.Column("name_bn", sa.Text(), nullable=False),
        sa.Column("name_bn_norm", sa.Text(), nullable=False),
        sa.Column(
            "centroid",
            Geometry("POINT", srid=4326, spatial_index=False),
            nullable=False,
        ),
    )
    op.create_index("idx_divisions_centroid", "divisions", ["centroid"], postgresql_using="gist")

    op.create_table(
        "districts",
        sa.Column("id", sa.String(length=6), primary_key=True),
        sa.Column(
            "division_id", sa.String(length=4), sa.ForeignKey("divisions.id"), nullable=False
        ),
        sa.Column("name_en", sa.Text(), nullable=False),
        sa.Column("name_bn", sa.Text(), nullable=False),
        sa.Column("name_bn_norm", sa.Text(), nullable=False),
        sa.Column(
            "centroid",
            Geometry("POINT", srid=4326, spatial_index=False),
            nullable=False,
        ),
        sa.Column(
            "dc_office_geom",
            Geometry("POINT", srid=4326, spatial_index=False),
            nullable=False,
        ),
        sa.Column("area_sqkm", sa.Numeric(10, 2), nullable=True),
    )
    op.create_index("idx_districts_centroid", "districts", ["centroid"], postgresql_using="gist")
    op.create_index(
        "idx_districts_dc_office_geom", "districts", ["dc_office_geom"], postgresql_using="gist"
    )

    op.create_table(
        "upazilas",
        sa.Column("id", sa.String(length=10), primary_key=True),
        sa.Column(
            "district_id", sa.String(length=6), sa.ForeignKey("districts.id"), nullable=False
        ),
        sa.Column(
            "division_id", sa.String(length=4), sa.ForeignKey("divisions.id"), nullable=False
        ),
        sa.Column("type", sa.String(length=20), nullable=False),
        sa.Column("name_en", sa.Text(), nullable=False),
        sa.Column("name_bn", sa.Text(), nullable=False),
        sa.Column("name_bn_norm", sa.Text(), nullable=False),
        sa.Column(
            "centroid",
            Geometry("POINT", srid=4326, spatial_index=False),
            nullable=False,
        ),
        sa.Column("area_sqkm", sa.Numeric(10, 2), nullable=True),
        sa.CheckConstraint("type IN ('upazila','city_corporation')", name="ck_upazilas_type"),
    )
    op.create_index("idx_upazilas_centroid", "upazilas", ["centroid"], postgresql_using="gist")

    op.create_table(
        "gazetteer_landmarks",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("osm_id", sa.Text(), nullable=True),
        sa.Column(
            "district_id", sa.String(length=6), sa.ForeignKey("districts.id"), nullable=False
        ),
        sa.Column("upazila_id", sa.String(length=10), sa.ForeignKey("upazilas.id"), nullable=True),
        sa.Column("landmark_type", sa.String(length=24), nullable=False),
        sa.Column("name_en", sa.Text(), nullable=False),
        sa.Column("name_bn", sa.Text(), nullable=False),
        sa.Column("aliases_norm", postgresql.ARRAY(sa.Text()), nullable=False),
        sa.Column(
            "geom",
            Geometry("POINT", srid=4326, spatial_index=False),
            nullable=False,
        ),
        sa.Column("license", sa.String(length=24), nullable=False, server_default="ODbL-1.0"),
        sa.CheckConstraint(
            "license IN ('ODbL-1.0','CC-BY-4.0')",
            name="ck_gazetteer_landmarks_license",
        ),
    )
    op.create_index(
        "idx_gazetteer_landmarks_aliases_norm",
        "gazetteer_landmarks",
        ["aliases_norm"],
        postgresql_using="gin",
    )
    op.create_index(
        "idx_gazetteer_landmarks_geom",
        "gazetteer_landmarks",
        ["geom"],
        postgresql_using="gist",
    )

    op.create_table(
        "outlets",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("name_en", sa.Text(), nullable=False),
        sa.Column("name_bn", sa.Text(), nullable=False),
        sa.Column("domain", sa.Text(), nullable=False),
        sa.Column("feed_url", sa.Text(), nullable=False),
        sa.Column("feed_type", sa.String(length=16), nullable=False),
        sa.Column("tier", sa.SmallInteger(), nullable=False),
        sa.Column("language", sa.String(length=2), nullable=False),
        sa.Column("poll_interval_minutes", sa.Integer(), nullable=False, server_default="15"),
        sa.Column("rate_limit_rpm", sa.Integer(), nullable=False, server_default="10"),
        sa.Column("last_polled_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_etag", sa.Text(), nullable=True),
        sa.Column("last_modified", sa.Text(), nullable=True),
        sa.Column("consecutive_failures", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.CheckConstraint(
            "feed_type IN ('rss','sitemap','gnews_rss')",
            name="ck_outlets_feed_type",
        ),
        sa.CheckConstraint("tier IN (1,2,3)", name="ck_outlets_tier"),
        sa.CheckConstraint("language IN ('bn','en')", name="ck_outlets_language"),
    )

    op.create_table(
        "news_clusters",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "parent_cluster_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("news_clusters.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("district_id", sa.String(length=6), sa.ForeignKey("districts.id"), nullable=True),
        sa.Column("upazila_id", sa.String(length=10), sa.ForeignKey("upazilas.id"), nullable=True),
        sa.Column("location_precision", sa.String(length=20), nullable=False),
        sa.Column("resolved_landmark", sa.Text(), nullable=True),
        sa.Column(
            "geom",
            Geometry("POINT", srid=4326, spatial_index=False),
            nullable=True,
        ),
        sa.Column("category", sa.String(length=32), nullable=False),
        sa.Column("is_travel_alert", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("event_time", sa.DateTime(timezone=True), nullable=False),
        sa.Column("event_time_confidence", sa.String(length=16), nullable=False),
        sa.Column("published_time", sa.DateTime(timezone=True), nullable=False),
        sa.Column("headline_en", sa.Text(), nullable=False),
        sa.Column("headline_bn", sa.Text(), nullable=False),
        sa.Column("summary_en", sa.Text(), nullable=False),
        sa.Column("summary_bn", sa.Text(), nullable=False),
        sa.Column("trust_score", sa.Numeric(5, 2), nullable=False),
        sa.Column("source_tier_breakdown", postgresql.JSONB(), nullable=False),
        sa.Column("fact_attributions", postgresql.JSONB(), nullable=False),
        sa.Column("centroid_embedding", Vector(1024), nullable=True),
        sa.Column("is_seeded_mock", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("current_revision_no", sa.Integer(), nullable=False, server_default="1"),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint(
            "location_precision IN ('Exact','Upazila','District-wide','National')",
            name="ck_news_clusters_location_precision",
        ),
        sa.CheckConstraint(
            "category IN ('transport','weather_disaster','civic','crime',"
            "'economy','politics','health','education','other')",
            name="ck_news_clusters_category",
        ),
        sa.CheckConstraint(
            "event_time_confidence IN ('high','medium','fallback')",
            name="ck_news_clusters_event_time_confidence",
        ),
        sa.CheckConstraint(
            "(location_precision = 'National' AND district_id IS NULL "
            "AND upazila_id IS NULL AND resolved_landmark IS NULL AND geom IS NULL) "
            "OR (location_precision != 'National' AND district_id IS NOT NULL "
            "AND geom IS NOT NULL)",
            name="ck_news_clusters_national_vs_localized",
        ),
        sa.CheckConstraint(
            "(location_precision = 'Exact') = (resolved_landmark IS NOT NULL)",
            name="ck_news_clusters_exact_landmark",
        ),
    )
    op.create_index("idx_news_clusters_geom", "news_clusters", ["geom"], postgresql_using="gist")
    op.create_index(
        "idx_news_clusters_event_time_district",
        "news_clusters",
        [sa.text("event_time DESC"), "district_id"],
    )
    op.create_index(
        "idx_news_clusters_parent_cluster_id",
        "news_clusters",
        ["parent_cluster_id"],
    )
    op.create_index(
        "idx_news_clusters_centroid_hnsw",
        "news_clusters",
        ["centroid_embedding"],
        postgresql_using="hnsw",
        postgresql_ops={"centroid_embedding": "vector_cosine_ops"},
    )
    op.execute(
        """
        CREATE INDEX idx_clusters_bm25 ON news_clusters
        USING bm25 (id, headline_en, headline_bn, summary_en, summary_bn)
        WITH (key_field = 'id')
        """
    )
    op.execute(
        """
        CREATE INDEX idx_clusters_trgm ON news_clusters
        USING gin (
            (headline_en || ' ' || headline_bn || ' ' || summary_en || ' ' || summary_bn)
            gin_trgm_ops
        )
        """
    )

    op.create_table(
        "news_articles",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("outlet_id", sa.String(length=64), sa.ForeignKey("outlets.id"), nullable=False),
        sa.Column("url", sa.Text(), unique=True, nullable=False),
        sa.Column("title", sa.Text(), nullable=False),
        sa.Column("title_norm", sa.Text(), nullable=False),
        sa.Column("body", sa.Text(), nullable=False),
        sa.Column("body_norm", sa.Text(), nullable=False),
        sa.Column("raw_html_zstd", sa.LargeBinary(), nullable=True),
        sa.Column("language", sa.String(length=2), nullable=False),
        sa.Column("published_time", sa.DateTime(timezone=True), nullable=False),
        sa.Column("minhash_sig", sa.LargeBinary(), nullable=False),
        sa.Column("dense_embedding", Vector(1024), nullable=True),
        sa.Column(
            "extracted_district_ids",
            postgresql.ARRAY(sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'"),
        ),
        sa.Column(
            "primary_district_id", sa.String(length=6), sa.ForeignKey("districts.id"), nullable=True
        ),
        sa.Column(
            "primary_upazila_id", sa.String(length=10), sa.ForeignKey("upazilas.id"), nullable=True
        ),
        sa.Column(
            "primary_landmark_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("gazetteer_landmarks.id"),
            nullable=True,
        ),
        sa.Column("extracted_event_time", sa.DateTime(timezone=True), nullable=True),
        sa.Column("extracted_time_conf", sa.String(length=16), nullable=True),
        sa.Column(
            "cluster_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("news_clusters.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column(
            "is_wire_duplicate",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
        sa.Column(
            "duplicate_of_article_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("news_articles.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column(
            "pipeline_status", sa.String(length=20), nullable=False, server_default="ingested"
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint(
            "pipeline_status IN ('ingested','embedded','completed','failed')",
            name="ck_news_articles_pipeline_status",
        ),
    )
    op.create_index(
        "idx_news_articles_published_orig",
        "news_articles",
        [sa.text("published_time DESC")],
        postgresql_where=sa.text("is_wire_duplicate = FALSE"),
    )
    op.create_index("idx_news_articles_cluster_id", "news_articles", ["cluster_id"])
    op.create_index("idx_news_articles_pipeline_status", "news_articles", ["pipeline_status"])
    op.create_index(
        "idx_news_articles_dense_hnsw",
        "news_articles",
        ["dense_embedding"],
        postgresql_using="hnsw",
        postgresql_ops={"dense_embedding": "vector_cosine_ops"},
    )

    op.create_table(
        "cluster_revisions",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "cluster_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("news_clusters.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("revision_no", sa.Integer(), nullable=False),
        sa.Column(
            "trigger_article_ids",
            postgresql.ARRAY(postgresql.UUID(as_uuid=True)),
            nullable=False,
        ),
        sa.Column("what_changed_en", sa.Text(), nullable=False),
        sa.Column("what_changed_bn", sa.Text(), nullable=False),
        sa.Column("headline_en", sa.Text(), nullable=False),
        sa.Column("headline_bn", sa.Text(), nullable=False),
        sa.Column("summary_en", sa.Text(), nullable=False),
        sa.Column("summary_bn", sa.Text(), nullable=False),
        sa.Column("trust_score", sa.Numeric(5, 2), nullable=False),
        sa.Column("source_tier_breakdown", postgresql.JSONB(), nullable=False),
        sa.Column("fact_attributions", postgresql.JSONB(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.UniqueConstraint("cluster_id", "revision_no", name="uq_cluster_revisions_cluster_rev"),
    )

    op.create_table(
        "realtime_outbox",
        sa.Column("seq", sa.BigInteger(), primary_key=True, autoincrement=True),
        sa.Column("event_type", sa.String(length=32), nullable=False),
        sa.Column("district_id", sa.String(length=6), nullable=True),
        sa.Column("affected_dates", postgresql.ARRAY(sa.Text()), nullable=False),
        sa.Column("payload", postgresql.JSONB(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint(
            "event_type IN ('cluster_upserted','national_cluster_upserted','cluster_removed')",
            name="ck_realtime_outbox_event_type",
        ),
    )
    op.execute(
        """
        CREATE OR REPLACE FUNCTION notify_news_events()
        RETURNS TRIGGER AS $$
        BEGIN
            PERFORM pg_notify('news_events', NEW.seq::text);
            RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_realtime_outbox_notify
        AFTER INSERT ON realtime_outbox
        FOR EACH ROW
        EXECUTE FUNCTION notify_news_events();
        """
    )

    op.create_table(
        "llm_usage_ledger",
        sa.Column("usage_date", sa.Date(), primary_key=True),
        sa.Column("calls", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("prompt_tokens", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("completion_tokens", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("cost_usd", sa.Numeric(8, 4), nullable=False, server_default="0"),
    )


def downgrade() -> None:
    """Drop all triggers, functions, and tables."""
    op.execute("DROP TRIGGER IF EXISTS trg_realtime_outbox_notify ON realtime_outbox")
    op.execute("DROP FUNCTION IF EXISTS notify_news_events()")
    op.drop_table("llm_usage_ledger")
    op.drop_table("realtime_outbox")
    op.drop_table("cluster_revisions")
    op.drop_table("news_articles")
    op.drop_table("news_clusters")
    op.drop_table("outlets")
    op.drop_table("gazetteer_landmarks")
    op.drop_table("upazilas")
    op.drop_table("districts")
    op.drop_table("divisions")
