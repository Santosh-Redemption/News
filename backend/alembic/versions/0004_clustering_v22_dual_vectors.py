"""Clustering v2.2 dual vectors, language/district metadata, edit tracking, and cluster merges.

Revision ID: 0004
Revises: 0003
Create Date: 2026-12-07 17:30:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from pgvector.sqlalchemy import Vector
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "0004"
down_revision: str | Sequence[str] | None = "0003"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add v2.2 dual-vector, edit-tracking, metadata columns and cluster_merges table."""
    # news_articles additions
    op.add_column(
        "news_articles",
        sa.Column("title_clean_norm", sa.Text(), nullable=True),
    )
    op.add_column(
        "news_articles",
        sa.Column("title_embedding", Vector(1024), nullable=True),
    )
    op.add_column(
        "news_articles",
        sa.Column("content_updated_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "news_articles",
        sa.Column(
            "update_count",
            sa.Integer(),
            nullable=False,
            server_default="0",
        ),
    )

    # news_clusters additions
    op.add_column(
        "news_clusters",
        sa.Column("title_centroid_embedding", Vector(1024), nullable=True),
    )
    op.add_column(
        "news_clusters",
        sa.Column(
            "cluster_languages",
            postgresql.ARRAY(sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::text[]"),
        ),
    )
    op.add_column(
        "news_clusters",
        sa.Column(
            "mentioned_district_ids",
            postgresql.ARRAY(sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::text[]"),
        ),
    )
    op.create_index(
        "idx_news_clusters_title_centroid_hnsw",
        "news_clusters",
        ["title_centroid_embedding"],
        postgresql_using="hnsw",
        postgresql_ops={"title_centroid_embedding": "vector_cosine_ops"},
    )

    # cluster_merges redirect/audit table
    op.create_table(
        "cluster_merges",
        sa.Column(
            "absorbed_cluster_id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
        ),
        sa.Column(
            "survivor_cluster_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("news_clusters.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "merged_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
    )
    op.create_index(
        "idx_cluster_merges_survivor_cluster_id",
        "cluster_merges",
        ["survivor_cluster_id"],
    )


def downgrade() -> None:
    """Remove v2.2 dual-vector, edit-tracking, metadata columns and cluster_merges table."""
    op.drop_index("idx_cluster_merges_survivor_cluster_id", table_name="cluster_merges")
    op.drop_table("cluster_merges")

    op.drop_index("idx_news_clusters_title_centroid_hnsw", table_name="news_clusters")
    op.drop_column("news_clusters", "mentioned_district_ids")
    op.drop_column("news_clusters", "cluster_languages")
    op.drop_column("news_clusters", "title_centroid_embedding")

    op.drop_column("news_articles", "update_count")
    op.drop_column("news_articles", "content_updated_at")
    op.drop_column("news_articles", "title_embedding")
    op.drop_column("news_articles", "title_clean_norm")
