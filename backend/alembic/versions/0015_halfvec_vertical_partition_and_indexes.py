"""Vertically partition halfvec(1024) cluster vectors for HOT updates and add prune/FK indexes.

Revision ID: 0015
Revises: 0014
Create Date: 2026-12-20 12:00:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from pgvector.sqlalchemy import HALFVEC
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "0015"
down_revision: str | Sequence[str] | None = "0014"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_PIPELINE_STATUS_OLD = (
    "pipeline_status IN ('ingested','embedded','completed','failed','filtered')"
)
_PIPELINE_STATUS_NEW = (
    "pipeline_status IN "
    "('ingested','embedded','completed','failed','filtered','transient_error')"
)


def upgrade() -> None:
    """Partition cluster vectors into news_cluster_vectors (halfvec) and add indexes."""
    op.create_table(
        "news_cluster_vectors",
        sa.Column(
            "cluster_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("news_clusters.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("centroid_embedding", HALFVEC(1024), nullable=True),
        sa.Column("title_centroid_embedding", HALFVEC(1024), nullable=True),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
    )

    op.execute(
        """
        INSERT INTO news_cluster_vectors (
            cluster_id,
            centroid_embedding,
            title_centroid_embedding,
            updated_at
        )
        SELECT
            id,
            centroid_embedding::halfvec(1024),
            title_centroid_embedding::halfvec(1024),
            updated_at
        FROM news_clusters
        WHERE centroid_embedding IS NOT NULL
           OR title_centroid_embedding IS NOT NULL
        ON CONFLICT (cluster_id) DO NOTHING
        """
    )

    op.execute(
        """
        CREATE INDEX IF NOT EXISTS ix_cluster_vectors_centroid_hnsw
        ON news_cluster_vectors
        USING hnsw (centroid_embedding halfvec_cosine_ops)
        WITH (m = 16, ef_construction = 64)
        """
    )
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS ix_cluster_vectors_title_hnsw
        ON news_cluster_vectors
        USING hnsw (title_centroid_embedding halfvec_cosine_ops)
        WITH (m = 16, ef_construction = 64)
        """
    )

    op.execute("DROP INDEX IF EXISTS idx_news_clusters_centroid_hnsw")
    op.execute("DROP INDEX IF EXISTS idx_news_clusters_title_centroid_hnsw")
    op.execute("DROP INDEX IF EXISTS idx_clusters_centroid_hnsw")
    op.execute("DROP INDEX IF EXISTS idx_clusters_title_centroid_hnsw")

    op.execute(
        """
        UPDATE news_clusters
        SET centroid_embedding = NULL,
            title_centroid_embedding = NULL
        WHERE centroid_embedding IS NOT NULL
           OR title_centroid_embedding IS NOT NULL
        """
    )

    op.execute(
        """
        CREATE OR REPLACE FUNCTION set_updated_at()
        RETURNS TRIGGER AS $$
        BEGIN
            NEW.updated_at = now();
            RETURN NEW;
        END;
        $$ LANGUAGE plpgsql
        """
    )
    op.execute("DROP TRIGGER IF EXISTS trg_news_clusters_updated_at ON news_clusters")
    op.execute(
        """
        CREATE TRIGGER trg_news_clusters_updated_at
        BEFORE UPDATE ON news_clusters
        FOR EACH ROW EXECUTE FUNCTION set_updated_at()
        """
    )
    op.execute(
        "DROP TRIGGER IF EXISTS trg_news_cluster_vectors_updated_at ON news_cluster_vectors"
    )
    op.execute(
        """
        CREATE TRIGGER trg_news_cluster_vectors_updated_at
        BEFORE UPDATE ON news_cluster_vectors
        FOR EACH ROW EXECUTE FUNCTION set_updated_at()
        """
    )

    op.execute(
        """
        CREATE INDEX IF NOT EXISTS ix_news_articles_duplicate_of
        ON news_articles (duplicate_of_article_id)
        WHERE duplicate_of_article_id IS NOT NULL
        """
    )
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS ix_realtime_outbox_created_at
        ON realtime_outbox (created_at)
        """
    )
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS ix_news_articles_prune_completed
        ON news_articles (published_time)
        WHERE pipeline_status = 'completed'
        """
    )

    op.drop_constraint(
        "ck_news_articles_pipeline_status", "news_articles", type_="check"
    )
    op.create_check_constraint(
        "ck_news_articles_pipeline_status",
        "news_articles",
        _PIPELINE_STATUS_NEW,
    )
    op.add_column(
        "news_articles",
        sa.Column(
            "retry_count",
            sa.Integer(),
            nullable=False,
            server_default="0",
        ),
    )


def downgrade() -> None:
    """Restore float32 cluster vectors on news_clusters and remove 0015 indexes/triggers."""
    op.drop_column("news_articles", "retry_count")
    op.execute(
        "UPDATE news_articles SET pipeline_status = 'failed' "
        "WHERE pipeline_status = 'transient_error'"
    )
    op.drop_constraint(
        "ck_news_articles_pipeline_status", "news_articles", type_="check"
    )
    op.create_check_constraint(
        "ck_news_articles_pipeline_status",
        "news_articles",
        _PIPELINE_STATUS_OLD,
    )

    op.execute("DROP INDEX IF EXISTS ix_news_articles_prune_completed")
    op.execute("DROP INDEX IF EXISTS ix_realtime_outbox_created_at")
    op.execute("DROP INDEX IF EXISTS ix_news_articles_duplicate_of")

    op.execute(
        "DROP TRIGGER IF EXISTS trg_news_cluster_vectors_updated_at ON news_cluster_vectors"
    )
    op.execute("DROP TRIGGER IF EXISTS trg_news_clusters_updated_at ON news_clusters")
    op.execute("DROP FUNCTION IF EXISTS set_updated_at()")

    op.execute(
        """
        UPDATE news_clusters c
        SET centroid_embedding = v.centroid_embedding::vector(1024),
            title_centroid_embedding = v.title_centroid_embedding::vector(1024)
        FROM news_cluster_vectors v
        WHERE c.id = v.cluster_id
        """
    )

    op.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_news_clusters_centroid_hnsw
        ON news_clusters
        USING hnsw (centroid_embedding vector_cosine_ops)
        """
    )
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_news_clusters_title_centroid_hnsw
        ON news_clusters
        USING hnsw (title_centroid_embedding vector_cosine_ops)
        """
    )

    op.execute("DROP INDEX IF EXISTS ix_cluster_vectors_title_hnsw")
    op.execute("DROP INDEX IF EXISTS ix_cluster_vectors_centroid_hnsw")
    op.drop_table("news_cluster_vectors")
