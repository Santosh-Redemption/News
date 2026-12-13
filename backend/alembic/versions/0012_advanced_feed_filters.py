"""Add GIN and B-tree indexes for advanced portal feed filtering and sorting.

Revision ID: 0012
Revises: 0011
Create Date: 2026-12-13 16:50:00.000000

"""

from collections.abc import Sequence

from alembic import op

revision: str = "0012"
down_revision: str | Sequence[str] | None = "0011"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Create GIN and composite B-tree indexes for multi-facet feed queries."""
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS ix_news_clusters_mentioned_districts_gin
        ON news_clusters USING GIN (mentioned_district_ids)
        """
    )
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS ix_news_clusters_languages_gin
        ON news_clusters USING GIN (cluster_languages)
        """
    )
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS ix_news_articles_outlet_cluster
        ON news_articles (outlet_id, cluster_id)
        WHERE is_wire_duplicate = false
        """
    )
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS ix_news_clusters_corr_event_id
        ON news_clusters (corroboration_index DESC, event_time DESC, id DESC)
        """
    )


def downgrade() -> None:
    """Drop advanced feed filter indexes."""
    op.execute("DROP INDEX IF EXISTS ix_news_clusters_corr_event_id")
    op.execute("DROP INDEX IF EXISTS ix_news_articles_outlet_cluster")
    op.execute("DROP INDEX IF EXISTS ix_news_clusters_languages_gin")
    op.execute("DROP INDEX IF EXISTS ix_news_clusters_mentioned_districts_gin")
