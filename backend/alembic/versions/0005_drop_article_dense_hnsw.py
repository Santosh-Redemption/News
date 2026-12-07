"""Drop unused HNSW index on news_articles.dense_embedding.

Revision ID: 0005
Revises: 0004
Create Date: 2026-12-08 02:15:00.000000

"""

from collections.abc import Sequence

from alembic import op

revision: str = "0005"
down_revision: str | Sequence[str] | None = "0004"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Drop unused dense_embedding HNSW index (clustering queries news_clusters centroids)."""
    op.execute("DROP INDEX IF EXISTS idx_news_articles_dense_hnsw")


def downgrade() -> None:
    """Recreate dense_embedding HNSW index on news_articles."""
    op.create_index(
        "idx_news_articles_dense_hnsw",
        "news_articles",
        ["dense_embedding"],
        postgresql_using="hnsw",
        postgresql_ops={"dense_embedding": "vector_cosine_ops"},
    )
