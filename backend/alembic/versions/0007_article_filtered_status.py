"""Add 'filtered' to news_articles.pipeline_status check constraint.

Revision ID: 0007
Revises: 0006
Create Date: 2026-12-08 16:00:00.000000

"""

from collections.abc import Sequence

from alembic import op

revision: str = "0007"
down_revision: str | Sequence[str] | None = "0006"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_PIPELINE_STATUS_OLD = "pipeline_status IN ('ingested','embedded','completed','failed')"
_PIPELINE_STATUS_NEW = (
    "pipeline_status IN ('ingested','embedded','completed','failed','filtered')"
)


def upgrade() -> None:
    """Allow 'filtered' tombstone status on news_articles.pipeline_status."""
    op.drop_constraint("ck_news_articles_pipeline_status", "news_articles", type_="check")
    op.create_check_constraint(
        "ck_news_articles_pipeline_status",
        "news_articles",
        _PIPELINE_STATUS_NEW,
    )


def downgrade() -> None:
    """Remove 'filtered' rows/status and restore the 4-value check constraint."""
    op.execute(
        "DELETE FROM news_articles WHERE pipeline_status = 'filtered' AND cluster_id IS NULL"
    )
    op.execute(
        "UPDATE news_articles SET pipeline_status = 'failed' WHERE pipeline_status = 'filtered'"
    )
    op.drop_constraint("ck_news_articles_pipeline_status", "news_articles", type_="check")
    op.create_check_constraint(
        "ck_news_articles_pipeline_status",
        "news_articles",
        _PIPELINE_STATUS_OLD,
    )
