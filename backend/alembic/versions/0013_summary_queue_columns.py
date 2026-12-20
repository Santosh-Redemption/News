"""Add durable summary_status work queue columns and partial index to news_clusters.

Revision ID: 0013
Revises: 0012
Create Date: 2026-12-20 10:22:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "0013"
down_revision: str | Sequence[str] | None = "0012"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_SUMMARY_STATUS_CHECK = (
    "summary_status IN ('pending_llm','in_progress','llm_ready','extractive_only','failed')"
)


def upgrade() -> None:
    """Add durable LLM summarization queue columns, CHECK constraint, and partial index."""
    op.add_column(
        "news_clusters",
        sa.Column(
            "summary_status",
            sa.String(length=20),
            nullable=False,
            server_default="extractive_only",
        ),
    )
    op.add_column(
        "news_clusters",
        sa.Column(
            "summary_attempts",
            sa.Integer(),
            nullable=False,
            server_default="0",
        ),
    )
    op.add_column(
        "news_clusters",
        sa.Column(
            "summary_last_error_at",
            sa.DateTime(timezone=True),
            nullable=True,
        ),
    )
    op.add_column(
        "news_clusters",
        sa.Column(
            "last_revised_max_update_count",
            sa.Integer(),
            nullable=False,
            server_default="0",
        ),
    )
    op.create_check_constraint(
        "ck_news_clusters_summary_status",
        "news_clusters",
        _SUMMARY_STATUS_CHECK,
    )
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS ix_news_clusters_summary_pending
        ON news_clusters (updated_at, id)
        WHERE summary_status IN ('pending_llm', 'in_progress')
        """
    )


def downgrade() -> None:
    """Drop summary queue partial index, CHECK constraint, and columns."""
    op.execute("DROP INDEX IF EXISTS ix_news_clusters_summary_pending")
    op.drop_constraint("ck_news_clusters_summary_status", "news_clusters", type_="check")
    op.drop_column("news_clusters", "last_revised_max_update_count")
    op.drop_column("news_clusters", "summary_last_error_at")
    op.drop_column("news_clusters", "summary_attempts")
    op.drop_column("news_clusters", "summary_status")
