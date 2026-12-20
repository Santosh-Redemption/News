"""Add seen_urls tombstones, feed_frontier URL queue, and article classification columns.

Revision ID: 0014
Revises: 0013
Create Date: 2026-12-20 11:15:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "0014"
down_revision: str | Sequence[str] | None = "0013"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_FEED_FRONTIER_STATUS_CHECK = "status IN ('queued','fetched','failed')"


def upgrade() -> None:
    """Create seen_urls and feed_frontier tables and add article classification columns."""
    op.create_table(
        "seen_urls",
        sa.Column("url_hash", sa.LargeBinary(), primary_key=True),
        sa.Column(
            "outlet_id",
            sa.String(length=64),
            sa.ForeignKey("outlets.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column(
            "seen_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
    )
    op.create_index("ix_seen_urls_seen_at", "seen_urls", ["seen_at"])

    op.create_table(
        "feed_frontier",
        sa.Column("url_hash", sa.LargeBinary(), primary_key=True),
        sa.Column(
            "outlet_id",
            sa.String(length=64),
            sa.ForeignKey("outlets.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("url", sa.Text(), nullable=False),
        sa.Column("title", sa.Text(), nullable=True),
        sa.Column("published_hint", sa.DateTime(timezone=True), nullable=True),
        sa.Column("lastmod_hint", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "rss_categories",
            postgresql.ARRAY(sa.Text()),
            nullable=False,
            server_default="{}",
        ),
        sa.Column(
            "status",
            sa.String(length=16),
            nullable=False,
            server_default="queued",
        ),
        sa.Column(
            "attempts",
            sa.Integer(),
            nullable=False,
            server_default="0",
        ),
        sa.Column(
            "discovered_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.Column(
            "next_retry_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.CheckConstraint(
            _FEED_FRONTIER_STATUS_CHECK,
            name="ck_feed_frontier_status",
        ),
    )
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS ix_feed_frontier_queued
        ON feed_frontier (outlet_id, next_retry_at, discovered_at)
        WHERE status = 'queued'
        """
    )

    op.add_column(
        "news_articles",
        sa.Column("article_category", sa.String(length=32), nullable=True),
    )
    op.add_column(
        "news_articles",
        sa.Column("article_subcategory", sa.String(length=32), nullable=True),
    )
    op.add_column(
        "news_articles",
        sa.Column("article_cls_confidence", sa.Float(), nullable=True),
    )


def downgrade() -> None:
    """Drop article classification columns, feed_frontier, and seen_urls."""
    op.drop_column("news_articles", "article_cls_confidence")
    op.drop_column("news_articles", "article_subcategory")
    op.drop_column("news_articles", "article_category")

    op.execute("DROP INDEX IF EXISTS ix_feed_frontier_queued")
    op.drop_table("feed_frontier")

    op.drop_index("ix_seen_urls_seen_at", table_name="seen_urls")
    op.drop_table("seen_urls")
