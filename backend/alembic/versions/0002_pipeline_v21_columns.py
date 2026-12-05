"""Pipeline v2.1 columns: content_type, subcategory, locality, evidence, body_quality.

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-05 16:45:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "0002"
down_revision: str | Sequence[str] | None = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_CONTENT_TYPE_CHECK = "content_type IN ('news','opinion','editorial','feature','analysis')"
_BODY_QUALITY_CHECK = "body_quality IN ('full','snippet')"


def upgrade() -> None:
    """Add v2.1 pipeline columns and check constraints to news_clusters and news_articles."""
    # news_clusters additions
    op.add_column("news_clusters", sa.Column("subcategory", sa.String(length=32), nullable=True))
    op.add_column(
        "news_clusters",
        sa.Column(
            "content_type",
            sa.String(length=20),
            nullable=False,
            server_default="news",
        ),
    )
    op.add_column("news_clusters", sa.Column("locality_name_en", sa.Text(), nullable=True))
    op.add_column("news_clusters", sa.Column("locality_name_bn", sa.Text(), nullable=True))
    op.add_column("news_clusters", sa.Column("event_time_evidence", sa.Text(), nullable=True))
    op.add_column(
        "news_clusters",
        sa.Column("last_article_time", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_check_constraint(
        "ck_news_clusters_content_type",
        "news_clusters",
        _CONTENT_TYPE_CHECK,
    )
    op.create_index(
        "idx_news_clusters_content_type",
        "news_clusters",
        ["content_type"],
    )

    # news_articles additions
    op.add_column(
        "news_articles",
        sa.Column(
            "body_quality",
            sa.String(length=16),
            nullable=False,
            server_default="full",
        ),
    )
    op.add_column(
        "news_articles",
        sa.Column(
            "rss_categories",
            postgresql.ARRAY(sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::text[]"),
        ),
    )
    op.add_column(
        "news_articles",
        sa.Column(
            "content_type",
            sa.String(length=20),
            nullable=False,
            server_default="news",
        ),
    )
    op.add_column("news_articles", sa.Column("subcategory", sa.String(length=32), nullable=True))
    op.add_column(
        "news_articles",
        sa.Column("extracted_event_time_evidence", sa.Text(), nullable=True),
    )
    op.add_column(
        "news_articles",
        sa.Column("extracted_locality_en", sa.Text(), nullable=True),
    )
    op.add_column(
        "news_articles",
        sa.Column("extracted_locality_bn", sa.Text(), nullable=True),
    )
    op.create_check_constraint(
        "ck_news_articles_body_quality",
        "news_articles",
        _BODY_QUALITY_CHECK,
    )
    op.create_check_constraint(
        "ck_news_articles_content_type",
        "news_articles",
        _CONTENT_TYPE_CHECK,
    )


def downgrade() -> None:
    """Remove v2.1 pipeline columns and check constraints."""
    op.drop_constraint("ck_news_articles_content_type", "news_articles", type_="check")
    op.drop_constraint("ck_news_articles_body_quality", "news_articles", type_="check")
    op.drop_column("news_articles", "extracted_locality_bn")
    op.drop_column("news_articles", "extracted_locality_en")
    op.drop_column("news_articles", "extracted_event_time_evidence")
    op.drop_column("news_articles", "subcategory")
    op.drop_column("news_articles", "content_type")
    op.drop_column("news_articles", "rss_categories")
    op.drop_column("news_articles", "body_quality")

    op.drop_index("idx_news_clusters_content_type", table_name="news_clusters")
    op.drop_constraint("ck_news_clusters_content_type", "news_clusters", type_="check")
    op.drop_column("news_clusters", "last_article_time")
    op.drop_column("news_clusters", "event_time_evidence")
    op.drop_column("news_clusters", "locality_name_bn")
    op.drop_column("news_clusters", "locality_name_en")
    op.drop_column("news_clusters", "content_type")
    op.drop_column("news_clusters", "subcategory")
