"""Add developing_events table, news_clusters event columns, and outbox event types.

Revision ID: 0010
Revises: 0009
Create Date: 2026-12-13 02:20:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from pgvector.sqlalchemy import Vector
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "0010"
down_revision: str | Sequence[str] | None = "0009"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_STATUS_CHECK = "status IN ('developing','monitoring','resolved','archived')"
_TIER_CHECK = "sensitivity_tier IN ('crisis','trending')"
_OUTBOX_EVENT_TYPE_OLD = (
    "event_type IN ('cluster_upserted','national_cluster_upserted',"
    "'cluster_removed','alert_upserted','alert_expired')"
)
_OUTBOX_EVENT_TYPE_NEW = (
    "event_type IN ('cluster_upserted','national_cluster_upserted',"
    "'cluster_removed','alert_upserted','alert_expired',"
    "'developing_event_upserted','developing_event_retired')"
)


def upgrade() -> None:
    """Create developing_events, alter news_clusters, and widen outbox event types."""
    op.create_table(
        "developing_events",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column(
            "status",
            sa.String(length=16),
            nullable=False,
            server_default="developing",
        ),
        sa.Column("sensitivity_tier", sa.String(length=16), nullable=False),
        sa.Column("primary_category", sa.String(length=32), nullable=False),
        sa.Column("alert_category", sa.String(length=32), nullable=True),
        sa.Column("title_en", sa.Text(), nullable=False),
        sa.Column("title_bn", sa.Text(), nullable=False),
        sa.Column("situation_summary_en", sa.Text(), nullable=False),
        sa.Column("situation_summary_bn", sa.Text(), nullable=False),
        sa.Column(
            "fact_attributions",
            postgresql.JSONB(),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
        ),
        sa.Column(
            "primary_district_id",
            sa.String(length=6),
            sa.ForeignKey("districts.id"),
            nullable=True,
        ),
        sa.Column(
            "affected_district_ids",
            postgresql.ARRAY(sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::text[]"),
        ),
        sa.Column("root_cluster_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("latest_cluster_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("cluster_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("distinct_bst_days", sa.Integer(), nullable=False, server_default="0"),
        sa.Column(
            "unique_original_sources_count",
            sa.Integer(),
            nullable=False,
            server_default="0",
        ),
        sa.Column(
            "source_tier_breakdown",
            postgresql.JSONB(),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column(
            "max_trust_score",
            sa.Numeric(5, 2),
            nullable=False,
            server_default="0",
        ),
        sa.Column(
            "spotlight_score",
            sa.Numeric(8, 2),
            nullable=False,
            server_default="0",
        ),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("last_development_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("centroid_embedding", Vector(1024), nullable=True),
        sa.Column(
            "entity_anchors",
            postgresql.ARRAY(sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::text[]"),
        ),
        sa.Column(
            "is_pinned_spotlight",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
        sa.Column("pinned_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "is_force_retired",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
        sa.Column(
            "is_manual_title",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
        sa.Column(
            "is_manual_summary",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
        sa.Column(
            "current_revision_no",
            sa.Integer(),
            nullable=False,
            server_default="1",
        ),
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
        sa.CheckConstraint(_STATUS_CHECK, name="ck_developing_events_status"),
        sa.CheckConstraint(_TIER_CHECK, name="ck_developing_events_sensitivity_tier"),
    )
    op.create_index(
        "ix_developing_events_status_spotlight",
        "developing_events",
        [
            "status",
            sa.text("is_pinned_spotlight DESC"),
            sa.text("spotlight_score DESC"),
            sa.text("last_development_at DESC"),
        ],
    )
    op.create_index(
        "ix_developing_events_last_dev",
        "developing_events",
        [sa.text("last_development_at DESC")],
    )

    op.add_column(
        "news_clusters",
        sa.Column(
            "developing_event_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("developing_events.id", ondelete="SET NULL"),
            nullable=True,
        ),
    )
    op.add_column(
        "news_clusters",
        sa.Column(
            "event_membership_locked",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
    )
    op.create_index(
        "ix_news_clusters_developing_event_id",
        "news_clusters",
        ["developing_event_id"],
    )

    op.create_foreign_key(
        "fk_developing_events_root_cluster_id",
        "developing_events",
        "news_clusters",
        ["root_cluster_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.create_foreign_key(
        "fk_developing_events_latest_cluster_id",
        "developing_events",
        "news_clusters",
        ["latest_cluster_id"],
        ["id"],
        ondelete="SET NULL",
    )

    op.drop_constraint(
        "ck_realtime_outbox_event_type", "realtime_outbox", type_="check"
    )
    op.create_check_constraint(
        "ck_realtime_outbox_event_type", "realtime_outbox", _OUTBOX_EVENT_TYPE_NEW
    )


def downgrade() -> None:
    """Revert outbox check, cluster columns, and developing_events table."""
    op.drop_constraint(
        "ck_realtime_outbox_event_type", "realtime_outbox", type_="check"
    )
    op.create_check_constraint(
        "ck_realtime_outbox_event_type", "realtime_outbox", _OUTBOX_EVENT_TYPE_OLD
    )

    op.drop_constraint(
        "fk_developing_events_latest_cluster_id", "developing_events", type_="foreignkey"
    )
    op.drop_constraint(
        "fk_developing_events_root_cluster_id", "developing_events", type_="foreignkey"
    )

    op.drop_index("ix_news_clusters_developing_event_id", table_name="news_clusters")
    op.drop_column("news_clusters", "event_membership_locked")
    op.drop_column("news_clusters", "developing_event_id")

    op.drop_index("ix_developing_events_last_dev", table_name="developing_events")
    op.drop_index(
        "ix_developing_events_status_spotlight", table_name="developing_events"
    )
    op.drop_table("developing_events")
