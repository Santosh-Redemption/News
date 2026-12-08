"""Add outlet scope/location columns, alert_sources, alerts, and outbox alert event types.

Revision ID: 0006
Revises: 0005
Create Date: 2026-12-08 06:20:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from geoalchemy2 import Geometry
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "0006"
down_revision: str | Sequence[str] | None = "0005"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_OUTLET_SCOPE_CHECK = "scope IN ('national','local')"
_ADAPTER_TYPE_CHECK = "adapter_type IN ('cap_xml','json_api','rss_alert','html_bulletin')"
_ALERT_CATEGORY_CHECK = (
    "alert_category IN ('weather_cyclone','flood','earthquake','agriculture',"
    "'health','cyber','power','transport','fact_check','multi_hazard')"
)
_ALERT_PRIORITY_TIER_CHECK = "priority_tier IN (1,2,3)"
_ALERT_DEFAULT_SEVERITY_CHECK = "default_severity IN ('extreme','severe','moderate','minor')"
_ALERT_SEVERITY_CHECK = "severity IN ('extreme','severe','moderate','minor')"
_ALERT_LANGUAGE_CHECK = "language IN ('bn','en')"
_ALERT_URGENCY_CHECK = "urgency IN ('immediate','expected','future','past','unknown')"
_ALERT_CERTAINTY_CHECK = "certainty IN ('observed','likely','possible','unlikely','unknown')"
_ALERT_PRECISION_CHECK = "location_precision IN ('Exact','District-wide','National')"
_OUTBOX_EVENT_TYPE_OLD = (
    "event_type IN ('cluster_upserted','national_cluster_upserted','cluster_removed')"
)
_OUTBOX_EVENT_TYPE_NEW = (
    "event_type IN ('cluster_upserted','national_cluster_upserted',"
    "'cluster_removed','alert_upserted','alert_expired')"
)


def upgrade() -> None:
    """Add outlet scope columns, create alert_sources & alerts, widen outbox check."""
    op.add_column(
        "outlets",
        sa.Column("scope", sa.String(length=16), nullable=False, server_default="national"),
    )
    op.add_column(
        "outlets",
        sa.Column(
            "district_id",
            sa.String(length=6),
            sa.ForeignKey("districts.id"),
            nullable=True,
        ),
    )
    op.add_column(
        "outlets",
        sa.Column(
            "division_id",
            sa.String(length=4),
            sa.ForeignKey("divisions.id"),
            nullable=True,
        ),
    )
    op.create_check_constraint("ck_outlets_scope", "outlets", _OUTLET_SCOPE_CHECK)
    op.create_index("idx_outlets_scope_active", "outlets", ["scope", "is_active"])
    op.create_index("idx_outlets_district_id", "outlets", ["district_id"])

    op.create_table(
        "alert_sources",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("name_en", sa.Text(), nullable=False),
        sa.Column("name_bn", sa.Text(), nullable=False),
        sa.Column("agency_en", sa.Text(), nullable=False),
        sa.Column("agency_bn", sa.Text(), nullable=False),
        sa.Column("domain", sa.Text(), nullable=False),
        sa.Column("source_url", sa.Text(), nullable=False),
        sa.Column("adapter_type", sa.String(length=24), nullable=False),
        sa.Column("alert_category", sa.String(length=32), nullable=False),
        sa.Column("priority_tier", sa.SmallInteger(), nullable=False),
        sa.Column("default_severity", sa.String(length=16), nullable=False),
        sa.Column("language", sa.String(length=2), nullable=False),
        sa.Column("poll_interval_minutes", sa.Integer(), nullable=False, server_default="15"),
        sa.Column("rate_limit_rpm", sa.Integer(), nullable=False, server_default="10"),
        sa.Column(
            "adapter_config",
            postgresql.JSONB(),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column("last_polled_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_etag", sa.Text(), nullable=True),
        sa.Column("last_modified", sa.Text(), nullable=True),
        sa.Column("consecutive_failures", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.CheckConstraint(_ADAPTER_TYPE_CHECK, name="ck_alert_sources_adapter_type"),
        sa.CheckConstraint(_ALERT_CATEGORY_CHECK, name="ck_alert_sources_alert_category"),
        sa.CheckConstraint(_ALERT_PRIORITY_TIER_CHECK, name="ck_alert_sources_priority_tier"),
        sa.CheckConstraint(
            _ALERT_DEFAULT_SEVERITY_CHECK, name="ck_alert_sources_default_severity"
        ),
        sa.CheckConstraint(_ALERT_LANGUAGE_CHECK, name="ck_alert_sources_language"),
    )

    op.create_table(
        "alerts",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column(
            "source_id",
            sa.String(length=64),
            sa.ForeignKey("alert_sources.id"),
            nullable=False,
        ),
        sa.Column("external_id", sa.Text(), nullable=False),
        sa.Column("alert_category", sa.String(length=32), nullable=False),
        sa.Column("severity", sa.String(length=16), nullable=False),
        sa.Column("urgency", sa.String(length=16), nullable=False),
        sa.Column("certainty", sa.String(length=16), nullable=False),
        sa.Column(
            "is_high_priority", sa.Boolean(), nullable=False, server_default=sa.text("false")
        ),
        sa.Column("headline_en", sa.Text(), nullable=False),
        sa.Column("headline_bn", sa.Text(), nullable=False),
        sa.Column("summary_en", sa.Text(), nullable=False),
        sa.Column("summary_bn", sa.Text(), nullable=False),
        sa.Column("instruction_en", sa.Text(), nullable=True),
        sa.Column("instruction_bn", sa.Text(), nullable=True),
        sa.Column("source_url", sa.Text(), nullable=True),
        sa.Column(
            "affected_district_ids",
            postgresql.ARRAY(sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::text[]"),
        ),
        sa.Column(
            "primary_district_id",
            sa.String(length=6),
            sa.ForeignKey("districts.id"),
            nullable=True,
        ),
        sa.Column("location_precision", sa.String(length=20), nullable=False),
        sa.Column(
            "geom",
            Geometry("POINT", srid=4326, spatial_index=False),
            nullable=True,
        ),
        sa.Column("issued_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column(
            "raw_payload",
            postgresql.JSONB(),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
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
        sa.UniqueConstraint("source_id", "external_id", name="uq_alerts_source_external"),
        sa.CheckConstraint(_ALERT_CATEGORY_CHECK, name="ck_alerts_alert_category"),
        sa.CheckConstraint(_ALERT_SEVERITY_CHECK, name="ck_alerts_severity"),
        sa.CheckConstraint(_ALERT_URGENCY_CHECK, name="ck_alerts_urgency"),
        sa.CheckConstraint(_ALERT_CERTAINTY_CHECK, name="ck_alerts_certainty"),
        sa.CheckConstraint(_ALERT_PRECISION_CHECK, name="ck_alerts_location_precision"),
    )
    op.create_index("idx_alerts_geom", "alerts", ["geom"], postgresql_using="gist")
    op.create_index(
        "idx_alerts_active_priority_issued",
        "alerts",
        ["is_active", "is_high_priority", "severity", sa.text("issued_at DESC")],
    )
    op.create_index(
        "idx_alerts_affected_districts",
        "alerts",
        ["affected_district_ids"],
        postgresql_using="gin",
    )

    op.drop_constraint("ck_realtime_outbox_event_type", "realtime_outbox", type_="check")
    op.create_check_constraint(
        "ck_realtime_outbox_event_type", "realtime_outbox", _OUTBOX_EVENT_TYPE_NEW
    )


def downgrade() -> None:
    """Revert outbox check, drop alerts & alert_sources, and remove outlet scope columns."""
    op.drop_constraint("ck_realtime_outbox_event_type", "realtime_outbox", type_="check")
    op.create_check_constraint(
        "ck_realtime_outbox_event_type", "realtime_outbox", _OUTBOX_EVENT_TYPE_OLD
    )

    op.drop_index("idx_alerts_affected_districts", table_name="alerts")
    op.drop_index("idx_alerts_active_priority_issued", table_name="alerts")
    op.drop_index("idx_alerts_geom", table_name="alerts")
    op.drop_table("alerts")

    op.drop_table("alert_sources")

    op.drop_index("idx_outlets_district_id", table_name="outlets")
    op.drop_index("idx_outlets_scope_active", table_name="outlets")
    op.drop_constraint("ck_outlets_scope", "outlets", type_="check")
    op.drop_column("outlets", "division_id")
    op.drop_column("outlets", "district_id")
    op.drop_column("outlets", "scope")
