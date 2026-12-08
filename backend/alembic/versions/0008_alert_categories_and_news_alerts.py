"""Add unrest/law_enforcement alert categories and news_derived adapter type.

Revision ID: 0008
Revises: 0007
Create Date: 2026-12-08 18:30:00.000000

"""

from collections.abc import Sequence

from alembic import op

revision: str = "0008"
down_revision: str | Sequence[str] | None = "0007"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_ALERT_CATEGORY_OLD = (
    "alert_category IN ('weather_cyclone','flood','earthquake','agriculture',"
    "'health','cyber','power','transport','fact_check','multi_hazard')"
)
_ALERT_CATEGORY_NEW = (
    "alert_category IN ('weather_cyclone','flood','earthquake','agriculture',"
    "'health','cyber','power','transport','fact_check','unrest','law_enforcement','multi_hazard')"
)
_ADAPTER_TYPE_OLD = "adapter_type IN ('cap_xml','json_api','rss_alert','html_bulletin')"
_ADAPTER_TYPE_NEW = (
    "adapter_type IN ('cap_xml','json_api','rss_alert','html_bulletin','news_derived')"
)


def upgrade() -> None:
    """Widen alert category and adapter_type check constraints for v2.3 incident alerts."""
    op.drop_constraint("ck_alert_sources_alert_category", "alert_sources", type_="check")
    op.create_check_constraint(
        "ck_alert_sources_alert_category", "alert_sources", _ALERT_CATEGORY_NEW
    )

    op.drop_constraint("ck_alerts_alert_category", "alerts", type_="check")
    op.create_check_constraint(
        "ck_alerts_alert_category", "alerts", _ALERT_CATEGORY_NEW
    )

    op.drop_constraint("ck_alert_sources_adapter_type", "alert_sources", type_="check")
    op.create_check_constraint(
        "ck_alert_sources_adapter_type", "alert_sources", _ADAPTER_TYPE_NEW
    )


def downgrade() -> None:
    """Restore v2.2 alert category and adapter_type check constraints."""
    op.drop_constraint("ck_alert_sources_adapter_type", "alert_sources", type_="check")
    op.create_check_constraint(
        "ck_alert_sources_adapter_type", "alert_sources", _ADAPTER_TYPE_OLD
    )

    op.drop_constraint("ck_alerts_alert_category", "alerts", type_="check")
    op.create_check_constraint(
        "ck_alerts_alert_category", "alerts", _ALERT_CATEGORY_OLD
    )

    op.drop_constraint("ck_alert_sources_alert_category", "alert_sources", type_="check")
    op.create_check_constraint(
        "ck_alert_sources_alert_category", "alert_sources", _ALERT_CATEGORY_OLD
    )
