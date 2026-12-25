"""Add is_approved and approved_at approval gate columns to developing_events.

Revision ID: 0016
Revises: 0015
Create Date: 2026-12-25 07:10:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "0016"
down_revision: str | Sequence[str] | None = "0015"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add approval gate columns and public spotlight index; default existing rows to unapproved."""
    op.add_column(
        "developing_events",
        sa.Column(
            "is_approved",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
    )
    op.add_column(
        "developing_events",
        sa.Column(
            "approved_at",
            sa.DateTime(timezone=True),
            nullable=True,
        ),
    )
    op.create_index(
        "ix_developing_events_public_spotlight",
        "developing_events",
        [
            "is_approved",
            "is_force_retired",
            "status",
            sa.text("is_pinned_spotlight DESC"),
            sa.text("spotlight_score DESC"),
            sa.text("last_development_at DESC"),
        ],
    )
    op.execute(
        "UPDATE developing_events "
        "SET is_pinned_spotlight = FALSE, pinned_at = NULL "
        "WHERE is_pinned_spotlight = TRUE"
    )
    op.execute(
        "UPDATE alerts "
        "SET is_active = FALSE, expires_at = NOW(), updated_at = NOW() "
        "WHERE source_id = 'news-incident-alerts' "
        "AND is_active = TRUE "
        "AND external_id LIKE 'event:%'"
    )


def downgrade() -> None:
    """Remove public spotlight index and approval gate columns."""
    op.drop_index(
        "ix_developing_events_public_spotlight",
        table_name="developing_events",
    )
    op.drop_column("developing_events", "approved_at")
    op.drop_column("developing_events", "is_approved")
