"""Add singleton developing_event_policy table for manual/autopilot/open publishing modes.

Revision ID: 0017
Revises: 0016
Create Date: 2026-12-25 08:00:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "0017"
down_revision: str | Sequence[str] | None = "0016"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Create singleton developing_event_policy table seeded to manual mode."""
    op.create_table(
        "developing_event_policy",
        sa.Column(
            "id",
            sa.SmallInteger(),
            primary_key=True,
            server_default=sa.text("1"),
        ),
        sa.Column(
            "mode",
            sa.String(length=16),
            nullable=False,
            server_default="manual",
        ),
        sa.Column(
            "allow_crisis",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("true"),
        ),
        sa.Column(
            "allow_trending",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
        sa.Column(
            "min_corroboration",
            sa.Numeric(5, 2),
            nullable=False,
            server_default=sa.text("75.00"),
        ),
        sa.Column(
            "min_sources",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("4"),
        ),
        sa.Column(
            "max_auto_live",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("5"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint("id = 1", name="ck_developing_event_policy_singleton"),
        sa.CheckConstraint(
            "mode IN ('manual','autopilot','open')",
            name="ck_developing_event_policy_mode",
        ),
        sa.CheckConstraint(
            "min_corroboration >= 0 AND min_corroboration <= 100",
            name="ck_developing_event_policy_min_corroboration",
        ),
        sa.CheckConstraint(
            "min_sources >= 1 AND min_sources <= 50",
            name="ck_developing_event_policy_min_sources",
        ),
        sa.CheckConstraint(
            "max_auto_live >= 1 AND max_auto_live <= 50",
            name="ck_developing_event_policy_max_auto_live",
        ),
    )
    op.execute(
        "INSERT INTO developing_event_policy (id) VALUES (1) ON CONFLICT (id) DO NOTHING"
    )


def downgrade() -> None:
    """Drop developing_event_policy table."""
    op.drop_table("developing_event_policy")
