"""Add Pacific-Time per-model daily LLM quota usage ledger.

Revision ID: 0009
Revises: 0008
Create Date: 2026-12-09 14:30:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "0009"
down_revision: str | Sequence[str] | None = "0008"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Create llm_model_daily_usage table scoped by PT date, profile, key, and model."""
    op.create_table(
        "llm_model_daily_usage",
        sa.Column("usage_date_pt", sa.Date(), primary_key=True, nullable=False),
        sa.Column("profile", sa.Text(), primary_key=True, nullable=False),
        sa.Column("key_fingerprint", sa.Text(), primary_key=True, nullable=False),
        sa.Column("model", sa.Text(), primary_key=True, nullable=False),
        sa.Column("calls", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("prompt_tokens", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column(
            "completion_tokens", sa.BigInteger(), nullable=False, server_default="0"
        ),
        sa.Column("exhausted_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
    )


def downgrade() -> None:
    """Drop llm_model_daily_usage table."""
    op.drop_table("llm_model_daily_usage")
