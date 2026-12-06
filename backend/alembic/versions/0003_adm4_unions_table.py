"""Add ADM4 unions table for Bangladesh union-level geocoding.

Revision ID: 0003
Revises: 0002
Create Date: 2026-12-06 12:45:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from geoalchemy2 import Geometry

from alembic import op

revision: str = "0003"
down_revision: str | Sequence[str] | None = "0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Create ADM4 unions table and spatial/FK indexes."""
    op.create_table(
        "unions",
        sa.Column("id", sa.String(length=16), primary_key=True),
        sa.Column(
            "upazila_id",
            sa.String(length=10),
            sa.ForeignKey("upazilas.id"),
            nullable=False,
        ),
        sa.Column(
            "district_id",
            sa.String(length=6),
            sa.ForeignKey("districts.id"),
            nullable=False,
        ),
        sa.Column(
            "division_id",
            sa.String(length=4),
            sa.ForeignKey("divisions.id"),
            nullable=False,
        ),
        sa.Column("name_en", sa.Text(), nullable=False),
        sa.Column("name_bn", sa.Text(), nullable=False),
        sa.Column("name_bn_norm", sa.Text(), nullable=False),
        sa.Column(
            "centroid",
            Geometry("POINT", srid=4326, spatial_index=False),
            nullable=False,
        ),
    )
    op.create_index(
        "idx_unions_centroid",
        "unions",
        ["centroid"],
        postgresql_using="gist",
    )
    op.create_index("idx_unions_upazila_id", "unions", ["upazila_id"])
    op.create_index("idx_unions_district_id", "unions", ["district_id"])


def downgrade() -> None:
    """Drop ADM4 unions table and its indexes."""
    op.drop_index("idx_unions_district_id", table_name="unions")
    op.drop_index("idx_unions_upazila_id", table_name="unions")
    op.drop_index("idx_unions_centroid", table_name="unions")
    op.drop_table("unions")
