"""Upgrade outlets, clusters, revisions, and developing events to v2.6 Corroboration Index.

Revision ID: 0011
Revises: 0010
Create Date: 2026-12-13 15:20:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "0011"
down_revision: str | Sequence[str] | None = "0010"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_OUTLET_SCOPE_OLD = "scope IN ('national','local')"
_OUTLET_SCOPE_NEW = "scope IN ('international','national','local')"
_OUTLET_TIER_CHECK = "tier IN (1,2,3)"
_INTL_OUTLET_IDS = "('bbc-bangla','dw-bengali','bss-news','unb')"


def _upgrade_breakdown_sql(table_name: str) -> str:
    """Return SQL converting legacy tier*_count JSONB into v2.6 coverage_breakdown."""
    return f"""
    UPDATE {table_name}
    SET coverage_breakdown = jsonb_build_object(
        'international_count', 0,
        'national_count', COALESCE((coverage_breakdown->>'tier1_count')::int, 0)
                        + COALESCE((coverage_breakdown->>'tier2_count')::int, 0),
        'local_count', COALESCE((coverage_breakdown->>'tier3_count')::int, 0),
        'unique_original_count', COALESCE(
            (coverage_breakdown->>'unique_original_count')::int,
            COALESCE((coverage_breakdown->>'tier1_count')::int, 0)
            + COALESCE((coverage_breakdown->>'tier2_count')::int, 0)
            + COALESCE((coverage_breakdown->>'tier3_count')::int, 0)
        ),
        'syndicated_duplicate_count', COALESCE(
            (coverage_breakdown->>'syndicated_duplicate_count')::int, 0
        )
    )
    WHERE jsonb_exists(coverage_breakdown, 'tier1_count')
       OR jsonb_exists(coverage_breakdown, 'tier2_count')
       OR jsonb_exists(coverage_breakdown, 'tier3_count')
    """


def _downgrade_breakdown_sql(table_name: str) -> str:
    """Return SQL converting v2.6 coverage_breakdown JSONB back to tier*_count."""
    return f"""
    UPDATE {table_name}
    SET source_tier_breakdown = jsonb_build_object(
        'tier1_count', COALESCE((source_tier_breakdown->>'international_count')::int, 0),
        'tier2_count', COALESCE((source_tier_breakdown->>'national_count')::int, 0),
        'tier3_count', COALESCE((source_tier_breakdown->>'local_count')::int, 0),
        'unique_original_count', COALESCE(
            (source_tier_breakdown->>'unique_original_count')::int, 0
        ),
        'syndicated_duplicate_count', COALESCE(
            (source_tier_breakdown->>'syndicated_duplicate_count')::int, 0
        )
    )
    WHERE jsonb_exists(source_tier_breakdown, 'national_count')
       OR jsonb_exists(source_tier_breakdown, 'local_count')
       OR jsonb_exists(source_tier_breakdown, 'international_count')
    """


def upgrade() -> None:
    """Migrate outlets to 3-way factual scope and rename cluster/event trust columns."""
    op.drop_constraint("ck_outlets_scope", "outlets", type_="check")
    op.create_check_constraint("ck_outlets_scope", "outlets", _OUTLET_SCOPE_NEW)
    op.execute(f"UPDATE outlets SET scope = 'international' WHERE id IN {_INTL_OUTLET_IDS}")

    op.drop_constraint("ck_outlets_tier", "outlets", type_="check")
    op.drop_column("outlets", "tier")

    op.alter_column("news_clusters", "trust_score", new_column_name="corroboration_index")
    op.alter_column(
        "news_clusters", "source_tier_breakdown", new_column_name="coverage_breakdown"
    )

    op.alter_column(
        "cluster_revisions", "trust_score", new_column_name="corroboration_index"
    )
    op.alter_column(
        "cluster_revisions",
        "source_tier_breakdown",
        new_column_name="coverage_breakdown",
    )

    op.alter_column(
        "developing_events",
        "max_trust_score",
        new_column_name="max_corroboration_index",
    )
    op.alter_column(
        "developing_events",
        "source_tier_breakdown",
        new_column_name="coverage_breakdown",
    )

    op.execute(_upgrade_breakdown_sql("news_clusters"))
    op.execute(_upgrade_breakdown_sql("cluster_revisions"))
    op.execute(_upgrade_breakdown_sql("developing_events"))

    op.execute(
        """
        CREATE INDEX IF NOT EXISTS ix_news_clusters_local_only
        ON news_clusters (corroboration_index DESC, event_time DESC)
        WHERE COALESCE((coverage_breakdown->>'local_count')::int, 0) > 0
          AND COALESCE((coverage_breakdown->>'national_count')::int, 0) = 0
          AND COALESCE((coverage_breakdown->>'international_count')::int, 0) = 0
        """
    )


def downgrade() -> None:
    """Revert v2.6 corroboration columns and restore outlets.tier."""
    op.execute("DROP INDEX IF EXISTS ix_news_clusters_local_only")

    op.alter_column(
        "developing_events",
        "coverage_breakdown",
        new_column_name="source_tier_breakdown",
    )
    op.alter_column(
        "developing_events",
        "max_corroboration_index",
        new_column_name="max_trust_score",
    )

    op.alter_column(
        "cluster_revisions",
        "coverage_breakdown",
        new_column_name="source_tier_breakdown",
    )
    op.alter_column(
        "cluster_revisions", "corroboration_index", new_column_name="trust_score"
    )

    op.alter_column(
        "news_clusters", "coverage_breakdown", new_column_name="source_tier_breakdown"
    )
    op.alter_column(
        "news_clusters", "corroboration_index", new_column_name="trust_score"
    )

    op.execute(_downgrade_breakdown_sql("news_clusters"))
    op.execute(_downgrade_breakdown_sql("cluster_revisions"))
    op.execute(_downgrade_breakdown_sql("developing_events"))

    op.add_column(
        "outlets",
        sa.Column(
            "tier",
            sa.SmallInteger(),
            nullable=False,
            server_default="2",
        ),
    )
    op.create_check_constraint("ck_outlets_tier", "outlets", _OUTLET_TIER_CHECK)

    op.execute("UPDATE outlets SET scope = 'national' WHERE scope = 'international'")
    op.drop_constraint("ck_outlets_scope", "outlets", type_="check")
    op.create_check_constraint("ck_outlets_scope", "outlets", _OUTLET_SCOPE_OLD)
