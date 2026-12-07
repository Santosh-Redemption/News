"""Core database repository helpers for geo lookups, outlets, clusters, and ledger."""

from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import func, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import (
    ClusterMerge,
    ClusterRevision,
    District,
    Division,
    GazetteerLandmark,
    LlmUsageLedger,
    NewsArticle,
    NewsCluster,
    Outlet,
    RealtimeOutbox,
    UnionArea,
    Upazila,
)


async def list_divisions(session: AsyncSession) -> list[Division]:
    """Return all divisions ordered by id."""
    result = await session.execute(select(Division).order_by(Division.id))
    return list(result.scalars().all())


async def list_districts(session: AsyncSession) -> list[District]:
    """Return all districts ordered by id."""
    result = await session.execute(select(District).order_by(District.id))
    return list(result.scalars().all())


async def list_upazilas(session: AsyncSession) -> list[Upazila]:
    """Return all upazilas ordered by id."""
    result = await session.execute(select(Upazila).order_by(Upazila.id))
    return list(result.scalars().all())


async def list_unions(session: AsyncSession) -> list[UnionArea]:
    """Return all ADM4 unions ordered by id."""
    result = await session.execute(select(UnionArea).order_by(UnionArea.id))
    return list(result.scalars().all())


async def list_landmarks(session: AsyncSession) -> list[GazetteerLandmark]:
    """Return all gazetteer landmarks ordered by name_en."""
    result = await session.execute(
        select(GazetteerLandmark).order_by(GazetteerLandmark.name_en)
    )
    return list(result.scalars().all())


async def list_active_outlets(session: AsyncSession) -> list[Outlet]:
    """Return all active news outlets ordered by tier and id."""
    result = await session.execute(
        select(Outlet).where(Outlet.is_active.is_(True)).order_by(Outlet.tier, Outlet.id)
    )
    return list(result.scalars().all())


async def get_cluster_by_id(
    session: AsyncSession, cluster_id: UUID
) -> NewsCluster | None:
    """Fetch a single news cluster by UUID."""
    result = await session.execute(
        select(NewsCluster).where(NewsCluster.id == cluster_id)
    )
    return result.scalar_one_or_none()


async def list_cluster_articles(
    session: AsyncSession, cluster_id: UUID, *, include_wire_duplicates: bool = True
) -> list[tuple[NewsArticle, Outlet]]:
    """Fetch articles belonging to a cluster joined with outlet metadata."""
    stmt = (
        select(NewsArticle, Outlet)
        .join(Outlet, NewsArticle.outlet_id == Outlet.id)
        .where(NewsArticle.cluster_id == cluster_id)
    )
    if not include_wire_duplicates:
        stmt = stmt.where(NewsArticle.is_wire_duplicate.is_(False))
    stmt = stmt.order_by(Outlet.tier.asc(), NewsArticle.published_time.asc())
    result = await session.execute(stmt)
    return list(result.all())


async def list_cluster_revisions(
    session: AsyncSession, cluster_id: UUID
) -> list[ClusterRevision]:
    """Fetch append-only revisions for a cluster ordered chronologically."""
    result = await session.execute(
        select(ClusterRevision)
        .where(ClusterRevision.cluster_id == cluster_id)
        .order_by(ClusterRevision.revision_no.asc())
    )
    return list(result.scalars().all())


async def insert_outbox_event(
    session: AsyncSession,
    *,
    event_type: str,
    district_id: str | None,
    affected_dates: list[str],
    payload: dict[str, Any],
) -> RealtimeOutbox:
    """Insert an event into realtime_outbox (trigger notifies pg_notify)."""
    row = RealtimeOutbox(
        event_type=event_type,
        district_id=district_id,
        affected_dates=affected_dates,
        payload=payload,
    )
    session.add(row)
    await session.flush()
    return row


async def get_today_llm_spend_usd(session: AsyncSession) -> float:
    """Return today's LLM spend in Asia/Dhaka date."""
    dhaka_date_expr = func.date(func.timezone("Asia/Dhaka", func.now()))
    result = await session.execute(
        select(LlmUsageLedger.cost_usd).where(
            LlmUsageLedger.usage_date == dhaka_date_expr
        )
    )
    val = result.scalar_one_or_none()
    return float(val) if val is not None else 0.0


async def record_llm_usage(
    session: AsyncSession,
    *,
    prompt_tokens: int,
    completion_tokens: int,
    cost_usd: float,
) -> None:
    """Upsert today's Asia/Dhaka LLM usage counters atomically."""
    await session.execute(
        text(
            """
            INSERT INTO llm_usage_ledger (
                usage_date, calls, prompt_tokens, completion_tokens, cost_usd
            )
            VALUES (
                (now() AT TIME ZONE 'Asia/Dhaka')::date,
                1,
                :prompt_tokens,
                :completion_tokens,
                :cost_usd
            )
            ON CONFLICT (usage_date) DO UPDATE SET
                calls = llm_usage_ledger.calls + 1,
                prompt_tokens = llm_usage_ledger.prompt_tokens + EXCLUDED.prompt_tokens,
                completion_tokens = llm_usage_ledger.completion_tokens + EXCLUDED.completion_tokens,
                cost_usd = llm_usage_ledger.cost_usd + EXCLUDED.cost_usd
            """
        ),
        {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "cost_usd": cost_usd,
        },
    )


async def get_table_counts(session: AsyncSession) -> dict[str, int]:
    """Return row counts for core seeded tables."""
    tables = (
        "divisions",
        "districts",
        "upazilas",
        "unions",
        "gazetteer_landmarks",
        "outlets",
        "news_articles",
        "news_clusters",
        "cluster_revisions",
    )
    counts: dict[str, int] = {}
    for table in tables:
        res = await session.execute(text(f"SELECT COUNT(*) FROM {table}"))
        counts[table] = int(res.scalar_one())
    return counts


async def get_cluster_coordinates(
    session: AsyncSession, cluster_id: UUID
) -> tuple[float, float] | None:
    """Return (longitude, latitude) for a localized cluster."""
    res = await session.execute(
        select(
            func.ST_X(NewsCluster.geom),
            func.ST_Y(NewsCluster.geom),
        ).where(NewsCluster.id == cluster_id, NewsCluster.geom.is_not(None))
    )
    row = res.first()
    if row is None or row[0] is None or row[1] is None:
        return None
    return (float(row[0]), float(row[1]))


async def touch_cluster_updated_at(
    session: AsyncSession, cluster_id: UUID, updated_at: datetime
) -> None:
    """Update cluster updated_at timestamp."""
    await session.execute(
        text("UPDATE news_clusters SET updated_at = :ts WHERE id = :cid"),
        {"ts": updated_at, "cid": cluster_id},
    )


async def resolve_merged_cluster_id(
    session: AsyncSession,
    cluster_id: UUID,
    *,
    max_hops: int = 5,
) -> UUID:
    """Follow cluster_merges redirects up to max_hops safely (cycle-protected)."""
    current = cluster_id
    visited: set[UUID] = {current}
    for _ in range(max(0, max_hops)):
        res = await session.execute(
            select(ClusterMerge.survivor_cluster_id).where(
                ClusterMerge.absorbed_cluster_id == current
            )
        )
        next_id = res.scalar_one_or_none()
        if next_id is None or next_id in visited:
            break
        visited.add(next_id)
        current = next_id
    return current


async def record_cluster_merge(
    session: AsyncSession,
    absorbed_id: UUID,
    survivor_id: UUID,
) -> ClusterMerge:
    """Record absorbed_id -> survivor_id merge and reparent prior redirects safely."""
    resolved_survivor = await resolve_merged_cluster_id(session, survivor_id)
    if absorbed_id == resolved_survivor:
        raise ValueError(f"Cannot merge cluster {absorbed_id} into itself.")

    # Reparent any earlier absorbed clusters pointing at absorbed_id so deleting
    # absorbed_id from news_clusters does not cascade-delete transitive redirects.
    await session.execute(
        update(ClusterMerge)
        .where(ClusterMerge.survivor_cluster_id == absorbed_id)
        .values(survivor_cluster_id=resolved_survivor)
    )

    stmt = (
        pg_insert(ClusterMerge)
        .values(
            absorbed_cluster_id=absorbed_id,
            survivor_cluster_id=resolved_survivor,
        )
        .on_conflict_do_update(
            index_elements=[ClusterMerge.absorbed_cluster_id],
            set_={
                "survivor_cluster_id": resolved_survivor,
                "merged_at": func.now(),
            },
        )
        .returning(ClusterMerge)
    )
    res = await session.execute(stmt)
    row = res.scalar_one()
    await session.flush()
    return row
