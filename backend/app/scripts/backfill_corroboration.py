"""Idempotent CLI backfill for v2.6 Corroboration Index and CoverageBreakdown."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import (
    ClusterRevision,
    DevelopingEvent,
    NewsArticle,
    NewsCluster,
    Outlet,
)
from app.db.session import AsyncSessionLocal, engine
from app.pipeline.corroboration import (
    compute_corroboration_index,
    count_original_outlets_and_breakdown,
)

_BASE_SPOTLIGHT_WEIGHTS: dict[tuple[str, str], float] = {
    ("developing", "crisis"): 1000.0,
    ("developing", "trending"): 500.0,
    ("monitoring", "crisis"): 420.0,
    ("monitoring", "trending"): 150.0,
}


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _normalize_fact_attributions(
    fact_attributions: list[dict[str, Any]] | None,
    outlet_scopes: dict[str, str],
) -> list[dict[str, Any]]:
    """Replace legacy evidence.tier with evidence.outlet_scope cleanly."""
    if not fact_attributions:
        return []
    normalized: list[dict[str, Any]] = []
    for claim in fact_attributions:
        new_claim = dict(claim)
        evidence_list = claim.get("evidence")
        if isinstance(evidence_list, list):
            new_ev_list: list[dict[str, Any]] = []
            for ev in evidence_list:
                if not isinstance(ev, dict):
                    continue
                new_ev = dict(ev)
                new_ev.pop("tier", None)
                oid = str(new_ev.get("outlet_id", ""))
                new_ev["outlet_scope"] = outlet_scopes.get(
                    oid, str(new_ev.get("outlet_scope") or "local")
                )
                new_ev_list.append(new_ev)
            new_claim["evidence"] = new_ev_list
        normalized.append(new_claim)
    return normalized


def _convert_legacy_breakdown(raw: dict[str, Any] | None) -> dict[str, int]:
    """Convert any remaining legacy tier*_count breakdown dict to v2.6 keys."""
    data = raw or {}
    if "tier1_count" in data or "tier2_count" in data or "tier3_count" in data:
        intl = 0
        nat = int(data.get("tier1_count", 0) or 0) + int(data.get("tier2_count", 0) or 0)
        loc = int(data.get("tier3_count", 0) or 0)
        orig = int(data.get("unique_original_count", intl + nat + loc) or 0)
        dup = int(data.get("syndicated_duplicate_count", 0) or 0)
        return {
            "international_count": intl,
            "national_count": nat,
            "local_count": loc,
            "unique_original_count": orig,
            "syndicated_duplicate_count": dup,
        }
    return {
        "international_count": int(data.get("international_count", 0) or 0),
        "national_count": int(data.get("national_count", 0) or 0),
        "local_count": int(data.get("local_count", 0) or 0),
        "unique_original_count": int(data.get("unique_original_count", 0) or 0),
        "syndicated_duplicate_count": int(data.get("syndicated_duplicate_count", 0) or 0),
    }


async def backfill_corroboration(session: AsyncSession) -> dict[str, int]:
    """Recompute v2.6 coverage_breakdown and corroboration_index for live DB rows."""
    outlet_rows = (await session.execute(select(Outlet.id, Outlet.scope))).all()
    outlet_scopes: dict[str, str] = {str(oid): str(scope) for oid, scope in outlet_rows}

    clusters = list(
        (
            await session.execute(
                select(NewsCluster).where(NewsCluster.is_seeded_mock.is_(False))
            )
        )
        .scalars()
        .all()
    )

    clusters_updated = 0
    revisions_updated = 0

    for cluster in clusters:
        art_rows = list(
            (
                await session.execute(
                    select(NewsArticle, Outlet)
                    .join(Outlet, NewsArticle.outlet_id == Outlet.id)
                    .where(NewsArticle.cluster_id == cluster.id)
                    .order_by(NewsArticle.published_time.asc(), NewsArticle.id.asc())
                )
            ).all()
        )
        breakdown, score = count_original_outlets_and_breakdown(art_rows)
        cluster.coverage_breakdown = breakdown
        cluster.corroboration_index = Decimal(str(score))
        cluster.fact_attributions = _normalize_fact_attributions(
            cluster.fact_attributions, outlet_scopes
        )
        clusters_updated += 1

        revisions = list(
            (
                await session.execute(
                    select(ClusterRevision)
                    .where(ClusterRevision.cluster_id == cluster.id)
                    .order_by(ClusterRevision.revision_no.asc())
                )
            )
            .scalars()
            .all()
        )
        for rev_idx, rev in enumerate(revisions):
            is_last_rev = rev_idx == len(revisions) - 1
            if is_last_rev and art_rows:
                rev_breakdown, rev_score = breakdown, score
            else:
                trigger_ids: set[UUID] = set(rev.trigger_article_ids or [])
                rev_ts = _ensure_utc(rev.created_at)
                subset = [
                    (art, outlet)
                    for art, outlet in art_rows
                    if art.id in trigger_ids or _ensure_utc(art.published_time) <= rev_ts
                ]
                if subset:
                    rev_breakdown, rev_score = count_original_outlets_and_breakdown(subset)
                else:
                    rev_breakdown = _convert_legacy_breakdown(rev.coverage_breakdown)
                    rev_score = compute_corroboration_index(
                        rev_breakdown["international_count"],
                        rev_breakdown["national_count"],
                        rev_breakdown["local_count"],
                    )
            rev.coverage_breakdown = rev_breakdown
            rev.corroboration_index = Decimal(str(rev_score))
            rev.fact_attributions = _normalize_fact_attributions(
                rev.fact_attributions, outlet_scopes
            )
            revisions_updated += 1

    events = list((await session.execute(select(DevelopingEvent))).scalars().all())
    events_updated = 0
    now_utc = datetime.now(UTC)

    for ev in events:
        member_clusters = list(
            (
                await session.execute(
                    select(NewsCluster).where(NewsCluster.developing_event_id == ev.id)
                )
            )
            .scalars()
            .all()
        )
        cluster_ids = [c.id for c in member_clusters]
        art_rows = (
            list(
                (
                    await session.execute(
                        select(NewsArticle, Outlet)
                        .join(Outlet, NewsArticle.outlet_id == Outlet.id)
                        .where(NewsArticle.cluster_id.in_(cluster_ids))
                        .order_by(NewsArticle.published_time.asc(), NewsArticle.id.asc())
                    )
                ).all()
            )
            if cluster_ids
            else []
        )

        if art_rows:
            ev_breakdown, _ = count_original_outlets_and_breakdown(art_rows)
        elif member_clusters:
            intl = sum(
                int((c.coverage_breakdown or {}).get("international_count", 0) or 0)
                for c in member_clusters
            )
            nat = sum(
                int((c.coverage_breakdown or {}).get("national_count", 0) or 0)
                for c in member_clusters
            )
            loc = sum(
                int((c.coverage_breakdown or {}).get("local_count", 0) or 0)
                for c in member_clusters
            )
            orig = sum(
                int((c.coverage_breakdown or {}).get("unique_original_count", 0) or 0)
                for c in member_clusters
            )
            dup = sum(
                int((c.coverage_breakdown or {}).get("syndicated_duplicate_count", 0) or 0)
                for c in member_clusters
            )
            ev_breakdown = {
                "international_count": intl,
                "national_count": nat,
                "local_count": loc,
                "unique_original_count": orig,
                "syndicated_duplicate_count": dup,
            }
        else:
            ev_breakdown = _convert_legacy_breakdown(ev.coverage_breakdown)

        max_corr = max(
            (float(c.corroboration_index) for c in member_clusters),
            default=float(ev.max_corroboration_index or 0.0),
        )
        scopes_present = sum(
            1
            for k in ("international_count", "national_count", "local_count")
            if ev_breakdown[k] > 0
        )
        unique_orig = int(ev_breakdown["unique_original_count"])
        base = _BASE_SPOTLIGHT_WEIGHTS.get((ev.status, ev.sensitivity_tier), 0.0)
        if base > 0.0:
            quiet_hours = max(
                0.0,
                (now_utc - _ensure_utc(ev.last_development_at)).total_seconds() / 3600.0,
            )
            spotlight = round(
                max(
                    0.0,
                    base
                    + min(max(0, unique_orig), 40) * 3.5
                    + min(max(0, scopes_present), 3) * 20.0
                    + min(max(0, int(ev.distinct_bst_days)), 10) * 12.0
                    + float(max_corr) * 0.5
                    - max(0.0, quiet_hours - 12.0) * 1.5,
                ),
                2,
            )
        else:
            spotlight = 0.0

        ev.coverage_breakdown = ev_breakdown
        ev.unique_original_sources_count = unique_orig
        ev.max_corroboration_index = Decimal(str(round(max_corr, 2)))
        ev.spotlight_score = Decimal(str(spotlight))
        ev.fact_attributions = _normalize_fact_attributions(
            ev.fact_attributions, outlet_scopes
        )
        events_updated += 1

    await session.flush()
    return {
        "clusters_updated": clusters_updated,
        "revisions_updated": revisions_updated,
        "events_updated": events_updated,
    }


async def main() -> None:
    """CLI entrypoint for v2.6 corroboration backfill."""
    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                summary = await backfill_corroboration(session)
        print("Corroboration backfill completed:", json.dumps(summary, indent=2))
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
