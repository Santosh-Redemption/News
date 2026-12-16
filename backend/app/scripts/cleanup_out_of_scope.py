"""Cleanup CLI to purge or tombstone out-of-scope non-mock clusters and articles.

Usage:
    uv run python -m app.scripts.cleanup_out_of_scope --dry-run
    uv run python -m app.scripts.cleanup_out_of_scope --apply
"""

from __future__ import annotations

import argparse
import asyncio
import logging
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID
from zoneinfo import ZoneInfo

from sqlalchemy import delete, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import ClusterMerge, NewsArticle, NewsCluster
from app.db.repositories import insert_outbox_event
from app.db.session import AsyncSessionLocal, engine
from app.pipeline.developing_events import sync_developing_events
from app.pipeline.scope_filter import check_article_scope, check_cluster_scope
from app.pipeline.summarizer import compute_affected_dates

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("app.scripts.cleanup_out_of_scope")

BST = ZoneInfo("Asia/Dhaka")
_CHUNK_SIZE = 500


@dataclass(slots=True)
class CleanupSummary:
    """Counts summarizing planned or applied out-of-scope DB cleanup."""

    seeded_mock_clusters: int
    scanned_clusters: int
    scanned_articles: int
    clusters_to_delete: int
    clusters_preserved: int
    preserved_sports_clusters: int
    preserved_travel_clusters: int
    articles_to_tombstone: int
    articles_to_delete: int
    reason_counts: dict[str, int]
    applied: bool
    sample_headlines: dict[str, list[str]] | None = None


def _as_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


async def run_cleanup(
    session: AsyncSession,
    *,
    apply: bool = False,
    tombstone_retention_hours: int = 72,
    emit_outbox: bool = True,
    now_utc: datetime | None = None,
    show_samples: int = 0,
) -> CleanupSummary:
    """Inspect and optionally purge/tombstone out-of-scope non-mock DB rows."""
    ref_now = _as_utc(now_utc) if now_utc is not None else datetime.now(UTC)
    tombstone_cutoff = ref_now - timedelta(hours=max(0, int(tombstone_retention_hours)))

    mock_cluster_ids = set(
        (
            await session.execute(
                select(NewsCluster.id).where(NewsCluster.is_seeded_mock.is_(True))
            )
        )
        .scalars()
        .all()
    )

    non_mock_clusters = list(
        (
            await session.execute(
                select(NewsCluster).where(NewsCluster.is_seeded_mock.is_(False))
            )
        )
        .scalars()
        .all()
    )
    cluster_by_id = {c.id: c for c in non_mock_clusters}

    art_stmt = select(NewsArticle)
    if mock_cluster_ids:
        art_stmt = art_stmt.where(
            or_(
                NewsArticle.cluster_id.is_(None),
                NewsArticle.cluster_id.not_in(mock_cluster_ids),
            )
        )
    non_mock_articles = list((await session.execute(art_stmt)).scalars().all())

    articles_by_cluster: dict[UUID, list[NewsArticle]] = defaultdict(list)
    for art in non_mock_articles:
        if art.cluster_id is not None:
            articles_by_cluster[art.cluster_id].append(art)

    reason_counts: Counter[str] = Counter()
    sample_headlines: dict[str, list[str]] = defaultdict(list)
    delete_cluster_ids: set[UUID] = set()
    preserved_sports = 0
    preserved_travel = 0

    # 1. Evaluate non-mock clusters (and their member articles).
    for cluster in non_mock_clusters:
        members = articles_by_cluster.get(cluster.id, [])
        decision = check_cluster_scope(cluster, articles=members)
        if not decision.in_scope:
            delete_cluster_ids.add(cluster.id)
            reason_counts[decision.reason] += 1
            if show_samples > 0 and len(sample_headlines[decision.reason]) < show_samples:
                hl = (cluster.headline_en or cluster.headline_bn or "").strip()
                if hl:
                    sample_headlines[decision.reason].append(hl)
        elif decision.reason == "sports":
            preserved_sports += 1
        elif decision.reason == "travel":
            preserved_travel += 1

    # 2. Evaluate every non-mock article (skipping already-filtered tombstones).
    out_of_scope_article_ids: set[UUID] = set()
    tombstone_ids: list[UUID] = []
    hard_delete_article_ids: list[UUID] = []
    surviving_articles_per_cluster: dict[UUID, int] = defaultdict(int)

    for art in non_mock_articles:
        if art.pipeline_status == "filtered":
            continue

        parent_cluster = cluster_by_id.get(art.cluster_id) if art.cluster_id else None
        if art.cluster_id is not None and art.cluster_id in delete_cluster_ids:
            is_out = True
        else:
            fallback_summary = ""
            if parent_cluster is not None:
                fallback_summary = (
                    f"{parent_cluster.summary_en or ''}\n{parent_cluster.summary_bn or ''}"
                ).strip()
            body_text = (art.body or "").strip() or fallback_summary
            art_dec = check_article_scope(
                art.title,
                body_text,
                url=art.url,
                rss_categories=art.rss_categories,
                outlet_id=art.outlet_id,
            )
            is_out = not art_dec.in_scope
            if is_out and art.cluster_id is None:
                reason_counts[f"unclustered:{art_dec.reason}"] += 1

        if is_out:
            out_of_scope_article_ids.add(art.id)
            if _as_utc(art.published_time) >= tombstone_cutoff:
                tombstone_ids.append(art.id)
            else:
                hard_delete_article_ids.append(art.id)
        elif art.cluster_id is not None:
            surviving_articles_per_cluster[art.cluster_id] += 1

    # 3. Also delete any non-mock cluster left with 0 surviving articles.
    for cluster in non_mock_clusters:
        if cluster.id in delete_cluster_ids:
            continue
        if surviving_articles_per_cluster.get(cluster.id, 0) == 0:
            delete_cluster_ids.add(cluster.id)
            reason_counts["empty_after_article_filter"] += 1

    clusters_preserved = len(non_mock_clusters) - len(delete_cluster_ids)

    if apply:
        all_out_ids = list(out_of_scope_article_ids)
        for start in range(0, len(all_out_ids), _CHUNK_SIZE):
            chunk = all_out_ids[start : start + _CHUNK_SIZE]
            await session.execute(
                update(NewsArticle)
                .where(NewsArticle.duplicate_of_article_id.in_(chunk))
                .values(duplicate_of_article_id=None)
            )

        for start in range(0, len(tombstone_ids), _CHUNK_SIZE):
            chunk = tombstone_ids[start : start + _CHUNK_SIZE]
            await session.execute(
                update(NewsArticle)
                .where(NewsArticle.id.in_(chunk))
                .values(
                    pipeline_status="filtered",
                    cluster_id=None,
                    body="",
                    body_norm="",
                    raw_html_zstd=None,
                    minhash_sig=b"",
                    dense_embedding=None,
                    title_embedding=None,
                    is_wire_duplicate=False,
                    duplicate_of_article_id=None,
                    extracted_district_ids=[],
                    primary_district_id=None,
                    primary_upazila_id=None,
                    primary_landmark_id=None,
                    extracted_locality_en=None,
                    extracted_locality_bn=None,
                )
            )

        for start in range(0, len(hard_delete_article_ids), _CHUNK_SIZE):
            chunk = hard_delete_article_ids[start : start + _CHUNK_SIZE]
            await session.execute(delete(NewsArticle).where(NewsArticle.id.in_(chunk)))

        del_cids = list(delete_cluster_ids)
        for start in range(0, len(del_cids), _CHUNK_SIZE):
            chunk = del_cids[start : start + _CHUNK_SIZE]
            await session.execute(
                update(NewsCluster)
                .where(NewsCluster.parent_cluster_id.in_(chunk))
                .values(parent_cluster_id=None)
            )
            await session.execute(
                delete(ClusterMerge).where(
                    or_(
                        ClusterMerge.absorbed_cluster_id.in_(chunk),
                        ClusterMerge.survivor_cluster_id.in_(chunk),
                    )
                )
            )

        if emit_outbox:
            for cid in del_cids:
                cl = cluster_by_id[cid]
                if cl.content_type == "news" and cl.location_precision != "National":
                    evt_bst = (
                        cl.event_time.astimezone(BST)
                        if cl.event_time.tzinfo
                        else cl.event_time.replace(tzinfo=BST)
                    )
                    await insert_outbox_event(
                        session,
                        event_type="cluster_removed",
                        district_id=cl.district_id,
                        affected_dates=compute_affected_dates(cl.event_time),
                        payload={
                            "id": str(cl.id),
                            "merged_into_id": None,
                            "date": evt_bst.strftime("%Y-%m-%d"),
                        },
                    )

        affected_event_ids = {
            cluster_by_id[cid].developing_event_id
            for cid in del_cids
            if cluster_by_id[cid].developing_event_id is not None
        }

        for start in range(0, len(del_cids), _CHUNK_SIZE):
            chunk = del_cids[start : start + _CHUNK_SIZE]
            await session.execute(delete(NewsCluster).where(NewsCluster.id.in_(chunk)))

        if affected_event_ids:
            await session.flush()
            await sync_developing_events(session, now_utc=ref_now, allow_llm=False)

        await session.commit()

    return CleanupSummary(
        seeded_mock_clusters=len(mock_cluster_ids),
        scanned_clusters=len(non_mock_clusters),
        scanned_articles=len(non_mock_articles),
        clusters_to_delete=len(delete_cluster_ids),
        clusters_preserved=clusters_preserved,
        preserved_sports_clusters=preserved_sports,
        preserved_travel_clusters=preserved_travel,
        articles_to_tombstone=len(tombstone_ids),
        articles_to_delete=len(hard_delete_article_ids),
        reason_counts=dict(sorted(reason_counts.items(), key=lambda x: (-x[1], x[0]))),
        applied=apply,
        sample_headlines=dict(sample_headlines) if show_samples > 0 else None,
    )


def _format_summary(summary: CleanupSummary) -> str:
    mode = "APPLY (COMMITTED)" if summary.applied else "DRY-RUN (NO WRITES)"
    lines = [
        "",
        "=== Out-of-Scope DB Cleanup Summary ===",
        f"Mode                        : {mode}",
        f"Seeded mock clusters (safe) : {summary.seeded_mock_clusters}",
        f"Non-mock clusters scanned   : {summary.scanned_clusters}",
        f"Non-mock articles scanned   : {summary.scanned_articles}",
        f"Clusters to delete          : {summary.clusters_to_delete}",
        f"Clusters preserved          : {summary.clusters_preserved}",
        f"  - Preserved sports        : {summary.preserved_sports_clusters}",
        f"  - Preserved travel        : {summary.preserved_travel_clusters}",
        f"Articles -> filtered tomb.  : {summary.articles_to_tombstone}",
        f"Articles -> hard delete     : {summary.articles_to_delete}",
    ]
    if summary.reason_counts:
        lines.append("Breakdown by rejection reason:")
        for reason, count in summary.reason_counts.items():
            lines.append(f"  - {reason:<30s}: {count}")
            if summary.sample_headlines:
                for sample in summary.sample_headlines.get(reason, []):
                    lines.append(f"      * {sample[:110]}")
    return "\n".join(lines)


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Purge or tombstone out-of-scope non-mock clusters and articles."
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--dry-run",
        action="store_true",
        help="Inspect DB and print planned cleanup counts without writing (default).",
    )
    mode.add_argument(
        "--apply",
        action="store_true",
        help="Apply cleanup to the database.",
    )
    parser.add_argument(
        "--tombstone-retention-hours",
        type=int,
        default=72,
        help=(
            "Convert out-of-scope articles newer than N hours to 'filtered' "
            "tombstones (default: 72)."
        ),
    )
    parser.add_argument(
        "--no-outbox",
        action="store_true",
        help="Do not emit cluster_removed events into realtime_outbox.",
    )
    parser.add_argument(
        "--show-samples",
        type=int,
        default=0,
        help="Print up to N sample headlines per rejection reason (default: 0).",
    )
    return parser.parse_args(argv)


async def _async_main(args: argparse.Namespace) -> None:
    try:
        async with AsyncSessionLocal() as session:
            summary = await run_cleanup(
                session,
                apply=bool(args.apply),
                tombstone_retention_hours=int(args.tombstone_retention_hours),
                emit_outbox=not bool(args.no_outbox),
                show_samples=max(0, int(args.show_samples)),
            )
            print(_format_summary(summary))
    finally:
        await engine.dispose()


def main(argv: list[str] | None = None) -> None:
    """CLI entrypoint for `python -m app.scripts.cleanup_out_of_scope`."""
    args = _parse_args(argv)
    asyncio.run(_async_main(args))


if __name__ == "__main__":
    main()
