"""Background ingestion and news intelligence worker (--once or APScheduler daemon)."""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal
from collections import Counter
from datetime import date
from decimal import Decimal
from uuid import UUID

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import NewsArticle, NewsCluster
from app.db.session import AsyncSessionLocal, engine
from app.pipeline.classifier import classify_article
from app.pipeline.dedup_cluster import (
    BgeM3Embedder,
    EmbedderProtocol,
    build_embedding_text,
    check_wire_duplicate,
    find_matching_cluster,
    find_parent_cluster,
    update_centroid,
)
from app.pipeline.event_time import extract_event_time
from app.pipeline.geocoder import GeocodeResult, GeoGazetteer
from app.pipeline.ingest import poll_due_outlets
from app.pipeline.summarizer import apply_cluster_summary_and_emit

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("app.worker")


def _point_wkt(coords: tuple[float, float] | None) -> str | None:
    """Format (lon, lat) tuple as EWKT point for GeoAlchemy2."""
    if coords is None:
        return None
    lon, lat = coords
    return f"SRID=4326;POINT({lon} {lat})"


def _should_generalize_cluster_to_national(
    cluster: NewsCluster,
    district_mentions: list[str],
) -> bool:
    """Return True if non-Exact cluster spans >=3 districts with no single dominant locus."""
    if cluster.location_precision in ("National", "Exact"):
        return False
    counts = Counter(district_mentions)
    if len(counts) < 3:
        return False
    top_two = counts.most_common(2)
    return top_two[0][1] < top_two[1][1] * 2


async def _process_single_article(
    session: AsyncSession,
    article: NewsArticle,
    gazetteer: GeoGazetteer,
    embedder: EmbedderProtocol,
    *,
    precomputed_vec: list[float] | None = None,
) -> None:
    """Run dedup, geo/time/category extraction, clustering, and summarization."""
    dup_of_id = await check_wire_duplicate(session, article)
    if dup_of_id is not None:
        orig = await session.get(NewsArticle, dup_of_id)
        article.is_wire_duplicate = True
        article.duplicate_of_article_id = dup_of_id
        if orig is not None and orig.cluster_id is not None:
            article.cluster_id = orig.cluster_id
            article.pipeline_status = "completed"
            cluster = await session.get(NewsCluster, orig.cluster_id)
            if cluster is not None:
                await session.flush()
                await apply_cluster_summary_and_emit(
                    session,
                    cluster,
                    trigger_article_ids=[article.id],
                )
        else:
            article.pipeline_status = "completed"
        return

    geo_res: GeocodeResult = await asyncio.to_thread(
        gazetteer.geocode,
        article.title,
        article.body,
        language=article.language,
    )
    event_time_bst, time_conf = await asyncio.to_thread(
        extract_event_time,
        article.title,
        article.body,
        article.published_time,
    )
    cls_res = await asyncio.to_thread(
        classify_article,
        article.title,
        article.body,
    )

    if precomputed_vec is not None:
        vec = precomputed_vec
    else:
        emb_text = build_embedding_text(article.title_norm, article.body_norm)
        raw_vecs = await asyncio.to_thread(embedder.encode, [emb_text])
        vec = [float(x) for x in raw_vecs[0]]

    article.extracted_district_ids = geo_res.extracted_district_ids
    article.primary_district_id = geo_res.district_id
    article.primary_upazila_id = geo_res.upazila_id
    article.primary_landmark_id = geo_res.landmark_id
    article.extracted_event_time = event_time_bst
    article.extracted_time_conf = time_conf
    article.dense_embedding = vec
    article.pipeline_status = "embedded"
    await session.flush()

    matched_cluster = await find_matching_cluster(
        session,
        vec,
        article.published_time,
        geo_res.district_id,
        geo_res.upazila_id,
        geo_res.extracted_district_ids,
    )

    if matched_cluster is not None:
        prev_event_time = matched_cluster.event_time
        prev_precision = matched_cluster.location_precision
        prev_district_id = matched_cluster.district_id

        orig_count_res = await session.execute(
            select(func.count(NewsArticle.id)).where(
                NewsArticle.cluster_id == matched_cluster.id,
                NewsArticle.is_wire_duplicate.is_(False),
            )
        )
        orig_count = int(orig_count_res.scalar_one() or 0)

        existing_centroid = (
            list(matched_cluster.centroid_embedding)
            if matched_cluster.centroid_embedding is not None
            else None
        )
        matched_cluster.centroid_embedding = update_centroid(
            existing_centroid, vec, orig_count
        )
        if article.published_time < matched_cluster.published_time:
            matched_cluster.published_time = article.published_time

        if cls_res.is_travel_alert:
            matched_cluster.is_travel_alert = True

        article.cluster_id = matched_cluster.id
        article.pipeline_status = "completed"
        await session.flush()

        # Re-check whether multi-district coverage turns localized cluster National
        dist_rows = (
            await session.execute(
                select(NewsArticle.extracted_district_ids).where(
                    NewsArticle.cluster_id == matched_cluster.id,
                    NewsArticle.is_wire_duplicate.is_(False),
                )
            )
        ).scalars().all()
        all_mentions: list[str] = []
        for lst in dist_rows:
            if lst:
                all_mentions.extend(lst)

        if _should_generalize_cluster_to_national(matched_cluster, all_mentions):
            matched_cluster.location_precision = "National"
            matched_cluster.district_id = None
            matched_cluster.upazila_id = None
            matched_cluster.resolved_landmark = None
            matched_cluster.geom = None
        elif (
            matched_cluster.location_precision == "District-wide"
            and geo_res.location_precision in ("Exact", "Upazila")
            and geo_res.district_id == matched_cluster.district_id
        ):
            matched_cluster.location_precision = geo_res.location_precision
            matched_cluster.upazila_id = geo_res.upazila_id
            matched_cluster.resolved_landmark = geo_res.resolved_landmark
            matched_cluster.geom = _point_wkt(geo_res.coordinates)

        await session.flush()
        await apply_cluster_summary_and_emit(
            session,
            matched_cluster,
            trigger_article_ids=[article.id],
            previous_event_time=prev_event_time,
            previous_location_precision=prev_precision,
            previous_district_id=prev_district_id,
        )
        return

    parent_cluster_id: UUID | None = await find_parent_cluster(
        session, vec, article.published_time, geo_res.district_id
    )
    new_cluster = NewsCluster(
        parent_cluster_id=parent_cluster_id,
        district_id=geo_res.district_id,
        upazila_id=geo_res.upazila_id,
        location_precision=geo_res.location_precision,
        resolved_landmark=geo_res.resolved_landmark,
        geom=_point_wkt(geo_res.coordinates),
        category=cls_res.category,
        is_travel_alert=cls_res.is_travel_alert,
        event_time=event_time_bst,
        event_time_confidence=time_conf,
        published_time=article.published_time,
        headline_en=article.title,
        headline_bn=article.title,
        summary_en="",
        summary_bn="",
        trust_score=Decimal("0.0"),
        source_tier_breakdown={},
        fact_attributions=[],
        centroid_embedding=vec,
        is_seeded_mock=False,
        current_revision_no=1,
    )
    session.add(new_cluster)
    await session.flush()

    article.cluster_id = new_cluster.id
    article.pipeline_status = "completed"
    await session.flush()

    await apply_cluster_summary_and_emit(
        session,
        new_cluster,
        trigger_article_ids=[article.id],
    )


async def run_pipeline_once(
    *,
    force_all: bool = False,
    max_articles_per_outlet: int = 10,
    target_date: date | None = None,
    embedder: EmbedderProtocol | None = None,
) -> dict[str, int]:
    """Execute one full ingest -> dedup -> geo/time/classify -> cluster -> summarize pass."""
    stats = {"ingested": 0, "processed": 0, "failed": 0}
    active_embedder: EmbedderProtocol = embedder or BgeM3Embedder()

    async with AsyncSessionLocal() as session:
        try:
            new_ids = await poll_due_outlets(
                session,
                force_all=force_all,
                max_articles_per_outlet=max_articles_per_outlet,
                target_date=target_date,
            )
            stats["ingested"] = len(new_ids)
            await session.commit()
        except Exception:
            await session.rollback()
            logger.exception("Feed polling pass failed; continuing to pending articles.")

    async with AsyncSessionLocal() as session:
        gazetteer = await GeoGazetteer.from_db(session)
        pending_stmt = (
            select(NewsArticle.id)
            .where(NewsArticle.pipeline_status.in_(("ingested", "embedded")))
            .order_by(NewsArticle.published_time.asc())
        )
        pending_ids = list((await session.execute(pending_stmt)).scalars().all())

        # Pre-compute dense embeddings in batches of 32 for fast CPU throughput
        vec_by_id: dict[UUID, list[float]] = {}
        if len(pending_ids) > 1:
            batch_rows = (
                await session.execute(
                    select(
                        NewsArticle.id,
                        NewsArticle.title_norm,
                        NewsArticle.body_norm,
                    ).where(
                        NewsArticle.id.in_(pending_ids),
                        NewsArticle.dense_embedding.is_(None),
                    )
                )
            ).all()
            batch_rows = list(batch_rows)
            batch_rows.sort(key=lambda row: len(row[1]) + min(len(row[2]), 1200))
            if batch_rows:
                logger.info("Batch-encoding %d pending articles...", len(batch_rows))
            for start in range(0, len(batch_rows), 32):
                chunk = batch_rows[start : start + 32]
                texts = [build_embedding_text(row[1], row[2]) for row in chunk]
                encoded = await asyncio.to_thread(active_embedder.encode, texts)
                for row, vec in zip(chunk, encoded, strict=True):
                    vec_by_id[row[0]] = [float(x) for x in vec]
            if batch_rows:
                logger.info("Batch encoding complete.")

        total_pending = len(pending_ids)
        for idx, article_id in enumerate(pending_ids, start=1):
            article = await session.get(NewsArticle, article_id)
            if article is None or article.pipeline_status == "completed":
                continue
            try:
                async with session.begin_nested():
                    await _process_single_article(
                        session,
                        article,
                        gazetteer,
                        active_embedder,
                        precomputed_vec=vec_by_id.get(article_id),
                    )
                await session.commit()
                stats["processed"] += 1
                if idx % 50 == 0 or idx == total_pending:
                    logger.info("Processed %d/%d pending articles...", idx, total_pending)
            except Exception as exc:
                await session.rollback()
                logger.exception("Failed processing article %s: %s", article_id, exc)
                async with AsyncSessionLocal() as err_session:
                    failed_row = await err_session.get(NewsArticle, article_id)
                    if failed_row is not None:
                        failed_row.pipeline_status = "failed"
                        await err_session.commit()
                stats["failed"] += 1

    logger.info("Worker pass complete: %s", stats)
    return stats


async def run_daemon(interval_minutes: int = 5) -> None:
    """Run continuous APScheduler worker loop until SIGINT/SIGTERM."""
    shared_embedder = BgeM3Embedder()
    scheduler = AsyncIOScheduler()
    scheduler.add_job(
        run_pipeline_once,
        "interval",
        minutes=interval_minutes,
        id="news_pipeline_tick",
        max_instances=1,
        coalesce=True,
        kwargs={
            "force_all": False,
            "max_articles_per_outlet": 10,
            "embedder": shared_embedder,
        },
    )
    scheduler.start()
    logger.info("Worker scheduler started (interval=%dm).", interval_minutes)

    # Run an immediate initial pass on startup
    await run_pipeline_once(
        force_all=False,
        max_articles_per_outlet=10,
        embedder=shared_embedder,
    )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    await stop_event.wait()
    scheduler.shutdown(wait=False)


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Aparajeyo News Intelligence ingestion & NLP worker"
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run a single full pipeline pass across due/all outlets and exit.",
    )
    parser.add_argument(
        "--interval-minutes",
        type=int,
        default=5,
        help="Daemon polling interval in minutes (default: 5).",
    )
    parser.add_argument(
        "--max-articles",
        type=int,
        default=10,
        help="Maximum articles to fetch per outlet per pass (default: 10).",
    )
    parser.add_argument(
        "--date",
        type=str,
        default=None,
        help="Optional Asia/Dhaka BST date (YYYY-MM-DD) to scrape across all outlets.",
    )
    return parser.parse_args(argv)


async def _async_main(args: argparse.Namespace) -> None:
    target_date = date.fromisoformat(args.date) if args.date else None
    try:
        if args.once:
            await run_pipeline_once(
                force_all=True,
                max_articles_per_outlet=args.max_articles,
                target_date=target_date,
            )
        else:
            await run_daemon(interval_minutes=args.interval_minutes)
    finally:
        await engine.dispose()


def main(argv: list[str] | None = None) -> None:
    """CLI entrypoint for `python -m app.worker`."""
    args = _parse_args(argv)
    asyncio.run(_async_main(args))


if __name__ == "__main__":
    main()
