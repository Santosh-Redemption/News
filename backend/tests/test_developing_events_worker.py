"""Tests for Developing Events worker integration, consolidation, and pruning (Task 4)."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import numpy as np
from sqlalchemy import delete, select

from app.db.models import DevelopingEvent, NewsArticle, NewsCluster, Outlet, RealtimeOutbox
from app.db.session import AsyncSessionLocal
from app.pipeline.pair_verifier import RuleBasedPairVerifier
from app.worker import consolidate_recent_clusters, prune_archived_event_vectors


def _unit_vec(seed_idx: int) -> list[float]:
    vec = np.zeros(1024, dtype=np.float32)
    vec[seed_idx] = 1.0
    return vec.tolist()


async def test_consolidate_recent_clusters_preserves_developing_event_id(
    seeded_db: None,
) -> None:
    """Merging absorbed cluster B (with developing_event_id) into survivor A preserves event ID."""
    _ = seeded_db
    now = datetime.now(UTC)
    ev_id = uuid.uuid4()
    older_id = uuid.uuid4()
    newer_id = uuid.uuid4()
    locked_older_id = uuid.uuid4()
    locked_newer_id = uuid.uuid4()
    cluster_ids = [older_id, newer_id, locked_older_id, locked_newer_id]
    vec = _unit_vec(42)

    try:
        async with AsyncSessionLocal() as session:
            outlets = (
                await session.execute(select(Outlet).where(Outlet.is_active.is_(True)).limit(2))
            ).scalars().all()
            assert len(outlets) >= 2

        async with AsyncSessionLocal() as session:
            async with session.begin():
                ev = DevelopingEvent(
                    id=ev_id,
                    status="developing",
                    sensitivity_tier="crisis",
                    primary_category="crime",
                    alert_category="law_enforcement",
                    title_en="Bandarban Security Crisis",
                    title_bn="বান্দরবান নিরাপত্তা সংকট",
                    situation_summary_en="Summary [Prothom Alo].",
                    situation_summary_bn="সারাংশ [প্রথম আলো]।",
                    fact_attributions=[],
                    primary_district_id="BD2003",
                    affected_district_ids=["BD2003"],
                    cluster_count=1,
                    distinct_bst_days=1,
                    unique_original_sources_count=2,
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 2,
                        "local_count": 0,
                        "unique_original_count": 2,
                        "syndicated_duplicate_count": 0,
                    },
                    max_corroboration_index=Decimal("80.00"),
                    spotlight_score=Decimal("1050.00"),
                    started_at=now - timedelta(hours=3),
                    last_development_at=now - timedelta(hours=1),
                    entity_anchors=["bandarban"],
                )
                session.add(ev)
                await session.flush()

                # Case 1: older has developing_event_id=None (unlocked), newer has ev_id
                older = NewsCluster(
                    id=older_id,
                    developing_event_id=None,
                    event_membership_locked=False,
                    district_id="BD2003",
                    location_precision="District-wide",
                    geom="SRID=4326;POINT(92.2194 22.1953)",
                    category="crime",
                    content_type="news",
                    is_travel_alert=False,
                    event_time=now - timedelta(hours=2),
                    event_time_confidence="high",
                    published_time=now - timedelta(hours=2),
                    headline_en="Army raid in Bandarban hills",
                    headline_bn="বান্দরবানে সেনাবাহিনীর অভিযান",
                    summary_en="Army launched raid in Bandarban [Prothom Alo].",
                    summary_bn="বান্দরবানে সেনাবাহিনী অভিযান চালিয়েছে [প্রথম আলো]।",
                    corroboration_index=Decimal("75.00"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 1,
                        "local_count": 0,
                        "unique_original_count": 1,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                    centroid_embedding=vec,
                    title_centroid_embedding=vec,
                    cluster_languages=["en", "bn"],
                    is_seeded_mock=False,
                )
                newer = NewsCluster(
                    id=newer_id,
                    developing_event_id=ev_id,
                    event_membership_locked=False,
                    district_id="BD2003",
                    location_precision="District-wide",
                    geom="SRID=4326;POINT(92.2194 22.1953)",
                    category="crime",
                    content_type="news",
                    is_travel_alert=False,
                    event_time=now - timedelta(hours=1),
                    event_time_confidence="high",
                    published_time=now - timedelta(hours=1),
                    headline_en="Army raid continues in Bandarban hills",
                    headline_bn="বান্দরবানে সেনাবাহিনীর অভিযান অব্যাহত",
                    summary_en="Army raid continued in Bandarban [The Daily Star].",
                    summary_bn="বান্দরবানে সেনাবাহিনীর অভিযান অব্যাহত [ডেইলি স্টার]।",
                    corroboration_index=Decimal("78.00"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 1,
                        "local_count": 0,
                        "unique_original_count": 1,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                    centroid_embedding=vec,
                    title_centroid_embedding=vec,
                    cluster_languages=["en", "bn"],
                    is_seeded_mock=False,
                )
                # Case 2: older has event_membership_locked=True -> must NOT inherit ev_id
                locked_older = NewsCluster(
                    id=locked_older_id,
                    developing_event_id=None,
                    event_membership_locked=True,
                    district_id="BD2084",
                    location_precision="District-wide",
                    geom="SRID=4326;POINT(92.1986 22.6533)",
                    category="crime",
                    content_type="news",
                    is_travel_alert=False,
                    event_time=now - timedelta(hours=2),
                    event_time_confidence="high",
                    published_time=now - timedelta(hours=2),
                    headline_en="Rangamati highway checkpoint alert",
                    headline_bn="রাঙ্গামাটি মহাসড়কে চেকপোস্ট",
                    summary_en="Checkpoint set up in Rangamati [Prothom Alo].",
                    summary_bn="রাঙ্গামাটিতে চেকপোস্ট বসানো হয়েছে [প্রথম আলো]।",
                    corroboration_index=Decimal("74.00"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 1,
                        "local_count": 0,
                        "unique_original_count": 1,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                    centroid_embedding=_unit_vec(99),
                    title_centroid_embedding=_unit_vec(99),
                    cluster_languages=["en", "bn"],
                    is_seeded_mock=False,
                )
                locked_newer = NewsCluster(
                    id=locked_newer_id,
                    developing_event_id=ev_id,
                    event_membership_locked=False,
                    district_id="BD2084",
                    location_precision="District-wide",
                    geom="SRID=4326;POINT(92.1986 22.6533)",
                    category="crime",
                    content_type="news",
                    is_travel_alert=False,
                    event_time=now - timedelta(hours=1),
                    event_time_confidence="high",
                    published_time=now - timedelta(hours=1),
                    headline_en="Rangamati highway checkpoint continues",
                    headline_bn="রাঙ্গামাটি মহাসড়কে চেকপোস্ট অব্যাহত",
                    summary_en="Checkpoint continues in Rangamati [The Daily Star].",
                    summary_bn="রাঙ্গামাটিতে চেকপোস্ট অব্যাহত [ডেইলি স্টার]।",
                    corroboration_index=Decimal("76.00"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 1,
                        "local_count": 0,
                        "unique_original_count": 1,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                    centroid_embedding=_unit_vec(99),
                    title_centroid_embedding=_unit_vec(99),
                    cluster_languages=["en", "bn"],
                    is_seeded_mock=False,
                )
                session.add_all([older, newer, locked_older, locked_newer])
                await session.flush()

                for cid, idx in [
                    (older_id, 0),
                    (newer_id, 1),
                    (locked_older_id, 0),
                    (locked_newer_id, 1),
                ]:
                    session.add(
                        NewsArticle(
                            id=uuid.uuid4(),
                            outlet_id=outlets[idx].id,
                            url=f"https://example.test/consolidate-{cid}",
                            title="Test article",
                            title_norm="test article",
                            body="Test article body content.",
                            body_norm="test article body content",
                            language=outlets[idx].language,
                            published_time=now - timedelta(hours=1),
                            minhash_sig=b"\x00" * 16,
                            dense_embedding=vec if cid in (older_id, newer_id) else _unit_vec(99),
                            title_embedding=vec if cid in (older_id, newer_id) else _unit_vec(99),
                            cluster_id=cid,
                            is_wire_duplicate=False,
                            pipeline_status="completed",
                        )
                    )

            async with session.begin():
                merged = await consolidate_recent_clusters(
                    session,
                    verifier=RuleBasedPairVerifier(),
                    anchor_cluster_ids=cluster_ids,
                    allow_llm_summary=False,
                )
                assert merged == 2

            async with session.begin():
                survivor = (
                    await session.execute(select(NewsCluster).where(NewsCluster.id == older_id))
                ).scalar_one()
                assert survivor.developing_event_id == ev_id

                locked_survivor = (
                    await session.execute(
                        select(NewsCluster).where(NewsCluster.id == locked_older_id)
                    )
                ).scalar_one()
                assert locked_survivor.developing_event_id is None
                assert locked_survivor.event_membership_locked is True
    finally:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await session.execute(
                    delete(NewsArticle).where(NewsArticle.cluster_id.in_(cluster_ids))
                )
                await session.execute(
                    delete(NewsCluster).where(NewsCluster.id.in_(cluster_ids))
                )
                await session.execute(delete(DevelopingEvent).where(DevelopingEvent.id == ev_id))
                await session.execute(
                    delete(RealtimeOutbox).where(
                        RealtimeOutbox.payload["id"].astext.in_([str(x) for x in cluster_ids])
                    )
                )


async def test_prune_stale_storage_keeps_active_event_vectors_and_prunes_old_archived(
    seeded_db: None,
) -> None:
    """Active developing/monitoring event vectors survive past 30d; old archived vectors clear."""
    _ = seeded_db
    now = datetime.now(UTC)
    active_ev_id = uuid.uuid4()
    recent_arch_id = uuid.uuid4()
    old_arch_id = uuid.uuid4()
    ev_ids = [active_ev_id, recent_arch_id, old_arch_id]
    vec = _unit_vec(7)

    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                session.add_all(
                    [
                        DevelopingEvent(
                            id=active_ev_id,
                            status="monitoring",
                            sensitivity_tier="crisis",
                            primary_category="crime",
                            title_en="Active monitoring event",
                            title_bn="সক্রিয় ঘটনা",
                            situation_summary_en="Summary",
                            situation_summary_bn="সারাংশ",
                            fact_attributions=[],
                            affected_district_ids=[],
                            started_at=now - timedelta(days=40),
                            last_development_at=now - timedelta(days=35),
                            centroid_embedding=vec,
                            entity_anchors=[],
                        ),
                        DevelopingEvent(
                            id=recent_arch_id,
                            status="archived",
                            sensitivity_tier="crisis",
                            primary_category="crime",
                            title_en="Recent archived event",
                            title_bn="সাম্প্রতিক আর্কাইভড",
                            situation_summary_en="Summary",
                            situation_summary_bn="সারাংশ",
                            fact_attributions=[],
                            affected_district_ids=[],
                            started_at=now - timedelta(days=15),
                            last_development_at=now - timedelta(days=10),
                            centroid_embedding=vec,
                            entity_anchors=[],
                        ),
                        DevelopingEvent(
                            id=old_arch_id,
                            status="archived",
                            sensitivity_tier="crisis",
                            primary_category="crime",
                            title_en="Old archived event",
                            title_bn="পুরোনো আর্কাইভড",
                            situation_summary_en="Summary",
                            situation_summary_bn="সারাংশ",
                            fact_attributions=[],
                            affected_district_ids=[],
                            started_at=now - timedelta(days=45),
                            last_development_at=now - timedelta(days=35),
                            centroid_embedding=vec,
                            entity_anchors=[],
                        ),
                    ]
                )

            async with session.begin():
                pruned = await prune_archived_event_vectors(session, now_utc=now)
                assert pruned >= 1

            async with session.begin():
                active_ev = (
                    await session.execute(
                        select(DevelopingEvent).where(DevelopingEvent.id == active_ev_id)
                    )
                ).scalar_one()
                recent_arch = (
                    await session.execute(
                        select(DevelopingEvent).where(DevelopingEvent.id == recent_arch_id)
                    )
                ).scalar_one()
                old_arch = (
                    await session.execute(
                        select(DevelopingEvent).where(DevelopingEvent.id == old_arch_id)
                    )
                ).scalar_one()
                assert active_ev.centroid_embedding is not None
                assert recent_arch.centroid_embedding is not None
                assert old_arch.centroid_embedding is None
    finally:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await session.execute(
                    delete(DevelopingEvent).where(DevelopingEvent.id.in_(ev_ids))
                )
