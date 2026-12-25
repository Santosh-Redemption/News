"""Tests for Developing Events worker integration, consolidation, and pruning (Task 4)."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import numpy as np
from sqlalchemy import delete, select

from app.db.models import (
    DevelopingEvent,
    NewsArticle,
    NewsCluster,
    NewsClusterVector,
    Outlet,
    RealtimeOutbox,
)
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
                session.add_all(
                    [
                        NewsClusterVector(
                            cluster_id=cl.id,
                            centroid_embedding=cl.centroid_embedding,
                            title_centroid_embedding=cl.title_centroid_embedding,
                        )
                        for cl in (older, newer, locked_older, locked_newer)
                    ]
                )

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


async def test_consolidate_clusters_from_two_events_migrates_and_retires(
    seeded_db: None,
) -> None:
    """Merging clusters from two events migrates unlocked siblings and retires absorbed."""
    _ = seeded_db
    now = datetime.now(UTC)
    ev_high_id = uuid.uuid4()
    ev_low_id = uuid.uuid4()
    older_id = uuid.uuid4()
    newer_id = uuid.uuid4()
    newer_sib_id = uuid.uuid4()
    newer_locked_id = uuid.uuid4()
    cluster_ids = [older_id, newer_id, newer_sib_id, newer_locked_id]
    ev_ids = [ev_high_id, ev_low_id]
    vec = _unit_vec(77)
    vec_diff = _unit_vec(78)
    vec_locked = _unit_vec(79)

    try:
        async with AsyncSessionLocal() as session:
            outlets = (
                await session.execute(select(Outlet).where(Outlet.is_active.is_(True)).limit(2))
            ).scalars().all()
            assert len(outlets) >= 2

        async with AsyncSessionLocal() as session:
            async with session.begin():
                ev_high = DevelopingEvent(
                    id=ev_high_id,
                    status="developing",
                    sensitivity_tier="crisis",
                    primary_category="crime",
                    title_en="High Priority Crisis",
                    title_bn="উচ্চ অগ্রাধিকার সংকট",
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
                    spotlight_score=Decimal("1200.00"),
                    started_at=now - timedelta(hours=3),
                    last_development_at=now - timedelta(hours=2),
                    entity_anchors=["bandarban"],
                    is_approved=True,
                )
                ev_low = DevelopingEvent(
                    id=ev_low_id,
                    status="developing",
                    sensitivity_tier="trending",
                    primary_category="crime",
                    title_en="Lower Priority Event",
                    title_bn="কম অগ্রাধিকার ঘটনা",
                    situation_summary_en="Summary [Daily Star].",
                    situation_summary_bn="সারাংশ [ডেইলি স্টার]।",
                    fact_attributions=[],
                    primary_district_id="BD2003",
                    affected_district_ids=["BD2003"],
                    cluster_count=3,
                    distinct_bst_days=1,
                    unique_original_sources_count=2,
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 2,
                        "local_count": 0,
                        "unique_original_count": 2,
                        "syndicated_duplicate_count": 0,
                    },
                    max_corroboration_index=Decimal("70.00"),
                    spotlight_score=Decimal("600.00"),
                    started_at=now - timedelta(hours=2),
                    last_development_at=now - timedelta(minutes=30),
                    entity_anchors=["bandarban"],
                    is_approved=True,
                )
                session.add_all([ev_high, ev_low])
                await session.flush()

                def _cl(
                    cid: uuid.UUID,
                    ev_id: uuid.UUID,
                    pub: datetime,
                    headline: str,
                    emb: list[float],
                    locked: bool = False,
                ) -> NewsCluster:
                    return NewsCluster(
                        id=cid,
                        developing_event_id=ev_id,
                        event_membership_locked=locked,
                        district_id="BD2003",
                        location_precision="District-wide",
                        geom="SRID=4326;POINT(92.2194 22.1953)",
                        category="crime",
                        content_type="news",
                        is_travel_alert=False,
                        event_time=pub,
                        event_time_confidence="high",
                        published_time=pub,
                        headline_en=headline,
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
                        centroid_embedding=emb,
                        title_centroid_embedding=emb,
                        cluster_languages=["en"],
                        mentioned_district_ids=["BD2003"],
                        is_seeded_mock=False,
                        current_revision_no=1,
                    )

                older = _cl(
                    older_id, ev_high_id, now - timedelta(hours=2),
                    "Army raid in Bandarban hills", vec,
                )
                newer = _cl(
                    newer_id, ev_low_id, now - timedelta(hours=1),
                    "Army raid in Bandarban hills", vec,
                )
                newer_sib = _cl(
                    newer_sib_id, ev_low_id, now - timedelta(minutes=40),
                    "Unrelated follow-up report on border checkpoint", vec_diff,
                )
                newer_locked = _cl(
                    newer_locked_id, ev_low_id, now - timedelta(minutes=20),
                    "Locked border checkpoint note", vec_locked, locked=True,
                )
                session.add_all([older, newer, newer_sib, newer_locked])
                await session.flush()
                session.add_all(
                    [
                        NewsClusterVector(
                            cluster_id=cl.id,
                            centroid_embedding=cl.centroid_embedding,
                            title_centroid_embedding=cl.title_centroid_embedding,
                        )
                        for cl in (older, newer, newer_sib, newer_locked)
                    ]
                )

                for cid, outlet, idx in [
                    (older_id, outlets[0], 1),
                    (newer_id, outlets[1], 2),
                ]:
                    session.add(
                        NewsArticle(
                            id=uuid.uuid4(),
                            outlet_id=outlet.id,
                            url=f"https://example.org/ev-merge-{cid}-{idx}",
                            title="Army raid in Bandarban hills",
                            title_norm="army raid in bandarban hills",
                            title_clean_norm="army raid in bandarban hills",
                            body="Army launched raid in Bandarban hills.",
                            body_norm="army launched raid in bandarban hills",
                            language="en",
                            published_time=now - timedelta(hours=3 - idx),
                            minhash_sig=b"\x01" * 16,
                            dense_embedding=vec,
                            title_embedding=vec,
                            cluster_id=cid,
                            is_wire_duplicate=False,
                            pipeline_status="completed",
                        )
                    )

            async with session.begin():
                merged = await consolidate_recent_clusters(
                    session,
                    verifier=RuleBasedPairVerifier(),
                    reference_time=now,
                    lookback_hours=6,
                )
                assert merged == 1

            async with session.begin():
                survivor = await session.get(NewsCluster, older_id)
                sib = await session.get(NewsCluster, newer_sib_id)
                locked = await session.get(NewsCluster, newer_locked_id)
                absorbed_ev = await session.get(DevelopingEvent, ev_low_id)
                retired_outbox = (
                    await session.execute(
                        select(RealtimeOutbox).where(
                            RealtimeOutbox.event_type == "developing_event_retired",
                            RealtimeOutbox.payload["id"].astext == str(ev_low_id),
                        )
                    )
                ).scalars().all()

                assert survivor is not None and survivor.developing_event_id == ev_high_id
                assert sib is not None and sib.developing_event_id == ev_high_id
                assert locked is not None and locked.developing_event_id is None
                assert absorbed_ev is not None
                assert absorbed_ev.status == "archived"
                assert absorbed_ev.cluster_count == 0
                assert absorbed_ev.spotlight_score == Decimal("0.00")
                assert len(retired_outbox) == 1
    finally:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await session.execute(
                    delete(NewsArticle).where(NewsArticle.cluster_id.in_(cluster_ids))
                )
                await session.execute(
                    delete(NewsCluster).where(NewsCluster.id.in_(cluster_ids))
                )
                await session.execute(
                    delete(DevelopingEvent).where(DevelopingEvent.id.in_(ev_ids))
                )
                await session.execute(
                    delete(RealtimeOutbox).where(
                        RealtimeOutbox.payload["id"].astext.in_(
                            [str(x) for x in [*cluster_ids, *ev_ids]]
                        )
                    )
                )


async def test_consolidate_clusters_approved_event_survives_over_higher_score_unapproved_draft(
    seeded_db: None,
) -> None:
    """Approved live event must beat higher-scoring unapproved draft during consolidation."""
    _ = seeded_db
    now = datetime.now(UTC)
    ev_draft_id = uuid.uuid4()
    ev_approved_id = uuid.uuid4()
    draft_cl_id = uuid.uuid4()
    approved_cl_id = uuid.uuid4()
    ev_ids = [ev_draft_id, ev_approved_id]
    cl_ids = [draft_cl_id, approved_cl_id]
    vec = _unit_vec(21)

    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                outlets = (
                    await session.execute(select(Outlet).where(Outlet.is_active.is_(True)).limit(2))
                ).scalars().all()
                assert len(outlets) >= 2

                ev_draft = DevelopingEvent(
                    id=ev_draft_id,
                    status="developing",
                    sensitivity_tier="crisis",
                    primary_category="crime",
                    title_en="Unapproved High Score Draft",
                    title_bn="অননুমোদিত খসড়া",
                    situation_summary_en="Draft summary.",
                    situation_summary_bn="খসড়া সারাংশ।",
                    fact_attributions=[],
                    primary_district_id="BD2003",
                    affected_district_ids=["BD2003"],
                    cluster_count=1,
                    distinct_bst_days=1,
                    unique_original_sources_count=2,
                    coverage_breakdown={},
                    max_corroboration_index=Decimal("90.00"),
                    spotlight_score=Decimal("1200.00"),
                    started_at=now - timedelta(hours=3),
                    last_development_at=now - timedelta(hours=2),
                    entity_anchors=["bandarban"],
                    is_approved=False,
                    is_pinned_spotlight=True,
                )
                ev_approved = DevelopingEvent(
                    id=ev_approved_id,
                    status="developing",
                    sensitivity_tier="trending",
                    primary_category="crime",
                    title_en="Approved Lower Score Live Event",
                    title_bn="অনুমোদিত জীবন্ত ঘটনা",
                    situation_summary_en="Live summary.",
                    situation_summary_bn="জীবন্ত সারাংশ।",
                    fact_attributions=[],
                    primary_district_id="BD2003",
                    affected_district_ids=["BD2003"],
                    cluster_count=1,
                    distinct_bst_days=1,
                    unique_original_sources_count=2,
                    coverage_breakdown={},
                    max_corroboration_index=Decimal("70.00"),
                    spotlight_score=Decimal("500.00"),
                    started_at=now - timedelta(hours=2),
                    last_development_at=now - timedelta(hours=1),
                    entity_anchors=["bandarban"],
                    is_approved=True,
                    is_pinned_spotlight=False,
                )
                session.add_all([ev_draft, ev_approved])
                await session.flush()

                def _mk_cl(cid: uuid.UUID, eid: uuid.UUID, ts: datetime) -> NewsCluster:
                    return NewsCluster(
                        id=cid,
                        developing_event_id=eid,
                        district_id="BD2003",
                        location_precision="District-wide",
                        geom="SRID=4326;POINT(92.2194 22.1953)",
                        category="crime",
                        content_type="news",
                        is_travel_alert=False,
                        event_time=ts,
                        event_time_confidence="high",
                        published_time=ts,
                        headline_en="Army raid in Bandarban hills",
                        headline_bn="বান্দরবানে সেনাবাহিনীর অভিযান",
                        summary_en="Army launched raid in Bandarban [Prothom Alo].",
                        summary_bn="বান্দরবানে সেনাবাহিনী অভিযান চালিয়েছে [প্রথম আলো]।",
                        corroboration_index=Decimal("75.00"),
                        coverage_breakdown={},
                        fact_attributions=[],
                        centroid_embedding=vec,
                        title_centroid_embedding=vec,
                        cluster_languages=["en"],
                        mentioned_district_ids=["BD2003"],
                        is_seeded_mock=False,
                        current_revision_no=1,
                    )

                c_draft = _mk_cl(draft_cl_id, ev_draft_id, now - timedelta(hours=2))
                c_approved = _mk_cl(approved_cl_id, ev_approved_id, now - timedelta(hours=1))
                session.add_all([c_draft, c_approved])
                await session.flush()
                session.add_all(
                    [
                        NewsClusterVector(
                            cluster_id=cl.id,
                            centroid_embedding=cl.centroid_embedding,
                            title_centroid_embedding=cl.title_centroid_embedding,
                        )
                        for cl in (c_draft, c_approved)
                    ]
                )
                for cid, outlet, idx in [
                    (draft_cl_id, outlets[0], 1),
                    (approved_cl_id, outlets[1], 2),
                ]:
                    session.add(
                        NewsArticle(
                            id=uuid.uuid4(),
                            outlet_id=outlet.id,
                            url=f"https://example.org/ev-prio-{cid}-{idx}",
                            title="Army raid in Bandarban hills",
                            title_norm="army raid in bandarban hills",
                            title_clean_norm="army raid in bandarban hills",
                            body="Army launched raid in Bandarban hills.",
                            body_norm="army launched raid in bandarban hills",
                            language="en",
                            published_time=now - timedelta(hours=3 - idx),
                            minhash_sig=b"\x01" * 16,
                            dense_embedding=vec,
                            title_embedding=vec,
                            cluster_id=cid,
                            is_wire_duplicate=False,
                            pipeline_status="completed",
                        )
                    )

            async with session.begin():
                merged = await consolidate_recent_clusters(
                    session,
                    verifier=RuleBasedPairVerifier(),
                    reference_time=now,
                    lookback_hours=6,
                )
                assert merged == 1

            async with session.begin():
                surviving = await session.get(DevelopingEvent, ev_approved_id)
                absorbed = await session.get(DevelopingEvent, ev_draft_id)
                cl = await session.get(NewsCluster, draft_cl_id)
                assert surviving is not None
                assert surviving.status == "developing"
                assert surviving.is_approved is True
                assert absorbed is not None
                assert absorbed.status == "archived"
                assert absorbed.is_pinned_spotlight is False
                assert cl is not None and cl.developing_event_id == ev_approved_id
    finally:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await session.execute(delete(NewsArticle).where(NewsArticle.cluster_id.in_(cl_ids)))
                await session.execute(delete(NewsCluster).where(NewsCluster.id.in_(cl_ids)))
                await session.execute(delete(DevelopingEvent).where(DevelopingEvent.id.in_(ev_ids)))
                await session.execute(
                    delete(RealtimeOutbox).where(
                        RealtimeOutbox.payload["id"].astext.in_([str(x) for x in ev_ids])
                    )
                )
