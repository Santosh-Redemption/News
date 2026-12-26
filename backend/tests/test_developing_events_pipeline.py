"""Unit and integration tests for Developing Events pipeline (Task 3)."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock, patch

import numpy as np
import pytest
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
from app.pipeline.developing_events import (
    classify_event_cluster_eligibility,
    compute_event_spotlight_score,
    recompute_event_aggregates,
    sync_developing_events,
    synthesize_event_dossier_fallback,
)


def _unit_vec(
    seed_idx: int, second_idx: int | None = None, second_weight: float = 0.0
) -> list[float]:
    vec = np.zeros(1024, dtype=np.float64)
    vec[seed_idx] = 1.0
    if second_idx is not None:
        vec[second_idx] = second_weight
    vec /= np.linalg.norm(vec)
    return vec.tolist()


def _make_memory_cluster(
    *,
    cluster_id: uuid.UUID | None = None,
    parent_cluster_id: uuid.UUID | None = None,
    category: str = "crime",
    subcategory: str | None = None,
    is_travel_alert: bool = False,
    location_precision: str = "District-wide",
    district_id: str | None = "BD2003",
    event_time: datetime | None = None,
    headline_en: str = "Test headline",
    headline_bn: str = "পরীক্ষা শিরোনাম",
    summary_en: str = "Summary sentence [Prothom Alo].",
    summary_bn: str = "সারাংশ বাক্য [প্রথম আলো]।",
    corroboration_index: float = 75.0,
    unique_original_count: int = 3,
    local_count: int = 0,
    fact_attributions: list[dict[str, Any]] | None = None,
) -> NewsCluster:
    now = event_time or datetime.now(UTC)
    return NewsCluster(
        id=cluster_id or uuid.uuid4(),
        parent_cluster_id=parent_cluster_id,
        district_id=district_id if location_precision != "National" else None,
        location_precision=location_precision,
        category=category,
        subcategory=subcategory,
        content_type="news",
        is_travel_alert=is_travel_alert,
        event_time=now,
        event_time_confidence="high",
        published_time=now,
        headline_en=headline_en,
        headline_bn=headline_bn,
        summary_en=summary_en,
        summary_bn=summary_bn,
        corroboration_index=Decimal(f"{corroboration_index:.2f}"),
        coverage_breakdown={
            "international_count": 0,
            "national_count": max(0, unique_original_count - local_count),
            "local_count": local_count,
            "unique_original_count": unique_original_count,
            "syndicated_duplicate_count": 0,
        },
        fact_attributions=fact_attributions or [],
        mentioned_district_ids=[],
        cluster_languages=["en", "bn"],
        is_seeded_mock=False,
        event_membership_locked=False,
        current_revision_no=1,
    )


def test_spotlight_score_crisis_outranks_trending_and_monitoring_stays_sticky() -> None:
    dev_crisis = compute_event_spotlight_score(
        status="developing",
        sensitivity_tier="crisis",
        unique_original_sources_count=8,
        scopes_present=2,
        distinct_bst_days=2,
        max_corroboration_index=85.0,
        quiet_hours=2.0,
    )
    dev_trending = compute_event_spotlight_score(
        status="developing",
        sensitivity_tier="trending",
        unique_original_sources_count=12,
        scopes_present=2,
        distinct_bst_days=3,
        max_corroboration_index=88.0,
        quiet_hours=2.0,
    )
    mon_crisis = compute_event_spotlight_score(
        status="monitoring",
        sensitivity_tier="crisis",
        unique_original_sources_count=10,
        scopes_present=2,
        distinct_bst_days=3,
        max_corroboration_index=86.0,
        quiet_hours=49.0,
    )
    mon_trending = compute_event_spotlight_score(
        status="monitoring",
        sensitivity_tier="trending",
        unique_original_sources_count=10,
        scopes_present=2,
        distinct_bst_days=3,
        max_corroboration_index=86.0,
        quiet_hours=49.0,
    )

    assert dev_crisis >= 1050.0
    assert 550.0 <= dev_trending < dev_crisis
    assert 440.0 <= mon_crisis < dev_trending
    assert mon_trending < mon_crisis
    assert dev_crisis > dev_trending > mon_crisis > mon_trending


def test_trending_gate_requires_multi_day_and_excludes_sports_entertainment() -> None:
    base_time = datetime(2026, 4, 2, 10, 0, tzinfo=UTC)
    c1 = _make_memory_cluster(
        category="politics",
        subcategory="politics",
        event_time=base_time,
        headline_en="Parliament debate intensifies over reform bill",
        headline_bn="সংস্কার বিল নিয়ে সংসদে বিতর্ক তীব্র",
        corroboration_index=78.0,
        unique_original_count=3,
        local_count=3,
    )
    c2 = _make_memory_cluster(
        parent_cluster_id=c1.id,
        category="politics",
        subcategory="politics",
        event_time=base_time + timedelta(hours=2),
        headline_en="Opposition calls talks over reform bill",
        headline_bn="সংস্কার বিল নিয়ে আলোচনার আহ্বান",
        corroboration_index=76.0,
        unique_original_count=3,
        local_count=3,
    )
    c3 = _make_memory_cluster(
        parent_cluster_id=c2.id,
        category="politics",
        subcategory="politics",
        event_time=base_time + timedelta(days=1, hours=3),
        headline_en="Committee submits revised draft of reform bill",
        headline_bn="কমিটি সংশোধিত খসড়া জমা দিয়েছে",
        corroboration_index=79.0,
        unique_original_count=2,
        local_count=2,
    )

    assert classify_event_cluster_eligibility([c1, c2, c3]) == ("trending", None)

    # Same-day only (1 BST day) should NOT promote to trending
    c3_same_day = _make_memory_cluster(
        parent_cluster_id=c2.id,
        category="politics",
        subcategory="politics",
        event_time=base_time + timedelta(hours=4),
        headline_en="Committee submits revised draft",
        corroboration_index=79.0,
        unique_original_count=2,
    )
    assert classify_event_cluster_eligibility([c1, c2, c3_same_day]) is None

    # Sports and entertainment must be excluded
    c3.subcategory = "sports"
    assert classify_event_cluster_eligibility([c1, c2, c3]) is None
    c3.subcategory = "entertainment"
    assert classify_event_cluster_eligibility([c1, c2, c3]) is None


def test_single_severe_local_cluster_promotes_without_national_prestige() -> None:
    """4+ independent local outlets (76.3 >= 70.0) promote to crisis equally."""
    c_local = _make_memory_cluster(
        category="crime",
        is_travel_alert=True,
        headline_en="Clashes and highway blockade in Chattogram industrial zone",
        headline_bn="চট্টগ্রামে শিল্প এলাকায় সংঘর্ষ ও মহাসড়ক অবরোধ",
        summary_en="Protesters clashed with police on the highway leaving several injured.",
        summary_bn="মহাসড়কে পুলিশ ও শ্রমিকদের সংঘর্ষে কয়েকজন আহত হয়েছে।",
        corroboration_index=76.3,
        unique_original_count=4,
        local_count=4,
    )
    assert classify_event_cluster_eligibility([c_local]) == ("crisis", "unrest")


def test_llm_synthesis_fallback_preserves_outlet_citations() -> None:
    t0 = datetime(2026, 4, 2, 8, 0, tzinfo=UTC)
    c1 = _make_memory_cluster(
        event_time=t0,
        headline_en="KNF attack on BGB camp in Ruma",
        headline_bn="রুমায় বিজিবি ক্যাম্পে কেএনএফ হামলা",
        summary_en=(
            "Armed KNF members attacked a BGB post in Ruma [Prothom Alo]. Local residents fled."
        ),
        summary_bn="রুমায় বিজিবি ক্যাম্পে কেএনএফ সদস্যরা হামলা চালিয়েছে [প্রথম আলো]। স্থানীয়রা সরে গেছেন।",
        fact_attributions=[
            {
                "claim_en": "KNF attacked the Ruma post.",
                "claim_bn": "কেএনএফ রুমা পোস্টে হামলা চালিয়েছে।",
                "outlet_ids": ["prothom-alo"],
            }
        ],
    )
    c2 = _make_memory_cluster(
        event_time=t0 + timedelta(days=1),
        headline_en="Joint Army-BGB combing operation launched in Bandarban",
        headline_bn="বান্দরবানে সেনাবাহিনী ও বিজিবির যৌথ চিরুনি অভিযান",
        summary_en=(
            "Army and BGB launched a joint combing operation [The Daily Star]. "
            "Checkpoints are active."
        ),
        summary_bn="সেনাবাহিনী ও বিজিবি যৌথ চিরুনি অভিযান শুরু করেছে [ডেইলি স্টার]।",
        fact_attributions=[
            {
                "claim_en": "Joint forces began combing operations.",
                "claim_bn": "যৌথ বাহিনী চিরুনি অভিযান শুরু করেছে।",
                "outlet_ids": ["daily-star"],
            }
        ],
    )

    title_en, title_bn, sum_en, sum_bn, claims = synthesize_event_dossier_fallback(
        [c2, c1],
        outlet_names_by_cluster={c1.id: ["Prothom Alo"], c2.id: ["The Daily Star"]},
    )
    assert title_en == c2.headline_en
    assert title_bn == c2.headline_bn
    assert "[Prothom Alo]" in sum_en
    assert "[The Daily Star]" in sum_en
    assert "[প্রথম আলো]" in sum_bn
    assert "[ডেইলি স্টার]" in sum_bn
    assert len(claims) == 2


async def test_single_breaking_crisis_and_centroid_fallback_attachment(seeded_db: None) -> None:
    _ = seeded_db
    from zoneinfo import ZoneInfo

    bst = ZoneInfo("Asia/Dhaka")
    now = datetime.now(UTC)
    day3_time = now
    day2_bst = (now.astimezone(bst) - timedelta(days=1)).replace(
        hour=12, minute=0, second=0, microsecond=0
    )
    day2_time = day2_bst.astimezone(UTC)
    day1_time = (day2_bst - timedelta(days=1)).astimezone(UTC)

    c1_id = uuid.uuid4()
    c2_id = uuid.uuid4()
    c3_id = uuid.uuid4()
    created_cluster_ids = [c1_id, c2_id, c3_id]
    created_event_ids: list[uuid.UUID] = []

    base_vec = _unit_vec(10)
    # Cosine similarity with base_vec: 1 / sqrt(1 + 0.55^2) ~= 0.876 >= 0.76
    followup_vec = _unit_vec(10, 11, 0.55)
    briefing_vec = _unit_vec(10, 12, 0.50)

    try:
        async with AsyncSessionLocal() as session:
            outlets = (
                (await session.execute(select(Outlet).where(Outlet.is_active.is_(True)).limit(4)))
                .scalars()
                .all()
            )
            assert len(outlets) >= 4

        # Day 1: single severe crisis cluster with 4 original outlets (>=1 Tier-1)
        async with AsyncSessionLocal() as session:
            async with session.begin():
                c1 = NewsCluster(
                    id=c1_id,
                    district_id="BD2003",
                    location_precision="District-wide",
                    geom="SRID=4326;POINT(92.2194 22.1953)",
                    category="crime",
                    content_type="news",
                    is_travel_alert=True,
                    event_time=day1_time,
                    event_time_confidence="high",
                    published_time=day1_time,
                    headline_en="KNF gunfight and hostage crisis at Bandarban BGB post",
                    headline_bn="বান্দরবানে বিজিবি ক্যাম্পে কেএনএফ গোলাগুলি ও জিম্মি সংকট",
                    summary_en=(
                        "KNF fighters attacked a BGB post in Bandarban causing casualties "
                        "[Prothom Alo]."
                    ),
                    summary_bn="বান্দরবানে বিজিবি ক্যাম্পে কেএনএফ হামলা চালিয়েছে [প্রথম আলো]।",
                    corroboration_index=Decimal("76.30"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 4,
                        "local_count": 0,
                        "unique_original_count": 4,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[
                        {
                            "claim_en": "KNF attacked BGB post in Bandarban.",
                            "claim_bn": "বান্দরবানে বিজিবি ক্যাম্পে কেএনএফ হামলা।",
                            "outlet_ids": [outlets[0].id],
                        }
                    ],
                    centroid_embedding=base_vec,
                    mentioned_district_ids=["BD2003"],
                    cluster_languages=["en", "bn"],
                    is_seeded_mock=False,
                )
                session.add(c1)
                await session.flush()
                session.add(
                    NewsClusterVector(cluster_id=c1_id, centroid_embedding=base_vec)
                )

                for idx, outlet in enumerate(outlets[:4]):
                    session.add(
                        NewsArticle(
                            id=uuid.uuid4(),
                            outlet_id=outlet.id,
                            url=f"https://example.test/c1-{c1_id}-{idx}",
                            title=f"Bandarban KNF report {idx}",
                            title_norm=f"bandarban knf report {idx}",
                            body="KNF attack in Bandarban BGB post.",
                            body_norm="knf attack in bandarban bgb post",
                            language=outlet.language,
                            published_time=day1_time,
                            minhash_sig=b"\x00" * 16,
                            cluster_id=c1_id,
                            is_wire_duplicate=False,
                            pipeline_status="completed",
                        )
                    )

            async with session.begin():
                stats1 = await sync_developing_events(
                    session, now_utc=day1_time + timedelta(hours=1), allow_llm=False
                )
                assert stats1["promoted_events"] >= 1

            async with session.begin():
                c1_ref = (
                    await session.execute(select(NewsCluster).where(NewsCluster.id == c1_id))
                ).scalar_one()
                assert c1_ref.developing_event_id is not None
                ev_id = c1_ref.developing_event_id
                created_event_ids.append(ev_id)
                ev = (
                    await session.execute(
                        select(DevelopingEvent).where(DevelopingEvent.id == ev_id)
                    )
                ).scalar_one()
                assert ev.sensitivity_tier == "crisis"
                assert ev.status == "developing"
                assert ev.is_approved is False
                assert ev.unique_original_sources_count == 4

                # Newly drafted unapproved event must NOT emit public SSE outbox rows.
                unapproved_outbox = (
                    await session.execute(
                        select(RealtimeOutbox).where(
                            RealtimeOutbox.event_type == "developing_event_upserted",
                            RealtimeOutbox.payload["id"].astext == str(ev_id),
                        )
                    )
                ).scalars().all()
                assert unapproved_outbox == []

                # Once approved, emitting outbox carries required contract keys.
                from app.pipeline.developing_events import _emit_event_outbox

                ev.is_approved = True
                await session.flush()
                await _emit_event_outbox(session, ev, [c1_ref], [], retired=False)
                ob = (
                    await session.execute(
                        select(RealtimeOutbox)
                        .where(
                            RealtimeOutbox.event_type == "developing_event_upserted",
                            RealtimeOutbox.payload["id"].astext == str(ev_id),
                        )
                        .order_by(RealtimeOutbox.seq.desc())
                        .limit(1)
                    )
                ).scalar_one()
                assert ob.payload["id"] == str(ev_id)
                required_keys = {
                    "status",
                    "sensitivity_tier",
                    "title_en",
                    "title_bn",
                    "situation_summary_en",
                    "situation_summary_bn",
                    "cluster_count",
                    "distinct_bst_days",
                    "unique_original_sources_count",
                    "started_at",
                    "last_development_at",
                    "sources",
                    "recent_steps",
                }
                assert required_keys.issubset(ob.payload.keys())

        # Day 2 (overlapping district, parent=None) + Day 3 (National briefing, parent=None)
        async with AsyncSessionLocal() as session:
            async with session.begin():
                c2 = NewsCluster(
                    id=c2_id,
                    parent_cluster_id=None,
                    district_id="BD2003",
                    location_precision="District-wide",
                    geom="SRID=4326;POINT(92.2194 22.1953)",
                    category="crime",
                    content_type="news",
                    is_travel_alert=True,
                    event_time=day2_time,
                    event_time_confidence="high",
                    published_time=day2_time,
                    headline_en="Army and BGB combing operation continues in Bandarban against KNF",
                    headline_bn="বান্দরবানে কেএনএফ বিরোধী যৌথ অভিযান অব্যাহত",
                    summary_en="Joint forces expanded raids in Bandarban [The Daily Star].",
                    summary_bn="বান্দরবানে যৌথ বাহিনীর অভিযান জোরদার [ডেইলি স্টার]।",
                    corroboration_index=Decimal("81.00"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 1,
                        "local_count": 0,
                        "unique_original_count": 1,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                    centroid_embedding=followup_vec,
                    mentioned_district_ids=["BD2003"],
                    cluster_languages=["en", "bn"],
                    is_seeded_mock=False,
                )
                c3 = NewsCluster(
                    id=c3_id,
                    parent_cluster_id=None,
                    district_id=None,
                    location_precision="National",
                    geom=None,
                    category="crime",
                    content_type="news",
                    is_travel_alert=False,
                    event_time=day3_time,
                    event_time_confidence="high",
                    published_time=day3_time,
                    headline_en="Dhaka ISPR briefing on Bandarban KNF security operations",
                    headline_bn="বান্দরবানে কেএনএফ অভিযান নিয়ে ঢাকায় আইএসপিআর ব্রিফিং",
                    summary_en=(
                        "ISPR briefed reporters on Bandarban security operations [Prothom Alo]."
                    ),
                    summary_bn="বান্দরবানের নিরাপত্তা অভিযান নিয়ে আইএসপিআর ব্রিফ করেছে [প্রথম আলো]।",
                    corroboration_index=Decimal("84.00"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 1,
                        "local_count": 0,
                        "unique_original_count": 1,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                    centroid_embedding=briefing_vec,
                    mentioned_district_ids=["BD2003"],
                    cluster_languages=["en", "bn"],
                    is_seeded_mock=False,
                )
                session.add_all([c2, c3])
                await session.flush()
                session.add_all(
                    [
                        NewsClusterVector(cluster_id=c2_id, centroid_embedding=followup_vec),
                        NewsClusterVector(cluster_id=c3_id, centroid_embedding=briefing_vec),
                    ]
                )

                # Reuse outlets[0] on Day 3 to verify deduplicated outlet counting across days!
                session.add_all(
                    [
                        NewsArticle(
                            id=uuid.uuid4(),
                            outlet_id=outlets[0].id,
                            url=f"https://example.test/c3-{c3_id}",
                            title="ISPR Bandarban KNF briefing",
                            title_norm="ispr bandarban knf briefing",
                            body="ISPR briefed on Bandarban KNF operation.",
                            body_norm="ispr briefed on bandarban knf operation",
                            language=outlets[0].language,
                            published_time=day3_time,
                            minhash_sig=b"\x00" * 16,
                            cluster_id=c3_id,
                            is_wire_duplicate=False,
                            pipeline_status="completed",
                        ),
                    ]
                )

            async with session.begin():
                stats2 = await sync_developing_events(session, now_utc=now, allow_llm=False)
                assert stats2["attached_clusters"] >= 2

            async with session.begin():
                c2_ref = (
                    await session.execute(select(NewsCluster).where(NewsCluster.id == c2_id))
                ).scalar_one()
                c3_ref = (
                    await session.execute(select(NewsCluster).where(NewsCluster.id == c3_id))
                ).scalar_one()
                assert c2_ref.developing_event_id == created_event_ids[0]
                assert c3_ref.developing_event_id == created_event_ids[0]
                ev = (
                    await session.execute(
                        select(DevelopingEvent).where(DevelopingEvent.id == created_event_ids[0])
                    )
                ).scalar_one()
                assert ev.cluster_count == 3
                assert ev.distinct_bst_days == 3
                # outlets[0] appeared on Day 1 and Day 3 -> 4 unique original outlets total
                assert ev.unique_original_sources_count == 4
    finally:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await session.execute(
                    delete(NewsArticle).where(NewsArticle.cluster_id.in_(created_cluster_ids))
                )
                await session.execute(
                    delete(NewsCluster).where(NewsCluster.id.in_(created_cluster_ids))
                )
                if created_event_ids:
                    await session.execute(
                        delete(DevelopingEvent).where(DevelopingEvent.id.in_(created_event_ids))
                    )
                    await session.execute(
                        delete(RealtimeOutbox).where(
                            RealtimeOutbox.event_type.in_(
                                ("developing_event_upserted", "developing_event_retired")
                            ),
                            RealtimeOutbox.payload["id"].astext.in_(
                                [str(eid) for eid in created_event_ids]
                            ),
                        )
                    )


async def test_lifecycle_transitions_and_operator_locks_respected(seeded_db: None) -> None:
    _ = seeded_db
    now = datetime.now(UTC)
    ev_id = uuid.uuid4()
    ev_retired_id = uuid.uuid4()
    c1_id = uuid.uuid4()
    c_locked_id = uuid.uuid4()
    created_ev_ids = [ev_id, ev_retired_id]
    created_cluster_ids = [c1_id, c_locked_id]

    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                ev = DevelopingEvent(
                    id=ev_id,
                    status="developing",
                    sensitivity_tier="crisis",
                    primary_category="crime",
                    alert_category="law_enforcement",
                    title_en="Operator Title",
                    title_bn="অপারেটর শিরোনাম",
                    situation_summary_en="Operator Summary [Prothom Alo].",
                    situation_summary_bn="অপারেটর সারাংশ [প্রথম আলো]।",
                    fact_attributions=[],
                    primary_district_id="BD2003",
                    affected_district_ids=["BD2003"],
                    cluster_count=1,
                    distinct_bst_days=1,
                    unique_original_sources_count=4,
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 4,
                        "local_count": 0,
                        "unique_original_count": 4,
                        "syndicated_duplicate_count": 0,
                    },
                    max_corroboration_index=Decimal("80.00"),
                    spotlight_score=Decimal("1000.00"),
                    started_at=now - timedelta(hours=50),
                    last_development_at=now - timedelta(hours=49),
                    centroid_embedding=_unit_vec(20),
                    entity_anchors=["bandarban", "knf"],
                    is_manual_title=True,
                    is_manual_summary=True,
                )
                ev_retired = DevelopingEvent(
                    id=ev_retired_id,
                    status="archived",
                    sensitivity_tier="crisis",
                    primary_category="crime",
                    title_en="Retired Event",
                    title_bn="অবসরপ্রাপ্ত",
                    situation_summary_en="Retired",
                    situation_summary_bn="অবসরপ্রাপ্ত",
                    fact_attributions=[],
                    affected_district_ids=[],
                    cluster_count=1,
                    distinct_bst_days=1,
                    unique_original_sources_count=4,
                    coverage_breakdown={},
                    max_corroboration_index=Decimal("70.00"),
                    spotlight_score=Decimal("0.00"),
                    started_at=now - timedelta(hours=2),
                    last_development_at=now - timedelta(hours=1),
                    is_force_retired=True,
                )
                session.add_all([ev, ev_retired])
                await session.flush()

                c1 = NewsCluster(
                    id=c1_id,
                    developing_event_id=ev_id,
                    district_id="BD2003",
                    location_precision="District-wide",
                    geom="SRID=4326;POINT(92.2194 22.1953)",
                    category="crime",
                    content_type="news",
                    is_travel_alert=True,
                    event_time=now - timedelta(hours=49),
                    event_time_confidence="high",
                    published_time=now - timedelta(hours=49),
                    headline_en="Auto headline should not overwrite manual",
                    headline_bn="স্বয়ংক্রিয় শিরোনাম",
                    summary_en="Auto summary [Daily Star].",
                    summary_bn="স্বয়ংক্রিয় সারাংশ।",
                    corroboration_index=Decimal("80.00"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 4,
                        "local_count": 0,
                        "unique_original_count": 4,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                    centroid_embedding=_unit_vec(20),
                )
                c_locked = NewsCluster(
                    id=c_locked_id,
                    developing_event_id=None,
                    event_membership_locked=True,
                    district_id="BD2003",
                    location_precision="District-wide",
                    geom="SRID=4326;POINT(92.2194 22.1953)",
                    category="crime",
                    content_type="news",
                    is_travel_alert=True,
                    event_time=now - timedelta(hours=1),
                    event_time_confidence="high",
                    published_time=now - timedelta(hours=1),
                    headline_en="Locked cluster in Bandarban KNF",
                    headline_bn="লকড ক্লাস্টার",
                    summary_en="Locked summary.",
                    summary_bn="লকড সারাংশ।",
                    corroboration_index=Decimal("80.00"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 4,
                        "local_count": 0,
                        "unique_original_count": 4,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                    centroid_embedding=_unit_vec(20),
                )
                session.add_all([c1, c_locked])

            # 49h quiet -> monitoring; manual locks preserved; locked cluster untouched
            async with session.begin():
                with patch(
                    "app.pipeline.developing_events.synthesize_event_dossier_llm",
                    new=AsyncMock(
                        return_value=("LLM Title", "LLM BN", "LLM Sum", "LLM Sum BN", [])
                    ),
                ):
                    await sync_developing_events(session, now_utc=now, allow_llm=True)

            async with session.begin():
                ev_ref = (
                    await session.execute(
                        select(DevelopingEvent).where(DevelopingEvent.id == ev_id)
                    )
                ).scalar_one()
                assert ev_ref.status == "monitoring"
                assert ev_ref.title_en == "Operator Title"
                assert ev_ref.title_bn == "অপারেটর শিরোনাম"
                assert ev_ref.situation_summary_en == "Operator Summary [Prothom Alo]."
                assert ev_ref.situation_summary_bn == "অপারেটর সারাংশ [প্রথম আলো]।"

                c_locked_ref = (
                    await session.execute(select(NewsCluster).where(NewsCluster.id == c_locked_id))
                ).scalar_one()
                assert c_locked_ref.developing_event_id is None

                ev_ret_ref = (
                    await session.execute(
                        select(DevelopingEvent).where(DevelopingEvent.id == ev_retired_id)
                    )
                ).scalar_one()
                assert ev_ret_ref.status == "archived"

                # 15d quiet -> archived + developing_event_retired
                await recompute_event_aggregates(
                    session,
                    ev_ref,
                    now_utc=now + timedelta(days=15),
                    allow_llm=False,
                )
                assert ev_ref.status == "archived"
    finally:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await session.execute(
                    delete(NewsCluster).where(NewsCluster.id.in_(created_cluster_ids))
                )
                await session.execute(
                    delete(DevelopingEvent).where(DevelopingEvent.id.in_(created_ev_ids))
                )
                await session.execute(
                    delete(RealtimeOutbox).where(
                        RealtimeOutbox.event_type.in_(
                            ("developing_event_upserted", "developing_event_retired")
                        ),
                        RealtimeOutbox.payload["id"].astext.in_(
                            [str(eid) for eid in created_ev_ids]
                        ),
                    )
                )


def test_vectorized_step_a2_matches_scalar_cluster_matching() -> None:
    """Vectorized Step A2 helper matches _cluster_matches_active_event across full 13-tuples."""
    from app.pipeline.developing_events import (
        _cluster_matches_active_event,
        _match_unattached_clusters_to_events_sync,
    )

    now = datetime.now(UTC)
    c_overlap = _make_memory_cluster(
        category="transport",
        district_id="BD2003",
        location_precision="District-wide",
        headline_en="Gas explosion in Chattogram factory",
        summary_en="Chattogram factory gas explosion injured workers.",
        event_time=now,
    )
    c_overlap.centroid_embedding = _unit_vec(1, 2, 0.2)

    c_national = _make_memory_cluster(
        category="economy",
        district_id=None,
        location_precision="National",
        headline_en="Bangladesh Bank policy rate update",
        summary_en="Bangladesh Bank raised policy rate.",
        event_time=now,
    )
    c_national.centroid_embedding = _unit_vec(5)

    c_no_entity = _make_memory_cluster(
        category="transport",
        district_id="BD2003",
        location_precision="District-wide",
        headline_en="Unrelated local report",
        summary_en="Nothing matching here.",
        event_time=now,
    )
    c_no_entity.centroid_embedding = _unit_vec(1)

    c_cat_mismatch = _make_memory_cluster(
        category="sports",
        district_id="BD2003",
        location_precision="District-wide",
        headline_en="Gas explosion in Chattogram factory",
        summary_en="Chattogram factory gas explosion injured workers.",
        event_time=now,
    )
    c_cat_mismatch.centroid_embedding = _unit_vec(1, 2, 0.2)

    c_root_drift = _make_memory_cluster(
        category="transport",
        district_id="BD2003",
        location_precision="District-wide",
        headline_en="Gas explosion in Chattogram port",
        summary_en="Chattogram port gas explosion update.",
        event_time=now,
    )
    c_root_drift.centroid_embedding = _unit_vec(8, 9, 0.2)

    c_stale_decay = _make_memory_cluster(
        category="transport",
        district_id="BD2003",
        location_precision="District-wide",
        headline_en="Gas explosion in Chattogram depot",
        summary_en="Chattogram depot gas explosion follow-up.",
        event_time=now,
    )
    c_stale_decay.centroid_embedding = _unit_vec(11, 12, 0.45)

    root_id_overlap = uuid.uuid4()
    root_id_drift = uuid.uuid4()
    root_id_stale = uuid.uuid4()
    centroid_by_cluster_id: dict[uuid.UUID, list[float]] = {
        root_id_overlap: _unit_vec(1),
        root_id_drift: _unit_vec(9),  # cos with _unit_vec(8, 9, 0.2) ~= 0.196 < 0.70
        root_id_stale: _unit_vec(11),
    }

    ev_overlap = DevelopingEvent(
        id=uuid.uuid4(),
        status="developing",
        sensitivity_tier="crisis",
        primary_category="transport",
        primary_district_id="BD2003",
        title_en="Chattogram blast",
        title_bn="চট্টগ্রাম বিস্ফোরণ",
        situation_summary_en="Summary",
        situation_summary_bn="সারাংশ",
        fact_attributions=[],
        affected_district_ids=["BD2003"],
        started_at=now,
        last_development_at=now,
        root_cluster_id=root_id_overlap,
        centroid_embedding=_unit_vec(1),
        entity_anchors=["chattogram", "gas"],
    )
    ev_national = DevelopingEvent(
        id=uuid.uuid4(),
        status="developing",
        sensitivity_tier="trending",
        primary_category="economy",
        primary_district_id=None,
        title_en="BB rate",
        title_bn="ব্যাংক হার",
        situation_summary_en="Summary",
        situation_summary_bn="সারাংশ",
        fact_attributions=[],
        affected_district_ids=[],
        started_at=now,
        last_development_at=now,
        root_cluster_id=None,
        centroid_embedding=_unit_vec(5),
        entity_anchors=["bank", "policy"],
    )
    ev_drift = DevelopingEvent(
        id=uuid.uuid4(),
        status="developing",
        sensitivity_tier="crisis",
        primary_category="transport",
        primary_district_id="BD2003",
        title_en="Chattogram port gas blast",
        title_bn="চট্টগ্রাম বন্দরে গ্যাস বিস্ফোরণ",
        situation_summary_en="Summary",
        situation_summary_bn="সারাংশ",
        fact_attributions=[],
        affected_district_ids=["BD2003"],
        started_at=now,
        last_development_at=now,
        root_cluster_id=root_id_drift,
        centroid_embedding=_unit_vec(8, 9, 0.2),
        entity_anchors=["chattogram", "gas"],
    )
    ev_stale = DevelopingEvent(
        id=uuid.uuid4(),
        status="developing",
        sensitivity_tier="crisis",
        primary_category="transport",
        primary_district_id="BD2003",
        title_en="Chattogram depot gas blast",
        title_bn="চট্টগ্রাম ডিপোতে গ্যাস বিস্ফোরণ",
        situation_summary_en="Summary",
        situation_summary_bn="সারাংশ",
        fact_attributions=[],
        affected_district_ids=["BD2003"],
        started_at=now - timedelta(days=12),
        last_development_at=now - timedelta(days=10),
        root_cluster_id=root_id_stale,
        centroid_embedding=_unit_vec(11),
        entity_anchors=["chattogram", "gas"],
    )

    clusters = [
        c_overlap,
        c_national,
        c_no_entity,
        c_cat_mismatch,
        c_root_drift,
        c_stale_decay,
    ]
    events = [ev_overlap, ev_national, ev_drift, ev_stale]

    expected: list[tuple[int, int]] = []
    for c_idx, c in enumerate(clusters):
        best_ev_idx: int | None = None
        best_sim = -1.0
        for ev_idx, ev in enumerate(events):
            root_vec = (
                centroid_by_cluster_id.get(ev.root_cluster_id)
                if ev.root_cluster_id is not None
                else None
            )
            sim = _cluster_matches_active_event(
                c, ev, root_medoid_embedding=root_vec
            )
            if sim is not None and sim > best_sim:
                best_sim = sim
                best_ev_idx = ev_idx
        if best_ev_idx is not None:
            expected.append((c_idx, best_ev_idx))

    cluster_snaps = [
        (
            idx,
            c.centroid_embedding,
            {d for d in [c.district_id, *(c.mentioned_district_ids or [])] if d},
            (c.location_precision == "National") or (c.district_id == "BD3026"),
            c.headline_en or "",
            c.headline_bn or "",
            c.summary_en or "",
            c.summary_bn or "",
            c.subcategory or "",
            c.category or "",
            c.event_time,
            c.district_id,
            tuple(c.mentioned_district_ids or ()),
        )
        for idx, c in enumerate(clusters)
    ]
    event_snaps = [
        (
            ev_idx,
            ev.centroid_embedding,
            set(ev.affected_district_ids or []),
            set(ev.entity_anchors or []),
            ev.sensitivity_tier or "",
            ev.primary_category or "",
            ev.last_development_at,
            (
                centroid_by_cluster_id.get(ev.root_cluster_id)
                if ev.root_cluster_id is not None
                else None
            ),
            ev.title_en or "",
            ev.title_bn or "",
            ev.situation_summary_en or "",
            ev.situation_summary_bn or "",
            ev.primary_district_id,
        )
        for ev_idx, ev in enumerate(events)
    ]
    actual = _match_unattached_clusters_to_events_sync(cluster_snaps, event_snaps)
    assert expected == [(0, 0), (1, 1)]
    assert actual == expected


def test_event_dossier_snapshot_15_steps_includes_origin_and_latest() -> None:
    """15-step event snapshot keeps Step 1, Step 15, latest 6, and top-corr middle steps."""
    from app.pipeline.developing_events import _build_event_dossier_snapshots

    t0 = datetime(2026, 4, 1, 6, 0, tzinfo=UTC)
    clusters = [
        _make_memory_cluster(
            event_time=t0 + timedelta(days=idx),
            headline_en=f"Step {idx + 1} EN",
            headline_bn=f"ধাপ {idx + 1} BN",
            corroboration_index=95.0 if idx in (2, 5) else 40.0 + idx,
        )
        for idx in range(15)
    ]

    steps = _build_event_dossier_snapshots(clusters, {"BD2003": "Bandarban"})
    assert len(steps) == 12
    headlines = [s.headline_en for s in steps]
    assert headlines[0] == "Step 1 EN"
    assert headlines[-1] == "Step 15 EN"
    assert "Step 3 EN" in headlines
    assert "Step 6 EN" in headlines
    # Latest 6 (steps 10..15) are all preserved in chronological order
    assert headlines[-6:] == [f"Step {i} EN" for i in range(10, 16)]


def test_parse_event_synthesis_output_localizes_bn_tags_instead_of_stripping() -> None:
    """[English Outlet] and [outlet_id] in situation_summary_bn map to [Bangla Outlet]."""
    from app.pipeline.developing_events import (
        EventDossierInput,
        EventTimelineStepSnapshot,
        _build_batch_event_prompt,
        _build_single_event_prompt,
        _LlmEventSynthesis,
        _parse_event_synthesis_output,
    )

    dossier = EventDossierInput(
        event_id=uuid.uuid4(),
        sensitivity_tier="crisis",
        primary_category="weather_disaster",
        steps=[
            EventTimelineStepSnapshot(
                day_no=1,
                date_iso="2026-04-02",
                loc_name="Sylhet",
                headline_en="Sylhet flood rises",
                headline_bn="সিলেটে বন্যা বৃদ্ধি",
                summary_en="Rivers crossed danger mark [Prothom Alo].",
                summary_bn="নদীর পানি বিপৎসীমা ছাড়িয়েছে [প্রথম আলো]।",
            )
        ],
        sources=[
            {
                "outlet_id": "prothom-alo",
                "outlet_name_en": "Prothom Alo",
                "outlet_name_bn": "প্রথম আলো",
            },
            {
                "outlet_id": "daily-star",
                "outlet_name_en": "The Daily Star",
                "outlet_name_bn": "ডেইলি স্টার",
            },
        ],
        latest_headline_en="Sylhet flood rises",
        latest_headline_bn="সিলেটে বন্যা বৃদ্ধি",
    )

    single_prompt = _build_single_event_prompt(dossier)
    batch_prompt = _build_batch_event_prompt([("0", dossier)])
    assert "Prothom Alo (প্রথম আলো)" in single_prompt
    assert "Prothom Alo (প্রথম আলো)" in batch_prompt

    parsed = _LlmEventSynthesis(
        title_en="Sylhet Flood Crisis",
        title_bn="সিলেট বন্যা সংকট",
        situation_summary_en="Rivers overflowed [Prothom Alo] [The Daily Star].",
        situation_summary_bn="নদীর পানি উপচে পড়েছে [Prothom Alo] [daily-star]।",
        claims=[],
    )
    _, _, sum_en, sum_bn, _ = _parse_event_synthesis_output(parsed, dossier)
    assert "[Prothom Alo]" in sum_en and "[The Daily Star]" in sum_en
    assert "[প্রথম আলো]" in sum_bn
    assert "[ডেইলি স্টার]" in sum_bn
    assert "[Prothom Alo]" not in sum_bn


async def test_resolved_event_skipped_and_llm_failure_allows_retry(seeded_db: None) -> None:
    """Resolved events stay skipped; LLM failure allows retry without rev churn."""
    _ = seeded_db
    now = datetime.now(UTC).replace(microsecond=0)
    ev_resolved_id = uuid.uuid4()
    ev_retry_id = uuid.uuid4()
    c_res_id = uuid.uuid4()
    c_retry_id = uuid.uuid4()

    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                ev_resolved = DevelopingEvent(
                    id=ev_resolved_id,
                    status="resolved",
                    sensitivity_tier="crisis",
                    primary_category="crime",
                    title_en="Resolved Crisis",
                    title_bn="সমাধানকৃত সংকট",
                    situation_summary_en="Resolved summary [Prothom Alo].",
                    situation_summary_bn="সমাধানকৃত সারাংশ [প্রথম আলো]।",
                    fact_attributions=[],
                    affected_district_ids=["BD2003"],
                    cluster_count=1,
                    distinct_bst_days=1,
                    unique_original_sources_count=4,
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 4,
                        "local_count": 0,
                        "unique_original_count": 4,
                        "syndicated_duplicate_count": 0,
                    },
                    max_corroboration_index=Decimal("82.00"),
                    spotlight_score=Decimal("0.00"),
                    started_at=now - timedelta(hours=5),
                    last_development_at=now - timedelta(hours=3),
                    updated_at=now - timedelta(hours=4),
                )
                ev_retry = DevelopingEvent(
                    id=ev_retry_id,
                    status="developing",
                    sensitivity_tier="crisis",
                    primary_category="crime",
                    title_en="Existing EN Title",
                    title_bn="",
                    situation_summary_en="Existing EN Summary [Prothom Alo].",
                    situation_summary_bn="",
                    fact_attributions=[],
                    affected_district_ids=["BD2003"],
                    cluster_count=1,
                    distinct_bst_days=1,
                    unique_original_sources_count=4,
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 4,
                        "local_count": 0,
                        "unique_original_count": 4,
                        "syndicated_duplicate_count": 0,
                    },
                    max_corroboration_index=Decimal("82.00"),
                    spotlight_score=Decimal("1050.00"),
                    started_at=now - timedelta(hours=4),
                    last_development_at=now - timedelta(hours=2),
                    updated_at=now - timedelta(hours=3),
                    current_revision_no=1,
                )
                session.add_all([ev_resolved, ev_retry])
                await session.flush()

                c_res = NewsCluster(
                    id=c_res_id,
                    developing_event_id=ev_resolved_id,
                    district_id="BD2003",
                    location_precision="District-wide",
                    geom="SRID=4326;POINT(92.2194 22.1953)",
                    category="crime",
                    content_type="news",
                    is_travel_alert=True,
                    event_time=now - timedelta(hours=3),
                    event_time_confidence="high",
                    published_time=now - timedelta(hours=3),
                    headline_en="Updated resolved cluster",
                    headline_bn="হালনাগাদ ক্লাস্টার",
                    summary_en="Updated [Prothom Alo].",
                    summary_bn="হালনাগাদ [প্রথম আলো]।",
                    corroboration_index=Decimal("82.00"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 4,
                        "local_count": 0,
                        "unique_original_count": 4,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                    updated_at=now - timedelta(minutes=10),
                )
                c_retry = NewsCluster(
                    id=c_retry_id,
                    developing_event_id=ev_retry_id,
                    district_id="BD2003",
                    location_precision="District-wide",
                    geom="SRID=4326;POINT(92.2194 22.1953)",
                    category="crime",
                    content_type="news",
                    is_travel_alert=True,
                    event_time=now - timedelta(hours=2),
                    event_time_confidence="high",
                    published_time=now - timedelta(hours=2),
                    headline_en="Retry cluster EN",
                    headline_bn="পুনঃচেষ্টা শিরোনাম",
                    summary_en="Retry summary [Prothom Alo].",
                    summary_bn="পুনঃচেষ্টা সারাংশ [প্রথম আলো]।",
                    corroboration_index=Decimal("82.00"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 4,
                        "local_count": 0,
                        "unique_original_count": 4,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                    updated_at=now - timedelta(minutes=5),
                )
                session.add_all([c_res, c_retry])

            # Tick 1: LLM fails (returns None) -> resolved untouched, retry stays dirty with rev=1
            llm_mock_fail = AsyncMock(return_value=None)
            async with session.begin():
                with patch(
                    "app.pipeline.developing_events.synthesize_event_dossier_llm",
                    new=llm_mock_fail,
                ):
                    await sync_developing_events(session, now_utc=now, allow_llm=True)

            # Resolved event must never trigger synthesis or upserted outbox
            called_event_ids = {call.args[1].id for call in llm_mock_fail.call_args_list}
            assert ev_resolved_id not in called_event_ids
            assert ev_retry_id in called_event_ids

            async with session.begin():
                outbox_res = (
                    await session.execute(
                        select(RealtimeOutbox).where(
                            RealtimeOutbox.event_type == "developing_event_upserted",
                            RealtimeOutbox.payload["id"].astext == str(ev_resolved_id),
                        )
                    )
                ).scalars().all()
                assert outbox_res == []

                ev_retry_after_fail = (
                    await session.execute(
                        select(DevelopingEvent).where(DevelopingEvent.id == ev_retry_id)
                    )
                ).scalar_one()
                assert ev_retry_after_fail.current_revision_no == 1
                assert ev_retry_after_fail.updated_at < c_retry.updated_at

            # Tick 2: LLM recovers -> retries ev_retry, populates BN, and advances revision once
            llm_mock_ok = AsyncMock(
                return_value=(
                    "LLM Retried Title",
                    "এলএলএম শিরোনাম",
                    "LLM Summary [Prothom Alo].",
                    "এলএলএম সারাংশ [প্রথম আলো]।",
                    [],
                )
            )
            async with session.begin():
                with patch(
                    "app.pipeline.developing_events.synthesize_event_dossier_llm",
                    new=llm_mock_ok,
                ):
                    await sync_developing_events(
                        session,
                        now_utc=now + timedelta(minutes=2),
                        allow_llm=True,
                    )

            async with session.begin():
                ev_retry_ok = (
                    await session.execute(
                        select(DevelopingEvent).where(DevelopingEvent.id == ev_retry_id)
                    )
                ).scalar_one()
                assert ev_retry_ok.title_bn == "এলএলএম শিরোনাম"
                assert ev_retry_ok.situation_summary_bn == "এলএলএম সারাংশ [প্রথম আলো]।"
                assert ev_retry_ok.current_revision_no == 2
    finally:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await session.execute(
                    delete(NewsCluster).where(NewsCluster.id.in_([c_res_id, c_retry_id]))
                )
                await session.execute(
                    delete(DevelopingEvent).where(
                        DevelopingEvent.id.in_([ev_resolved_id, ev_retry_id])
                    )
                )
                await session.execute(
                    delete(RealtimeOutbox).where(
                        RealtimeOutbox.payload["id"].astext.in_(
                            [str(ev_resolved_id), str(ev_retry_id)]
                        )
                    )
                )


async def test_aggregate_sources_keeps_24_and_outbox_caps_12() -> None:
    """_aggregate_cluster_source_stats keeps up to 24 prioritized sources; outbox caps at 12."""
    from types import SimpleNamespace

    from app.pipeline.developing_events import (
        _aggregate_cluster_source_stats,
        _build_event_outbox_summary,
    )

    t0 = datetime(2026, 4, 1, 6, 0, tzinfo=UTC)
    clusters = [
        _make_memory_cluster(
            event_time=t0 + timedelta(hours=i),
            headline_en=f"Cluster {i}",
            corroboration_index=95.0 if i == 5 else 50.0 + i,
        )
        for i in range(15)
    ]
    rows: list[tuple[Any, Any]] = []
    # 2 unique outlets per cluster -> 30 total unique outlets
    for i, c in enumerate(clusters):
        for j in range(2):
            oid = f"outlet-{i:02d}-{j}"
            art = SimpleNamespace(
                id=uuid.uuid4(),
                outlet_id=oid,
                cluster_id=c.id,
                language="en",
                title=f"Title {oid}",
                url=f"https://example.org/{oid}",
                published_time=t0 + timedelta(hours=i, minutes=j),
                is_wire_duplicate=False,
            )
            outlet = SimpleNamespace(
                id=oid,
                name_en=f"Outlet {i:02d}-{j}",
                name_bn=f"আউটলেট {i:02d}-{j}",
                scope="national",
            )
            rows.append((art, outlet))

    breakdown, _, dedup_sources = _aggregate_cluster_source_stats(clusters, rows)  # type: ignore[arg-type]
    assert breakdown["unique_original_count"] == 30
    assert len(dedup_sources) == 24
    kept_oids = {s["outlet_id"] for s in dedup_sources}
    # Earliest, highest-corroboration (cluster 5), and latest (cluster 14) outlets are included
    assert "outlet-00-0" in kept_oids
    assert "outlet-05-0" in kept_oids
    assert "outlet-14-1" in kept_oids

    ev = DevelopingEvent(
        id=uuid.uuid4(),
        status="developing",
        sensitivity_tier="crisis",
        primary_category="crime",
        title_en="Event",
        title_bn="ঘটনা",
        situation_summary_en="Latest [Outlet 14-1].",
        situation_summary_bn="সর্বশেষ [আউটলেট 14-1]।",
        fact_attributions=[],
        affected_district_ids=[],
        cluster_count=15,
        distinct_bst_days=1,
        unique_original_sources_count=30,
        coverage_breakdown=breakdown,
        max_corroboration_index=Decimal("95.00"),
        spotlight_score=Decimal("1000.00"),
        started_at=t0,
        last_development_at=t0 + timedelta(hours=14),
    )
    outbox_summary = await _build_event_outbox_summary(
        None,  # type: ignore[arg-type]
        ev,
        clusters,
        dedup_sources,
        districts_by_id={},
    )
    assert len(outbox_summary["sources"]) == 12
    assert any(s["outlet_id"] == "outlet-14-1" for s in outbox_summary["sources"])


async def test_step_a1_multihop_and_stops_at_locked_detached_parent(
    seeded_db: None,
) -> None:
    """Step A1 attaches multi-hop descendants but stops at locked detached parent."""
    _ = seeded_db
    now = datetime.now(UTC)
    ev_id = uuid.uuid4()
    c_root_id = uuid.uuid4()
    c_u1_id = uuid.uuid4()
    c_u2_id = uuid.uuid4()
    c_locked_id = uuid.uuid4()
    c_behind_lock_id = uuid.uuid4()
    cids = [c_root_id, c_u1_id, c_u2_id, c_locked_id, c_behind_lock_id]

    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                ev = DevelopingEvent(
                    id=ev_id,
                    status="developing",
                    sensitivity_tier="crisis",
                    primary_category="crime",
                    title_en="Root crisis event",
                    title_bn="মূল সংকট ঘটনা",
                    situation_summary_en="Summary [Prothom Alo].",
                    situation_summary_bn="সারাংশ [প্রথম আলো]।",
                    fact_attributions=[],
                    affected_district_ids=["BD2003"],
                    started_at=now - timedelta(hours=6),
                    last_development_at=now - timedelta(hours=5),
                    entity_anchors=["bandarban"],
                )
                session.add(ev)
                await session.flush()

                c_root = _make_memory_cluster(
                    cluster_id=c_root_id,
                    event_time=now - timedelta(hours=5),
                    headline_en="Root incident",
                )
                c_root.developing_event_id = ev_id
                c_u1 = _make_memory_cluster(
                    cluster_id=c_u1_id,
                    parent_cluster_id=c_root_id,
                    event_time=now - timedelta(hours=4),
                    headline_en="Unlocked child 1",
                )
                c_u2 = _make_memory_cluster(
                    cluster_id=c_u2_id,
                    parent_cluster_id=c_u1_id,
                    event_time=now - timedelta(hours=3),
                    headline_en="Unlocked grandchild 2",
                )
                c_locked = _make_memory_cluster(
                    cluster_id=c_locked_id,
                    parent_cluster_id=c_root_id,
                    event_time=now - timedelta(hours=2),
                    headline_en="Locked detached child",
                )
                c_locked.event_membership_locked = True
                c_locked.developing_event_id = None
                c_behind_lock = _make_memory_cluster(
                    cluster_id=c_behind_lock_id,
                    parent_cluster_id=c_locked_id,
                    event_time=now - timedelta(hours=1),
                    headline_en="Child behind locked detached parent",
                )
                for cl in (c_root, c_u1, c_u2, c_locked, c_behind_lock):
                    cl.geom = "SRID=4326;POINT(92.2194 22.1953)"
                session.add_all([c_root, c_u1, c_u2, c_locked, c_behind_lock])

            async with session.begin():
                await sync_developing_events(session, now_utc=now, allow_llm=False)

            async with session.begin():
                rows = {
                    c.id: c
                    for c in (
                        await session.execute(
                            select(NewsCluster).where(NewsCluster.id.in_(cids))
                        )
                    )
                    .scalars()
                    .all()
                }
                assert rows[c_u1_id].developing_event_id == ev_id
                assert rows[c_u2_id].developing_event_id == ev_id
                assert rows[c_locked_id].developing_event_id is None
                assert rows[c_behind_lock_id].developing_event_id is None
    finally:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await session.execute(delete(NewsCluster).where(NewsCluster.id.in_(cids)))
                await session.execute(delete(DevelopingEvent).where(DevelopingEvent.id == ev_id))
                await session.execute(
                    delete(RealtimeOutbox).where(
                        RealtimeOutbox.payload["id"].astext == str(ev_id)
                    )
                )


def test_step_b_groups_siblings_sharing_external_parent_cluster_id() -> None:
    """_connected_unattached_components unions siblings sharing an external (>14d) parent."""
    from app.pipeline.developing_events import _connected_unattached_components

    now = datetime.now(UTC)
    external_parent_a = uuid.uuid4()
    external_parent_b = uuid.uuid4()

    c1 = _make_memory_cluster(
        parent_cluster_id=external_parent_a,
        event_time=now - timedelta(days=2),
        headline_en="Sibling 1 of external parent A",
    )
    c2 = _make_memory_cluster(
        parent_cluster_id=external_parent_a,
        event_time=now - timedelta(days=1),
        headline_en="Sibling 2 of external parent A",
    )
    c3 = _make_memory_cluster(
        parent_cluster_id=c2.id,
        event_time=now,
        headline_en="Child of sibling 2",
    )
    c_other = _make_memory_cluster(
        parent_cluster_id=external_parent_b,
        event_time=now - timedelta(hours=3),
        headline_en="Sibling of external parent B",
    )

    comps = _connected_unattached_components([c1, c2, c3, c_other])
    assert len(comps) == 2
    assert [c.id for c in comps[0]] == [c1.id, c2.id, c3.id]
    assert [c.id for c in comps[1]] == [c_other.id]


async def test_bangla_entity_anchors_preserved_alongside_over_64_ascii_tokens() -> None:
    """Balanced anchor cap keeps Bangla anchors even with >64 ASCII tokens and long summary_en."""
    from app.pipeline.developing_events import (
        _cap_bilingual_entity_anchors,
        _cluster_matches_active_event,
    )

    now = datetime.now(UTC)
    long_en_summary = ("Details " + ("x" * 260))
    clusters = [
        _make_memory_cluster(
            category="economy",
            district_id="BD2015",
            event_time=now - timedelta(hours=5 - idx),
            headline_en=" ".join(f"TokenAlpha{idx}{k:02d}" for k in range(18)),
            headline_bn=(
                "চট্টগ্রাম ও কর্ণফুলী বন্দরে শ্রমিকদের ধর্মঘট ঘোষণা"
                if idx == 0
                else "বন্দরের আপডেট"
            ),
            summary_en=long_en_summary,
            summary_bn=(
                "আনোয়ারা ও কর্ণফুলী টার্মিনালে পণ্য খালাস বন্ধ রয়েছে।"
                if idx == 0
                else "পরিস্থিতি পর্যবেক্ষণ করা হচ্ছে।"
            ),
        )
        for idx in range(5)
    ]
    for cl in clusters:
        cl.centroid_embedding = _unit_vec(12)

    ev = DevelopingEvent(
        id=uuid.uuid4(),
        status="developing",
        sensitivity_tier="trending",
        primary_category="economy",
        title_en="",
        title_bn="",
        situation_summary_en="",
        situation_summary_bn="",
        fact_attributions=[],
        affected_district_ids=[],
        started_at=now - timedelta(hours=5),
        last_development_at=now - timedelta(hours=1),
        entity_anchors=[],
    )

    mock_session = AsyncMock()
    await recompute_event_aggregates(
        mock_session,
        ev,
        now_utc=now,
        allow_llm=False,
        preloaded_clusters=clusters,
        preloaded_source_stats=(
            {
                "international_count": 0,
                "national_count": 5,
                "local_count": 0,
                "unique_original_count": 5,
                "syndicated_duplicate_count": 0,
            },
            {cl.id: ["Prothom Alo"] for cl in clusters},
            [],
        ),
    )

    assert len(ev.entity_anchors) == 64
    bn_anchors = [t for t in ev.entity_anchors if not t.isascii()]
    assert len(bn_anchors) > 0
    assert any(t in bn_anchors for t in ("চট্টগ্রাম", "কর্ণফুলী", "আনোয়ারা"))

    balanced = _cap_bilingual_entity_anchors(
        {f"ascii{i:02d}" for i in range(70)} | {f"বাংলা{i:02d}" for i in range(40)}
    )
    assert len(balanced) == 64
    assert sum(1 for t in balanced if t.isascii()) == 32
    assert sum(1 for t in balanced if not t.isascii()) == 32

    c_bn_followup = _make_memory_cluster(
        category="economy",
        district_id="BD2015",
        event_time=now,
        headline_en="Port update",
        headline_bn="কর্ণফুলী টার্মিনালে পরিস্থিতি",
        summary_en="Short update.",
        summary_bn="কর্ণফুলী ও চট্টগ্রাম বন্দরে অচলাবস্থা অব্যাহত।",
    )
    c_bn_followup.centroid_embedding = _unit_vec(12)
    assert _cluster_matches_active_event(c_bn_followup, ev) is not None


async def test_sports_blocked_from_trending_and_trending_upgrades_to_crisis() -> None:
    """Sports cluster is excluded from trending attachment; crisis cluster upgrades trending."""
    from app.pipeline.developing_events import (
        _cluster_matches_active_event,
        _match_unattached_clusters_to_events_sync,
    )

    now = datetime.now(UTC)
    ev = DevelopingEvent(
        id=uuid.uuid4(),
        status="developing",
        sensitivity_tier="trending",
        primary_category="economy",
        title_en="Dhaka transit update",
        title_bn="ঢাকা পরিবহন আপডেট",
        situation_summary_en="Metro update [Prothom Alo].",
        situation_summary_bn="মেট্রো আপডেট [প্রথম আলো]।",
        fact_attributions=[],
        affected_district_ids=["BD3026"],
        started_at=now - timedelta(days=1),
        last_development_at=now - timedelta(hours=2),
        centroid_embedding=_unit_vec(30),
        entity_anchors=["dhaka", "metro", "transit"],
    )

    sports_cluster = _make_memory_cluster(
        district_id="BD3026",
        category="sports",
        subcategory="sports",
        event_time=now,
        headline_en="Dhaka metro sports tournament",
        summary_en="Dhaka metro transit trophy cricket match.",
    )
    sports_cluster.centroid_embedding = _unit_vec(30)

    assert _cluster_matches_active_event(sports_cluster, ev) is None
    vec_matches = _match_unattached_clusters_to_events_sync(
        [
            (
                0,
                sports_cluster.centroid_embedding,
                {"BD3026"},
                True,
                sports_cluster.headline_en,
                sports_cluster.headline_bn,
                sports_cluster.summary_en,
                sports_cluster.summary_bn,
                sports_cluster.subcategory or "",
            )
        ],
        [
            (
                0,
                ev.centroid_embedding,
                set(ev.affected_district_ids),
                set(ev.entity_anchors),
                ev.sensitivity_tier,
            )
        ],
    )
    assert vec_matches == []

    # Attaching a crisis-qualifying cluster upgrades trending -> crisis on recompute
    c1 = _make_memory_cluster(
        district_id="BD3026",
        category="economy",
        event_time=now - timedelta(days=1),
        headline_en="Dhaka transit strike begins",
        summary_en="Dhaka transit suspended.",
    )
    c2 = _make_memory_cluster(
        district_id="BD3026",
        category="crime",
        event_time=now,
        headline_en="Clashes erupt during Dhaka transit blockade, 2 killed",
        headline_bn="ঢাকা অবরোধে সংঘর্ষে ২ জন নিহত",
        summary_en="Violent clashes broke out in Dhaka leaving two dead.",
        summary_bn="ঢাকায় সংঘর্ষে ২ জন নিহত হয়েছেন।",
        corroboration_index=85.0,
    )
    mock_session = AsyncMock()
    changed = await recompute_event_aggregates(
        mock_session,
        ev,
        now_utc=now,
        allow_llm=False,
        preloaded_clusters=[c1, c2],
        preloaded_source_stats=(
            {
                "international_count": 0,
                "national_count": 6,
                "local_count": 0,
                "unique_original_count": 6,
                "syndicated_duplicate_count": 0,
            },
            {c1.id: ["Prothom Alo"], c2.id: ["Daily Star"]},
            [],
        ),
    )
    assert changed is True
    assert ev.sensitivity_tier == "crisis"


def test_step_a2_blocks_cross_category_mega_blob_and_ranks_anchors_by_salience() -> None:
    """Step A2 blocks cross-category & summary-tag bridges and ranks anchors by salience."""
    from app.pipeline.developing_events import (
        _cap_bilingual_entity_anchors_salience,
        _cluster_matches_active_event,
        _extract_bilingual_entity_tokens,
    )

    ranked = _cap_bilingual_entity_anchors_salience(
        {"arrested": 1, "accused": 1, "yunus": 5, "knf": 4, "rohingya": 3},
        limit=3,
    )
    assert set(ranked) == {"yunus", "knf", "rohingya"}

    # Summary-only [Outlet] tags must not produce entity tokens
    toks = _extract_bilingual_entity_tokens(
        "Port strike continues in Chattogram",
        "চট্টগ্রাম বন্দরে ধর্মঘট অব্যাহত",
        "Workers halted work [Prothom Alo] [The Daily Star].",
        "শ্রমিকরা কাজ বন্ধ রেখেছেন [প্রথম আলো]।",
    )
    assert "prothom" not in toks and "alo" not in toks
    assert "প্রথম" not in toks and "আলো" not in toks
    assert "chattogram" in toks

    now = datetime.now(UTC)
    ev = DevelopingEvent(
        id=uuid.uuid4(),
        status="developing",
        sensitivity_tier="crisis",
        primary_category="economy",
        title_en="Chattogram port tariff dispute",
        title_bn="চট্টগ্রাম বন্দর শুল্ক বিতর্ক",
        situation_summary_en="Tariff dispute [Prothom Alo].",
        situation_summary_bn="শুল্ক বিতর্ক [প্রথম আলো]।",
        fact_attributions=[],
        affected_district_ids=["BD2015"],
        started_at=now - timedelta(hours=4),
        last_development_at=now - timedelta(hours=2),
        centroid_embedding=_unit_vec(15),
        entity_anchors=["chattogram", "tariff", "port", "prothom"],
    )

    # Cross-category cluster must be blocked even with identical embedding & entities
    cross_cat = _make_memory_cluster(
        category="crime",
        district_id="BD2015",
        event_time=now,
        headline_en="Chattogram port tariff robbery arrest",
        summary_en="Suspects arrested [Prothom Alo].",
    )
    cross_cat.centroid_embedding = _unit_vec(15)
    assert _cluster_matches_active_event(cross_cat, ev) is None

    # Only 1 shared headline entity at cos < 0.84 must be blocked
    # cos(vec(15), vec(15, 16, 0.75)) = 1 / sqrt(1 + 0.5625) = 0.80
    one_anchor = _make_memory_cluster(
        category="economy",
        district_id="BD2015",
        event_time=now,
        headline_en="Chattogram traders meet officials",
        summary_en="Mentioned tariff [Prothom Alo].",
    )
    one_anchor.centroid_embedding = _unit_vec(15, 16, 0.75)
    assert _cluster_matches_active_event(one_anchor, ev) is None

    # Borderline attach (0.72 <= cos < 0.82) where RuleBasedPairVerifier is ambiguous -> blocked
    borderline_ambig = _make_memory_cluster(
        category="economy",
        district_id="BD2015",
        event_time=now - timedelta(hours=1),
        headline_en="Chattogram port tariff committee formed",
        summary_en="Meeting held in Chattogram.",
    )
    # cos = 1 / sqrt(1 + 0.8^2) ~= 0.7809 (in [0.72, 0.82), no numbers, 2 ents -> check verifier)
    # At cos = 1 / sqrt(1 + 0.85^2) ~= 0.7618 -> ambiguous same_event/different
    borderline_ambig.centroid_embedding = _unit_vec(15, 16, 0.85)
    assert _cluster_matches_active_event(borderline_ambig, ev) is None


def test_step_a2_frozen_medoid_diameter_and_time_decay() -> None:
    """Step A2 enforces root medoid cosine >= 0.70 and 14d exponential time decay after 2d."""
    from app.pipeline.developing_events import (
        _DECAY_TAU_DAYS,
        _MEDOID_MIN_COSINE,
        _cluster_matches_active_event,
    )

    assert _MEDOID_MIN_COSINE == 0.70
    assert _DECAY_TAU_DAYS == 14.0

    now = datetime.now(UTC)
    ev = DevelopingEvent(
        id=uuid.uuid4(),
        status="developing",
        sensitivity_tier="crisis",
        primary_category="crime",
        title_en="Bandarban KNF raid",
        title_bn="বান্দরবানে কেএনএফ অভিযান",
        situation_summary_en="Raid underway [Prothom Alo].",
        situation_summary_bn="অভিযান চলছে [প্রথম আলো]।",
        fact_attributions=[],
        affected_district_ids=["BD2003"],
        started_at=now - timedelta(days=3),
        last_development_at=now - timedelta(days=1),
        centroid_embedding=_unit_vec(21),
        entity_anchors=["bandarban", "knf", "raid"],
    )

    cand = _make_memory_cluster(
        category="crime",
        district_id="BD2003",
        event_time=now,
        headline_en="Bandarban KNF raid expands",
        summary_en="Raid expands in Bandarban.",
    )
    cand.centroid_embedding = _unit_vec(21)

    # Orthogonal / drifted root medoid (< 0.70) blocks attach even when centroid cos == 1.0
    drifted_root_medoid = _unit_vec(22)
    assert (
        _cluster_matches_active_event(
            cand, ev, root_medoid_embedding=drifted_root_medoid
        )
        is None
    )

    # Valid root medoid (>= 0.70) within 2-day grace attaches cleanly
    valid_root_medoid = _unit_vec(21, 22, 0.5)  # cos ~= 0.894 >= 0.70
    sim = _cluster_matches_active_event(
        cand, ev, root_medoid_embedding=valid_root_medoid
    )
    assert sim is not None and sim >= 0.99

    # Stale event (10 days quiet): cos = 0.90 decays to 0.90 * exp(-8/14) ~= 0.508 < 0.72
    ev.last_development_at = now - timedelta(days=10)
    cand.centroid_embedding = _unit_vec(21, 23, 0.45)  # raw cos ~= 0.912
    assert (
        _cluster_matches_active_event(
            cand, ev, root_medoid_embedding=_unit_vec(21)
        )
        is None
    )


def test_multi_cluster_crisis_requires_corroboration_floor() -> None:
    """Two single-outlet (corr=25) security raid clusters must not promote to 'crisis'."""
    t0 = datetime(2026, 4, 2, 10, 0, tzinfo=UTC)
    c1 = _make_memory_cluster(
        category="crime",
        event_time=t0,
        headline_en="Armed raid and shootout by police in Cumilla",
        headline_bn="কুমিল্লায় পুলিশের অভিযানে গোলাগুলি ও অস্ত্র উদ্ধার",
        summary_en="Police conducted an armed raid with shootout in Cumilla [Daily A].",
        summary_bn="কুমিল্লায় পুলিশের অভিযানে গোলাগুলি ও অস্ত্র উদ্ধার হয়েছে [দৈনিক ক]।",
        corroboration_index=25.0,
        unique_original_count=1,
    )
    c2 = _make_memory_cluster(
        parent_cluster_id=c1.id,
        category="crime",
        event_time=t0 + timedelta(hours=3),
        headline_en="Second joint forces raid with arms seizure in Cumilla",
        headline_bn="কুমিল্লায় যৌথ বাহিনীর অভিযানে অস্ত্র উদ্ধার",
        summary_en="Joint forces seized arms in a follow-up raid in Cumilla [Daily B].",
        summary_bn="কুমিল্লায় যৌথ বাহিনীর অভিযানে অস্ত্র উদ্ধার হয়েছে [দৈনিক খ]।",
        corroboration_index=25.0,
        unique_original_count=1,
    )
    assert classify_event_cluster_eligibility([c1, c2]) is None

    # Passing >= 50.0 corroboration or >= 2 original outlets in a cluster enables crisis
    c2.corroboration_index = Decimal("52.00")
    assert classify_event_cluster_eligibility([c1, c2]) == ("crisis", "law_enforcement")


async def test_recompute_districts_manual_monitoring_clear_empty_and_material_diff() -> None:
    """Verify district purity, manual monitoring lock, empty clearing, and materially_changed."""
    now = datetime.now(UTC)
    c1 = _make_memory_cluster(
        category="crime",
        district_id="BD2003",
        event_time=now - timedelta(hours=3),
        headline_en="Bandarban KNF clash [Prothom Alo]",
        summary_en="Summary [Prothom Alo].",
        corroboration_index=75.0,
        unique_original_count=3,
    )
    c1.mentioned_district_ids = ["BD3026", "BD4001"]
    c2 = _make_memory_cluster(
        category="crime",
        district_id="BD2003",
        event_time=now - timedelta(hours=2),
        headline_en="Bandarban checkpoint expanded",
        corroboration_index=78.0,
        unique_original_count=3,
    )
    c2.mentioned_district_ids = ["BD5001"]
    c3 = _make_memory_cluster(
        category="crime",
        district_id="BD3026",
        event_time=now - timedelta(hours=1),
        headline_en="Dhaka security briefing on Bandarban",
        corroboration_index=76.0,
        unique_original_count=2,
    )

    ev = DevelopingEvent(
        id=uuid.uuid4(),
        status="monitoring",  # manual monitoring override despite quiet_delta=1h
        sensitivity_tier="crisis",
        primary_category="crime",
        title_en="Bandarban Crisis",
        title_bn="বান্দরবান সংকট",
        situation_summary_en="Summary [Prothom Alo].",
        situation_summary_bn="সারাংশ [প্রথম আলো]।",
        fact_attributions=[],
        primary_district_id="BD2003",
        affected_district_ids=["BD2003", "BD3026"],
        cluster_count=3,
        distinct_bst_days=1,
        unique_original_sources_count=8,
        coverage_breakdown={
            "international_count": 0,
            "national_count": 8,
            "local_count": 0,
            "unique_original_count": 8,
            "syndicated_duplicate_count": 0,
        },
        max_corroboration_index=Decimal("78.00"),
        spotlight_score=Decimal("460.00"),
        started_at=now - timedelta(hours=3),
        last_development_at=now - timedelta(hours=1),
        entity_anchors=["bandarban"],
    )

    mock_session = AsyncMock()
    # 1. No new cluster -> manual monitoring preserved; passing mentioned districts excluded
    await recompute_event_aggregates(
        mock_session,
        ev,
        now_utc=now,
        allow_llm=False,
        preloaded_clusters=[c1, c2, c3],
        preloaded_source_stats=(
            {
                "international_count": 0,
                "national_count": 8,
                "local_count": 0,
                "unique_original_count": 8,
                "syndicated_duplicate_count": 0,
            },
            {c1.id: ["Prothom Alo"], c2.id: ["Daily Star"], c3.id: ["Prothom Alo"]},
            [],
        ),
    )
    assert ev.status == "monitoring"
    assert ev.primary_district_id == "BD2003"
    assert set(ev.affected_district_ids) == {"BD2003", "BD3026"}
    assert "BD4001" not in ev.affected_district_ids
    assert "BD5001" not in ev.affected_district_ids

    # 2. Source/corroboration change without cluster_count/last_dev change -> materially_changed
    changed = await recompute_event_aggregates(
        mock_session,
        ev,
        now_utc=now,
        allow_llm=False,
        preloaded_clusters=[c1, c2, c3],
        preloaded_source_stats=(
            {
                "international_count": 1,
                "national_count": 10,
                "local_count": 0,
                "unique_original_count": 11,
                "syndicated_duplicate_count": 0,
            },
            {c1.id: ["Prothom Alo"], c2.id: ["Daily Star"], c3.id: ["Prothom Alo"]},
            [],
        ),
    )
    assert changed is True

    # 3. Emptying clusters clears stale columns completely
    ev.centroid_embedding = _unit_vec(1)
    emptied_changed = await recompute_event_aggregates(
        mock_session,
        ev,
        now_utc=now,
        allow_llm=False,
        preloaded_clusters=[],
        preloaded_source_stats=({
            "international_count": 0,
            "national_count": 0,
            "local_count": 0,
            "unique_original_count": 0,
            "syndicated_duplicate_count": 0,
        }, {}, []),
    )
    assert emptied_changed is True
    assert ev.status == "archived"
    assert ev.cluster_count == 0
    assert ev.distinct_bst_days == 0
    assert ev.unique_original_sources_count == 0
    assert ev.coverage_breakdown == {}
    assert ev.max_corroboration_index == Decimal("0.00")
    assert ev.spotlight_score == Decimal("0.00")
    assert ev.primary_district_id is None
    assert ev.affected_district_ids == []
    assert ev.root_cluster_id is None
    assert ev.latest_cluster_id is None
    assert ev.centroid_embedding is None
    assert ev.entity_anchors == []


async def test_step_a2_lineage_repropagation_step_b_retired_skip_and_archive_before_llm(
    seeded_db: None,
) -> None:
    """Verify A2->A1 lineage propagation, Step B retired-parent skip, and >14d archive pre-LLM."""
    _ = seeded_db
    now = datetime.now(UTC)
    ev_active_id = uuid.uuid4()
    ev_retired_id = uuid.uuid4()
    ev_stale_id = uuid.uuid4()
    c_active_root_id = uuid.uuid4()
    c_a2_parent_id = uuid.uuid4()
    c_a2_child_id = uuid.uuid4()
    c_ret_parent_id = uuid.uuid4()
    c_ret_child1_id = uuid.uuid4()
    c_ret_child2_id = uuid.uuid4()
    c_stale_id = uuid.uuid4()
    cids = [
        c_active_root_id,
        c_a2_parent_id,
        c_a2_child_id,
        c_ret_parent_id,
        c_ret_child1_id,
        c_ret_child2_id,
        c_stale_id,
    ]
    ev_ids = [ev_active_id, ev_retired_id, ev_stale_id]

    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                ev_active = DevelopingEvent(
                    id=ev_active_id,
                    status="developing",
                    sensitivity_tier="crisis",
                    primary_category="crime",
                    title_en="Bandarban KNF clash",
                    title_bn="বান্দরবানে কেএনএফ সংঘর্ষ",
                    situation_summary_en="Clash reported [Prothom Alo].",
                    situation_summary_bn="সংঘর্ষের খবর [প্রথম আলো]।",
                    fact_attributions=[],
                    primary_district_id="BD2003",
                    affected_district_ids=["BD2003"],
                    root_cluster_id=None,
                    latest_cluster_id=None,
                    cluster_count=1,
                    distinct_bst_days=1,
                    unique_original_sources_count=4,
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 4,
                        "local_count": 0,
                        "unique_original_count": 4,
                        "syndicated_duplicate_count": 0,
                    },
                    max_corroboration_index=Decimal("82.00"),
                    spotlight_score=Decimal("1060.00"),
                    started_at=now - timedelta(hours=10),
                    last_development_at=now - timedelta(hours=5),
                    centroid_embedding=_unit_vec(61),
                    entity_anchors=["bandarban", "knf", "clash"],
                )
                ev_retired = DevelopingEvent(
                    id=ev_retired_id,
                    status="archived",
                    sensitivity_tier="crisis",
                    primary_category="crime",
                    title_en="Retired event",
                    title_bn="অবসরপ্রাপ্ত ঘটনা",
                    situation_summary_en="Retired [Prothom Alo].",
                    situation_summary_bn="অবসরপ্রাপ্ত [প্রথম আলো]।",
                    fact_attributions=[],
                    affected_district_ids=["BD2003"],
                    cluster_count=1,
                    distinct_bst_days=1,
                    unique_original_sources_count=4,
                    coverage_breakdown={},
                    max_corroboration_index=Decimal("80.00"),
                    spotlight_score=Decimal("0.00"),
                    started_at=now - timedelta(days=20),
                    last_development_at=now - timedelta(days=18),
                    is_force_retired=True,
                )
                ev_stale = DevelopingEvent(
                    id=ev_stale_id,
                    status="monitoring",
                    sensitivity_tier="crisis",
                    primary_category="crime",
                    title_en="",
                    title_bn="",
                    situation_summary_en="",
                    situation_summary_bn="",
                    fact_attributions=[],
                    affected_district_ids=["BD2003"],
                    cluster_count=1,
                    distinct_bst_days=1,
                    unique_original_sources_count=4,
                    coverage_breakdown={},
                    max_corroboration_index=Decimal("80.00"),
                    spotlight_score=Decimal("420.00"),
                    started_at=now - timedelta(days=16),
                    last_development_at=now - timedelta(days=15),
                )
                session.add_all([ev_active, ev_retired, ev_stale])
                await session.flush()

                c_active_root = _make_memory_cluster(
                    cluster_id=c_active_root_id,
                    district_id="BD2003",
                    event_time=now - timedelta(hours=10),
                    headline_en="Bandarban KNF clash",
                    headline_bn="বান্দরবানে কেএনএফ সংঘর্ষ",
                    corroboration_index=82.0,
                )
                c_active_root.developing_event_id = ev_active_id
                c_active_root.centroid_embedding = _unit_vec(61)

                c_a2_parent = _make_memory_cluster(
                    cluster_id=c_a2_parent_id,
                    district_id="BD2003",
                    event_time=now - timedelta(hours=2),
                    headline_en="Bandarban KNF clash update",
                    headline_bn="বান্দরবানে কেএনএফ সংঘর্ষ আপডেট",
                    corroboration_index=75.0,
                )
                c_a2_parent.centroid_embedding = _unit_vec(61)

                # Unrelated centroid, but direct child of c_a2_parent -> must attach via A2->A1
                c_a2_child = _make_memory_cluster(
                    cluster_id=c_a2_child_id,
                    parent_cluster_id=c_a2_parent_id,
                    district_id="BD2003",
                    event_time=now - timedelta(hours=1),
                    headline_en="Separate follow-up briefing",
                    headline_bn="পৃথক ব্রিফিং",
                    corroboration_index=60.0,
                )
                c_a2_child.centroid_embedding = _unit_vec(62)

                # Retired parent + 2 severe children -> Step B must skip children
                c_ret_parent = _make_memory_cluster(
                    cluster_id=c_ret_parent_id,
                    district_id="BD2003",
                    event_time=now - timedelta(days=18),
                    headline_en="Retired parent incident",
                    corroboration_index=80.0,
                )
                c_ret_parent.developing_event_id = ev_retired_id
                c_ret_child1 = _make_memory_cluster(
                    cluster_id=c_ret_child1_id,
                    parent_cluster_id=c_ret_parent_id,
                    is_travel_alert=True,
                    district_id="BD2003",
                    event_time=now - timedelta(hours=3),
                    headline_en="Clashes and highway blockade in Bandarban",
                    headline_bn="বান্দরবানে সংঘর্ষ ও অবরোধ",
                    summary_en="Protesters clashed with police.",
                    corroboration_index=78.0,
                    unique_original_count=4,
                )
                c_ret_child2 = _make_memory_cluster(
                    cluster_id=c_ret_child2_id,
                    parent_cluster_id=c_ret_parent_id,
                    is_travel_alert=True,
                    district_id="BD2003",
                    event_time=now - timedelta(hours=2),
                    headline_en="Violence continues in Bandarban blockade",
                    headline_bn="বান্দরবানে অবরোধে সহিংসতা অব্যাহত",
                    summary_en="Clashes continued.",
                    corroboration_index=76.0,
                    unique_original_count=4,
                )

                c_stale = _make_memory_cluster(
                    cluster_id=c_stale_id,
                    district_id="BD2003",
                    event_time=now - timedelta(days=15),
                    headline_en="Old stale cluster",
                    corroboration_index=80.0,
                )
                c_stale.developing_event_id = ev_stale_id

                for cl in (
                    c_active_root,
                    c_a2_parent,
                    c_a2_child,
                    c_ret_parent,
                    c_ret_child1,
                    c_ret_child2,
                    c_stale,
                ):
                    cl.geom = "SRID=4326;POINT(92.2194 22.1953)"
                session.add_all(
                    [
                        c_active_root,
                        c_a2_parent,
                        c_a2_child,
                        c_ret_parent,
                        c_ret_child1,
                        c_ret_child2,
                        c_stale,
                    ]
                )
                await session.flush()
                session.add_all(
                    [
                        NewsClusterVector(
                            cluster_id=c_active_root_id,
                            centroid_embedding=c_active_root.centroid_embedding,
                        ),
                        NewsClusterVector(
                            cluster_id=c_a2_parent_id,
                            centroid_embedding=c_a2_parent.centroid_embedding,
                        ),
                        NewsClusterVector(
                            cluster_id=c_a2_child_id,
                            centroid_embedding=c_a2_child.centroid_embedding,
                        ),
                    ]
                )
                ev_active.root_cluster_id = c_active_root_id
                ev_active.latest_cluster_id = c_active_root_id

            llm_mock = AsyncMock(
                return_value=(
                    "Title EN",
                    "শিরোনাম",
                    "Summary EN [Prothom Alo].",
                    "সারাংশ [প্রথম আলো]।",
                    [],
                )
            )
            async with session.begin():
                with patch(
                    "app.pipeline.developing_events.synthesize_event_dossier_llm",
                    new=llm_mock,
                ):
                    sync_stats = await sync_developing_events(
                        session, now_utc=now, allow_llm=True
                    )
                    assert sync_stats["retired_events"] >= 1

            # >14d stale event must archive BEFORE LLM synthesis (never triggers LLM)
            called_ids = {call.args[1].id for call in llm_mock.call_args_list}
            assert ev_stale_id not in called_ids

            async with session.begin():
                rows = {
                    c.id: c
                    for c in (
                        await session.execute(
                            select(NewsCluster).where(NewsCluster.id.in_(cids))
                        )
                    )
                    .scalars()
                    .all()
                }
                assert rows[c_a2_parent_id].developing_event_id == ev_active_id
                assert rows[c_a2_child_id].developing_event_id == ev_active_id
                assert rows[c_ret_child1_id].developing_event_id is None
                assert rows[c_ret_child2_id].developing_event_id is None

                stale_ev = await session.get(DevelopingEvent, ev_stale_id)
                assert stale_ev is not None and stale_ev.status == "archived"
    finally:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await session.execute(delete(NewsCluster).where(NewsCluster.id.in_(cids)))
                await session.execute(
                    delete(DevelopingEvent).where(DevelopingEvent.id.in_(ev_ids))
                )
                await session.execute(
                    delete(RealtimeOutbox).where(
                        RealtimeOutbox.payload["id"].astext.in_([str(x) for x in ev_ids])
                    )
                )


async def test_batch_dossier_e_uuid8_keys_and_single_item_bisect(
    monkeypatch: Any,
) -> None:
    """Batch dossier uses e_<uuid8> keys and recovers oversized single-item step windows."""
    from types import SimpleNamespace

    from app.pipeline import developing_events

    monkeypatch.setattr(developing_events.settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(developing_events.settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(developing_events.settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(developing_events.litellm, "completion_cost", lambda **_kw: 0.0)

    ev_id = uuid.uuid4()
    expected_key = f"e_{ev_id.hex[:8]}"
    prompt = developing_events._build_batch_event_prompt(
        [
            (
                expected_key,
                developing_events.EventDossierInput(
                    event_id=ev_id,
                    sensitivity_tier="crisis",
                    primary_category="crime",
                    steps=[
                        developing_events.EventTimelineStepSnapshot(
                            day_no=1,
                            date_iso="2026-04-01",
                            loc_name="Dhaka",
                            headline_en="Step 1",
                            headline_bn="ধাপ ১",
                            summary_en="Summary [Prothom Alo].",
                            summary_bn="সারাংশ [প্রথম আলো]।",
                        )
                    ],
                    sources=[
                        {
                            "outlet_id": "prothomalo",
                            "outlet_name_en": "Prothom Alo",
                            "outlet_name_bn": "প্রথম আলো",
                        }
                    ],
                    latest_headline_en="Step 1",
                    latest_headline_bn="ধাপ ১",
                ),
            )
        ]
    )
    assert f"event_id={expected_key}" in prompt

    # Verify batch prompt emitted by synthesize_event_dossier_batch_llm uses e_<uuid8>
    # and single-item >4 steps bisects/trims steps on failure.
    ev_a = developing_events.EventDossierInput(
        event_id=ev_id,
        sensitivity_tier="crisis",
        primary_category="crime",
        steps=[
            developing_events.EventTimelineStepSnapshot(
                day_no=i + 1,
                date_iso="2026-04-01",
                loc_name="Dhaka",
                headline_en=f"Step {i + 1}",
                headline_bn=f"ধাপ {i + 1}",
                summary_en="Summary [Prothom Alo].",
                summary_bn="সারাংশ [প্রথম আলো]।",
            )
            for i in range(6)
        ],
        sources=[
            {
                "outlet_id": "prothomalo",
                "outlet_name_en": "Prothom Alo",
                "outlet_name_bn": "প্রথম আলো",
            }
        ],
        latest_headline_en="Step 6",
        latest_headline_bn="ধাপ ৬",
    )
    ev_b_id = uuid.uuid4()
    ev_b = developing_events.EventDossierInput(
        event_id=ev_b_id,
        sensitivity_tier="trending",
        primary_category="economy",
        steps=[ev_a.steps[0]],
        sources=ev_a.sources,
        latest_headline_en="Step 1",
        latest_headline_bn="ধাপ ১",
    )

    seen_prompts: list[str] = []

    async def _fake_create(**kwargs: Any) -> tuple[Any, Any]:
        content = kwargs["messages"][1]["content"]
        seen_prompts.append(content)
        if kwargs["response_model"] is developing_events._LlmEventSynthesisBatch:
            # Return only ev_b using e_<uuid8>, omitting ev_a
            parsed_batch = developing_events._LlmEventSynthesisBatch(
                items=[
                    developing_events._LlmBatchEventSynthesisItem(
                        event_id=f"e_{ev_b_id.hex[:8]}",
                        title_en="Event B",
                        title_bn="ঘটনা খ",
                        situation_summary_en="Summary B [Prothom Alo].",
                        situation_summary_bn="সারাংশ খ [প্রথম আলো]।",
                        claims=[],
                    )
                ]
            )
            return parsed_batch, SimpleNamespace(usage=None)
        # First single-item attempt has all 6 steps -> fail; trimmed retry succeeds
        if "headline_en: Step 2" in content:
            raise RuntimeError("context length exceeded")
        return (
            developing_events._LlmEventSynthesis(
                title_en="Event A",
                title_bn="ঘটনা ক",
                situation_summary_en="Summary A [Prothom Alo].",
                situation_summary_bn="সারাংশ ক [প্রথম আলো]।",
                claims=[],
            ),
            SimpleNamespace(usage=None),
        )

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create_with_completion=_fake_create))
    )
    monkeypatch.setattr(
        developing_events.instructor, "from_litellm", lambda _fn, **_kw: fake_client
    )

    res, _, _ = await developing_events.synthesize_event_dossier_batch_llm([ev_a, ev_b])
    assert f"e_{ev_id.hex[:8]}" in seen_prompts[0]
    assert f"e_{ev_b_id.hex[:8]}" in seen_prompts[0]
    assert set(res.keys()) == {ev_id, ev_b_id}


def test_worker_sync_developing_events_guards_empty_llm_api_key() -> None:
    """Worker must check bool(settings.LLM_API_KEY.strip()) before passing allow_llm=True."""
    import inspect

    from app import worker

    src = inspect.getsource(worker._run_pipeline_once_unlocked)
    assert "sync_developing_events" in src
    assert "bool(settings.LLM_API_KEY.strip())" in src


def test_step_a2_accepts_followup_and_fixes_bilingual_lang_pairing() -> None:
    """Step A2 accepts reaction/multi-day followup and avoids bogus cross-lingual pairing."""
    from app.pipeline.developing_events import _evaluate_step_a2_pair
    from app.pipeline.pair_verifier import _RARE_NUM_PREFIX_RE

    now = datetime.now(UTC)
    vec = _unit_vec(71)

    # 1. Reaction/protest framing shift in [0.72, 0.82) -> followup -> accepted.
    sim_reaction = _evaluate_step_a2_pair(
        sim=0.75,
        cluster_vec=vec,
        cluster_cat="crime",
        cluster_subcat="",
        cluster_dists={"BD3026"},
        is_national_or_dhaka=True,
        cluster_tokens={"dhaka", "mirpur"},
        cluster_time=now,
        c_headline_en="Protest held in Mirpur Dhaka after attack",
        c_headline_bn="মিরপুরে হামলার প্রতিবাদে বিক্ষোভ",
        c_summary_en="Locals protested in Mirpur Dhaka.",
        c_summary_bn="মিরপুরে স্থানীয়রা বিক্ষোভ করেছেন।",
        c_district_id="BD3026",
        c_mentioned_districts=("BD3026",),
        event_cat="crime",
        event_tier="crisis",
        event_dists={"BD3026"},
        event_tokens={"dhaka", "mirpur"},
        event_last_dev=now - timedelta(hours=6),
        root_medoid_vec=vec,
        ev_title_en="Attack reported in Mirpur Dhaka",
        ev_title_bn="মিরপুরে হামলার ঘটনা",
        ev_summary_en="Police investigated the Mirpur Dhaka attack.",
        ev_summary_bn="পুলিশ মিরপুরে হামলার তদন্ত করছে।",
        ev_primary_district_id="BD3026",
    )
    assert sim_reaction is not None

    # 2. Ambiguous same_event below 0.785 with EN+BN vs BN-only (shared BN -> not cross-lingual).
    from app.pipeline import developing_events as dev_events

    seen_ctxs: list[Any] = []
    orig_decide = dev_events._STEP_A2_PAIR_VERIFIER.decide_with_confidence

    def _capture_decide(ctx: Any) -> tuple[str, bool]:
        seen_ctxs.append(ctx)
        return orig_decide(ctx)

    with patch.object(
        dev_events._STEP_A2_PAIR_VERIFIER,
        "decide_with_confidence",
        side_effect=_capture_decide,
    ):
        sim_ambig = _evaluate_step_a2_pair(
            sim=0.76,
            cluster_vec=vec,
            cluster_cat="economy",
            cluster_subcat="",
            cluster_dists={"BD2015"},
            is_national_or_dhaka=False,
            cluster_tokens={"chattogram", "tariff"},
            cluster_time=now - timedelta(hours=2),
            c_headline_en="Chattogram port tariff committee formed",
            c_headline_bn="চট্টগ্রাম বন্দর ট্যারিফ কমিটি গঠন",
            c_summary_en="Meeting held in Chattogram.",
            c_summary_bn="চট্টগ্রামে বৈঠক হয়েছে।",
            c_district_id="BD2015",
            c_mentioned_districts=("BD2015",),
            event_cat="economy",
            event_tier="trending",
            event_dists={"BD2015"},
            event_tokens={"chattogram", "tariff"},
            event_last_dev=now - timedelta(hours=4),
            root_medoid_vec=vec,
            ev_title_en="",
            ev_title_bn="চট্টগ্রাম বন্দর ট্যারিফ বৈঠক",
            ev_summary_en="",
            ev_summary_bn="চট্টগ্রাম বন্দরে ট্যারিফ নিয়ে আলোচনা।",
            ev_primary_district_id="BD2015",
        )
    assert sim_ambig is None
    assert len(seen_ctxs) == 1
    assert seen_ctxs[0].lang_a == "bn"
    assert seen_ctxs[0].lang_b == "bn"

    # 3. Taka symbol prefix regex matches '৳' without word-boundary failure.
    assert _RARE_NUM_PREFIX_RE.search("৳") is not None
    assert _RARE_NUM_PREFIX_RE.search("price ৳ ") is not None


async def test_sync_developing_events_commits_before_batch_llm_and_defers_empty_promotion(
    seeded_db: None,
    monkeypatch: Any,
) -> None:
    """commit_before_llm=True commits before LLM calls without persisting empty-title events."""
    _ = seeded_db
    from geoalchemy2.elements import WKTElement

    from app.db.session import engine
    from app.pipeline import developing_events

    now = datetime.now(UTC)
    uid = uuid.uuid4().hex[:8]
    outlet_ids = [f"de-uow-{uid}-1", f"de-uow-{uid}-2"]
    c1_id, c2_id = uuid.uuid4(), uuid.uuid4()
    a1_id, a2_id = uuid.uuid4(), uuid.uuid4()
    vec = _unit_vec(1)
    ev_ids_to_clean: list[uuid.UUID] = []

    monkeypatch.setattr(developing_events.settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(developing_events.settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(developing_events.settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(developing_events.settings, "LLM_SUMMARY_CONCURRENCY", 2)
    monkeypatch.setattr(developing_events.settings, "LLM_SUMMARY_BATCH_ITEMS", 4)

    async with AsyncSessionLocal() as setup_session:
        async with setup_session.begin():
            for oid, name in zip(outlet_ids, ("UOW Outlet 1", "UOW Outlet 2"), strict=True):
                setup_session.add(
                    Outlet(
                        id=oid,
                        name_en=name,
                        name_bn=name,
                        domain=f"{oid}.example",
                        feed_url=f"https://{oid}.example/rss",
                        feed_type="rss",
                        language="en",
                        scope="national",
                    )
                )
            await setup_session.flush()
            c1 = NewsCluster(
                id=c1_id,
                district_id="BD3026",
                location_precision="District-wide",
                geom=WKTElement("POINT(90.41 23.81)", srid=4326),
                category="crime",
                event_time=now - timedelta(hours=3),
                event_time_confidence="high",
                published_time=now - timedelta(hours=3),
                last_article_time=now - timedelta(hours=3),
                headline_en="Factory blast kills 2 in Dhaka",
                headline_bn="ঢাকায় কারখানায় বিস্ফোরণে নিহত ২",
                summary_en="Initial blast report [UOW Outlet 1].",
                summary_bn="প্রাথমিক প্রতিবেদন [UOW Outlet 1]।",
                corroboration_index=60.0,
                coverage_breakdown={
                    "unique_original_count": 2,
                    "syndicated_duplicate_count": 0,
                    "international_count": 0,
                    "national_count": 2,
                    "local_count": 0,
                },
                fact_attributions=[],
                is_seeded_mock=False,
                content_type="news",
            )
            c2 = NewsCluster(
                id=c2_id,
                parent_cluster_id=c1_id,
                district_id="BD3026",
                location_precision="District-wide",
                geom=WKTElement("POINT(90.41 23.81)", srid=4326),
                category="crime",
                event_time=now - timedelta(hours=1),
                event_time_confidence="high",
                published_time=now - timedelta(hours=1),
                last_article_time=now - timedelta(hours=1),
                headline_en="Probe formed after Dhaka factory blast",
                headline_bn="ঢাকা কারখানা বিস্ফোরণের পর তদন্ত কমিটি",
                summary_en="Probe launched [UOW Outlet 2].",
                summary_bn="তদন্ত শুরু [UOW Outlet 2]।",
                corroboration_index=60.0,
                coverage_breakdown={
                    "unique_original_count": 2,
                    "syndicated_duplicate_count": 0,
                    "international_count": 0,
                    "national_count": 2,
                    "local_count": 0,
                },
                fact_attributions=[],
                is_seeded_mock=False,
                content_type="news",
            )
            setup_session.add_all([c1, c2])
            await setup_session.flush()
            setup_session.add_all(
                [
                    NewsClusterVector(cluster_id=c1_id, centroid_embedding=vec),
                    NewsClusterVector(cluster_id=c2_id, centroid_embedding=vec),
                    NewsArticle(
                        id=a1_id,
                        outlet_id=outlet_ids[0],
                        url=f"https://{outlet_ids[0]}.example/1",
                        title="Factory blast kills 2 in Dhaka",
                        title_norm="factory blast kills 2 in dhaka",
                        body="Factory blast body.",
                        body_norm="factory blast body",
                        language="en",
                        published_time=now - timedelta(hours=3),
                        minhash_sig=b"\x01",
                        cluster_id=c1_id,
                        is_wire_duplicate=False,
                        pipeline_status="completed",
                        content_type="news",
                    ),
                    NewsArticle(
                        id=a2_id,
                        outlet_id=outlet_ids[1],
                        url=f"https://{outlet_ids[1]}.example/2",
                        title="Probe formed after Dhaka factory blast",
                        title_norm="probe formed after dhaka factory blast",
                        body="Probe body.",
                        body_norm="probe body",
                        language="en",
                        published_time=now - timedelta(hours=1),
                        minhash_sig=b"\x02",
                        cluster_id=c2_id,
                        is_wire_duplicate=False,
                        pipeline_status="completed",
                        content_type="news",
                    ),
                ]
            )

    commit_events: list[str] = []

    try:
        async with AsyncSessionLocal() as session:
            orig_commit = session.commit

            async def _tracked_commit() -> None:
                commit_events.append("commit")
                await orig_commit()

            session.commit = _tracked_commit  # type: ignore[method-assign]

            async def _fake_batch_llm(
                batch: list[Any], **_kw: Any
            ) -> tuple[
                dict[uuid.UUID, tuple[str, str, str, str, list[dict[str, Any]]]],
                list[Any],
                list[Any],
            ]:
                commit_events.append("llm")
                assert "commit" in commit_events
                assert not session.in_transaction()
                target_ids = [item.event_id for item in batch]
                ev_ids_to_clean.extend(target_ids)
                async with AsyncSessionLocal() as probe:
                    persisted_before_llm = (
                        await probe.execute(
                            select(DevelopingEvent).where(DevelopingEvent.id.in_(target_ids))
                        )
                    ).scalars().all()
                    assert persisted_before_llm == []
                res_map = {
                    ev_id: (
                        "Dhaka Factory Blast Investigation",
                        "ঢাকা কারখানা বিস্ফোরণ তদন্ত",
                        "Two died and a probe committee was formed [UOW Outlet 1] [UOW Outlet 2].",
                        "দুজন নিহত হয়েছেন এবং তদন্ত কমিটি গঠিত হয়েছে [UOW Outlet 1] [UOW Outlet 2]।",
                        [],
                    )
                    for ev_id in target_ids
                }
                return res_map, [], []

            with patch(
                "app.pipeline.developing_events.synthesize_event_dossier_batch_llm",
                new=_fake_batch_llm,
            ):
                stats = await sync_developing_events(
                    session,
                    now_utc=now,
                    allow_llm=True,
                    commit_before_llm=True,
                )
                await session.commit()

        assert stats["promoted_events"] == 1
        assert commit_events.index("commit") < commit_events.index("llm")
        assert len(ev_ids_to_clean) == 1

        async with AsyncSessionLocal() as verify_session:
            ev = await verify_session.get(DevelopingEvent, ev_ids_to_clean[0])
            assert ev is not None
            assert ev.title_en == "Dhaka Factory Blast Investigation"
            assert "probe committee" in ev.situation_summary_en
            c_rows = (
                await verify_session.execute(
                    select(NewsCluster).where(NewsCluster.id.in_([c1_id, c2_id]))
                )
            ).scalars().all()
            assert {c.developing_event_id for c in c_rows} == {ev.id}
    finally:
        async with AsyncSessionLocal() as cleanup:
            async with cleanup.begin():
                await cleanup.execute(delete(NewsArticle).where(NewsArticle.id.in_([a1_id, a2_id])))
                await cleanup.execute(delete(NewsCluster).where(NewsCluster.id.in_([c1_id, c2_id])))
                if ev_ids_to_clean:
                    await cleanup.execute(
                        delete(DevelopingEvent).where(DevelopingEvent.id.in_(ev_ids_to_clean))
                    )
                    await cleanup.execute(
                        delete(RealtimeOutbox).where(
                            RealtimeOutbox.payload["id"].astext.in_(
                                [str(x) for x in ev_ids_to_clean]
                            )
                        )
                    )
                await cleanup.execute(delete(Outlet).where(Outlet.id.in_(outlet_ids)))
        await engine.dispose()


async def test_sync_developing_events_refreshes_concurrent_admin_patch_after_llm(
    seeded_db: None,
) -> None:
    """Admin manual title edit + unapprove during commit_before_llm window must not be overwritten."""
    from unittest.mock import patch

    from app.db.models import NewsArticle, Outlet
    from app.db.session import engine

    _ = seeded_db
    now = datetime.now(UTC)
    ev_id = uuid.uuid4()
    c1_id = uuid.uuid4()
    c2_id = uuid.uuid4()
    a1_id = uuid.uuid4()
    a2_id = uuid.uuid4()
    outlet_id = f"race-outlet-{uuid.uuid4().hex[:8]}"

    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                session.add(
                    Outlet(
                        id=outlet_id,
                        name_en="Race Outlet",
                        name_bn="রেস আউটলেট",
                        domain=f"{outlet_id}.example.org",
                        feed_type="rss",
                        scope="national",
                        language="en",
                        feed_url=f"https://example.org/{outlet_id}/rss",
                        is_active=True,
                    )
                )
                session.add(
                    DevelopingEvent(
                        id=ev_id,
                        status="developing",
                        sensitivity_tier="crisis",
                        primary_category="crime",
                        title_en="",
                        title_bn="",
                        situation_summary_en="",
                        situation_summary_bn="",
                        fact_attributions=[],
                        affected_district_ids=[],
                        cluster_count=2,
                        distinct_bst_days=1,
                        unique_original_sources_count=1,
                        coverage_breakdown={},
                        max_corroboration_index=Decimal("80.00"),
                        spotlight_score=Decimal("1000.00"),
                        started_at=now - timedelta(hours=3),
                        last_development_at=now - timedelta(hours=1),
                        entity_anchors=["dhaka"],
                        is_approved=True,
                        is_manual_title=False,
                    )
                )
                await session.flush()

                for cid, aid, ts in [
                    (c1_id, a1_id, now - timedelta(hours=3)),
                    (c2_id, a2_id, now - timedelta(hours=1)),
                ]:
                    session.add(
                        NewsCluster(
                            id=cid,
                            developing_event_id=ev_id,
                            location_precision="National",
                            category="crime",
                            content_type="news",
                            is_travel_alert=False,
                            event_time=ts,
                            event_time_confidence="high",
                            published_time=ts,
                            headline_en="Major security update in Dhaka",
                            headline_bn="ঢাকায় বড় নিরাপত্তা আপডেট",
                            summary_en="Security update summary.",
                            summary_bn="নিরাপত্তা আপডেট সারাংশ।",
                            corroboration_index=Decimal("80.00"),
                            coverage_breakdown={},
                            fact_attributions=[],
                            is_seeded_mock=False,
                        )
                    )
                    await session.flush()
                    session.add(
                        NewsArticle(
                            id=aid,
                            outlet_id=outlet_id,
                            url=f"https://example.org/{aid}",
                            title="Major security update in Dhaka",
                            title_norm="major security update in dhaka",
                            title_clean_norm="major security update in dhaka",
                            body="Security update body.",
                            body_norm="security update body",
                            language="en",
                            published_time=ts,
                            minhash_sig=b"\x01" * 16,
                            cluster_id=cid,
                            is_wire_duplicate=False,
                            pipeline_status="completed",
                        )
                    )

        async def _fake_batch_llm(batch, **_kwargs):
            # Simulate concurrent admin PATCH unapproving & locking manual title mid-LLM
            async with AsyncSessionLocal() as admin_sess:
                async with admin_sess.begin():
                    admin_ev = await admin_sess.get(DevelopingEvent, ev_id)
                    assert admin_ev is not None
                    admin_ev.is_approved = False
                    admin_ev.is_manual_title = True
                    admin_ev.title_en = "Operator Locked Title"
                    admin_ev.title_bn = "অপারেটর লকড শিরোনাম"
            return (
                {
                    ev_id: (
                        "LLM Stale Overwrite Title",
                        "এলএলএম শিরোনাম",
                        "Fresh summary [Race Outlet].",
                        "নতুন সারাংশ [Race Outlet]।",
                        [],
                    )
                },
                [],
                [],
            )

        async with AsyncSessionLocal() as worker_sess:
            with patch(
                "app.pipeline.developing_events.synthesize_event_dossier_batch_llm",
                new=_fake_batch_llm,
            ):
                await sync_developing_events(
                    worker_sess,
                    now_utc=now,
                    allow_llm=True,
                    commit_before_llm=True,
                )
                await worker_sess.commit()

        async with AsyncSessionLocal() as verify_sess:
            fresh = await verify_sess.get(DevelopingEvent, ev_id)
            assert fresh is not None
            assert fresh.is_approved is False
            assert fresh.is_manual_title is True
            assert fresh.title_en == "Operator Locked Title"
            outbox_rows = (
                await verify_sess.execute(
                    select(RealtimeOutbox).where(
                        RealtimeOutbox.event_type == "developing_event_upserted",
                        RealtimeOutbox.payload["id"].astext == str(ev_id),
                    )
                )
            ).scalars().all()
            assert outbox_rows == []
    finally:
        async with AsyncSessionLocal() as cleanup:
            async with cleanup.begin():
                await cleanup.execute(delete(NewsArticle).where(NewsArticle.id.in_([a1_id, a2_id])))
                await cleanup.execute(delete(NewsCluster).where(NewsCluster.id.in_([c1_id, c2_id])))
                await cleanup.execute(delete(DevelopingEvent).where(DevelopingEvent.id == ev_id))
                await cleanup.execute(
                    delete(RealtimeOutbox).where(
                        RealtimeOutbox.payload["id"].astext == str(ev_id)
                    )
                )
                await cleanup.execute(delete(Outlet).where(Outlet.id == outlet_id))
        await engine.dispose()


async def test_sync_developing_events_preserves_autopilot_eviction_on_policy_switch_during_llm(
    seeded_db: None,
    monkeypatch: Any,
) -> None:
    """Switching policy manual->autopilot during LLM retires evicted auto-live events."""
    from unittest.mock import patch

    from geoalchemy2.elements import WKTElement
    from sqlalchemy import text

    from app.db.models import DevelopingEventPolicy, NewsArticle, Outlet
    from app.db.session import engine
    from app.pipeline import developing_events
    from app.pipeline.summarizer import LlmUsageRecord

    _ = seeded_db
    now = datetime.now(UTC)
    uid = uuid.uuid4().hex[:8]
    old_outlets = [f"evict-old-{uid}-{i}" for i in range(4)]
    new_outlets = [f"evict-new-{uid}-{i}" for i in range(6)]
    ev_old_id = uuid.uuid4()
    old_c1_id, old_c2_id = uuid.uuid4(), uuid.uuid4()
    new_c1_id, new_c2_id = uuid.uuid4(), uuid.uuid4()
    old_art_ids = [uuid.uuid4() for _ in range(4)]
    new_art_ids = [uuid.uuid4() for _ in range(6)]
    vec_old = _unit_vec(2)
    vec_new = _unit_vec(3)
    promoted_ids: list[uuid.UUID] = []

    monkeypatch.setattr(developing_events.settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(developing_events.settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(developing_events.settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(developing_events.settings, "LLM_SUMMARY_CONCURRENCY", 2)
    monkeypatch.setattr(developing_events.settings, "LLM_SUMMARY_BATCH_ITEMS", 4)

    async with AsyncSessionLocal() as setup_session:
        async with setup_session.begin():
            await setup_session.execute(
                text(
                    "UPDATE developing_event_policy "
                    "SET mode='manual', allow_crisis=TRUE, allow_trending=FALSE, "
                    "min_corroboration=75.00, min_sources=4, max_auto_live=1 "
                    "WHERE id=1"
                )
            )
            for oid in old_outlets + new_outlets:
                setup_session.add(
                    Outlet(
                        id=oid,
                        name_en=oid,
                        name_bn=oid,
                        domain=f"{oid}.example",
                        feed_url=f"https://{oid}.example/rss",
                        feed_type="rss",
                        language="en",
                        scope="national",
                    )
                )
            await setup_session.flush()

            setup_session.add(
                DevelopingEvent(
                    id=ev_old_id,
                    status="developing",
                    sensitivity_tier="crisis",
                    primary_category="crime",
                    title_en="Old Dhaka Explosion",
                    title_bn="পুরনো ঢাকা বিস্ফোরণ",
                    situation_summary_en="Old summary.",
                    situation_summary_bn="পুরনো সারাংশ।",
                    fact_attributions=[],
                    affected_district_ids=["BD3026"],
                    cluster_count=2,
                    distinct_bst_days=1,
                    unique_original_sources_count=4,
                    coverage_breakdown={},
                    max_corroboration_index=Decimal("80.00"),
                    spotlight_score=Decimal("500.00"),
                    started_at=now - timedelta(hours=30),
                    last_development_at=now - timedelta(hours=20),
                    entity_anchors=["old-blast"],
                    is_approved=False,
                    is_manual_title=True,
                    is_manual_summary=True,
                )
            )
            await setup_session.flush()

            for cid, ts, headline in [
                (old_c1_id, now - timedelta(hours=30), "Old factory blast hits Dhaka"),
                (old_c2_id, now - timedelta(hours=20), "Old factory blast probe update"),
            ]:
                setup_session.add(
                    NewsCluster(
                        id=cid,
                        developing_event_id=ev_old_id,
                        district_id="BD3026",
                        location_precision="District-wide",
                        geom=WKTElement("POINT(90.41 23.81)", srid=4326),
                        category="crime",
                        event_time=ts,
                        event_time_confidence="high",
                        published_time=ts,
                        last_article_time=ts,
                        headline_en=headline,
                        headline_bn="ঢাকা বিস্ফোরণ",
                        summary_en="Blast summary.",
                        summary_bn="বিস্ফোরণ সারাংশ।",
                        corroboration_index=Decimal("80.00"),
                        coverage_breakdown={
                            "unique_original_count": 2,
                            "syndicated_duplicate_count": 0,
                            "international_count": 0,
                            "national_count": 2,
                            "local_count": 0,
                        },
                        fact_attributions=[],
                        is_seeded_mock=False,
                        content_type="news",
                    )
                )
            await setup_session.flush()
            setup_session.add_all(
                [
                    NewsClusterVector(cluster_id=old_c1_id, centroid_embedding=vec_old),
                    NewsClusterVector(cluster_id=old_c2_id, centroid_embedding=vec_old),
                ]
            )
            for idx, (aid, oid) in enumerate(zip(old_art_ids, old_outlets, strict=True)):
                cid = old_c1_id if idx < 2 else old_c2_id
                ts = now - timedelta(hours=30 if idx < 2 else 20)
                setup_session.add(
                    NewsArticle(
                        id=aid,
                        outlet_id=oid,
                        url=f"https://{oid}.example/{idx}",
                        title="Old factory blast",
                        title_norm="old factory blast",
                        body="Old factory blast body.",
                        body_norm="old factory blast body",
                        language="en",
                        published_time=ts,
                        minhash_sig=bytes([idx + 1]),
                        cluster_id=cid,
                        is_wire_duplicate=False,
                        pipeline_status="completed",
                        content_type="news",
                    )
                )

            setup_session.add_all(
                [
                    NewsCluster(
                        id=new_c1_id,
                        district_id="BD3026",
                        location_precision="District-wide",
                        geom=WKTElement("POINT(90.41 23.81)", srid=4326),
                        category="crime",
                        event_time=now - timedelta(hours=2),
                        event_time_confidence="high",
                        published_time=now - timedelta(hours=2),
                        last_article_time=now - timedelta(hours=2),
                        headline_en="Major gas plant blast kills 5 in Narayanganj",
                        headline_bn="নারায়ণগঞ্জে গ্যাস প্ল্যান্ট বিস্ফোরণে নিহত ৫",
                        summary_en="Blast summary [evict-new-0].",
                        summary_bn="বিস্ফোরণ সারাংশ।",
                        corroboration_index=Decimal("95.00"),
                        coverage_breakdown={
                            "unique_original_count": 3,
                            "syndicated_duplicate_count": 0,
                            "international_count": 0,
                            "national_count": 3,
                            "local_count": 0,
                        },
                        fact_attributions=[],
                        is_seeded_mock=False,
                        content_type="news",
                    ),
                    NewsCluster(
                        id=new_c2_id,
                        parent_cluster_id=new_c1_id,
                        district_id="BD3026",
                        location_precision="District-wide",
                        geom=WKTElement("POINT(90.41 23.81)", srid=4326),
                        category="crime",
                        event_time=now - timedelta(minutes=30),
                        event_time_confidence="high",
                        published_time=now - timedelta(minutes=30),
                        last_article_time=now - timedelta(minutes=30),
                        headline_en="Rescue team deployed after Narayanganj gas plant blast",
                        headline_bn="নারায়ণগঞ্জ গ্যাস প্ল্যান্ট বিস্ফোরণে উদ্ধার দল",
                        summary_en="Rescue summary [evict-new-3].",
                        summary_bn="উদ্ধার সারাংশ।",
                        corroboration_index=Decimal("95.00"),
                        coverage_breakdown={
                            "unique_original_count": 3,
                            "syndicated_duplicate_count": 0,
                            "international_count": 0,
                            "national_count": 3,
                            "local_count": 0,
                        },
                        fact_attributions=[],
                        is_seeded_mock=False,
                        content_type="news",
                    ),
                ]
            )
            await setup_session.flush()
            setup_session.add_all(
                [
                    NewsClusterVector(cluster_id=new_c1_id, centroid_embedding=vec_new),
                    NewsClusterVector(cluster_id=new_c2_id, centroid_embedding=vec_new),
                ]
            )
            for idx, (aid, oid) in enumerate(zip(new_art_ids, new_outlets, strict=True)):
                cid = new_c1_id if idx < 3 else new_c2_id
                ts = now - timedelta(hours=2 if idx < 3 else 0, minutes=0 if idx < 3 else 30)
                setup_session.add(
                    NewsArticle(
                        id=aid,
                        outlet_id=oid,
                        url=f"https://{oid}.example/{idx}",
                        title="Narayanganj gas plant blast",
                        title_norm="narayanganj gas plant blast",
                        body="Narayanganj gas plant blast body.",
                        body_norm="narayanganj gas plant blast body",
                        language="en",
                        published_time=ts,
                        minhash_sig=bytes([idx + 11]),
                        cluster_id=cid,
                        is_wire_duplicate=False,
                        pipeline_status="completed",
                        content_type="news",
                    )
                )

    try:
        async with AsyncSessionLocal() as session:
            async def _fake_batch_llm(
                batch: list[Any], **_kw: Any
            ) -> tuple[
                dict[uuid.UUID, tuple[str, str, str, str, list[dict[str, Any]]]],
                list[LlmUsageRecord],
                list[Any],
            ]:
                assert not session.in_transaction()
                async with AsyncSessionLocal() as admin_sess:
                    async with admin_sess.begin():
                        pol = await admin_sess.get(DevelopingEventPolicy, 1)
                        assert pol is not None
                        pol.mode = "autopilot"
                        pol.allow_crisis = True
                        pol.allow_trending = False
                        pol.min_corroboration = Decimal("75.00")
                        pol.min_sources = 4
                        pol.max_auto_live = 1
                target_ids = [item.event_id for item in batch]
                promoted_ids.extend(target_ids)
                res_map = {
                    ev_id: (
                        "Narayanganj Gas Plant Blast",
                        "নারায়ণগঞ্জ গ্যাস প্ল্যান্ট বিস্ফোরণ",
                        f"Blast update [{new_outlets[0]}] [{new_outlets[3]}].",
                        f"বিস্ফোরণ আপডেট [{new_outlets[0]}] [{new_outlets[3]}]।",
                        [],
                    )
                    for ev_id in target_ids
                }
                usage = [
                    LlmUsageRecord(
                        model="openai/auto:bangla-high-tpm",
                        prompt_tokens=100,
                        completion_tokens=50,
                        cost_usd=0.001,
                        items=1,
                    )
                ]
                return res_map, usage, []

            with patch(
                "app.pipeline.developing_events.synthesize_event_dossier_batch_llm",
                new=_fake_batch_llm,
            ):
                stats = await sync_developing_events(
                    session,
                    now_utc=now,
                    allow_llm=True,
                    commit_before_llm=True,
                )
                await session.commit()

        assert stats["promoted_events"] == 1

        async with AsyncSessionLocal() as verify_sess:
            retired_rows = (
                await verify_sess.execute(
                    select(RealtimeOutbox).where(
                        RealtimeOutbox.event_type == "developing_event_retired",
                        RealtimeOutbox.payload["id"].astext == str(ev_old_id),
                    )
                )
            ).scalars().all()
            assert len(retired_rows) >= 1
    finally:
        async with AsyncSessionLocal() as cleanup:
            async with cleanup.begin():
                await cleanup.execute(
                    text(
                        "UPDATE developing_event_policy "
                        "SET mode='manual', allow_crisis=TRUE, allow_trending=FALSE, "
                        "min_corroboration=75.00, min_sources=4, max_auto_live=5 "
                        "WHERE id=1"
                    )
                )
                await cleanup.execute(
                    delete(NewsArticle).where(NewsArticle.id.in_(old_art_ids + new_art_ids))
                )
                await cleanup.execute(
                    delete(NewsCluster).where(
                        NewsCluster.id.in_([old_c1_id, old_c2_id, new_c1_id, new_c2_id])
                    )
                )
                all_ev_ids = [ev_old_id, *promoted_ids]
                await cleanup.execute(
                    delete(DevelopingEvent).where(DevelopingEvent.id.in_(all_ev_ids))
                )
                await cleanup.execute(
                    delete(RealtimeOutbox).where(
                        RealtimeOutbox.payload["id"].astext.in_([str(x) for x in all_ev_ids])
                    )
                )
                await cleanup.execute(
                    delete(Outlet).where(Outlet.id.in_(old_outlets + new_outlets))
                )
        await engine.dispose()


async def test_sync_developing_events_isolates_post_llm_ledger_failure(
    seeded_db: None,
    monkeypatch: Any,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Ledger failure rollback must reload expired ORM state without crashing Step B/C/outbox."""
    import logging
    from unittest.mock import patch

    from geoalchemy2.elements import WKTElement
    from sqlalchemy import text

    from app.db.models import NewsArticle, Outlet
    from app.db.session import engine
    from app.pipeline import developing_events
    from app.pipeline.summarizer import LlmUsageRecord

    _ = seeded_db
    now = datetime.now(UTC)
    uid = uuid.uuid4().hex[:8]
    outlet_ids = [f"de-ledger-{uid}-1", f"de-ledger-{uid}-2"]
    ev_existing_id = uuid.uuid4()
    ex_c1_id, ex_c2_id = uuid.uuid4(), uuid.uuid4()
    ex_a1_id, ex_a2_id = uuid.uuid4(), uuid.uuid4()
    c1_id, c2_id = uuid.uuid4(), uuid.uuid4()
    a1_id, a2_id = uuid.uuid4(), uuid.uuid4()
    vec = _unit_vec(4)
    vec_ex = _unit_vec(6)
    ev_ids_to_clean: list[uuid.UUID] = [ev_existing_id]

    monkeypatch.setattr(developing_events.settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(developing_events.settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(developing_events.settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(developing_events.settings, "LLM_SUMMARY_CONCURRENCY", 2)
    monkeypatch.setattr(developing_events.settings, "LLM_SUMMARY_BATCH_ITEMS", 4)

    async with AsyncSessionLocal() as setup_session:
        async with setup_session.begin():
            await setup_session.execute(
                text("UPDATE developing_event_policy SET mode='open' WHERE id=1")
            )
            for oid in outlet_ids:
                setup_session.add(
                    Outlet(
                        id=oid,
                        name_en=oid,
                        name_bn=oid,
                        domain=f"{oid}.example",
                        feed_url=f"https://{oid}.example/rss",
                        feed_type="rss",
                        language="en",
                        scope="national",
                    )
                )
            await setup_session.flush()
            setup_session.add(
                DevelopingEvent(
                    id=ev_existing_id,
                    status="developing",
                    sensitivity_tier="crisis",
                    primary_category="crime",
                    title_en="Existing Active Event",
                    title_bn="চলমান ঘটনা",
                    situation_summary_en="Existing summary.",
                    situation_summary_bn="চলমান সারাংশ।",
                    fact_attributions=[],
                    affected_district_ids=["BD3026"],
                    primary_district_id="BD3026",
                    cluster_count=2,
                    distinct_bst_days=1,
                    unique_original_sources_count=2,
                    coverage_breakdown={},
                    max_corroboration_index=Decimal("80.00"),
                    spotlight_score=Decimal("1000.00"),
                    started_at=now - timedelta(hours=5),
                    last_development_at=now - timedelta(hours=4),
                    entity_anchors=["existing-event"],
                    is_approved=True,
                    is_manual_title=True,
                    is_manual_summary=True,
                )
            )
            await setup_session.flush()
            setup_session.add_all(
                [
                    NewsCluster(
                        id=ex_c1_id,
                        developing_event_id=ev_existing_id,
                        district_id="BD3026",
                        location_precision="District-wide",
                        geom=WKTElement("POINT(90.41 23.81)", srid=4326),
                        category="crime",
                        event_time=now - timedelta(hours=5),
                        event_time_confidence="high",
                        published_time=now - timedelta(hours=5),
                        last_article_time=now - timedelta(hours=5),
                        headline_en="Existing event step 1",
                        headline_bn="চলমান ঘটনা ১",
                        summary_en=f"Existing 1 [{outlet_ids[0]}].",
                        summary_bn="সারাংশ ১।",
                        corroboration_index=80.0,
                        coverage_breakdown={
                            "unique_original_count": 1,
                            "syndicated_duplicate_count": 0,
                            "international_count": 0,
                            "national_count": 1,
                            "local_count": 0,
                        },
                        fact_attributions=[],
                        is_seeded_mock=False,
                        content_type="news",
                    ),
                    NewsCluster(
                        id=ex_c2_id,
                        developing_event_id=ev_existing_id,
                        district_id="BD3026",
                        location_precision="District-wide",
                        geom=WKTElement("POINT(90.41 23.81)", srid=4326),
                        category="crime",
                        event_time=now - timedelta(hours=4),
                        event_time_confidence="high",
                        published_time=now - timedelta(hours=4),
                        last_article_time=now - timedelta(hours=4),
                        headline_en="Existing event step 2",
                        headline_bn="চলমান ঘটনা ২",
                        summary_en=f"Existing 2 [{outlet_ids[1]}].",
                        summary_bn="সারাংশ ২।",
                        corroboration_index=80.0,
                        coverage_breakdown={
                            "unique_original_count": 1,
                            "syndicated_duplicate_count": 0,
                            "international_count": 0,
                            "national_count": 1,
                            "local_count": 0,
                        },
                        fact_attributions=[],
                        is_seeded_mock=False,
                        content_type="news",
                    ),
                    NewsCluster(
                        id=c1_id,
                        district_id="BD3026",
                        location_precision="District-wide",
                        geom=WKTElement("POINT(90.41 23.81)", srid=4326),
                        category="crime",
                        event_time=now - timedelta(hours=3),
                        event_time_confidence="high",
                        published_time=now - timedelta(hours=3),
                        last_article_time=now - timedelta(hours=3),
                        headline_en="Port warehouse fire kills 2 in Chattogram",
                        headline_bn="চট্টগ্রামে বন্দর গুদামে আগুনে নিহত ২",
                        summary_en=f"Fire report [{outlet_ids[0]}].",
                        summary_bn="আগুনের খবর।",
                        corroboration_index=60.0,
                        coverage_breakdown={
                            "unique_original_count": 2,
                            "syndicated_duplicate_count": 0,
                            "international_count": 0,
                            "national_count": 2,
                            "local_count": 0,
                        },
                        fact_attributions=[],
                        is_seeded_mock=False,
                        content_type="news",
                    ),
                    NewsCluster(
                        id=c2_id,
                        parent_cluster_id=c1_id,
                        district_id="BD3026",
                        location_precision="District-wide",
                        geom=WKTElement("POINT(90.41 23.81)", srid=4326),
                        category="crime",
                        event_time=now - timedelta(hours=1),
                        event_time_confidence="high",
                        published_time=now - timedelta(hours=1),
                        last_article_time=now - timedelta(hours=1),
                        headline_en="Probe launched after Chattogram warehouse fire",
                        headline_bn="চট্টগ্রাম গুদাম আগুনের পর তদন্ত শুরু",
                        summary_en=f"Probe report [{outlet_ids[1]}].",
                        summary_bn="তদন্ত প্রতিবেদন।",
                        corroboration_index=60.0,
                        coverage_breakdown={
                            "unique_original_count": 2,
                            "syndicated_duplicate_count": 0,
                            "international_count": 0,
                            "national_count": 2,
                            "local_count": 0,
                        },
                        fact_attributions=[],
                        is_seeded_mock=False,
                        content_type="news",
                    ),
                ]
            )
            await setup_session.flush()
            setup_session.add_all(
                [
                    NewsClusterVector(cluster_id=ex_c1_id, centroid_embedding=vec_ex),
                    NewsClusterVector(cluster_id=ex_c2_id, centroid_embedding=vec_ex),
                    NewsClusterVector(cluster_id=c1_id, centroid_embedding=vec),
                    NewsClusterVector(cluster_id=c2_id, centroid_embedding=vec),
                    NewsArticle(
                        id=ex_a1_id,
                        outlet_id=outlet_ids[0],
                        url=f"https://{outlet_ids[0]}.example/ex1",
                        title="Existing event step 1",
                        title_norm="existing event step 1",
                        body="Existing body 1.",
                        body_norm="existing body 1",
                        language="en",
                        published_time=now - timedelta(hours=5),
                        minhash_sig=b"\x03",
                        cluster_id=ex_c1_id,
                        is_wire_duplicate=False,
                        pipeline_status="completed",
                        content_type="news",
                    ),
                    NewsArticle(
                        id=ex_a2_id,
                        outlet_id=outlet_ids[1],
                        url=f"https://{outlet_ids[1]}.example/ex2",
                        title="Existing event step 2",
                        title_norm="existing event step 2",
                        body="Existing body 2.",
                        body_norm="existing body 2",
                        language="en",
                        published_time=now - timedelta(hours=4),
                        minhash_sig=b"\x04",
                        cluster_id=ex_c2_id,
                        is_wire_duplicate=False,
                        pipeline_status="completed",
                        content_type="news",
                    ),
                    NewsArticle(
                        id=a1_id,
                        outlet_id=outlet_ids[0],
                        url=f"https://{outlet_ids[0]}.example/1",
                        title="Port warehouse fire kills 2 in Chattogram",
                        title_norm="port warehouse fire kills 2 in chattogram",
                        body="Fire body.",
                        body_norm="fire body",
                        language="en",
                        published_time=now - timedelta(hours=3),
                        minhash_sig=b"\x01",
                        cluster_id=c1_id,
                        is_wire_duplicate=False,
                        pipeline_status="completed",
                        content_type="news",
                    ),
                    NewsArticle(
                        id=a2_id,
                        outlet_id=outlet_ids[1],
                        url=f"https://{outlet_ids[1]}.example/2",
                        title="Probe launched after Chattogram warehouse fire",
                        title_norm="probe launched after chattogram warehouse fire",
                        body="Probe body.",
                        body_norm="probe body",
                        language="en",
                        published_time=now - timedelta(hours=1),
                        minhash_sig=b"\x02",
                        cluster_id=c2_id,
                        is_wire_duplicate=False,
                        pipeline_status="completed",
                        content_type="news",
                    ),
                ]
            )

    try:
        async def _fake_batch_llm(batch: list[Any], **_kw: Any):
            target_ids = [item.event_id for item in batch]
            ev_ids_to_clean.extend(target_ids)
            return (
                {
                    ev_id: (
                        "Chattogram Warehouse Fire Probe",
                        "চট্টগ্রাম গুদাম অগ্নিকাণ্ড তদন্ত",
                        f"Probe update [{outlet_ids[0]}] [{outlet_ids[1]}].",
                        f"তদন্ত আপডেট [{outlet_ids[0]}] [{outlet_ids[1]}]।",
                        [],
                    )
                    for ev_id in target_ids
                },
                [
                    LlmUsageRecord(
                        model="openai/auto:bangla-high-tpm",
                        prompt_tokens=100,
                        completion_tokens=50,
                        cost_usd=0.001,
                        items=1,
                    )
                ],
                [],
            )

        async def _failing_ledger(*_args: Any, **_kw: Any) -> None:
            raise RuntimeError("simulated ledger failure")

        async with AsyncSessionLocal() as session:
            with (
                caplog.at_level(logging.WARNING, logger="app.pipeline.developing_events"),
                patch(
                    "app.pipeline.developing_events.synthesize_event_dossier_batch_llm",
                    new=_fake_batch_llm,
                ),
                patch(
                    "app.pipeline.developing_events.record_llm_usage",
                    new=_failing_ledger,
                ),
            ):
                stats = await sync_developing_events(
                    session,
                    now_utc=now,
                    allow_llm=True,
                    commit_before_llm=True,
                )
                await session.commit()

        assert stats["promoted_events"] == 1
        assert any(
            rec.levelname == "WARNING" and "simulated ledger failure" in rec.message
            for rec in caplog.records
        )
        async with AsyncSessionLocal() as verify_sess:
            upserted = (
                await verify_sess.execute(
                    select(RealtimeOutbox).where(
                        RealtimeOutbox.event_type == "developing_event_upserted",
                        RealtimeOutbox.payload["id"].astext.in_(
                            [str(x) for x in ev_ids_to_clean if x != ev_existing_id]
                        ),
                    )
                )
            ).scalars().all()
            assert len(upserted) == 1
    finally:
        async with AsyncSessionLocal() as cleanup:
            async with cleanup.begin():
                await cleanup.execute(
                    text("UPDATE developing_event_policy SET mode='manual' WHERE id=1")
                )
                await cleanup.execute(
                    delete(NewsArticle).where(
                        NewsArticle.id.in_([ex_a1_id, ex_a2_id, a1_id, a2_id])
                    )
                )
                await cleanup.execute(
                    delete(NewsCluster).where(
                        NewsCluster.id.in_([ex_c1_id, ex_c2_id, c1_id, c2_id])
                    )
                )
                if ev_ids_to_clean:
                    await cleanup.execute(
                        delete(DevelopingEvent).where(DevelopingEvent.id.in_(ev_ids_to_clean))
                    )
                    await cleanup.execute(
                        delete(RealtimeOutbox).where(
                            RealtimeOutbox.payload["id"].astext.in_(
                                [str(x) for x in ev_ids_to_clean]
                            )
                        )
                    )
                await cleanup.execute(delete(Outlet).where(Outlet.id.in_(outlet_ids)))
        await engine.dispose()


async def test_sync_developing_events_commit_before_llm_uses_batch_at_concurrency_one(
    seeded_db: None,
    monkeypatch: Any,
) -> None:
    """commit_before_llm=True must still use the batch path when concurrency=1 and batch_items=1."""
    from unittest.mock import patch

    from geoalchemy2.elements import WKTElement

    from app.db.models import NewsArticle, Outlet
    from app.db.session import engine
    from app.pipeline import developing_events

    _ = seeded_db
    now = datetime.now(UTC)
    uid = uuid.uuid4().hex[:8]
    outlet_ids = [f"de-c1-{uid}-1", f"de-c1-{uid}-2"]
    c1_id, c2_id = uuid.uuid4(), uuid.uuid4()
    a1_id, a2_id = uuid.uuid4(), uuid.uuid4()
    vec = _unit_vec(5)
    ev_ids_to_clean: list[uuid.UUID] = []

    monkeypatch.setattr(developing_events.settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(developing_events.settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(developing_events.settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(developing_events.settings, "LLM_SUMMARY_CONCURRENCY", 1)
    monkeypatch.setattr(developing_events.settings, "LLM_SUMMARY_BATCH_ITEMS", 1)

    async with AsyncSessionLocal() as setup_session:
        async with setup_session.begin():
            for oid in outlet_ids:
                setup_session.add(
                    Outlet(
                        id=oid,
                        name_en=oid,
                        name_bn=oid,
                        domain=f"{oid}.example",
                        feed_url=f"https://{oid}.example/rss",
                        feed_type="rss",
                        language="en",
                        scope="national",
                    )
                )
            await setup_session.flush()
            setup_session.add_all(
                [
                    NewsCluster(
                        id=c1_id,
                        district_id="BD3026",
                        location_precision="District-wide",
                        geom=WKTElement("POINT(90.41 23.81)", srid=4326),
                        category="crime",
                        event_time=now - timedelta(hours=3),
                        event_time_confidence="high",
                        published_time=now - timedelta(hours=3),
                        last_article_time=now - timedelta(hours=3),
                        headline_en="Bridge collapse blocks highway in Bogura",
                        headline_bn="বগুড়ায় সেতু ধসে মহাসড়ক বন্ধ",
                        summary_en=f"Bridge report [{outlet_ids[0]}].",
                        summary_bn="সেতু প্রতিবেদন।",
                        corroboration_index=60.0,
                        coverage_breakdown={
                            "unique_original_count": 2,
                            "syndicated_duplicate_count": 0,
                            "international_count": 0,
                            "national_count": 2,
                            "local_count": 0,
                        },
                        fact_attributions=[],
                        is_seeded_mock=False,
                        content_type="news",
                    ),
                    NewsCluster(
                        id=c2_id,
                        parent_cluster_id=c1_id,
                        district_id="BD3026",
                        location_precision="District-wide",
                        geom=WKTElement("POINT(90.41 23.81)", srid=4326),
                        category="crime",
                        event_time=now - timedelta(hours=1),
                        event_time_confidence="high",
                        published_time=now - timedelta(hours=1),
                        last_article_time=now - timedelta(hours=1),
                        headline_en="Repair crew dispatched after Bogura bridge collapse",
                        headline_bn="বগুড়া সেতু ধসের পর মেরামত দল",
                        summary_en=f"Repair report [{outlet_ids[1]}].",
                        summary_bn="মেরামত প্রতিবেদন।",
                        corroboration_index=60.0,
                        coverage_breakdown={
                            "unique_original_count": 2,
                            "syndicated_duplicate_count": 0,
                            "international_count": 0,
                            "national_count": 2,
                            "local_count": 0,
                        },
                        fact_attributions=[],
                        is_seeded_mock=False,
                        content_type="news",
                    ),
                ]
            )
            await setup_session.flush()
            setup_session.add_all(
                [
                    NewsClusterVector(cluster_id=c1_id, centroid_embedding=vec),
                    NewsClusterVector(cluster_id=c2_id, centroid_embedding=vec),
                    NewsArticle(
                        id=a1_id,
                        outlet_id=outlet_ids[0],
                        url=f"https://{outlet_ids[0]}.example/1",
                        title="Bridge collapse blocks highway in Bogura",
                        title_norm="bridge collapse blocks highway in bogura",
                        body="Bridge collapse body.",
                        body_norm="bridge collapse body",
                        language="en",
                        published_time=now - timedelta(hours=3),
                        minhash_sig=b"\x01",
                        cluster_id=c1_id,
                        is_wire_duplicate=False,
                        pipeline_status="completed",
                        content_type="news",
                    ),
                    NewsArticle(
                        id=a2_id,
                        outlet_id=outlet_ids[1],
                        url=f"https://{outlet_ids[1]}.example/2",
                        title="Repair crew dispatched after Bogura bridge collapse",
                        title_norm="repair crew dispatched after bogura bridge collapse",
                        body="Repair crew body.",
                        body_norm="repair crew body",
                        language="en",
                        published_time=now - timedelta(hours=1),
                        minhash_sig=b"\x02",
                        cluster_id=c2_id,
                        is_wire_duplicate=False,
                        pipeline_status="completed",
                        content_type="news",
                    ),
                ]
            )

    batch_calls = 0
    inline_calls = 0

    try:
        async def _fake_batch_llm(batch: list[Any], **_kw: Any):
            nonlocal batch_calls
            batch_calls += 1
            assert not session.in_transaction()
            target_ids = [item.event_id for item in batch]
            ev_ids_to_clean.extend(target_ids)
            return (
                {
                    ev_id: (
                        "Bogura Bridge Collapse",
                        "বগুড়া সেতু ধস",
                        f"Bridge update [{outlet_ids[0]}] [{outlet_ids[1]}].",
                        f"সেতু আপডেট [{outlet_ids[0]}] [{outlet_ids[1]}]।",
                        [],
                    )
                    for ev_id in target_ids
                },
                [],
                [],
            )

        async def _spy_inline_llm(*_args: Any, **_kw: Any):
            nonlocal inline_calls
            inline_calls += 1
            return (
                "Fallback Inline",
                "ফলব্যাক",
                "Inline summary.",
                "ইনলাইন সারাংশ।",
                [],
            )

        async with AsyncSessionLocal() as session:
            with (
                patch(
                    "app.pipeline.developing_events.synthesize_event_dossier_batch_llm",
                    new=_fake_batch_llm,
                ),
                patch(
                    "app.pipeline.developing_events.synthesize_event_dossier_llm",
                    new=_spy_inline_llm,
                ),
                patch(
                    "app.pipeline.developing_events._DEFAULT_SYNTHESIZE_EVENT_DOSSIER_LLM",
                    new=_spy_inline_llm,
                ),
            ):
                stats = await sync_developing_events(
                    session,
                    now_utc=now,
                    allow_llm=True,
                    commit_before_llm=True,
                )
                await session.commit()

        assert batch_calls == 1
        assert inline_calls == 0
        assert stats["promoted_events"] == 1
    finally:
        async with AsyncSessionLocal() as cleanup:
            async with cleanup.begin():
                await cleanup.execute(delete(NewsArticle).where(NewsArticle.id.in_([a1_id, a2_id])))
                await cleanup.execute(delete(NewsCluster).where(NewsCluster.id.in_([c1_id, c2_id])))
                if ev_ids_to_clean:
                    await cleanup.execute(
                        delete(DevelopingEvent).where(DevelopingEvent.id.in_(ev_ids_to_clean))
                    )
                    await cleanup.execute(
                        delete(RealtimeOutbox).where(
                            RealtimeOutbox.payload["id"].astext.in_(
                                [str(x) for x in ev_ids_to_clean]
                            )
                        )
                    )
                await cleanup.execute(delete(Outlet).where(Outlet.id.in_(outlet_ids)))
        await engine.dispose()


async def test_sync_developing_events_step_c_skips_inline_llm_when_manual_flag_unlocked_mid_llm(
    seeded_db: None,
    monkeypatch: Any,
) -> None:
    """Admin unlocking manual flags mid-LLM must not run inline LLM while holding FOR UPDATE."""
    from unittest.mock import patch

    from app.db.models import NewsArticle, Outlet
    from app.db.session import engine
    from app.pipeline import developing_events

    _ = seeded_db
    now = datetime.now(UTC)
    ev_batch_id = uuid.uuid4()
    ev_locked_id = uuid.uuid4()
    c_ids = [uuid.uuid4() for _ in range(4)]
    a_ids = [uuid.uuid4() for _ in range(4)]
    outlet_id = f"unlock-outlet-{uuid.uuid4().hex[:8]}"

    monkeypatch.setattr(developing_events.settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(developing_events.settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(developing_events.settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(developing_events.settings, "LLM_SUMMARY_CONCURRENCY", 2)
    monkeypatch.setattr(developing_events.settings, "LLM_SUMMARY_BATCH_ITEMS", 4)

    try:
        async with AsyncSessionLocal() as setup_sess:
            async with setup_sess.begin():
                setup_sess.add(
                    Outlet(
                        id=outlet_id,
                        name_en="Unlock Outlet",
                        name_bn="আনলক আউটলেট",
                        domain=f"{outlet_id}.example.org",
                        feed_type="rss",
                        scope="national",
                        language="en",
                        feed_url=f"https://example.org/{outlet_id}/rss",
                        is_active=True,
                    )
                )
                for ev_id, manual in [(ev_batch_id, False), (ev_locked_id, True)]:
                    setup_sess.add(
                        DevelopingEvent(
                            id=ev_id,
                            status="developing",
                            sensitivity_tier="crisis",
                            primary_category="crime",
                            title_en="",
                            title_bn="",
                            situation_summary_en="",
                            situation_summary_bn="",
                            fact_attributions=[],
                            affected_district_ids=[],
                            cluster_count=2,
                            distinct_bst_days=1,
                            unique_original_sources_count=1,
                            coverage_breakdown={},
                            max_corroboration_index=Decimal("80.00"),
                            spotlight_score=Decimal("1000.00"),
                            started_at=now - timedelta(hours=3),
                            last_development_at=now - timedelta(hours=1),
                            entity_anchors=["dhaka"],
                            is_approved=False,
                            is_manual_title=manual,
                            is_manual_summary=manual,
                        )
                    )
                await setup_sess.flush()

                for idx, (cid, aid) in enumerate(zip(c_ids, a_ids, strict=True)):
                    ev_id = ev_batch_id if idx < 2 else ev_locked_id
                    ts = now - timedelta(hours=3 if idx % 2 == 0 else 1)
                    setup_sess.add(
                        NewsCluster(
                            id=cid,
                            developing_event_id=ev_id,
                            location_precision="National",
                            category="crime",
                            content_type="news",
                            is_travel_alert=False,
                            event_time=ts,
                            event_time_confidence="high",
                            published_time=ts,
                            headline_en=f"Security update {idx} in Dhaka",
                            headline_bn=f"ঢাকায় নিরাপত্তা আপডেট {idx}",
                            summary_en="Security update summary.",
                            summary_bn="নিরাপত্তা আপডেট সারাংশ।",
                            corroboration_index=Decimal("80.00"),
                            coverage_breakdown={},
                            fact_attributions=[],
                            is_seeded_mock=False,
                        )
                    )
                    await setup_sess.flush()
                    setup_sess.add(
                        NewsArticle(
                            id=aid,
                            outlet_id=outlet_id,
                            url=f"https://example.org/{aid}",
                            title=f"Security update {idx} in Dhaka",
                            title_norm=f"security update {idx} in dhaka",
                            title_clean_norm=f"security update {idx} in dhaka",
                            body="Security update body.",
                            body_norm="security update body",
                            language="en",
                            published_time=ts,
                            minhash_sig=b"\x01" * 16,
                            cluster_id=cid,
                            is_wire_duplicate=False,
                            pipeline_status="completed",
                        )
                    )

        inline_calls: list[uuid.UUID] = []
        batch_calls = 0

        async def _fake_batch_llm(batch: list[Any], **_kw: Any):
            nonlocal batch_calls
            batch_calls += 1
            async with AsyncSessionLocal() as admin_sess:
                async with admin_sess.begin():
                    locked_ev = await admin_sess.get(DevelopingEvent, ev_locked_id)
                    assert locked_ev is not None
                    locked_ev.is_manual_title = False
                    locked_ev.is_manual_summary = False
            return (
                {
                    item.event_id: (
                        "Batch Event Title",
                        "ব্যাচ শিরোনাম",
                        "Fresh summary [Unlock Outlet].",
                        "নতুন সারাংশ [Unlock Outlet]।",
                        [],
                    )
                    for item in batch
                },
                [],
                [],
            )

        async def _spy_inline_llm(_session: Any, event: DevelopingEvent, *_args: Any, **_kw: Any):
            inline_calls.append(event.id)
            return (
                "Inline Event Title",
                "ইনলাইন শিরোনাম",
                "Inline summary [Unlock Outlet].",
                "ইনলাইন সারাংশ [Unlock Outlet]।",
                [],
            )

        async with AsyncSessionLocal() as worker_sess:
            with (
                patch(
                    "app.pipeline.developing_events.synthesize_event_dossier_batch_llm",
                    new=_fake_batch_llm,
                ),
                patch(
                    "app.pipeline.developing_events.synthesize_event_dossier_llm",
                    new=_spy_inline_llm,
                ),
                patch(
                    "app.pipeline.developing_events._DEFAULT_SYNTHESIZE_EVENT_DOSSIER_LLM",
                    new=_spy_inline_llm,
                ),
            ):
                await sync_developing_events(
                    worker_sess,
                    now_utc=now,
                    allow_llm=True,
                    commit_before_llm=True,
                )
                await worker_sess.commit()

        assert batch_calls == 1
        assert inline_calls == []
    finally:
        async with AsyncSessionLocal() as cleanup:
            async with cleanup.begin():
                await cleanup.execute(delete(NewsArticle).where(NewsArticle.id.in_(a_ids)))
                await cleanup.execute(delete(NewsCluster).where(NewsCluster.id.in_(c_ids)))
                await cleanup.execute(
                    delete(DevelopingEvent).where(
                        DevelopingEvent.id.in_([ev_batch_id, ev_locked_id])
                    )
                )
                await cleanup.execute(
                    delete(RealtimeOutbox).where(
                        RealtimeOutbox.payload["id"].astext.in_(
                            [str(ev_batch_id), str(ev_locked_id)]
                        )
                    )
                )
                await cleanup.execute(delete(Outlet).where(Outlet.id == outlet_id))
        await engine.dispose()
