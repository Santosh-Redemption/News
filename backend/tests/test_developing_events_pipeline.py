"""Unit and integration tests for Developing Events pipeline (Task 3)."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock, patch

import numpy as np
from sqlalchemy import delete, select

from app.db.models import DevelopingEvent, NewsArticle, NewsCluster, Outlet, RealtimeOutbox
from app.db.session import AsyncSessionLocal
from app.pipeline.developing_events import (
    classify_event_cluster_eligibility,
    compute_event_spotlight_score,
    recompute_event_aggregates,
    sync_developing_events,
    synthesize_event_dossier_fallback,
)
from app.schemas.map_contract import DevelopingEventSummary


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
                assert ev.unique_original_sources_count == 4

                # Check outbox payload for this event parses cleanly as DevelopingEventSummary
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
                parsed_summary = DevelopingEventSummary.model_validate(ob.payload)
                assert parsed_summary.id == str(ev_id)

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
    """Vectorized Step A2 helper matches _cluster_matches_active_event across geo/national gates."""
    from app.pipeline.developing_events import (
        _cluster_matches_active_event,
        _match_unattached_clusters_to_events_sync,
    )

    now = datetime.now(UTC)
    c_overlap = _make_memory_cluster(
        district_id="BD2003",
        location_precision="District-wide",
        headline_en="Gas explosion in Chattogram factory",
        summary_en="Chattogram factory gas explosion injured workers.",
        event_time=now,
    )
    c_overlap.centroid_embedding = _unit_vec(1, 2, 0.2)

    c_national = _make_memory_cluster(
        district_id=None,
        location_precision="National",
        headline_en="Bangladesh Bank policy rate update",
        summary_en="Bangladesh Bank raised policy rate.",
        event_time=now,
    )
    c_national.centroid_embedding = _unit_vec(5)

    c_no_entity = _make_memory_cluster(
        district_id="BD2003",
        location_precision="District-wide",
        headline_en="Unrelated local report",
        summary_en="Nothing matching here.",
        event_time=now,
    )
    c_no_entity.centroid_embedding = _unit_vec(1)

    ev_overlap = DevelopingEvent(
        id=uuid.uuid4(),
        status="developing",
        sensitivity_tier="crisis",
        primary_category="transport",
        title_en="Chattogram blast",
        title_bn="চট্টগ্রাম বিস্ফোরণ",
        situation_summary_en="Summary",
        situation_summary_bn="সারাংশ",
        fact_attributions=[],
        affected_district_ids=["BD2003"],
        started_at=now,
        last_development_at=now,
        centroid_embedding=_unit_vec(1),
        entity_anchors=["chattogram", "gas"],
    )
    ev_national = DevelopingEvent(
        id=uuid.uuid4(),
        status="developing",
        sensitivity_tier="trending",
        primary_category="economy",
        title_en="BB rate",
        title_bn="ব্যাংক হার",
        situation_summary_en="Summary",
        situation_summary_bn="সারাংশ",
        fact_attributions=[],
        affected_district_ids=[],
        started_at=now,
        last_development_at=now,
        centroid_embedding=_unit_vec(5),
        entity_anchors=["bank", "policy"],
    )

    clusters = [c_overlap, c_national, c_no_entity]
    events = [ev_overlap, ev_national]

    expected: list[tuple[int, int]] = []
    for c_idx, c in enumerate(clusters):
        best_ev_idx: int | None = None
        best_sim = -1.0
        for ev_idx, ev in enumerate(events):
            sim = _cluster_matches_active_event(c, ev)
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
            f"{c.headline_en} {c.headline_bn}",
            f"{c.summary_en} {c.summary_bn}",
        )
        for idx, c in enumerate(clusters)
    ]
    event_snaps = [
        (
            ev_idx,
            ev.centroid_embedding,
            set(ev.affected_district_ids or []),
            set(ev.entity_anchors or []),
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
            district_id="BD2015",
            event_time=now - timedelta(hours=5 - idx),
            headline_en=" ".join(f"TokenAlpha{idx}{k:02d}" for k in range(18)),
            headline_bn="চট্টগ্রাম বন্দরে শ্রমিকদের ধর্মঘট ঘোষণা" if idx == 0 else "বন্দরের আপডেট",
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
