"""Tests for news-derived travel/unrest/law-enforcement alert extraction and travel filter."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

from sqlalchemy import func, select

from app.config import settings
from app.db.models import Alert, DevelopingEvent, NewsCluster, RealtimeOutbox
from app.db.session import AsyncSessionLocal, engine
from app.pipeline.alerts.news_extractor import (
    _map_alert_precision,
    classify_news_incident_alert,
    extract_news_incident_alerts,
)
from app.pipeline.classifier import detect_travel_alert
from app.scripts.seed_all import seed_alert_sources


def test_detect_travel_alert_tightens_body_false_positives() -> None:
    """Incidental mentions of traffic/congestion late in unrelated stories stay false."""
    assert (
        detect_travel_alert(
            "NSU celebrates 20 years of Confucius Institute",
            "Students and diplomats gathered on campus. " + ("x " * 160) + "শহরে যানজট ছিল।",
        )
        is False
    )
    assert (
        detect_travel_alert(
            "রাষ্ট্রপতির সঙ্গে কানাডার গভর্নর জেনারেলের বৈঠক",
            "বৈঠকে দ্বিপাক্ষিক বাণিজ্য নিয়ে আলোচনা হয়। শহরের যানজট নিরসনে পরামর্শ দেওয়া হয়।",
        )
        is False
    )
    assert (
        detect_travel_alert(
            "যমুনা সেতুর পূর্ব প্রান্তে ট্রাক বিকল, ১৪ কিলোমিটার যানজট",
            "মহাসড়কে যানবাহন চলাচল ধীরগতির।",
        )
        is True
    )


def test_classify_news_incident_alert_categories_and_foreign_filter() -> None:
    """Classify travel, unrest, and law-enforcement incidents while rejecting foreign noise."""
    unrest = classify_news_incident_alert(
        "Highway blockade and clashes erupt in Savar over factory closure",
        "সাভারে কারখানা বন্ধের প্রতিবাদে মহাসড়ক অবরোধ ও সংঘর্ষ",
        "Protesters clashed with police on the Dhaka-Aricha highway.",
        "ঢাকা-আরিচা মহাসড়কে পুলিশ ও শ্রমিকদের সংঘর্ষ হয়েছে।",
        category="politics",
        is_travel_alert=True,
        corroboration_index=78.0,
        district_id="BD3026",
        location_precision="Upazila",
    )
    assert unrest is not None
    assert unrest[0] == "unrest"
    assert unrest[1] == "severe"
    assert unrest[3] == "observed"

    law_enf = classify_news_incident_alert(
        "Joint forces arrest 4 in Dhaka arms raid",
        "ঢাকায় যৌথ বাহিনীর অভিযানে অস্ত্রসহ ৪ জন গ্রেপ্তার",
        "Police and army recovered firearms during an overnight raid.",
        "পুলিশ ও সেনাবাহিনীর যৌথ অভিযানে অস্ত্র উদ্ধার হয়েছে।",
        category="crime",
        is_travel_alert=False,
        corroboration_index=72.0,
        district_id="BD3026",
        location_precision="Exact",
    )
    assert law_enf is not None
    assert law_enf[0] == "law_enforcement"
    assert law_enf[1] == "severe"
    assert law_enf[3] == "observed"

    travel = classify_news_incident_alert(
        "Ferry services suspended on Paturia-Daulatdia route due to dense fog",
        "ঘন কুয়াশায় পাটুরিয়া-দৌলতদিয়া নৌপথে ফেরি চলাচল বন্ধ",
        "Hundreds of vehicles are waiting at the terminal.",
        "ঘাটে শতাধিক যানবাহন আটকা পড়েছে।",
        category="transport",
        is_travel_alert=True,
        corroboration_index=61.3,
        district_id="BD3056",
        location_precision="District-wide",
    )
    assert travel is not None
    assert travel[0] == "transport"
    assert travel[3] == "likely"

    foreign_noise = classify_news_incident_alert(
        "Aspiring actress arrested with four pistols in Mumbai",
        "মুম্বাইয়ে চারটি পিস্তলসহ গ্রেপ্তার",
        "Mumbai police seized firearms during a raid in Maharashtra.",
        "মুম্বাই পুলিশ অভিযান চালিয়েছে।",
        category="crime",
        is_travel_alert=False,
        corroboration_index=70.0,
        district_id=None,
        location_precision="National",
    )
    assert foreign_noise is None

    assert _map_alert_precision("Upazila", "BD3026") == "District-wide"
    assert _map_alert_precision("Exact", "BD3026") == "Exact"
    assert _map_alert_precision("National", None) == "National"


async def test_extract_news_incident_alerts_roundtrip() -> None:
    """Promoting a localized unrest cluster creates a valid Alert + outbox row."""
    cid = uuid4()
    now_utc = datetime.now(UTC)
    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await seed_alert_sources(session)
                cluster = NewsCluster(
                    id=cid,
                    district_id="BD3026",
                    upazila_id=None,
                    location_precision="District-wide",
                    resolved_landmark=None,
                    geom=func.ST_SetSRID(func.ST_MakePoint(90.4125, 23.8103), 4326),
                    category="politics",
                    content_type="news",
                    is_travel_alert=True,
                    event_time=now_utc - timedelta(minutes=20),
                    event_time_confidence="high",
                    published_time=now_utc - timedelta(minutes=15),
                    headline_en="Road blockade and clash reported near Dhaka",
                    headline_bn="ঢাকার কাছে সড়ক অবরোধ ও সংঘর্ষ",
                    summary_en="Police dispersed protesters after clashes on the highway.",
                    summary_bn="মহাসড়কে সংঘর্ষের পর পুলিশ অবরোধকারীদের সরিয়ে দেয়।",
                    corroboration_index=Decimal("74.50"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 2,
                        "local_count": 0,
                        "unique_original_count": 2,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                    mentioned_district_ids=["BD3026"],
                    is_seeded_mock=False,
                )
                session.add(cluster)
                await session.flush()

                stats = await extract_news_incident_alerts(session)
                assert stats["upserted_alerts"] >= 1

                alert = (
                    await session.execute(
                        select(Alert).where(
                            Alert.source_id == "news-incident-alerts",
                            Alert.external_id == f"cluster:{cid}",
                        )
                    )
                ).scalar_one()
                assert alert.alert_category == "unrest"
                assert alert.severity == "severe"
                assert alert.is_high_priority is True
                assert alert.primary_district_id == "BD3026"
                await session.rollback()
    finally:
        await engine.dispose()


async def test_followup_crisis_cluster_in_developing_event_updates_single_event_alert_without_churn() -> None:  # noqa: E501
    """Day 2+ follow-ups update one event:<id> alert deterministically and retire cluster:<id>."""
    ev_id = uuid4()
    c1_id = uuid4()
    c2_id = uuid4()
    now_utc = datetime.now(UTC)
    day1_time = now_utc - timedelta(hours=20)
    day2_time = now_utc - timedelta(hours=2)
    portal_base = settings.NEWS_PORTAL_BASE_URL.rstrip("/")

    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await seed_alert_sources(session)
                # 1. Standalone Day 1 cluster creates cluster:<c1_id> alert first
                c1 = NewsCluster(
                    id=c1_id,
                    district_id="BD2003",
                    location_precision="District-wide",
                    geom=func.ST_SetSRID(func.ST_MakePoint(92.2194, 22.1953), 4326),
                    category="crime",
                    content_type="news",
                    is_travel_alert=True,
                    event_time=day1_time,
                    event_time_confidence="high",
                    published_time=day1_time,
                    headline_en="KNF gunfight at Bandarban BGB post",
                    headline_bn="বান্দরবানে বিজিবি ক্যাম্পে কেএনএফ গোলাগুলি",
                    summary_en="Armed KNF members attacked a BGB post in Bandarban.",
                    summary_bn="বান্দরবানে বিজিবি ক্যাম্পে কেএনএফ হামলা চালিয়েছে।",
                    corroboration_index=Decimal("78.00"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 4,
                        "local_count": 0,
                        "unique_original_count": 4,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                    mentioned_district_ids=["BD2003"],
                    is_seeded_mock=False,
                )
                session.add(c1)
                await session.flush()

                first_stats = await extract_news_incident_alerts(session)
                assert first_stats["changed_alerts"] >= 1

                day1_alert = (
                    await session.execute(
                        select(Alert).where(
                            Alert.source_id == "news-incident-alerts",
                            Alert.external_id == f"cluster:{c1_id}",
                        )
                    )
                ).scalar_one()
                assert day1_alert.is_active is True

                # 2. Promote c1 + add Day 2 follow-up c2 into DevelopingEvent
                ev = DevelopingEvent(
                    id=ev_id,
                    status="developing",
                    sensitivity_tier="crisis",
                    primary_category="crime",
                    alert_category="law_enforcement",
                    title_en="Bandarban Hills Security Crisis",
                    title_bn="বান্দরবান পাহাড় নিরাপত্তা সংকট",
                    situation_summary_en="Joint operation follows KNF attack [Prothom Alo].",
                    situation_summary_bn="হামলার পর যৌথ অভিযান চলছে [প্রথম আলো]।",
                    fact_attributions=[],
                    primary_district_id="BD2003",
                    affected_district_ids=["BD2003", "BD2084"],
                    root_cluster_id=c1_id,
                    latest_cluster_id=c1_id,
                    cluster_count=2,
                    distinct_bst_days=2,
                    unique_original_sources_count=5,
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 5,
                        "local_count": 0,
                        "unique_original_count": 5,
                        "syndicated_duplicate_count": 0,
                    },
                    max_corroboration_index=Decimal("82.00"),
                    spotlight_score=Decimal("1120.00"),
                    started_at=day1_time,
                    last_development_at=day2_time,
                    entity_anchors=["bandarban", "knf"],
                )
                session.add(ev)
                await session.flush()

                c1.developing_event_id = ev_id
                c2 = NewsCluster(
                    id=c2_id,
                    parent_cluster_id=c1_id,
                    developing_event_id=ev_id,
                    district_id="BD2003",
                    location_precision="District-wide",
                    geom=func.ST_SetSRID(func.ST_MakePoint(92.2194, 22.1953), 4326),
                    category="crime",
                    content_type="news",
                    is_travel_alert=True,
                    event_time=day2_time,
                    event_time_confidence="high",
                    published_time=day2_time,
                    headline_en="Army and BGB launch joint combing operation in Bandarban",
                    headline_bn="বান্দরবানে সেনাবাহিনী ও বিজিবির যৌথ চিরুনি অভিযান",
                    summary_en="Joint forces launched combing operations across Bandarban.",
                    summary_bn="বান্দরবান জুড়ে যৌথ বাহিনী চিরুনি অভিযান শুরু করেছে।",
                    corroboration_index=Decimal("82.00"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 3,
                        "local_count": 0,
                        "unique_original_count": 3,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                    mentioned_district_ids=["BD2003", "BD2084"],
                    is_seeded_mock=False,
                )
                session.add(c2)
                await session.flush()
                ev.latest_cluster_id = c2_id
                await session.flush()

                # 3. Run extraction: single event:<ev_id> active, cluster:<c1_id> expired
                second_stats = await extract_news_incident_alerts(session)
                assert second_stats["changed_alerts"] >= 1
                assert second_stats["expired_alerts"] >= 1

                ev_alert = (
                    await session.execute(
                        select(Alert).where(
                            Alert.source_id == "news-incident-alerts",
                            Alert.external_id == f"event:{ev_id}",
                        )
                    )
                ).scalar_one()
                assert ev_alert.is_active is True
                assert ev_alert.source_url == f"{portal_base}/events/{ev_id}"
                assert set(ev_alert.affected_district_ids) >= {"BD2003", "BD2084"}
                expected_expires = day2_time + timedelta(hours=48)
                assert abs((ev_alert.expires_at - expected_expires).total_seconds()) < 1.0

                retired_day1_alert = (
                    await session.execute(
                        select(Alert).where(
                            Alert.source_id == "news-incident-alerts",
                            Alert.external_id == f"cluster:{c1_id}",
                        )
                    )
                ).scalar_one()
                assert retired_day1_alert.is_active is False

                expired_outbox = (
                    await session.execute(
                        select(RealtimeOutbox).where(
                            RealtimeOutbox.event_type == "alert_expired",
                            RealtimeOutbox.payload["id"].astext == str(retired_day1_alert.id),
                        )
                    )
                ).scalar_one_or_none()
                assert expired_outbox is not None

                # 4. Re-running on unchanged clusters yields zero churn (changed_alerts == 0)
                third_stats = await extract_news_incident_alerts(session)
                assert third_stats["changed_alerts"] == 0

                await session.rollback()
    finally:
        await engine.dispose()


async def test_weather_disaster_event_does_not_emit_news_incident_alert() -> None:
    """weather_disaster DevelopingEvent clusters stay out of news-incident-alerts."""
    assert (
        classify_news_incident_alert(
            "Cyclone depression intensifies over Bay of Bengal, coastal warning issued",
            "বঙ্গোপসাগরে নিম্নচাপ ঘনীভূত, উপকূলে সতর্ক সংকেত",
            "BMD advised maritime ports to hoist cautionary signal 4.",
            "আবহাওয়া অধিদপ্তর সমুদ্রবন্দরগুলোকে ৪ নম্বর সতর্ক সংকেত দেখাতে বলেছে।",
            category="weather_disaster",
            is_travel_alert=False,
            corroboration_index=84.0,
            district_id="BD2022",
            location_precision="District-wide",
        )
        is None
    )

    ev_id = uuid4()
    c_id = uuid4()
    now_utc = datetime.now(UTC)
    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await seed_alert_sources(session)
                ev = DevelopingEvent(
                    id=ev_id,
                    status="developing",
                    sensitivity_tier="crisis",
                    primary_category="weather_disaster",
                    alert_category=None,
                    title_en="Bay of Bengal Cyclone Watch",
                    title_bn="বঙ্গোপসাগরে ঘূর্ণিঝড় সতর্কতা",
                    situation_summary_en="Cyclone approaching coast [Prothom Alo].",
                    situation_summary_bn="উপকূলের দিকে ঘূর্ণিঝড় এগোচ্ছে [প্রথম আলো]।",
                    fact_attributions=[],
                    primary_district_id="BD2022",
                    affected_district_ids=["BD2022"],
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
                    max_corroboration_index=Decimal("84.00"),
                    spotlight_score=Decimal("1080.00"),
                    started_at=now_utc - timedelta(hours=3),
                    last_development_at=now_utc - timedelta(hours=1),
                    entity_anchors=["cyclone"],
                )
                session.add(ev)
                await session.flush()

                session.add(
                    NewsCluster(
                        id=c_id,
                        developing_event_id=ev_id,
                        district_id="BD2022",
                        location_precision="District-wide",
                        geom=func.ST_SetSRID(func.ST_MakePoint(91.988, 21.427), 4326),
                        category="weather_disaster",
                        content_type="news",
                        is_travel_alert=False,
                        event_time=now_utc - timedelta(hours=1),
                        event_time_confidence="high",
                        published_time=now_utc - timedelta(hours=1),
                        headline_en="Cyclone signal raised at Cox's Bazar port",
                        headline_bn="কক্সবাজার বন্দরে ঘূর্ণিঝড়ের সতর্ক সংকেত",
                        summary_en="Meteorological office raised cyclone warning signal.",
                        summary_bn="আবহাওয়া অফিস সতর্ক সংকেত বাড়িয়েছে।",
                        corroboration_index=Decimal("84.00"),
                        coverage_breakdown={
                            "international_count": 0,
                            "national_count": 4,
                            "local_count": 0,
                            "unique_original_count": 4,
                            "syndicated_duplicate_count": 0,
                        },
                        fact_attributions=[],
                        mentioned_district_ids=["BD2022"],
                        is_seeded_mock=False,
                    )
                )
                await session.flush()

                await extract_news_incident_alerts(session)
                ev_alert = (
                    await session.execute(
                        select(Alert).where(
                            Alert.source_id == "news-incident-alerts",
                            Alert.external_id == f"event:{ev_id}",
                        )
                    )
                ).scalar_one_or_none()
                assert ev_alert is None
                await session.rollback()
    finally:
        await engine.dispose()


async def test_corroboration_gating_rejects_single_source_and_promotes_local_clusters() -> None:
    """Single-source (30.2) stays rejected; 2 local (51.3) & 3 outlets (66.0) promote equally."""
    c_single_id = uuid4()
    c_two_local_id = uuid4()
    c_three_id = uuid4()
    now_utc = datetime.now(UTC)
    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await seed_alert_sources(session)
                session.add_all(
                    [
                        NewsCluster(
                            id=c_single_id,
                            district_id="BD6091",
                            location_precision="District-wide",
                            geom=func.ST_SetSRID(func.ST_MakePoint(91.8687, 24.8949), 4326),
                            category="transport",
                            content_type="news",
                            is_travel_alert=True,
                            event_time=now_utc - timedelta(minutes=30),
                            event_time_confidence="high",
                            published_time=now_utc - timedelta(minutes=30),
                            headline_en="Ferry suspended on Sylhet river crossing due to fog",
                            headline_bn="কুয়াশায় সিলেটে ফেরি চলাচল বন্ধ",
                            summary_en="Single paper reported fog halting ferry crossings.",
                            summary_bn="একটি পত্রিকা ফেরি বন্ধের খবর দিয়েছে।",
                            corroboration_index=Decimal("30.20"),
                            coverage_breakdown={
                                "international_count": 0,
                                "national_count": 0,
                                "local_count": 1,
                                "unique_original_count": 1,
                                "syndicated_duplicate_count": 0,
                            },
                            fact_attributions=[],
                            mentioned_district_ids=["BD6091"],
                            is_seeded_mock=False,
                        ),
                        NewsCluster(
                            id=c_two_local_id,
                            district_id="BD6091",
                            location_precision="District-wide",
                            geom=func.ST_SetSRID(func.ST_MakePoint(91.8687, 24.8949), 4326),
                            category="transport",
                            content_type="news",
                            is_travel_alert=True,
                            event_time=now_utc - timedelta(minutes=25),
                            event_time_confidence="high",
                            published_time=now_utc - timedelta(minutes=25),
                            headline_en="10 km highway tailback in Sylhet after truck breakdown",
                            headline_bn="ট্রাক বিকল হওয়ায় সিলেটে মহাসড়কে ১০ কিলোমিটার যানজট",
                            summary_en="Two local papers confirmed heavy tailback on the highway.",
                            summary_bn="দুটি স্থানীয় পত্রিকা মহাসড়কে যানজটের খবর নিশ্চিত করেছে।",
                            corroboration_index=Decimal("51.30"),
                            coverage_breakdown={
                                "international_count": 0,
                                "national_count": 0,
                                "local_count": 2,
                                "unique_original_count": 2,
                                "syndicated_duplicate_count": 0,
                            },
                            fact_attributions=[],
                            mentioned_district_ids=["BD6091"],
                            is_seeded_mock=False,
                        ),
                        NewsCluster(
                            id=c_three_id,
                            district_id="BD2015",
                            location_precision="District-wide",
                            geom=func.ST_SetSRID(func.ST_MakePoint(91.7832, 22.3569), 4326),
                            category="transport",
                            content_type="news",
                            is_travel_alert=True,
                            event_time=now_utc - timedelta(minutes=20),
                            event_time_confidence="high",
                            published_time=now_utc - timedelta(minutes=20),
                            headline_en="Ferry movement halted across Karnaphuli due to dense fog",
                            headline_bn="ঘন কুয়াশায় কর্ণফুলীতে ফেরি চলাচল বন্ধ",
                            summary_en="Three district dailies confirmed ferry service suspension.",
                            summary_bn="তিনটি জেলা পত্রিকা ফেরি চলাচল বন্ধের খবর জানিয়েছে।",
                            corroboration_index=Decimal("66.00"),
                            coverage_breakdown={
                                "international_count": 0,
                                "national_count": 0,
                                "local_count": 3,
                                "unique_original_count": 3,
                                "syndicated_duplicate_count": 0,
                            },
                            fact_attributions=[],
                            mentioned_district_ids=["BD2015"],
                            is_seeded_mock=False,
                        ),
                    ]
                )
                await session.flush()

                await extract_news_incident_alerts(session)

                single_alert = (
                    await session.execute(
                        select(Alert).where(
                            Alert.source_id == "news-incident-alerts",
                            Alert.external_id == f"cluster:{c_single_id}",
                        )
                    )
                ).scalar_one_or_none()
                assert single_alert is None

                two_local_alert = (
                    await session.execute(
                        select(Alert).where(
                            Alert.source_id == "news-incident-alerts",
                            Alert.external_id == f"cluster:{c_two_local_id}",
                        )
                    )
                ).scalar_one()
                assert two_local_alert.certainty == "likely"
                assert two_local_alert.is_high_priority is False
                assert two_local_alert.raw_payload["corroboration_index"] == 51.3

                three_local_alert = (
                    await session.execute(
                        select(Alert).where(
                            Alert.source_id == "news-incident-alerts",
                            Alert.external_id == f"cluster:{c_three_id}",
                        )
                    )
                ).scalar_one()
                assert three_local_alert.certainty == "observed"
                assert three_local_alert.is_high_priority is True
                assert three_local_alert.raw_payload["corroboration_index"] == 66.0

                await session.rollback()
    finally:
        await engine.dispose()
