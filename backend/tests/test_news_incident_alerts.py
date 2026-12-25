"""Tests for news-derived travel/unrest/law-enforcement alert extraction and travel filter."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

from sqlalchemy import func, select

from app.config import settings
from app.db.models import Alert, DevelopingEvent, NewsCluster, NewsClusterVector, RealtimeOutbox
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
                    is_approved=True,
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


def test_news_extractor_ignores_non_hazard_police_items_and_foreign_bangla_tokens() -> None:
    """Reject non-hazard police items, ceremonial rallies, crashes, and Bangla foreign places."""
    # 1. Individual affair arrest warrant (EN + BN)
    assert (
        classify_news_incident_alert(
            "Arrest warrant issued against DMP officer over extramarital affair",
            "পরকীয়া মামলায় ডিএমপি কর্মকর্তার বিরুদ্ধে গ্রেপ্তারি পরোয়ানা",
            "A Dhaka court issued an arrest warrant against a police inspector.",
            "ঢাকার আদালত ওই পুলিশ কর্মকর্তার বিরুদ্ধে গ্রেপ্তারি পরোয়ানা জারি করেছেন।",
            category="crime",
            is_travel_alert=False,
            corroboration_index=75.0,
            district_id="BD3026",
            location_precision="District-wide",
        )
        is None
    )

    # 2. Welfare grant / financial aid (EN + BN)
    assert (
        classify_news_incident_alert(
            "BGB distributes welfare grant among injured personnel",
            "আহত বিজিবি সদস্যদের পরিবারের মাঝে কল্যাণ অনুদান বিতরণ",
            "BGB handed over financial aid and medical grants to injured members.",
            "বিজিবি মহাপরিচালক আহত সদস্যদের মাঝে আর্থিক সহায়তা ও অনুদান প্রদান করেন।",
            category="civic",
            is_travel_alert=False,
            corroboration_index=75.0,
            district_id="BD3026",
            location_precision="District-wide",
        )
        is None
    )

    # 3. Lost / recovered mobile handsets (EN + BN)
    assert (
        classify_news_incident_alert(
            "Police recover 80 lost mobile phones in Dhaka drive",
            "পুলিশের অভিযানে হারিয়ে যাওয়া ৮০টি মোবাইল ফোন উদ্ধার",
            "DMP police recovered 80 lost mobile handsets and handed them to owners.",
            "ডিবি পুলিশ অভিযান চালিয়ে ৮০টি হারানো মোবাইল উদ্ধার করেছে।",
            category="crime",
            is_travel_alert=False,
            corroboration_index=75.0,
            district_id="BD3026",
            location_precision="District-wide",
        )
        is None
    )

    # 4. Ceremonial Victory Day flag rally (EN + BN, even mentioning road/police)
    assert (
        classify_news_incident_alert(
            "700-ft Victory Day flag rally held in Bogura",
            "বগুড়ায় ৭০০ ফুট দীর্ঘ বিজয় দিবসের পতাকা মিছিল",
            "Participants marched along the main road with police escort.",
            "পুলিশের নিরাপত্তায় মিছিলটি শহরের প্রধান সড়ক প্রদক্ষিণ করে।",
            category="civic",
            is_travel_alert=False,
            corroboration_index=75.0,
            district_id="BD5010",
            location_precision="District-wide",
        )
        is None
    )

    # 5. Isolated traffic crash without blockade/strike/tailback
    assert (
        classify_news_incident_alert(
            "Two killed in Gazipur road crash",
            "গাজীপুরে সড়ক দুর্ঘটনায় দুইজন নিহত",
            "A bus collided with an auto-rickshaw on the highway, killing two.",
            "মহাসড়কে বাস ও অটোরিকশার সংঘর্ষে দুজন নিহত হয়েছেন।",
            category="transport",
            is_travel_alert=False,
            corroboration_index=78.0,
            district_id="BD3033",
            location_precision="District-wide",
        )
        is None
    )
    assert (
        classify_news_incident_alert(
            "Two killed in Gazipur road crash",
            "গাজীপুরে সড়ক দুর্ঘটনায় দুইজন নিহত",
            "A bus hit a truck early morning.",
            "ভোরে বাসের ধাক্কায় দুজন নিহত হয়েছেন।",
            category="transport",
            is_travel_alert=True,
            corroboration_index=78.0,
            district_id="BD3033",
            location_precision="District-wide",
        )
        is None
    )

    # 6. Bangla foreign place tokens rejected unconditionally (even with district_id or পুলিশ)
    assert (
        classify_news_incident_alert(
            "Clashes with police injure 10",
            "দিল্লিতে পুলিশের সাথে সংঘর্ষে আহত ১০",
            "Protesters clashed with police.",
            "পুলিশ ও বিক্ষোভকারীদের মধ্যে সংঘর্ষ হয়েছে।",
            category="politics",
            is_travel_alert=False,
            corroboration_index=80.0,
            district_id="BD3026",
            location_precision="District-wide",
        )
        is None
    )
    assert (
        classify_news_incident_alert(
            "Armed group clash",
            "মুম্বাইয়ে যৌথ অভিযানে অস্ত্র উদ্ধার",
            "Firearms seized during raid.",
            "পুলিশ অস্ত্র উদ্ধার করেছে।",
            category="crime",
            is_travel_alert=False,
            corroboration_index=80.0,
            district_id="BD3026",
            location_precision="Exact",
        )
        is None
    )

    # 7. Active public-safety disruptions still classify
    crash_blockade = classify_news_incident_alert(
        "Road crash triggers 6-km highway tailback in Gazipur",
        "গাজীপুরে সড়ক দুর্ঘটনার পর মহাসড়কে ৬ কিলোমিটার যানজট",
        "Traffic remains halted on the Dhaka-Mymensingh highway.",
        "ঢাকা-ময়মনসিংহ মহাসড়কে যান চলাচল বন্ধ রয়েছে।",
        category="transport",
        is_travel_alert=True,
        corroboration_index=72.0,
        district_id="BD3033",
        location_precision="District-wide",
    )
    assert crash_blockade is not None
    assert crash_blockade[0] == "transport"


def test_non_hazard_exclusion_scoped_to_headlines_and_shootout_severity() -> None:
    """Summary mentions of medical aid/warrants/phones must not suppress real incidents."""
    clash_with_aid = classify_news_incident_alert(
        "Violent clash erupts between rival groups in Sylhet",
        "সিলেটে দুই পক্ষের সংঘর্ষে আহত ১৫",
        "Police intervened and medical aid provided to injured bystanders.",
        "আহতদের হাসপাতালে চিকিৎসা সহায়তা দেওয়া হয়েছে।",
        category="politics",
        is_travel_alert=False,
        corroboration_index=72.0,
        district_id="BD6091",
        location_precision="District-wide",
    )
    assert clash_with_aid is not None
    assert clash_with_aid[0] == "unrest"
    assert clash_with_aid[1] == "severe"

    raid_shootout = classify_news_incident_alert(
        "Police raid leads to shootout in Cumilla",
        "কুমিল্লায় পুলিশের অভিযানে গোলাগুলি",
        "Officers executed an arrest warrant; mobile phones recovered after the gun battle.",
        "গ্রেপ্তারি পরোয়ানা তামিলের সময় গোলাগুলি হয় এবং মোবাইল উদ্ধার করা হয়।",
        category="crime",
        is_travel_alert=False,
        corroboration_index=60.0,
        district_id="BD2019",
        location_precision="District-wide",
    )
    assert raid_shootout is not None
    assert raid_shootout[0] == "law_enforcement"
    assert raid_shootout[1] == "severe"

    # Non-hazard headlines stay suppressed
    assert (
        classify_news_incident_alert(
            "Arrest warrant issued against suspect in fraud case",
            "প্রতারণা মামলায় গ্রেপ্তারি পরোয়ানা জারি",
            "Court issued the warrant on Monday.",
            "আদালত পরোয়ানা জারি করেছেন।",
            category="crime",
            is_travel_alert=False,
            corroboration_index=75.0,
            district_id="BD3026",
            location_precision="District-wide",
        )
        is None
    )
    assert (
        classify_news_incident_alert(
            "Police distribute financial aid to retired officers",
            "অবসরপ্রাপ্ত কর্মকর্তাদের মাঝে আর্থিক সহায়তা প্রদান",
            "Welfare cheque handed over at headquarters.",
            "সদর দপ্তরে অনুদান প্রদান করা হয়।",
            category="civic",
            is_travel_alert=False,
            corroboration_index=75.0,
            district_id="BD3026",
            location_precision="District-wide",
        )
        is None
    )
    assert (
        classify_news_incident_alert(
            "Lost mobile phones recovered by DB police",
            "হারানো মোবাইল ফোন উদ্ধার করেছে ডিবি পুলিশ",
            "Phones were returned to owners.",
            "ফোনগুলো মালিকদের ফিরিয়ে দেওয়া হয়েছে।",
            category="crime",
            is_travel_alert=False,
            corroboration_index=75.0,
            district_id="BD3026",
            location_precision="District-wide",
        )
        is None
    )


async def test_retire_incident_alerts_for_refs_and_lifecycle_retirement() -> None:
    """retire_incident_alerts_for_refs and event/cluster archival immediately expire alerts."""
    from sqlalchemy import delete

    from app.db.models import NewsArticle, Outlet
    from app.pipeline.alerts.news_extractor import retire_incident_alerts_for_refs
    from app.pipeline.classifier import ClassificationResult
    from app.pipeline.developing_events import recompute_event_aggregates
    from app.pipeline.pair_verifier import RuleBasedPairVerifier
    from app.worker import (
        _mark_article_filtered,
        consolidate_recent_clusters,
    )

    now_utc = datetime.now(UTC)
    ev_archive_id = uuid4()
    ev_extract_id = uuid4()
    ev_absorb_surv_id = uuid4()
    ev_absorb_dead_id = uuid4()
    c_archive_id = uuid4()
    c_extract_id = uuid4()
    c_older_id = uuid4()
    c_newer_id = uuid4()
    c_direct_id = uuid4()
    c_filtered_id = uuid4()
    cluster_ids = [
        c_archive_id,
        c_extract_id,
        c_older_id,
        c_newer_id,
        c_direct_id,
        c_filtered_id,
    ]
    ev_ids = [
        ev_archive_id,
        ev_extract_id,
        ev_absorb_surv_id,
        ev_absorb_dead_id,
    ]
    ext_ids = [
        f"cluster:{c_direct_id}",
        f"cluster:{c_newer_id}",
        f"cluster:{c_extract_id}",
        f"cluster:{c_filtered_id}",
        f"event:{ev_archive_id}",
        f"event:{ev_extract_id}",
        f"event:{ev_absorb_dead_id}",
    ]

    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await seed_alert_sources(session)
                outlets = (
                    await session.execute(
                        select(Outlet).where(Outlet.is_active.is_(True)).limit(2)
                    )
                ).scalars().all()
                assert len(outlets) >= 2

                # Direct helper roundtrip on cluster:<c_direct_id>
                direct_alert = Alert(
                    source_id="news-incident-alerts",
                    external_id=f"cluster:{c_direct_id}",
                    alert_category="unrest",
                    severity="severe",
                    urgency="immediate",
                    certainty="observed",
                    is_high_priority=True,
                    headline_en="Highway blockade in Savar",
                    headline_bn="সাভারে মহাসড়ক অবরোধ",
                    summary_en="Highway blocked.",
                    summary_bn="মহাসড়ক অবরোধ।",
                    source_url="https://example.test/cluster/direct",
                    affected_district_ids=["BD3026"],
                    primary_district_id="BD3026",
                    location_precision="District-wide",
                    issued_at=now_utc - timedelta(hours=2),
                    expires_at=now_utc + timedelta(hours=46),
                    is_active=True,
                    raw_payload={},
                )
                session.add(direct_alert)
                await session.flush()

                retired_cnt = await retire_incident_alerts_for_refs(
                    session,
                    [f"cluster:{c_direct_id}"],
                    now_utc=now_utc,
                )
                assert retired_cnt == 1
                await session.refresh(direct_alert)
                assert direct_alert.is_active is False
                assert direct_alert.expires_at == now_utc
                direct_outbox = (
                    await session.execute(
                        select(RealtimeOutbox).where(
                            RealtimeOutbox.event_type == "alert_expired",
                            RealtimeOutbox.payload["id"].astext == str(direct_alert.id),
                        )
                    )
                ).scalar_one_or_none()
                assert direct_outbox is not None
                # Idempotent re-call returns 0
                assert (
                    await retire_incident_alerts_for_refs(
                        session, [f"cluster:{c_direct_id}"], now_utc=now_utc
                    )
                    == 0
                )

                # 1. recompute_event_aggregates transition -> archived retires event:<ev_archive_id>
                ev_arch = DevelopingEvent(
                    id=ev_archive_id,
                    status="monitoring",
                    sensitivity_tier="crisis",
                    primary_category="crime",
                    alert_category="law_enforcement",
                    title_en="Old Raid Event",
                    title_bn="পুরোনো অভিযান",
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
                    max_corroboration_index=Decimal("75.00"),
                    spotlight_score=Decimal("800.00"),
                    started_at=now_utc - timedelta(days=settings.EVENT_ARCHIVE_AFTER_DAYS + 2),
                    last_development_at=now_utc - timedelta(
                        days=settings.EVENT_ARCHIVE_AFTER_DAYS + 1
                    ),
                    entity_anchors=["bandarban"],
                )
                session.add(ev_arch)
                await session.flush()

                c_arch = NewsCluster(
                    id=c_archive_id,
                    developing_event_id=ev_archive_id,
                    district_id="BD2003",
                    location_precision="District-wide",
                    geom=func.ST_SetSRID(func.ST_MakePoint(92.2194, 22.1953), 4326),
                    category="crime",
                    content_type="news",
                    is_travel_alert=False,
                    event_time=now_utc - timedelta(days=settings.EVENT_ARCHIVE_AFTER_DAYS + 1),
                    event_time_confidence="high",
                    published_time=now_utc - timedelta(days=settings.EVENT_ARCHIVE_AFTER_DAYS + 1),
                    headline_en="Old KNF raid in Bandarban",
                    headline_bn="বান্দরবানে পুরোনো যৌথ অভিযান",
                    summary_en="Joint operation conducted.",
                    summary_bn="যৌথ অভিযান পরিচালিত হয়েছে।",
                    corroboration_index=Decimal("75.00"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 2,
                        "local_count": 0,
                        "unique_original_count": 2,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                    mentioned_district_ids=["BD2003"],
                    is_seeded_mock=False,
                )
                session.add(c_arch)
                ev_arch_alert = Alert(
                    source_id="news-incident-alerts",
                    external_id=f"event:{ev_archive_id}",
                    alert_category="law_enforcement",
                    severity="severe",
                    urgency="immediate",
                    certainty="observed",
                    is_high_priority=True,
                    headline_en="Old Raid Event",
                    headline_bn="পুরোনো অভিযান",
                    summary_en="Summary",
                    summary_bn="সারাংশ",
                    source_url=f"https://example.test/events/{ev_archive_id}",
                    affected_district_ids=["BD2003"],
                    primary_district_id="BD2003",
                    location_precision="District-wide",
                    issued_at=now_utc - timedelta(days=9),
                    expires_at=now_utc + timedelta(hours=24),
                    is_active=True,
                    raw_payload={},
                )
                session.add(ev_arch_alert)
                await session.flush()

                await recompute_event_aggregates(
                    session,
                    ev_arch,
                    now_utc=now_utc,
                    allow_llm=False,
                    preloaded_clusters=[c_arch],
                    preloaded_source_stats=(
                        c_arch.coverage_breakdown,
                        {c_archive_id: ["Prothom Alo", "The Daily Star"]},
                        [],
                    ),
                )
                assert ev_arch.status == "archived"
                await session.refresh(ev_arch_alert)
                assert ev_arch_alert.is_active is False

                # 2. extract_news_incident_alerts retires active alerts for inactive/retired events
                ev_ext = DevelopingEvent(
                    id=ev_extract_id,
                    status="resolved",
                    is_force_retired=True,
                    sensitivity_tier="crisis",
                    primary_category="crime",
                    alert_category="law_enforcement",
                    title_en="Resolved Raid",
                    title_bn="সমাপ্ত অভিযান",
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
                    max_corroboration_index=Decimal("78.00"),
                    spotlight_score=Decimal("800.00"),
                    started_at=now_utc - timedelta(hours=5),
                    last_development_at=now_utc - timedelta(hours=3),
                    entity_anchors=["bandarban"],
                )
                session.add(ev_ext)
                await session.flush()
                c_ext = NewsCluster(
                    id=c_extract_id,
                    developing_event_id=ev_extract_id,
                    district_id="BD2003",
                    location_precision="District-wide",
                    geom=func.ST_SetSRID(func.ST_MakePoint(92.2194, 22.1953), 4326),
                    category="crime",
                    content_type="news",
                    is_travel_alert=False,
                    event_time=now_utc - timedelta(hours=3),
                    event_time_confidence="high",
                    published_time=now_utc - timedelta(hours=3),
                    headline_en="Bandarban joint combing operation",
                    headline_bn="বান্দরবানে যৌথ চিরুনি অভিযান",
                    summary_en="Joint forces conducted raid.",
                    summary_bn="যৌথ বাহিনী চিরুনি অভিযান চালিয়েছে।",
                    corroboration_index=Decimal("78.00"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 2,
                        "local_count": 0,
                        "unique_original_count": 2,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                    mentioned_district_ids=["BD2003"],
                    is_seeded_mock=False,
                )
                session.add(c_ext)
                ev_ext_alert = Alert(
                    source_id="news-incident-alerts",
                    external_id=f"event:{ev_extract_id}",
                    alert_category="law_enforcement",
                    severity="severe",
                    urgency="immediate",
                    certainty="observed",
                    is_high_priority=True,
                    headline_en="Resolved Raid",
                    headline_bn="সমাপ্ত অভিযান",
                    summary_en="Summary",
                    summary_bn="সারাংশ",
                    source_url=f"https://example.test/events/{ev_extract_id}",
                    affected_district_ids=["BD2003"],
                    primary_district_id="BD2003",
                    location_precision="District-wide",
                    issued_at=now_utc - timedelta(hours=3),
                    expires_at=now_utc + timedelta(hours=45),
                    is_active=True,
                    raw_payload={},
                )
                session.add(ev_ext_alert)
                await session.flush()

                ext_stats = await extract_news_incident_alerts(session)
                assert ext_stats["expired_alerts"] >= 1
                await session.refresh(ev_ext_alert)
                assert ev_ext_alert.is_active is False

                # 3. Consolidate merges retire absorbed event & cluster alerts
                ev_surv = DevelopingEvent(
                    id=ev_absorb_surv_id,
                    status="developing",
                    sensitivity_tier="crisis",
                    primary_category="crime",
                    alert_category="law_enforcement",
                    title_en="Surviving Bandarban Raid",
                    title_bn="বান্দরবান অভিযান",
                    situation_summary_en="Summary [Prothom Alo].",
                    situation_summary_bn="সারাংশ [প্রথম আলো]।",
                    fact_attributions=[],
                    primary_district_id="BD2003",
                    affected_district_ids=["BD2003"],
                    cluster_count=1,
                    distinct_bst_days=1,
                    unique_original_sources_count=2,
                    coverage_breakdown=c_ext.coverage_breakdown,
                    max_corroboration_index=Decimal("78.00"),
                    spotlight_score=Decimal("1200.00"),
                    started_at=now_utc - timedelta(hours=3),
                    last_development_at=now_utc - timedelta(hours=2),
                    entity_anchors=["bandarban"],
                )
                ev_dead = DevelopingEvent(
                    id=ev_absorb_dead_id,
                    status="developing",
                    sensitivity_tier="crisis",
                    primary_category="crime",
                    alert_category="law_enforcement",
                    title_en="Absorbed Bandarban Raid",
                    title_bn="শোষিত অভিযান",
                    situation_summary_en="Summary [The Daily Star].",
                    situation_summary_bn="সারাংশ [ডেইলি স্টার]।",
                    fact_attributions=[],
                    primary_district_id="BD2003",
                    affected_district_ids=["BD2003"],
                    cluster_count=1,
                    distinct_bst_days=1,
                    unique_original_sources_count=2,
                    coverage_breakdown=c_ext.coverage_breakdown,
                    max_corroboration_index=Decimal("76.00"),
                    spotlight_score=Decimal("600.00"),
                    started_at=now_utc - timedelta(hours=2),
                    last_development_at=now_utc - timedelta(hours=1),
                    entity_anchors=["bandarban"],
                )
                session.add_all([ev_surv, ev_dead])
                await session.flush()

                import numpy as np

                vec = np.zeros(1024, dtype=np.float32)
                vec[55] = 1.0
                vec_list = vec.tolist()
                c_older = NewsCluster(
                    id=c_older_id,
                    developing_event_id=ev_absorb_surv_id,
                    district_id="BD2003",
                    location_precision="District-wide",
                    geom=func.ST_SetSRID(func.ST_MakePoint(92.2194, 22.1953), 4326),
                    category="crime",
                    content_type="news",
                    is_travel_alert=False,
                    event_time=now_utc - timedelta(hours=2),
                    event_time_confidence="high",
                    published_time=now_utc - timedelta(hours=2),
                    headline_en="Bandarban joint combing operation",
                    headline_bn="বান্দরবানে যৌথ চিরুনি অভিযান",
                    summary_en="Joint operation [Prothom Alo].",
                    summary_bn="যৌথ অভিযান [প্রথম আলো]।",
                    corroboration_index=Decimal("78.00"),
                    coverage_breakdown=c_ext.coverage_breakdown,
                    fact_attributions=[],
                    centroid_embedding=vec_list,
                    title_centroid_embedding=vec_list,
                    cluster_languages=["en", "bn"],
                    is_seeded_mock=False,
                )
                c_newer = NewsCluster(
                    id=c_newer_id,
                    developing_event_id=ev_absorb_dead_id,
                    district_id="BD2003",
                    location_precision="District-wide",
                    geom=func.ST_SetSRID(func.ST_MakePoint(92.2194, 22.1953), 4326),
                    category="crime",
                    content_type="news",
                    is_travel_alert=False,
                    event_time=now_utc - timedelta(hours=1),
                    event_time_confidence="high",
                    published_time=now_utc - timedelta(hours=1),
                    headline_en="Bandarban joint combing operation update",
                    headline_bn="বান্দরবানে যৌথ চিরুনি অভিযান অব্যাহত",
                    summary_en="Joint operation continues [The Daily Star].",
                    summary_bn="যৌথ অভিযান অব্যাহত [ডেইলি স্টার]।",
                    corroboration_index=Decimal("76.00"),
                    coverage_breakdown=c_ext.coverage_breakdown,
                    fact_attributions=[],
                    centroid_embedding=vec_list,
                    title_centroid_embedding=vec_list,
                    cluster_languages=["en", "bn"],
                    is_seeded_mock=False,
                )
                session.add_all([c_older, c_newer])
                await session.flush()
                session.add_all(
                    [
                        NewsClusterVector(
                            cluster_id=c_older_id,
                            centroid_embedding=vec_list,
                            title_centroid_embedding=vec_list,
                        ),
                        NewsClusterVector(
                            cluster_id=c_newer_id,
                            centroid_embedding=vec_list,
                            title_centroid_embedding=vec_list,
                        ),
                    ]
                )
                session.add_all(
                    [
                        NewsArticle(
                            id=uuid4(),
                            outlet_id=outlets[0].id,
                            url=f"https://example.test/retire-{c_older_id}",
                            title="Raid 1",
                            title_norm="raid 1",
                            body="Joint operation body 1",
                            body_norm="joint operation body 1",
                            language=outlets[0].language,
                            published_time=now_utc - timedelta(hours=2),
                            minhash_sig=b"\x00" * 16,
                            dense_embedding=vec_list,
                            title_embedding=vec_list,
                            cluster_id=c_older_id,
                            is_wire_duplicate=False,
                            pipeline_status="completed",
                        ),
                        NewsArticle(
                            id=uuid4(),
                            outlet_id=outlets[1].id,
                            url=f"https://example.test/retire-{c_newer_id}",
                            title="Raid 2",
                            title_norm="raid 2",
                            body="Joint operation body 2",
                            body_norm="joint operation body 2",
                            language=outlets[1].language,
                            published_time=now_utc - timedelta(hours=1),
                            minhash_sig=b"\x00" * 16,
                            dense_embedding=vec_list,
                            title_embedding=vec_list,
                            cluster_id=c_newer_id,
                            is_wire_duplicate=False,
                            pipeline_status="completed",
                        ),
                    ]
                )
                ev_dead_alert = Alert(
                    source_id="news-incident-alerts",
                    external_id=f"event:{ev_absorb_dead_id}",
                    alert_category="law_enforcement",
                    severity="severe",
                    urgency="immediate",
                    certainty="observed",
                    is_high_priority=True,
                    headline_en="Absorbed Bandarban Raid",
                    headline_bn="শোষিত অভিযান",
                    summary_en="Summary",
                    summary_bn="সারাংশ",
                    source_url=f"https://example.test/events/{ev_absorb_dead_id}",
                    affected_district_ids=["BD2003"],
                    primary_district_id="BD2003",
                    location_precision="District-wide",
                    issued_at=now_utc - timedelta(hours=1),
                    expires_at=now_utc + timedelta(hours=47),
                    is_active=True,
                    raw_payload={},
                )
                c_newer_alert = Alert(
                    source_id="news-incident-alerts",
                    external_id=f"cluster:{c_newer_id}",
                    alert_category="law_enforcement",
                    severity="severe",
                    urgency="immediate",
                    certainty="observed",
                    is_high_priority=True,
                    headline_en="Bandarban joint combing operation update",
                    headline_bn="বান্দরবানে যৌথ চিরুনি অভিযান অব্যাহত",
                    summary_en="Summary",
                    summary_bn="সারাংশ",
                    source_url=f"https://example.test/cluster/{c_newer_id}",
                    affected_district_ids=["BD2003"],
                    primary_district_id="BD2003",
                    location_precision="District-wide",
                    issued_at=now_utc - timedelta(hours=1),
                    expires_at=now_utc + timedelta(hours=47),
                    is_active=True,
                    raw_payload={},
                )
                session.add_all([ev_dead_alert, c_newer_alert])
                await session.flush()

                merged = await consolidate_recent_clusters(
                    session,
                    verifier=RuleBasedPairVerifier(),
                    anchor_cluster_ids=[c_older_id, c_newer_id],
                    allow_llm_summary=False,
                )
                assert merged == 1
                await session.refresh(ev_dead_alert)
                await session.refresh(c_newer_alert)
                assert ev_dead_alert.is_active is False
                assert c_newer_alert.is_active is False

                # 3b. _mark_article_filtered deleting empty cluster retires cluster:<c_filtered_id>
                c_filt = NewsCluster(
                    id=c_filtered_id,
                    district_id="BD3026",
                    location_precision="District-wide",
                    geom=func.ST_SetSRID(func.ST_MakePoint(90.4125, 23.8103), 4326),
                    category="politics",
                    content_type="news",
                    is_travel_alert=False,
                    event_time=now_utc - timedelta(hours=1),
                    event_time_confidence="high",
                    published_time=now_utc - timedelta(hours=1),
                    headline_en="Road blockade in Dhaka",
                    headline_bn="ঢাকায় সড়ক অবরোধ",
                    summary_en="Blockade.",
                    summary_bn="অবরোধ।",
                    corroboration_index=Decimal("70.00"),
                    coverage_breakdown=c_ext.coverage_breakdown,
                    fact_attributions=[],
                    is_seeded_mock=False,
                )
                session.add(c_filt)
                await session.flush()
                filt_art = NewsArticle(
                    id=uuid4(),
                    outlet_id=outlets[0].id,
                    url=f"https://example.test/filtered-{c_filtered_id}",
                    title="Filtered art",
                    title_norm="filtered art",
                    body="Filtered body",
                    body_norm="filtered body",
                    language=outlets[0].language,
                    published_time=now_utc - timedelta(hours=1),
                    minhash_sig=b"\x00" * 16,
                    cluster_id=c_filtered_id,
                    is_wire_duplicate=False,
                    pipeline_status="completed",
                )
                c_filt_alert = Alert(
                    source_id="news-incident-alerts",
                    external_id=f"cluster:{c_filtered_id}",
                    alert_category="unrest",
                    severity="severe",
                    urgency="immediate",
                    certainty="observed",
                    is_high_priority=True,
                    headline_en="Road blockade in Dhaka",
                    headline_bn="ঢাকায় সড়ক অবরোধ",
                    summary_en="Blockade.",
                    summary_bn="অবরোধ।",
                    source_url=f"https://example.test/cluster/{c_filtered_id}",
                    affected_district_ids=["BD3026"],
                    primary_district_id="BD3026",
                    location_precision="District-wide",
                    issued_at=now_utc - timedelta(hours=1),
                    expires_at=now_utc + timedelta(hours=47),
                    is_active=True,
                    raw_payload={},
                )
                session.add_all([filt_art, c_filt_alert])
                await session.flush()

                await _mark_article_filtered(
                    session,
                    filt_art,
                    ClassificationResult(
                        category="health",
                        is_travel_alert=False,
                        content_type="opinion",
                    ),
                )
                await session.refresh(c_filt_alert)
                assert c_filt_alert.is_active is False

                await session.rollback()
    finally:
        async with AsyncSessionLocal() as cleanup_sess:
            async with cleanup_sess.begin():
                await cleanup_sess.execute(
                    delete(RealtimeOutbox).where(
                        RealtimeOutbox.payload["id"].astext.in_(
                            [str(x) for x in [*cluster_ids, *ev_ids]]
                        )
                    )
                )
                await cleanup_sess.execute(
                    delete(Alert).where(
                        Alert.source_id == "news-incident-alerts",
                        Alert.external_id.in_(ext_ids),
                    )
                )
                await cleanup_sess.execute(
                    delete(NewsArticle).where(NewsArticle.cluster_id.in_(cluster_ids))
                )
                await cleanup_sess.execute(
                    delete(NewsCluster).where(NewsCluster.id.in_(cluster_ids))
                )
                await cleanup_sess.execute(
                    delete(DevelopingEvent).where(DevelopingEvent.id.in_(ev_ids))
                )
        await engine.dispose()


async def test_unapproved_developing_event_suppresses_and_retires_event_alert(
    seeded_db: None,
) -> None:
    from sqlalchemy import delete

    _ = seeded_db
    now = datetime.now(UTC)
    ev_id = uuid4()
    c_id = uuid4()
    ext_event = f"event:{ev_id}"
    ext_cluster = f"cluster:{c_id}"

    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                ev = DevelopingEvent(
                    id=ev_id,
                    status="developing",
                    sensitivity_tier="crisis",
                    primary_category="crime",
                    alert_category="law_enforcement",
                    title_en="Pending Security Crisis",
                    title_bn="অপেক্ষমাণ নিরাপত্তা সংকট",
                    situation_summary_en="Summary EN",
                    situation_summary_bn="সারাংশ বাংলা",
                    fact_attributions=[],
                    primary_district_id="BD2003",
                    affected_district_ids=["BD2003"],
                    cluster_count=1,
                    distinct_bst_days=1,
                    unique_original_sources_count=3,
                    coverage_breakdown={},
                    max_corroboration_index=Decimal("85.00"),
                    spotlight_score=Decimal("1050.00"),
                    started_at=now - timedelta(hours=2),
                    last_development_at=now - timedelta(hours=1),
                    entity_anchors=["bandarban"],
                    is_approved=False,
                )
                session.add(ev)
                await session.flush()

                cluster = NewsCluster(
                    id=c_id,
                    developing_event_id=ev_id,
                    district_id="BD2003",
                    location_precision="District-wide",
                    geom=func.ST_SetSRID(func.ST_MakePoint(92.2194, 22.1953), 4326),
                    category="crime",
                    content_type="news",
                    is_travel_alert=True,
                    event_time=now - timedelta(hours=1),
                    event_time_confidence="high",
                    published_time=now - timedelta(hours=1),
                    headline_en="Army and BGB launch joint operation in Bandarban",
                    headline_bn="বান্দরবানে সেনাবাহিনী ও বিজিবির যৌথ অভিযান",
                    summary_en="Joint operation launched in Bandarban.",
                    summary_bn="বান্দরবানে যৌথ অভিযান শুরু হয়েছে।",
                    corroboration_index=Decimal("85.00"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 3,
                        "local_count": 0,
                        "unique_original_count": 3,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                    mentioned_district_ids=["BD2003"],
                    is_seeded_mock=False,
                )
                session.add(cluster)

                # Pre-seed an active event:<id> alert as if it had been published earlier.
                session.add(
                    Alert(
                        source_id="news-incident-alerts",
                        external_id=ext_event,
                        alert_category="law_enforcement",
                        severity="severe",
                        urgency="immediate",
                        certainty="observed",
                        is_high_priority=True,
                        headline_en="Stale Event Alert",
                        headline_bn="পুরনো সতর্কতা",
                        summary_en="Old summary",
                        summary_bn="পুরনো সারাংশ",
                        location_precision="District-wide",
                        primary_district_id="BD2003",
                        affected_district_ids=["BD2003"],
                        issued_at=now - timedelta(hours=1),
                        expires_at=now + timedelta(hours=24),
                        is_active=True,
                    )
                )
                await session.flush()

                await extract_news_incident_alerts(session)

                stale_ev_alert = (
                    await session.execute(
                        select(Alert).where(
                            Alert.source_id == "news-incident-alerts",
                            Alert.external_id == ext_event,
                        )
                    )
                ).scalar_one()
                assert stale_ev_alert.is_active is False

                # Child follow-up cluster inside an unapproved event must NOT create standalone alert.
                child_id = uuid4()
                session.add(
                    NewsCluster(
                        id=child_id,
                        parent_cluster_id=c_id,
                        developing_event_id=ev_id,
                        district_id="BD2003",
                        location_precision="District-wide",
                        geom=func.ST_SetSRID(func.ST_MakePoint(92.2194, 22.1953), 4326),
                        category="crime",
                        content_type="news",
                        is_travel_alert=True,
                        event_time=now - timedelta(minutes=30),
                        event_time_confidence="high",
                        published_time=now - timedelta(minutes=30),
                        headline_en="Army and BGB continue joint operation in Bandarban",
                        headline_bn="বান্দরবানে সেনাবাহিনী ও বিজিবির যৌথ অভিযান চলছে",
                        summary_en="Joint operation continues in Bandarban.",
                        summary_bn="বান্দরবানে যৌথ অভিযান অব্যাহত।",
                        corroboration_index=Decimal("88.00"),
                        coverage_breakdown={
                            "international_count": 0,
                            "national_count": 3,
                            "local_count": 0,
                            "unique_original_count": 3,
                            "syndicated_duplicate_count": 0,
                        },
                        fact_attributions=[],
                        mentioned_district_ids=["BD2003"],
                        is_seeded_mock=False,
                    )
                )
                await session.flush()

                await extract_news_incident_alerts(session)

                child_alert = (
                    await session.execute(
                        select(Alert).where(
                            Alert.source_id == "news-incident-alerts",
                            Alert.external_id == f"cluster:{child_id}",
                        )
                    )
                ).scalar_one_or_none()
                assert child_alert is None
                await session.execute(delete(NewsCluster).where(NewsCluster.id == child_id))
    finally:
        async with AsyncSessionLocal() as cleanup_sess:
            async with cleanup_sess.begin():
                await cleanup_sess.execute(
                    delete(RealtimeOutbox).where(
                        RealtimeOutbox.payload["id"].astext.in_([str(c_id), str(ev_id)])
                    )
                )
                await cleanup_sess.execute(
                    delete(Alert).where(
                        Alert.source_id == "news-incident-alerts",
                        Alert.external_id.in_([ext_event, ext_cluster]),
                    )
                )
                await cleanup_sess.execute(delete(NewsCluster).where(NewsCluster.id == c_id))
                await cleanup_sess.execute(
                    delete(DevelopingEvent).where(DevelopingEvent.id == ev_id)
                )


async def test_incident_alert_extractor_respects_open_and_autopilot_policy(
    seeded_db: None,
) -> None:
    """Incident alert extractor honors open, autopilot (thresholds/tier/cap), and manual modes."""
    from sqlalchemy import delete, text

    _ = seeded_db
    now = datetime.now(UTC)
    ev_id = uuid4()
    c_id = uuid4()
    ev_low_id = uuid4()
    c_low_id = uuid4()
    ev_cap_id = uuid4()
    c_cap_id = uuid4()
    ext_event = f"event:{ev_id}"
    ext_cluster = f"cluster:{c_id}"
    ext_low = f"event:{ev_low_id}"
    ext_cap = f"event:{ev_cap_id}"
    all_ev_ids = [ev_id, ev_low_id, ev_cap_id]
    all_c_ids = [c_id, c_low_id, c_cap_id]
    all_ext_ids = [ext_event, ext_cluster, ext_low, f"cluster:{c_low_id}", ext_cap, f"cluster:{c_cap_id}"]

    def _mk_event(eid, *, tier: str, corr: str, sources: int, score: str, title: str):
        return DevelopingEvent(
            id=eid,
            status="developing",
            sensitivity_tier=tier,
            primary_category="crime",
            alert_category="law_enforcement",
            title_en=title,
            title_bn="নীতি সংকট",
            situation_summary_en="Summary EN",
            situation_summary_bn="সারাংশ বাংলা",
            fact_attributions=[],
            primary_district_id="BD2003",
            affected_district_ids=["BD2003"],
            cluster_count=1,
            distinct_bst_days=1,
            unique_original_sources_count=sources,
            coverage_breakdown={},
            max_corroboration_index=Decimal(corr),
            spotlight_score=Decimal(score),
            started_at=now - timedelta(hours=2),
            last_development_at=now - timedelta(hours=1),
            entity_anchors=["bandarban"],
            is_approved=False,
        )

    def _mk_cluster(cid, eid, *, corr: str, sources: int):
        return NewsCluster(
            id=cid,
            developing_event_id=eid,
            district_id="BD2003",
            location_precision="District-wide",
            geom=func.ST_SetSRID(func.ST_MakePoint(92.2194, 22.1953), 4326),
            category="crime",
            content_type="news",
            is_travel_alert=True,
            event_time=now - timedelta(hours=1),
            event_time_confidence="high",
            published_time=now - timedelta(hours=1),
            headline_en="Army and BGB launch joint operation in Bandarban",
            headline_bn="বান্দরবানে সেনাবাহিনী ও বিজিবির যৌথ অভিযান",
            summary_en="Joint operation launched in Bandarban.",
            summary_bn="বান্দরবানে যৌথ অভিযান শুরু হয়েছে।",
            corroboration_index=Decimal(corr),
            coverage_breakdown={
                "international_count": 0,
                "national_count": sources,
                "local_count": 0,
                "unique_original_count": sources,
                "syndicated_duplicate_count": 0,
            },
            fact_attributions=[],
            mentioned_district_ids=["BD2003"],
            is_seeded_mock=False,
        )

    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await session.execute(
                    text("UPDATE developing_event_policy SET mode='open' WHERE id=1")
                )
                session.add_all(
                    [
                        _mk_event(
                            ev_id,
                            tier="crisis",
                            corr="88.00",
                            sources=5,
                            score="99999.00",
                            title="Open Policy Crisis",
                        ),
                        _mk_event(
                            ev_low_id,
                            tier="crisis",
                            corr="60.00",
                            sources=5,
                            score="99998.00",
                            title="Low Corr Crisis",
                        ),
                        _mk_event(
                            ev_cap_id,
                            tier="crisis",
                            corr="85.00",
                            sources=5,
                            score="99997.00",
                            title="Capped Crisis",
                        ),
                    ]
                )
                await session.flush()
                session.add_all(
                    [
                        _mk_cluster(c_id, ev_id, corr="88.00", sources=5),
                        _mk_cluster(c_low_id, ev_low_id, corr="60.00", sources=5),
                        _mk_cluster(c_cap_id, ev_cap_id, corr="85.00", sources=5),
                    ]
                )
                await session.flush()
                await extract_news_incident_alerts(session)
                ev_alert = (
                    await session.execute(
                        select(Alert).where(
                            Alert.source_id == "news-incident-alerts",
                            Alert.external_id == ext_event,
                        )
                    )
                ).scalar_one()
                assert ev_alert.is_active is True

                # Autopilot (crisis only, min_corr=75, min_sources=4, max_auto_live=1):
                # only highest-scoring qualifying event stays active; low-corr & capped retire.
                await session.execute(
                    text(
                        "UPDATE developing_event_policy "
                        "SET mode='autopilot', allow_crisis=TRUE, allow_trending=FALSE, "
                        "min_corroboration=75.00, min_sources=4, max_auto_live=1 "
                        "WHERE id=1"
                    )
                )
                await extract_news_incident_alerts(session)
                ev_alert_hi = (
                    await session.execute(
                        select(Alert).where(
                            Alert.source_id == "news-incident-alerts",
                            Alert.external_id == ext_event,
                        )
                    )
                ).scalar_one()
                ev_alert_low = (
                    await session.execute(
                        select(Alert).where(
                            Alert.source_id == "news-incident-alerts",
                            Alert.external_id == ext_low,
                        )
                    )
                ).scalar_one_or_none()
                ev_alert_cap = (
                    await session.execute(
                        select(Alert).where(
                            Alert.source_id == "news-incident-alerts",
                            Alert.external_id == ext_cap,
                        )
                    )
                ).scalar_one_or_none()
                assert ev_alert_hi.is_active is True
                assert ev_alert_low is None or ev_alert_low.is_active is False
                assert ev_alert_cap is None or ev_alert_cap.is_active is False

                # Switch autopilot tier to trending only -> crisis alert retires.
                await session.execute(
                    text(
                        "UPDATE developing_event_policy "
                        "SET allow_crisis=FALSE, allow_trending=TRUE "
                        "WHERE id=1"
                    )
                )
                await extract_news_incident_alerts(session)
                await session.refresh(ev_alert_hi)
                assert ev_alert_hi.is_active is False

                # Back to allow_crisis=TRUE restores top-1, then manual retires it.
                await session.execute(
                    text(
                        "UPDATE developing_event_policy "
                        "SET allow_crisis=TRUE, allow_trending=FALSE "
                        "WHERE id=1"
                    )
                )
                await extract_news_incident_alerts(session)
                await session.refresh(ev_alert_hi)
                assert ev_alert_hi.is_active is True

                await session.execute(
                    text("UPDATE developing_event_policy SET mode='manual' WHERE id=1")
                )
                await extract_news_incident_alerts(session)
                await session.refresh(ev_alert_hi)
                assert ev_alert_hi.is_active is False
    finally:
        async with AsyncSessionLocal() as cleanup_sess:
            async with cleanup_sess.begin():
                await cleanup_sess.execute(
                    text(
                        "UPDATE developing_event_policy "
                        "SET mode='manual', allow_crisis=TRUE, allow_trending=FALSE, "
                        "min_corroboration=75.00, min_sources=4, max_auto_live=5 "
                        "WHERE id=1"
                    )
                )
                await cleanup_sess.execute(
                    delete(RealtimeOutbox).where(
                        RealtimeOutbox.payload["id"].astext.in_(
                            [str(i) for i in (*all_c_ids, *all_ev_ids)]
                        )
                    )
                )
                await cleanup_sess.execute(
                    delete(Alert).where(
                        Alert.source_id == "news-incident-alerts",
                        Alert.external_id.in_(all_ext_ids),
                    )
                )
                await cleanup_sess.execute(
                    delete(NewsCluster).where(NewsCluster.id.in_(all_c_ids))
                )
                await cleanup_sess.execute(
                    delete(DevelopingEvent).where(DevelopingEvent.id.in_(all_ev_ids))
                )

