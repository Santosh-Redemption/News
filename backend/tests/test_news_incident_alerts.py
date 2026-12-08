"""Tests for news-derived travel/unrest/law-enforcement alert extraction and travel filter."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

from sqlalchemy import func, select

from app.db.models import Alert, NewsCluster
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
        trust_score=78.0,
        district_id="BD3026",
        location_precision="Upazila",
    )
    assert unrest is not None
    assert unrest[0] == "unrest"
    assert unrest[1] == "severe"

    law_enf = classify_news_incident_alert(
        "Joint forces arrest 4 in Dhaka arms raid",
        "ঢাকায় যৌথ বাহিনীর অভিযানে অস্ত্রসহ ৪ জন গ্রেপ্তার",
        "Police and army recovered firearms during an overnight raid.",
        "পুলিশ ও সেনাবাহিনীর যৌথ অভিযানে অস্ত্র উদ্ধার হয়েছে।",
        category="crime",
        is_travel_alert=False,
        trust_score=72.0,
        district_id="BD3026",
        location_precision="Exact",
    )
    assert law_enf is not None
    assert law_enf[0] == "law_enforcement"
    assert law_enf[1] == "severe"

    travel = classify_news_incident_alert(
        "Ferry services suspended on Paturia-Daulatdia route due to dense fog",
        "ঘন কুয়াশায় পাটুরিয়া-দৌলতদিয়া নৌপথে ফেরি চলাচল বন্ধ",
        "Hundreds of vehicles are waiting at the terminal.",
        "ঘাটে শতাধিক যানবাহন আটকা পড়েছে।",
        category="transport",
        is_travel_alert=True,
        trust_score=65.0,
        district_id="BD3056",
        location_precision="District-wide",
    )
    assert travel is not None
    assert travel[0] == "transport"

    foreign_noise = classify_news_incident_alert(
        "Aspiring actress arrested with four pistols in Mumbai",
        "মুম্বাইয়ে চারটি পিস্তলসহ গ্রেপ্তার",
        "Mumbai police seized firearms during a raid in Maharashtra.",
        "মুম্বাই পুলিশ অভিযান চালিয়েছে।",
        category="crime",
        is_travel_alert=False,
        trust_score=70.0,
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
                    trust_score=Decimal("74.50"),
                    source_tier_breakdown={
                        "tier1_count": 2,
                        "tier2_count": 0,
                        "tier3_count": 0,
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
