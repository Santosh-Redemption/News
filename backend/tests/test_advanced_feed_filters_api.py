"""Tests for advanced feed filters, facets, filter-options, sorting, and indexes."""

import asyncio
import subprocess
import sys
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from decimal import Decimal

import httpx
import pytest
from pydantic import ValidationError
from sqlalchemy import delete, text

from app.api import BST, today_bst
from app.db.models import DevelopingEvent, NewsArticle, NewsCluster
from app.db.repositories import insert_outbox_event
from app.db.session import AsyncSessionLocal
from app.main import app
from app.schemas.portal_api import (
    FacetBucket,
    FilterOptionOutlet,
    FilterOptionUpazila,
    NewsFacetsResponse,
    NewsFilterOptionsResponse,
)


def test_filter_metadata_schemas_enforce_strict_fields() -> None:
    """Verify strict Pydantic v2 models for facets and filter options reject unknown fields."""
    facets = NewsFacetsResponse(
        total_count=4,
        categories=[FacetBucket(value="transport", count=3)],
        divisions=[FacetBucket(value="BD30", count=4)],
        precisions=[FacetBucket(value="Exact", count=2)],
        content_types=[FacetBucket(value="news", count=4)],
        languages=[FacetBucket(value="bilingual", count=2)],
        coverage_scopes=[FacetBucket(value="local_only", count=1)],
    )
    assert facets.total_count == 4
    with pytest.raises(ValidationError):
        FacetBucket(value="transport", count=1, unexpected="x")  # type: ignore[call-arg]

    options = NewsFilterOptionsResponse(
        outlets=[
            FilterOptionOutlet(
                id="prothom-alo",
                name_en="Prothom Alo",
                name_bn="প্রথম আলো",
                scope="national",
                language="bn",
                district_id=None,
            )
        ],
        upazilas=[
            FilterOptionUpazila(
                id="BD30930047",
                district_id="BD3093",
                division_id="BD30",
                type="upazila",
                name_en="Kalihati",
                name_bn="কালিহাতী",
            )
        ],
    )
    assert options.outlets[0].scope == "national"
    assert options.upazilas[0].type == "upazila"


async def test_advanced_filter_indexes_exist(seeded_db: None) -> None:
    """Verify Alembic 0012 filter indexes exist in PostgreSQL."""
    _ = seeded_db
    expected = {
        "ix_news_clusters_mentioned_districts_gin",
        "ix_news_clusters_languages_gin",
        "ix_news_articles_outlet_cluster",
        "ix_news_clusters_corr_event_id",
    }
    async with AsyncSessionLocal() as session:
        rows = (
            await session.execute(
                text("SELECT indexname FROM pg_indexes WHERE schemaname = 'public'")
            )
        ).scalars().all()
    assert expected.issubset(set(rows))


@asynccontextmanager
async def _seed_filter_probe_clusters() -> AsyncIterator[dict[str, uuid.UUID]]:
    """Create temporary deterministic clusters, articles, and developing event; clean up after."""
    today = today_bst()
    dev_id = uuid.uuid4()
    ids = {
        "nat_today": uuid.uuid4(),
        "nat_old": uuid.uuid4(),
        "corridor_intl": uuid.uuid4(),
        "local_only_bn": uuid.uuid4(),
        "analysis_en": uuid.uuid4(),
        "tie_a": uuid.uuid4(),
        "tie_b": uuid.uuid4(),
        "tie_c": uuid.uuid4(),
    }
    today_dt = datetime(today.year, today.month, today.day, 10, 0, 0, tzinfo=BST).astimezone(UTC)
    oct10 = datetime(2026, 10, 10, 10, 0, 0, tzinfo=BST).astimezone(UTC)
    oct11 = datetime(2026, 10, 11, 10, 0, 0, tzinfo=BST).astimezone(UTC)
    oct12 = datetime(2026, 10, 12, 10, 0, 0, tzinfo=BST).astimezone(UTC)
    oct13 = datetime(2026, 10, 13, 10, 0, 0, tzinfo=BST).astimezone(UTC)

    dev_event = DevelopingEvent(
        id=dev_id,
        status="developing",
        sensitivity_tier="trending",
        primary_category="transport",
        title_en="Filterprobe Highway Crisis",
        title_bn="ফিল্টারপ্রোব মহাসড়ক সংকট",
        situation_summary_en="Summary",
        situation_summary_bn="সারাংশ",
        primary_district_id="BD3026",
        affected_district_ids=["BD3026", "BD6091"],
        cluster_count=1,
        distinct_bst_days=1,
        unique_original_sources_count=3,
        coverage_breakdown={
            "international_count": 1,
            "national_count": 2,
            "local_count": 0,
            "unique_original_count": 3,
            "syndicated_duplicate_count": 0,
        },
        max_corroboration_index=Decimal("88.00"),
        spotlight_score=Decimal("50.00"),
        started_at=oct11,
        last_development_at=oct11,
    )

    clusters = [
        NewsCluster(
            id=ids["nat_today"],
            district_id=None,
            upazila_id=None,
            location_precision="National",
            resolved_landmark=None,
            geom=None,
            category="economy",
            content_type="news",
            is_travel_alert=False,
            event_time=today_dt,
            event_time_confidence="high",
            published_time=today_dt,
            headline_en="Filterprobe National Today Policy Update",
            headline_bn="ফিল্টারপ্রোব জাতীয় আজকের নীতি আপডেট",
            summary_en="National budget update today.",
            summary_bn="আজকের জাতীয় বাজেট আপডেট।",
            corroboration_index=Decimal("75.00"),
            coverage_breakdown={
                "international_count": 0,
                "national_count": 2,
                "local_count": 0,
                "unique_original_count": 2,
                "syndicated_duplicate_count": 0,
            },
            fact_attributions=[],
            cluster_languages=["en"],
            mentioned_district_ids=[],
        ),
        NewsCluster(
            id=ids["nat_old"],
            district_id=None,
            upazila_id=None,
            location_precision="National",
            resolved_landmark=None,
            geom=None,
            category="politics",
            content_type="editorial",
            is_travel_alert=False,
            event_time=oct10,
            event_time_confidence="high",
            published_time=oct10,
            headline_en="Filterprobe National Archive Editorial",
            headline_bn="ফিল্টারপ্রোব জাতীয় পুরনো সম্পাদকীয়",
            summary_en="Archive editorial across Bangladesh.",
            summary_bn="পুরনো জাতীয় সম্পাদকীয়।",
            corroboration_index=Decimal("60.00"),
            coverage_breakdown={
                "international_count": 0,
                "national_count": 1,
                "local_count": 0,
                "unique_original_count": 1,
                "syndicated_duplicate_count": 0,
            },
            fact_attributions=[],
            cluster_languages=["bn"],
            mentioned_district_ids=[],
        ),
        NewsCluster(
            id=ids["corridor_intl"],
            developing_event_id=dev_id,
            district_id="BD3026",
            upazila_id=None,
            location_precision="District-wide",
            resolved_landmark=None,
            geom="SRID=4326;POINT(90.4125 23.8103)",
            category="transport",
            content_type="news",
            is_travel_alert=True,
            event_time=oct11,
            event_time_confidence="high",
            published_time=oct11,
            headline_en="Filterprobe Dhaka Sylhet Rail Corridor",
            headline_bn="ফিল্টারপ্রোব ঢাকা সিলেট রেল করিডোর",
            summary_en="International and national outlets report rail suspension.",
            summary_bn="আন্তর্জাতিক ও জাতীয় গণমাধ্যমে রেল স্থগিতের খবর।",
            corroboration_index=Decimal("88.00"),
            coverage_breakdown={
                "international_count": 1,
                "national_count": 2,
                "local_count": 0,
                "unique_original_count": 3,
                "syndicated_duplicate_count": 0,
            },
            fact_attributions=[],
            cluster_languages=["bn", "en"],
            mentioned_district_ids=["BD3026", "BD6091"],
        ),
        NewsCluster(
            id=ids["local_only_bn"],
            district_id="BD6091",
            upazila_id=None,
            location_precision="District-wide",
            resolved_landmark=None,
            geom="SRID=4326;POINT(91.8687 24.8949)",
            category="weather_disaster",
            content_type="news",
            is_travel_alert=False,
            event_time=oct12,
            event_time_confidence="high",
            published_time=oct12,
            headline_en="Filterprobe Sylhet Local Flash Flood",
            headline_bn="ফিল্টারপ্রোব সিলেটে স্থানীয় আকস্মিক বন্যা",
            summary_en="Local outlet reports flash flood in Sylhet.",
            summary_bn="স্থানীয় গণমাধ্যমে সিলেটে বন্যার খবর।",
            corroboration_index=Decimal("40.00"),
            coverage_breakdown={
                "international_count": 0,
                "national_count": 0,
                "local_count": 1,
                "unique_original_count": 1,
                "syndicated_duplicate_count": 0,
            },
            fact_attributions=[],
            cluster_languages=["bn"],
            mentioned_district_ids=["BD6091"],
        ),
        NewsCluster(
            id=ids["analysis_en"],
            district_id="BD3093",
            upazila_id="BD30930047",
            location_precision="Upazila",
            resolved_landmark=None,
            geom="SRID=4326;POINT(89.9912 24.3833)",
            category="civic",
            content_type="analysis",
            is_travel_alert=False,
            event_time=oct13,
            event_time_confidence="high",
            published_time=oct13,
            headline_en="Filterprobe Kalihati Civic Infrastructure Analysis",
            headline_bn="ফিল্টারপ্রোব কালিহাতী নাগরিক অবকাঠামো বিশ্লেষণ",
            summary_en="Deep analysis on Kalihati civic infrastructure.",
            summary_bn="কালিহাতীর নাগরিক অবকাঠামো নিয়ে বিশ্লেষণ।",
            corroboration_index=Decimal("70.00"),
            coverage_breakdown={
                "international_count": 0,
                "national_count": 2,
                "local_count": 0,
                "unique_original_count": 2,
                "syndicated_duplicate_count": 0,
            },
            fact_attributions=[],
            cluster_languages=["en"],
            mentioned_district_ids=["BD3093"],
        ),
        # Three clusters with identical event_time / corroboration ties for cursor testing
        NewsCluster(
            id=ids["tie_a"],
            district_id="BD3026",
            upazila_id=None,
            location_precision="District-wide",
            resolved_landmark=None,
            geom="SRID=4326;POINT(90.4125 23.8103)",
            category="crime",
            content_type="news",
            is_travel_alert=False,
            event_time=oct13,
            event_time_confidence="high",
            published_time=oct13,
            headline_en="Filterprobe Tie Cluster A",
            headline_bn="ফিল্টারপ্রোব টাই ক্লাস্টার এ",
            summary_en="Tie pagination test cluster A.",
            summary_bn="টাই পরীক্ষা ক্লাস্টার এ।",
            corroboration_index=Decimal("70.00"),
            coverage_breakdown={
                "international_count": 0,
                "national_count": 2,
                "local_count": 0,
                "unique_original_count": 2,
                "syndicated_duplicate_count": 0,
            },
            fact_attributions=[],
            cluster_languages=["en"],
            mentioned_district_ids=[],
        ),
        NewsCluster(
            id=ids["tie_b"],
            district_id="BD3026",
            upazila_id=None,
            location_precision="District-wide",
            resolved_landmark=None,
            geom="SRID=4326;POINT(90.4125 23.8103)",
            category="crime",
            content_type="news",
            is_travel_alert=False,
            event_time=oct13,
            event_time_confidence="high",
            published_time=oct13,
            headline_en="Filterprobe Tie Cluster B",
            headline_bn="ফিল্টারপ্রোব টাই ক্লাস্টার বি",
            summary_en="Tie pagination test cluster B.",
            summary_bn="টাই পরীক্ষা ক্লাস্টার বি।",
            corroboration_index=Decimal("70.00"),
            coverage_breakdown={
                "international_count": 0,
                "national_count": 4,
                "local_count": 0,
                "unique_original_count": 4,
                "syndicated_duplicate_count": 0,
            },
            fact_attributions=[],
            cluster_languages=["en"],
            mentioned_district_ids=[],
        ),
        NewsCluster(
            id=ids["tie_c"],
            district_id="BD3026",
            upazila_id=None,
            location_precision="District-wide",
            resolved_landmark=None,
            geom="SRID=4326;POINT(90.4125 23.8103)",
            category="crime",
            content_type="news",
            is_travel_alert=False,
            event_time=oct12,
            event_time_confidence="high",
            published_time=oct12,
            headline_en="Filterprobe Tie Cluster C",
            headline_bn="ফিল্টারপ্রোব টাই ক্লাস্টার সি",
            summary_en="Tie pagination test cluster C.",
            summary_bn="টাই পরীক্ষা ক্লাস্টার সি।",
            corroboration_index=Decimal("95.00"),
            coverage_breakdown={
                "international_count": 0,
                "national_count": 2,
                "local_count": 0,
                "unique_original_count": 2,
                "syndicated_duplicate_count": 0,
            },
            fact_attributions=[],
            cluster_languages=["en"],
            mentioned_district_ids=[],
        ),
    ]

    articles = [
        NewsArticle(
            id=uuid.uuid4(),
            outlet_id="prothom-alo",
            url=f"https://example.com/filterprobe/{uuid.uuid4()}",
            title="Prothom Alo Corridor Report",
            title_norm="prothom alo corridor report",
            body="Body text",
            body_norm="body text",
            language="bn",
            published_time=oct11,
            minhash_sig=b"\x00" * 1024,
            cluster_id=ids["corridor_intl"],
            is_wire_duplicate=False,
            pipeline_status="completed",
        ),
        NewsArticle(
            id=uuid.uuid4(),
            outlet_id="the-daily-star",
            url=f"https://example.com/filterprobe/{uuid.uuid4()}",
            title="Daily Star Wire Duplicate",
            title_norm="daily star wire duplicate",
            body="Body text",
            body_norm="body text",
            language="en",
            published_time=oct13,
            minhash_sig=b"\x00" * 1024,
            cluster_id=ids["analysis_en"],
            is_wire_duplicate=True,
            pipeline_status="completed",
        ),
    ]

    async with AsyncSessionLocal() as session:
        async with session.begin():
            session.add(dev_event)
            session.add_all(clusters)
            await session.flush()
            session.add_all(articles)

    try:
        yield ids
    finally:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await session.execute(
                    delete(NewsArticle).where(NewsArticle.cluster_id.in_(list(ids.values())))
                )
                await session.execute(
                    delete(NewsCluster).where(NewsCluster.id.in_(list(ids.values())))
                )
                await session.execute(
                    delete(DevelopingEvent).where(DevelopingEvent.id == dev_id)
                )


async def test_clusters_multi_select_date_range_and_all_dates(
    client: httpx.AsyncClient,
) -> None:
    """Verify CSV categories, BST date ranges, validation errors, and National banner compat."""
    async with _seed_filter_probe_clusters() as ids:
        # Multi-select CSV categories
        r_cat = await client.get(
            "/api/v1/news/clusters",
            params={
                "category": "transport,weather_disaster",
                "from": "2026-10-10",
                "to": "2026-10-13",
            },
        )
        assert r_cat.status_code == 200
        cat_ids = {it["id"] for it in r_cat.json()["items"]}
        assert str(ids["corridor_intl"]) in cat_ids
        assert str(ids["local_only_bn"]) in cat_ids
        assert str(ids["analysis_en"]) not in cat_ids

        # Invalid CSV category token -> 400 INVALID_PARAMETER
        r_bad_cat = await client.get(
            "/api/v1/news/clusters", params={"category": "transport,bogus"}
        )
        assert r_bad_cat.status_code == 400
        assert r_bad_cat.json()["error"]["code"] == "INVALID_PARAMETER"

        # Inverted date range -> 400 INVALID_PARAMETER
        r_inv = await client.get(
            "/api/v1/news/clusters", params={"from": "2026-11-27", "to": "2026-11-26"}
        )
        assert r_inv.status_code == 400
        assert r_inv.json()["error"]["code"] == "INVALID_PARAMETER"

        # Combining date with from/to -> 400 INVALID_PARAMETER
        r_mix = await client.get(
            "/api/v1/news/clusters",
            params={"date": "2026-10-11", "from": "2026-10-10"},
        )
        assert r_mix.status_code == 400
        assert r_mix.json()["error"]["code"] == "INVALID_PARAMETER"

        # Bad date format -> 400 INVALID_DATE
        r_bad_dt = await client.get("/api/v1/news/clusters", params={"from": "2026/10/10"})
        assert r_bad_dt.status_code == 400
        assert r_bad_dt.json()["error"]["code"] == "INVALID_DATE"

        # Map National Banner backwards compatibility (defaults to today BST + content_type=news)
        r_nat_banner = await client.get(
            "/api/v1/news/clusters", params={"precision": "National"}
        )
        assert r_nat_banner.status_code == 200
        nat_banner_ids = {it["id"] for it in r_nat_banner.json()["items"]}
        assert str(ids["nat_today"]) in nat_banner_ids
        assert str(ids["nat_old"]) not in nat_banner_ids

        # National with all_dates=true returns National clusters across dates and content types
        r_nat_all = await client.get(
            "/api/v1/news/clusters",
            params={
                "precision": "National",
                "all_dates": "true",
                "q": "Filterprobe",
                "limit": "50",
            },
        )
        assert r_nat_all.status_code == 200
        nat_all_ids = {it["id"] for it in r_nat_all.json()["items"]}
        assert str(ids["nat_today"]) in nat_all_ids
        assert str(ids["nat_old"]) in nat_all_ids

        # National with all_dates=true without q returns older National clusters
        r_nat_all_no_q = await client.get(
            "/api/v1/news/clusters",
            params={
                "precision": "National",
                "all_dates": "true",
                "content_type": "editorial",
                "limit": "50",
            },
        )
        assert r_nat_all_no_q.status_code == 200
        assert r_nat_all_no_q.json()["total_count"] >= 1
        # Verify total_count for all_dates=true is >= today-only National banner
        r_nat_all_total = await client.get(
            "/api/v1/news/clusters",
            params={"precision": "National", "all_dates": "true", "limit": "1"},
        )
        assert r_nat_all_total.status_code == 200
        assert r_nat_all_total.json()["total_count"] > r_nat_banner.json()["total_count"]


async def test_clusters_intelligence_facets_and_mentioned_districts(
    client: httpx.AsyncClient,
) -> None:
    """Verify mentioned districts, exclude_national, language, scope, sources, outlet."""
    async with _seed_filter_probe_clusters() as ids:
        date_range = {"from": "2026-10-10", "to": "2026-10-13"}

        # include_mentioned_districts=true matches BD6091 on Dhaka-primary corridor cluster
        r_m_true = await client.get(
            "/api/v1/news/clusters",
            params={**date_range, "district_id": "BD6091", "include_mentioned_districts": "true"},
        )
        assert r_m_true.status_code == 200
        assert str(ids["corridor_intl"]) in {it["id"] for it in r_m_true.json()["items"]}

        r_m_false = await client.get(
            "/api/v1/news/clusters",
            params={**date_range, "district_id": "BD6091", "include_mentioned_districts": "false"},
        )
        assert r_m_false.status_code == 200
        m_false_ids = {it["id"] for it in r_m_false.json()["items"]}
        assert str(ids["corridor_intl"]) not in m_false_ids
        assert str(ids["local_only_bn"]) in m_false_ids

        # exclude_national=true excludes National precision with accurate total_count
        r_exc_nat = await client.get(
            "/api/v1/news/clusters",
            params={**date_range, "exclude_national": "true", "limit": "50"},
        )
        assert r_exc_nat.status_code == 200
        exc_data = r_exc_nat.json()
        assert exc_data["total_count"] == len(exc_data["items"])
        assert str(ids["nat_old"]) not in {it["id"] for it in exc_data["items"]}

        # language=bilingual vs bn vs en
        r_bi = await client.get(
            "/api/v1/news/clusters", params={**date_range, "language": "bilingual"}
        )
        assert r_bi.status_code == 200
        assert [it["id"] for it in r_bi.json()["items"]] == [str(ids["corridor_intl"])]

        r_bn = await client.get("/api/v1/news/clusters", params={**date_range, "language": "bn"})
        assert r_bn.status_code == 200
        bn_ids = {it["id"] for it in r_bn.json()["items"]}
        assert {str(ids["corridor_intl"]), str(ids["local_only_bn"]), str(ids["nat_old"])}.issubset(
            bn_ids
        )
        assert str(ids["analysis_en"]) not in bn_ids

        # Coverage scope, min_sources, outlet_id, developing_only (without and with q)
        for q_extra in ({}, {"q": "Filterprobe"}):
            r_intl = await client.get(
                "/api/v1/news/clusters",
                params={**date_range, **q_extra, "coverage_scope": "international", "limit": "50"},
            )
            assert r_intl.status_code == 200
            intl_items = r_intl.json()["items"]
            intl_ids = {it["id"] for it in intl_items}
            assert str(ids["corridor_intl"]) in intl_ids
            assert str(ids["local_only_bn"]) not in intl_ids
            assert all(it["coverage_breakdown"]["international_count"] > 0 for it in intl_items)

            r_loc = await client.get(
                "/api/v1/news/clusters",
                params={**date_range, **q_extra, "coverage_scope": "local_only", "limit": "50"},
            )
            assert r_loc.status_code == 200
            loc_items = r_loc.json()["items"]
            loc_ids = {it["id"] for it in loc_items}
            assert str(ids["local_only_bn"]) in loc_ids
            assert str(ids["corridor_intl"]) not in loc_ids
            assert all(
                it["coverage_breakdown"]["local_count"] > 0
                and it["coverage_breakdown"]["national_count"] == 0
                and it["coverage_breakdown"]["international_count"] == 0
                for it in loc_items
            )

            r_src = await client.get(
                "/api/v1/news/clusters",
                params={**date_range, **q_extra, "min_sources": "3", "limit": "50"},
            )
            assert r_src.status_code == 200
            src_items = r_src.json()["items"]
            src_ids = {it["id"] for it in src_items}
            assert str(ids["corridor_intl"]) in src_ids
            assert str(ids["local_only_bn"]) not in src_ids
            assert all(it["coverage_breakdown"]["unique_original_count"] >= 3 for it in src_items)

            r_out = await client.get(
                "/api/v1/news/clusters",
                params={**date_range, **q_extra, "outlet_id": "prothom-alo", "limit": "50"},
            )
            assert r_out.status_code == 200
            out_items = r_out.json()["items"]
            out_ids = {it["id"] for it in out_items}
            assert str(ids["corridor_intl"]) in out_ids
            assert str(ids["local_only_bn"]) not in out_ids
            assert all(
                any(src["outlet_id"] == "prothom-alo" for src in it["sources"])
                for it in out_items
            )

            # Wire-duplicate article on the-daily-star must NOT match outlet_id=the-daily-star
            r_wire = await client.get(
                "/api/v1/news/clusters",
                params={**date_range, **q_extra, "outlet_id": "the-daily-star", "limit": "50"},
            )
            assert r_wire.status_code == 200
            assert str(ids["analysis_en"]) not in {it["id"] for it in r_wire.json()["items"]}

            r_dev = await client.get(
                "/api/v1/news/clusters",
                params={**date_range, **q_extra, "developing_only": "true", "limit": "50"},
            )
            assert r_dev.status_code == 200
            dev_items = r_dev.json()["items"]
            dev_ids = {it["id"] for it in dev_items}
            assert str(ids["corridor_intl"]) in dev_ids
            assert str(ids["local_only_bn"]) not in dev_ids
            corridor_item = next(it for it in dev_items if it["id"] == str(ids["corridor_intl"]))
            assert corridor_item["developing_event_title_en"] == "Filterprobe Highway Crisis"
            assert corridor_item["developing_event_title_bn"] == "ফিল্টারপ্রোব মহাসড়ক সংকট"

        # Contradictory precision=National + district_id returns 200 empty
        r_conflict = await client.get(
            "/api/v1/news/clusters",
            params={**date_range, "precision": "National", "district_id": "BD3026"},
        )
        assert r_conflict.status_code == 200
        assert r_conflict.json()["total_count"] == 0
        assert r_conflict.json()["items"] == []


async def test_developing_only_excludes_inactive_and_retired_events(
    client: httpx.AsyncClient,
) -> None:
    """Verify developing_only=true keeps active events and excludes inactive/retired ones."""
    probe_dt = datetime(2026, 9, 15, 11, 0, 0, tzinfo=BST).astimezone(UTC)
    date_params = {"from": "2026-09-15", "to": "2026-09-15"}

    ev_developing_id = uuid.uuid4()
    ev_monitoring_id = uuid.uuid4()
    ev_resolved_id = uuid.uuid4()
    ev_archived_id = uuid.uuid4()
    ev_retired_id = uuid.uuid4()

    c_dev_id = uuid.uuid4()
    c_mon_id = uuid.uuid4()
    c_res_id = uuid.uuid4()
    c_arc_id = uuid.uuid4()
    c_ret_id = uuid.uuid4()
    c_none_id = uuid.uuid4()
    all_cids = [c_dev_id, c_mon_id, c_res_id, c_arc_id, c_ret_id, c_none_id]
    all_ev_ids = [
        ev_developing_id,
        ev_monitoring_id,
        ev_resolved_id,
        ev_archived_id,
        ev_retired_id,
    ]

    def _mk_event(
        ev_id: uuid.UUID,
        status: str,
        title: str,
        *,
        force_retired: bool = False,
    ) -> DevelopingEvent:
        return DevelopingEvent(
            id=ev_id,
            status=status,
            sensitivity_tier="crisis",
            primary_category="transport",
            title_en=title,
            title_bn=f"{title} বাংলা",
            situation_summary_en="Summary",
            situation_summary_bn="সারাংশ",
            primary_district_id="BD3026",
            affected_district_ids=["BD3026"],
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
            spotlight_score=Decimal("80.00"),
            started_at=probe_dt,
            last_development_at=probe_dt,
            is_force_retired=force_retired,
        )

    def _mk_cluster(cid: uuid.UUID, dev_id: uuid.UUID | None, label: str) -> NewsCluster:
        return NewsCluster(
            id=cid,
            developing_event_id=dev_id,
            district_id="BD3026",
            upazila_id=None,
            location_precision="District-wide",
            resolved_landmark=None,
            geom="SRID=4326;POINT(90.4125 23.8103)",
            category="transport",
            content_type="news",
            is_travel_alert=False,
            event_time=probe_dt,
            event_time_confidence="high",
            published_time=probe_dt,
            headline_en=f"Devactiveprobe {label} transit update",
            headline_bn=f"ডেভপ্রোব {label} পরিবহন আপডেট",
            summary_en=f"Devactiveprobe summary for {label}.",
            summary_bn=f"ডেভপ্রোব সারাংশ {label}।",
            corroboration_index=Decimal("75.00"),
            coverage_breakdown={
                "international_count": 0,
                "national_count": 2,
                "local_count": 0,
                "unique_original_count": 2,
                "syndicated_duplicate_count": 0,
            },
            fact_attributions=[],
            cluster_languages=["en"],
            mentioned_district_ids=["BD3026"],
        )

    async with AsyncSessionLocal() as session:
        async with session.begin():
            session.add_all(
                [
                    _mk_event(ev_developing_id, "developing", "Active Developing"),
                    _mk_event(ev_monitoring_id, "monitoring", "Active Monitoring"),
                    _mk_event(ev_resolved_id, "resolved", "Resolved Event"),
                    _mk_event(ev_archived_id, "archived", "Archived Event"),
                    _mk_event(
                        ev_retired_id,
                        "developing",
                        "Retired Event",
                        force_retired=True,
                    ),
                ]
            )
            await session.flush()
            session.add_all(
                [
                    _mk_cluster(c_dev_id, ev_developing_id, "dev"),
                    _mk_cluster(c_mon_id, ev_monitoring_id, "mon"),
                    _mk_cluster(c_res_id, ev_resolved_id, "res"),
                    _mk_cluster(c_arc_id, ev_archived_id, "arc"),
                    _mk_cluster(c_ret_id, ev_retired_id, "ret"),
                    _mk_cluster(c_none_id, None, "none"),
                ]
            )

    try:
        for q_extra in ({}, {"q": "Devactiveprobe"}):
            resp = await client.get(
                "/api/v1/news/clusters",
                params={**date_params, **q_extra, "developing_only": "true", "limit": "50"},
            )
            assert resp.status_code == 200, resp.text
            items = resp.json()["items"]
            returned_ids = {it["id"] for it in items}
            assert returned_ids == {str(c_dev_id), str(c_mon_id)}
            for it in items:
                assert it["developing_event_id"] in {
                    str(ev_developing_id),
                    str(ev_monitoring_id),
                }
                assert it["developing_event_title_en"]
                assert it["developing_event_title_bn"]

        # Without developing_only, unlinked cluster omits developing_event_* keys
        resp_all = await client.get(
            "/api/v1/news/clusters",
            params={**date_params, "limit": "50"},
        )
        assert resp_all.status_code == 200
        none_item = next(it for it in resp_all.json()["items"] if it["id"] == str(c_none_id))
        assert "developing_event_id" not in none_item
        assert "developing_event_title_en" not in none_item
        assert "developing_event_title_bn" not in none_item
    finally:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await session.execute(delete(NewsCluster).where(NewsCluster.id.in_(all_cids)))
                await session.execute(
                    delete(DevelopingEvent).where(DevelopingEvent.id.in_(all_ev_ids))
                )


async def test_clusters_sort_modes_and_keyset_pagination(
    client: httpx.AsyncClient,
) -> None:
    """Verify all 5 sort modes paginate without duplicates/skips and reject cross-mode cursors."""
    async with _seed_filter_probe_clusters():
        base_params = {"from": "2026-10-10", "to": "2026-10-13"}

        async def _collect_all(extra: dict[str, str]) -> list[dict]:
            collected: list[dict] = []
            cursor: str | None = None
            for _ in range(10):
                params = {**base_params, **extra, "limit": "2"}
                if cursor is not None:
                    params["cursor"] = cursor
                resp = await client.get("/api/v1/news/clusters", params=params)
                assert resp.status_code == 200, resp.text
                data = resp.json()
                collected.extend(data["items"])
                cursor = data["next_cursor"]
                if cursor is None:
                    break
            return collected

        for sort_mode in ("newest", "oldest", "corroboration", "sources"):
            full = (
                await client.get(
                    "/api/v1/news/clusters",
                    params={**base_params, "sort": sort_mode, "limit": "50"},
                )
            ).json()["items"]
            paged = await _collect_all({"sort": sort_mode})
            paged_ids = [it["id"] for it in paged]
            assert len(paged_ids) == len(set(paged_ids)), f"Duplicate IDs in {sort_mode}"
            assert paged_ids == [it["id"] for it in full], f"Mismatch in {sort_mode}"

            if sort_mode == "newest":
                epochs = [it["event_time_epoch"] for it in paged]
                assert epochs == sorted(epochs, reverse=True)
            elif sort_mode == "oldest":
                epochs = [it["event_time_epoch"] for it in paged]
                assert epochs == sorted(epochs)
            elif sort_mode == "corroboration":
                corrs = [it["corroboration_index"] for it in paged]
                assert corrs == sorted(corrs, reverse=True)
            elif sort_mode == "sources":
                srcs = [it["coverage_breakdown"]["unique_original_count"] for it in paged]
                assert srcs == sorted(srcs, reverse=True)

        # Relevance sort with q
        full_rel = (
            await client.get(
                "/api/v1/news/clusters",
                params={**base_params, "q": "Filterprobe", "sort": "relevance", "limit": "50"},
            )
        ).json()["items"]
        paged_rel = await _collect_all({"q": "Filterprobe", "sort": "relevance"})
        assert [it["id"] for it in paged_rel] == [it["id"] for it in full_rel]
        assert len(paged_rel) >= 5

        # Cross-mode cursor rejection -> 400 INVALID_CURSOR
        first_page = await client.get(
            "/api/v1/news/clusters",
            params={**base_params, "sort": "newest", "limit": "2"},
        )
        newest_cursor = first_page.json()["next_cursor"]
        assert newest_cursor is not None
        r_cross = await client.get(
            "/api/v1/news/clusters",
            params={**base_params, "sort": "corroboration", "cursor": newest_cursor},
        )
        assert r_cross.status_code == 400
        assert r_cross.json()["error"]["code"] == "INVALID_CURSOR"


async def test_news_facets_disjunctive_counts_and_etag(
    client: httpx.AsyncClient,
) -> None:
    """Verify disjunctive facet counts, RRF-scoped facets, and ETag/304 caching."""
    async with _seed_filter_probe_clusters():
        facets_cache = getattr(app.state, "facets_cache", None)
        if facets_cache is not None:
            facets_cache.clear()

        url = "/api/v1/news/facets?category=transport&from=2026-10-10&to=2026-10-13"
        r1 = await client.get(url)
        assert r1.status_code == 200
        assert r1.headers.get("Cache-Control") == "public, max-age=30"
        etag = r1.headers.get("ETag")
        assert etag is not None

        parsed = NewsFacetsResponse.model_validate(r1.json())
        assert parsed.total_count >= 1

        # Category facet must be disjunctive (includes sibling non-transport categories)
        cat_counts = {b.value: b.count for b in parsed.categories}
        assert cat_counts.get("transport", 0) >= 1
        assert cat_counts.get("weather_disaster", 0) >= 1
        assert cat_counts.get("civic", 0) >= 1
        assert sum(cat_counts.values()) > parsed.total_count

        # ETag / 304 conditional request
        r2 = await client.get(url, headers={"If-None-Match": etag})
        assert r2.status_code == 304
        assert r2.headers.get("ETag") == etag

        # RRF-scoped facets
        r_q = await client.get(
            "/api/v1/news/facets",
            params={"q": "Filterprobe", "all_dates": "true"},
        )
        assert r_q.status_code == 200
        q_parsed = NewsFacetsResponse.model_validate(r_q.json())
        assert q_parsed.total_count >= 5
        assert {b.value: b.count for b in q_parsed.languages}.get("bilingual", 0) >= 1
        assert {b.value: b.count for b in q_parsed.coverage_scopes}.get("international", 0) >= 1
        assert {b.value: b.count for b in q_parsed.coverage_scopes}.get("local_only", 0) >= 1

        # Empty RRF match returns zeroed NewsFacetsResponse
        r_empty = await client.get(
            "/api/v1/news/facets",
            params={"q": "zzzznonexistenttoken999", "all_dates": "true"},
        )
        assert r_empty.status_code == 200
        empty_parsed = NewsFacetsResponse.model_validate(r_empty.json())
        assert empty_parsed.total_count == 0
        assert empty_parsed.categories == []


async def test_news_facets_cache_evicted_on_cluster_outbox_event(
    client: httpx.AsyncClient,
) -> None:
    """Verify cluster outbox event evicts app.state.facets_cache via LISTEN/NOTIFY."""
    facets_cache = getattr(app.state, "facets_cache", None)
    assert facets_cache is not None
    facets_cache.clear()

    r1 = await client.get("/api/v1/news/facets", params={"all_dates": "true"})
    assert r1.status_code == 200
    assert len(facets_cache) >= 1

    inserted_seq: int | None = None
    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                outbox = await insert_outbox_event(
                    session,
                    event_type="cluster_upserted",
                    district_id="BD3093",
                    affected_dates=["2026-11-26"],
                    payload={"id": str(uuid.uuid4())},
                )
                inserted_seq = outbox.seq

        for _ in range(30):
            if len(facets_cache) == 0:
                break
            await asyncio.sleep(0.05)
        assert len(facets_cache) == 0
    finally:
        if inserted_seq is not None:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    await session.execute(
                        text("DELETE FROM realtime_outbox WHERE seq = :s"),
                        {"s": inserted_seq},
                    )


async def test_clusters_and_trace_cache_and_outbox_eviction(
    client: httpx.AsyncClient,
) -> None:
    """Verify clusters/trace TTLCaches, Cache-Control/ETag, and LISTEN/NOTIFY eviction."""
    clusters_cache = getattr(app.state, "clusters_cache", None)
    trace_cache = getattr(app.state, "cluster_trace_cache", None)
    assert clusters_cache is not None
    assert trace_cache is not None
    clusters_cache.clear()
    trace_cache.clear()

    r_list = await client.get(
        "/api/v1/news/clusters", params={"all_dates": "true", "limit": 5}
    )
    assert r_list.status_code == 200
    assert (
        r_list.headers.get("Cache-Control")
        == "public, max-age=30, stale-while-revalidate=60"
    )
    list_etag = r_list.headers.get("ETag")
    assert list_etag is not None
    assert len(clusters_cache) == 1

    r_list_304 = await client.get(
        "/api/v1/news/clusters",
        params={"all_dates": "true", "limit": 5},
        headers={"If-None-Match": list_etag},
    )
    assert r_list_304.status_code == 304
    assert r_list_304.headers.get("ETag") == list_etag

    items = r_list.json().get("items", [])
    assert items, "Expected at least one seeded cluster for trace cache test"
    cluster_id = items[0]["id"]

    r_trace = await client.get(f"/api/v1/news/clusters/{cluster_id}/trace")
    assert r_trace.status_code == 200
    assert (
        r_trace.headers.get("Cache-Control")
        == "public, max-age=30, stale-while-revalidate=60"
    )
    trace_etag = r_trace.headers.get("ETag")
    assert trace_etag is not None
    assert cluster_id in trace_cache

    r_trace_304 = await client.get(
        f"/api/v1/news/clusters/{cluster_id}/trace",
        headers={"If-None-Match": trace_etag},
    )
    assert r_trace_304.status_code == 304

    inserted_seq: int | None = None
    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                outbox = await insert_outbox_event(
                    session,
                    event_type="cluster_upserted",
                    district_id="BD3093",
                    affected_dates=["2026-11-26"],
                    payload={"id": str(uuid.uuid4())},
                )
                inserted_seq = outbox.seq

        for _ in range(30):
            if len(clusters_cache) == 0 and len(trace_cache) == 0:
                break
            await asyncio.sleep(0.05)
        assert len(clusters_cache) == 0
        assert len(trace_cache) == 0
    finally:
        if inserted_seq is not None:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    await session.execute(
                        text("DELETE FROM realtime_outbox WHERE seq = :s"),
                        {"s": inserted_seq},
                    )


async def test_news_filter_options_outlets_and_upazilas(
    client: httpx.AsyncClient,
) -> None:
    """Verify filter-options outlets sorting, district upazilas, ETag/304, and 400 errors."""
    r_base = await client.get("/api/v1/news/filter-options")
    assert r_base.status_code == 200
    assert r_base.headers.get("Cache-Control") == "public, max-age=300"
    parsed_base = NewsFilterOptionsResponse.model_validate(r_base.json())
    assert parsed_base.upazilas == []
    assert len(parsed_base.outlets) >= 1

    # Verify scope ordering: international -> national -> local
    scope_rank = {"international": 1, "national": 2, "local": 3}
    ranks = [scope_rank[o.scope] for o in parsed_base.outlets]
    assert ranks == sorted(ranks)

    # District upazilas + ETag/304
    r_dist = await client.get(
        "/api/v1/news/filter-options", params={"district_id": "BD3093"}
    )
    assert r_dist.status_code == 200
    etag = r_dist.headers.get("ETag")
    assert etag is not None
    parsed_dist = NewsFilterOptionsResponse.model_validate(r_dist.json())
    assert any(u.id == "BD30930047" and u.name_en == "Kalihati" for u in parsed_dist.upazilas)

    r_304 = await client.get(
        "/api/v1/news/filter-options",
        params={"district_id": "BD3093"},
        headers={"If-None-Match": etag},
    )
    assert r_304.status_code == 304

    # Unknown district_id -> 400 INVALID_PARAMETER
    r_bad = await client.get(
        "/api/v1/news/filter-options", params={"district_id": "BD9999"}
    )
    assert r_bad.status_code == 400
    assert r_bad.json()["error"]["code"] == "INVALID_PARAMETER"


def test_app_main_remains_zero_ml_after_filter_routes() -> None:
    """Verify clean subprocess importing app.main loads zero ML libraries."""
    code = (
        "import sys, app.main; "
        "bad = [m for m in ('torch','transformers','sentence_transformers','gliner') "
        "if m in sys.modules]; "
        "assert not bad, f'ML modules loaded: {bad}'"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
