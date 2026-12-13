"""Tests for v2.4 GET /api/v1/news/search, pre-filtered RRF, ETag/cache, and error contracts."""

import asyncio
import json
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import httpx
from sqlalchemy import delete

from app.api import BST, today_bst
from app.config import settings
from app.db.models import NewsCluster
from app.db.repositories import insert_outbox_event
from app.db.session import AsyncSessionLocal
from app.main import app
from app.schemas.map_contract import NewsSearchResponse

MOCKS_DIR: Path = settings.CONTRACT_DIR / "mocks"


def test_news_search_mock_matches_v24_schema() -> None:
    """contracts/news_map/mocks/news_search.json matches NewsSearchResponse and v2.4 rules."""
    raw = json.loads((MOCKS_DIR / "news_search.json").read_text(encoding="utf-8"))
    assert "query_time" not in raw
    assert raw["retrieval_mode"] == "lexical_hybrid"
    parsed = NewsSearchResponse.model_validate(raw)
    assert parsed.total_count == len(parsed.items) == 2
    for raw_item, item in zip(raw["items"], parsed.items, strict=True):
        assert "fact_attributions" not in raw_item
        assert item.cluster_languages
        assert all(src.is_wire_duplicate is False for src in item.sources)


async def test_news_search_bilingual_trgm_and_gazetteer(client: httpx.AsyncClient) -> None:
    """Verify English, Bangla, q_alt, pg_trgm typo, and gazetteer retrieval on seeded data."""
    base_params = {"from": "2026-11-20", "to": "2026-11-26"}

    # English query
    r_en = await client.get(
        "/api/v1/news/search", params={**base_params, "q": "jamuna bridge traffic"}
    )
    assert r_en.status_code == 200
    assert r_en.headers.get("Cache-Control") == "public, max-age=60"
    q_time = r_en.headers.get("X-Query-Time", "")
    assert q_time.endswith("+06:00")
    data_en = r_en.json()
    parsed_en = NewsSearchResponse.model_validate(data_en)
    assert parsed_en.query.lang == "en"
    assert parsed_en.retrieval_mode == "lexical_hybrid"
    assert parsed_en.total_count == len(parsed_en.items) >= 1
    assert parsed_en.items[0].id == "c1a7e8f0-4b2d-4c9a-9f1e-000000000001"
    assert "fact_attributions" not in data_en["items"][0]
    assert parsed_en.items[0].cluster_languages == ["bn", "en"]
    assert all(s.is_wire_duplicate is False for s in parsed_en.items[0].sources)

    # Bangla query auto-detects lang="bn"
    r_bn = await client.get("/api/v1/news/search", params={**base_params, "q": "যমুনা সেতু যানজট"})
    assert r_bn.status_code == 200
    parsed_bn = NewsSearchResponse.model_validate(r_bn.json())
    assert parsed_bn.query.lang == "bn"
    assert any(it.id == "c1a7e8f0-4b2d-4c9a-9f1e-000000000001" for it in parsed_bn.items)

    # Bilingual q + q_alt
    r_alt = await client.get(
        "/api/v1/news/search",
        params={**base_params, "q": "Jamuna bridge", "q_alt": "যমুনা সেতু"},
    )
    assert r_alt.status_code == 200
    parsed_alt = NewsSearchResponse.model_validate(r_alt.json())
    assert parsed_alt.query.q_alt == "যমুনা সেতু"
    assert parsed_alt.items[0].id == "c1a7e8f0-4b2d-4c9a-9f1e-000000000001"

    # Typo via pg_trgm and Gazetteer match via district name
    for q in ("Jamna", "Tangail"):
        resp = await client.get("/api/v1/news/search", params={**base_params, "q": q})
        assert resp.status_code == 200
        assert resp.json()["items"], f"Expected match for {q!r}"


async def test_news_search_include_claims_sort_and_empty(client: httpx.AsyncClient) -> None:
    """Verify include_claims toggle, sort=recent vs relevance, and 200 empty response."""
    r_claims = await client.get(
        "/api/v1/news/search",
        params={
            "q": "jamuna",
            "from": "2026-11-20",
            "to": "2026-11-26",
            "include_claims": "true",
        },
    )
    assert r_claims.status_code == 200
    raw_claims = r_claims.json()
    assert "fact_attributions" in raw_claims["items"][0]
    assert len(raw_claims["items"][0]["fact_attributions"]) == 3

    r_recent = await client.get(
        "/api/v1/news/search",
        params={
            "q": "a",
            "q_alt": "বাংলাদেশ",
            "from": "2026-11-20",
            "to": "2026-11-26",
            "sort": "recent",
            "limit": "10",
        },
    )
    assert r_recent.status_code == 200
    recent_items = r_recent.json()["items"]
    epochs = [it["event_time_epoch"] for it in recent_items]
    assert epochs == sorted(epochs, reverse=True)

    r_empty = await client.get(
        "/api/v1/news/search",
        params={"q": "zzzznonexistenttoken999", "from": "2026-11-20", "to": "2026-11-26"},
    )
    assert r_empty.status_code == 200
    empty_json = r_empty.json()
    assert empty_json["items"] == []
    assert empty_json["total_count"] == 0


async def test_news_search_filters_and_mentioned_districts(client: httpx.AsyncClient) -> None:
    """Verify pre-filtered facets, mentioned_district_ids corridor matching, and scope filtering."""
    # Seeded facet filters
    r_facets = await client.get(
        "/api/v1/news/search",
        params={
            "q": "Jamuna",
            "division_id": "BD30",
            "district_id": "BD3093",
            "upazila_id": "BD30930047",
            "category": "transport,crime",
            "precision": "Exact,Upazila",
            "min_corroboration": "80",
            "travel_alerts_only": "true",
            "from": "2026-11-20",
            "to": "2026-11-26",
        },
    )
    assert r_facets.status_code == 200
    facet_items = r_facets.json()["items"]
    assert [it["id"] for it in facet_items] == ["c1a7e8f0-4b2d-4c9a-9f1e-000000000001"]

    # Geo filter excludes National clusters even when precision includes National
    r_geo_nat = await client.get(
        "/api/v1/news/search",
        params={
            "q": "Jamuna",
            "district_id": "BD3093",
            "precision": "National",
            "from": "2026-11-20",
            "to": "2026-11-26",
        },
    )
    assert r_geo_nat.status_code == 200
    assert r_geo_nat.json()["items"] == []

    # Temporary multi-district cluster (primary Tangail BD3093, mentioned Dhaka BD3026)
    # plus an out-of-scope opinion cluster that must never appear.
    corridor_id = uuid.uuid4()
    opinion_id = uuid.uuid4()
    ev_time = datetime(2026, 11, 25, 14, 0, 0, tzinfo=BST).astimezone(UTC)

    async with AsyncSessionLocal() as session:
        async with session.begin():
            session.add_all(
                [
                    NewsCluster(
                        id=corridor_id,
                        district_id="BD3093",
                        upazila_id=None,
                        location_precision="District-wide",
                        resolved_landmark=None,
                        geom="SRID=4326;POINT(89.9167 24.2513)",
                        category="transport",
                        content_type="news",
                        is_travel_alert=True,
                        event_time=ev_time,
                        event_time_confidence="high",
                        published_time=ev_time,
                        headline_en="Unique Corridor Highway Blockade Update",
                        headline_bn="ঢাকা-টাঙ্গাইল মহাসড়কে বিশেষ অবরোধ পরিস্থিতি",
                        summary_en="Corridor disruption affecting Dhaka and Tangail commuters.",
                        summary_bn="ঢাকা ও টাঙ্গাইল যাত্রীদের ওপর মহাসড়ক অবরোধের প্রভাব।",
                        corroboration_index=Decimal("82.00"),
                        coverage_breakdown={
                            "international_count": 0,
                            "national_count": 1,
                            "local_count": 0,
                            "unique_original_count": 1,
                            "syndicated_duplicate_count": 0,
                        },
                        fact_attributions=[],
                        cluster_languages=["en", "bn"],
                        mentioned_district_ids=["BD3026", "BD3093"],
                    ),
                    NewsCluster(
                        id=opinion_id,
                        district_id=None,
                        upazila_id=None,
                        location_precision="National",
                        resolved_landmark=None,
                        geom=None,
                        category="transport",
                        content_type="opinion",
                        is_travel_alert=False,
                        event_time=ev_time,
                        event_time_confidence="fallback",
                        published_time=ev_time,
                        headline_en="Opinion: Unique Corridor Highway Blockade Update",
                        headline_bn="মতামত: মহাসড়ক অবরোধ",
                        summary_en="Editorial view on corridor disruption.",
                        summary_bn="মহাসড়ক অবরোধ নিয়ে সম্পাদকীয়।",
                        corroboration_index=Decimal("90.00"),
                        coverage_breakdown={
                            "international_count": 0,
                            "national_count": 1,
                            "local_count": 0,
                            "unique_original_count": 1,
                            "syndicated_duplicate_count": 0,
                        },
                        fact_attributions=[],
                        cluster_languages=["en"],
                        mentioned_district_ids=[],
                    ),
                ]
            )

    search_cache = getattr(app.state, "search_cache", None)
    if search_cache is not None:
        search_cache.clear()

    try:
        # include_mentioned_districts=true (default) matches via BD3026
        r_inc = await client.get(
            "/api/v1/news/search",
            params={
                "q": "Unique Corridor Highway Blockade",
                "district_id": "BD3026",
                "from": "2026-11-20",
                "to": "2026-11-26",
            },
        )
        assert r_inc.status_code == 200
        inc_ids = [it["id"] for it in r_inc.json()["items"]]
        assert str(corridor_id) in inc_ids
        assert str(opinion_id) not in inc_ids

        # include_mentioned_districts=false excludes BD3026 match
        r_exc = await client.get(
            "/api/v1/news/search",
            params={
                "q": "Unique Corridor Highway Blockade",
                "district_id": "BD3026",
                "include_mentioned_districts": "false",
                "from": "2026-11-20",
                "to": "2026-11-26",
            },
        )
        assert r_exc.status_code == 200
        assert str(corridor_id) not in [it["id"] for it in r_exc.json()["items"]]

        # Unfiltered search still never leaks content_type='opinion'
        r_scope = await client.get(
            "/api/v1/news/search",
            params={
                "q": "Unique Corridor Highway Blockade",
                "from": "2026-11-20",
                "to": "2026-11-26",
            },
        )
        assert r_scope.status_code == 200
        assert str(opinion_id) not in [it["id"] for it in r_scope.json()["items"]]
    finally:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await session.execute(
                    delete(NewsCluster).where(NewsCluster.id.in_([corridor_id, opinion_id]))
                )
        if search_cache is not None:
            search_cache.clear()


async def test_news_search_date_defaults_etag_cors_and_eviction(
    client: httpx.AsyncClient,
) -> None:
    """Verify date window defaults, ETag/304 + CORS headers, and outbox cache eviction."""
    today = today_bst()

    # Omitting from & to defaults to [today - 6d, today]
    r_def = await client.get("/api/v1/news/search", params={"q": "Dhaka"})
    assert r_def.status_code == 200
    echo_def = r_def.json()["query"]
    assert echo_def["to"] == today.isoformat()
    assert echo_def["from"] == (today - timedelta(days=6)).isoformat()

    # Only to -> [to - 6d, to]
    r_to = await client.get("/api/v1/news/search", params={"q": "Jamuna", "to": "2026-11-26"})
    assert r_to.status_code == 200
    assert r_to.json()["query"]["from"] == "2026-11-20"
    assert r_to.json()["query"]["to"] == "2026-11-26"

    # Only from -> [from, min(from + 29d, today)]
    r_from = await client.get("/api/v1/news/search", params={"q": "Jamuna", "from": "2026-11-20"})
    assert r_from.status_code == 200
    assert r_from.json()["query"]["from"] == "2026-11-20"
    assert r_from.json()["query"]["to"] == min(
        today, datetime(2026, 11, 20, tzinfo=BST).date() + timedelta(days=29)
    ).isoformat()

    # ETag / 304 and CORS expose headers
    url = "/api/v1/news/search?q=jamuna+bridge+traffic&from=2026-11-20&to=2026-11-26"
    r1 = await client.get(url, headers={"Origin": "http://localhost:3000"})
    assert r1.status_code == 200
    etag = r1.headers.get("ETag")
    assert etag is not None
    exposed = r1.headers.get("Access-Control-Expose-Headers", "")
    assert "ETag" in exposed and "X-Query-Time" in exposed
    assert len(app.state.search_cache) >= 1

    r2 = await client.get(
        url,
        headers={"Origin": "http://localhost:3000", "If-None-Match": etag},
    )
    assert r2.status_code == 304
    assert r2.headers.get("ETag") == etag
    assert r2.headers.get("X-Query-Time", "").endswith("+06:00")
    assert r2.headers.get("Cache-Control") == "public, max-age=60"

    # Inserting a news outbox event evicts search_cache via Postgres LISTEN/NOTIFY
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
            if len(app.state.search_cache) == 0:
                break
            await asyncio.sleep(0.05)
        assert len(app.state.search_cache) == 0
    finally:
        if inserted_seq is not None:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    await session.execute(
                        __import__("sqlalchemy").text("DELETE FROM realtime_outbox WHERE seq = :s"),
                        {"s": inserted_seq},
                    )


async def test_news_search_validation_errors(client: httpx.AsyncClient) -> None:
    """Verify v2.4 INVALID_DATE and INVALID_PARAMETER errors with structured details."""
    today = today_bst()
    future = (today + timedelta(days=1)).isoformat()

    cases: list[tuple[dict[str, str], str, str, str]] = [
        ({}, "INVALID_PARAMETER", "q", "missing"),
        ({"q": "   "}, "INVALID_PARAMETER", "q", "blank"),
        ({"q": "x" * 201}, "INVALID_PARAMETER", "q", "too_long"),
        ({"q": "dhaka", "q_alt": "   "}, "INVALID_PARAMETER", "q_alt", "blank"),
        ({"q": "dhaka", "q_alt": "y" * 201}, "INVALID_PARAMETER", "q_alt", "too_long"),
        ({"q": "dhaka", "lang": "fr"}, "INVALID_PARAMETER", "lang", "invalid_enum"),
        ({"q": "dhaka", "sort": "oldest"}, "INVALID_PARAMETER", "sort", "invalid_enum"),
        ({"q": "dhaka", "limit": "0"}, "INVALID_PARAMETER", "limit", "out_of_range"),
        ({"q": "dhaka", "limit": "11"}, "INVALID_PARAMETER", "limit", "out_of_range"),
        ({"q": "dhaka", "limit": "abc"}, "INVALID_PARAMETER", "limit", "invalid_format"),
        (
            {"q": "dhaka", "min_corroboration": "101"},
            "INVALID_PARAMETER",
            "min_corroboration",
            "out_of_range",
        ),
        (
            {"q": "dhaka", "min_corroboration": "nan"},
            "INVALID_PARAMETER",
            "min_corroboration",
            "invalid_format",
        ),
        (
            {"q": "dhaka", "travel_alerts_only": "maybe"},
            "INVALID_PARAMETER",
            "travel_alerts_only",
            "invalid_format",
        ),
        ({"q": "dhaka", "category": ""}, "INVALID_PARAMETER", "category", "blank"),
        ({"q": "dhaka", "category": "bogus"}, "INVALID_PARAMETER", "category", "invalid_enum"),
        ({"q": "dhaka", "precision": "Region"}, "INVALID_PARAMETER", "precision", "invalid_enum"),
        ({"q": "dhaka", "from": "26-11-2026"}, "INVALID_DATE", "from", "invalid_format"),
        ({"q": "dhaka", "to": "2026-02-30"}, "INVALID_DATE", "to", "invalid_format"),
        ({"q": "dhaka", "to": future}, "INVALID_DATE", "to", "future_date"),
        ({"q": "dhaka", "from": future}, "INVALID_DATE", "from", "future_date"),
        (
            {"q": "dhaka", "from": "2026-11-26", "to": "2026-11-20"},
            "INVALID_PARAMETER",
            "date_range",
            "date_range_inverted",
        ),
        (
            {"q": "dhaka", "from": "2026-10-01", "to": "2026-10-31"},
            "INVALID_PARAMETER",
            "date_range",
            "date_range_exceeded",
        ),
        (
            {"q": "dhaka", "division_id": "BD99"},
            "INVALID_PARAMETER",
            "division_id",
            "unknown_division",
        ),
        (
            {"q": "dhaka", "district_id": "BD9999"},
            "INVALID_PARAMETER",
            "district_id",
            "unknown_district",
        ),
        (
            {"q": "dhaka", "upazila_id": "BD99999999"},
            "INVALID_PARAMETER",
            "upazila_id",
            "unknown_upazila",
        ),
        (
            {"q": "dhaka", "division_id": "BD60", "district_id": "BD3093"},
            "INVALID_PARAMETER",
            "district_id",
            "geo_hierarchy_mismatch",
        ),
        (
            {"q": "dhaka", "district_id": "BD3026", "upazila_id": "BD30930047"},
            "INVALID_PARAMETER",
            "upazila_id",
            "geo_hierarchy_mismatch",
        ),
    ]

    for params, expected_code, expected_field, expected_reason in cases:
        resp = await client.get("/api/v1/news/search", params=params)
        assert resp.status_code == 400, (
            f"Expected 400 for {params}, got {resp.status_code}: {resp.text}"
        )
        err = resp.json()["error"]
        assert err["code"] == expected_code, f"Wrong code for {params}: {err}"
        assert err["details"] == {
            "field": expected_field,
            "reason": expected_reason,
        }, f"Wrong details for {params}: {err}"
