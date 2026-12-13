"""Contract parity, ETag/CORS, error handling, hybrid search, and SSE tests."""

import asyncio
import contextlib
import json
import socket
import sys
from collections.abc import AsyncIterator
from pathlib import Path

import httpx
import pytest
import uvicorn
from sqlalchemy import text

from app.api.stream import parse_last_event_id
from app.config import settings
from app.db.repositories import insert_outbox_event
from app.db.session import AsyncSessionLocal
from app.main import app
from app.schemas.portal_api import ClusterTraceResponse

MOCKS_DIR: Path = settings.CONTRACT_DIR / "mocks"


def _load_mock(filename: str) -> dict:
    with (MOCKS_DIR / filename).open("r", encoding="utf-8") as fh:
        return json.load(fh)


def test_app_main_has_zero_ml_imports() -> None:
    """app.main and all API routers must stay completely free of ML libraries."""
    import app.main  # noqa: F401

    forbidden = ("torch", "transformers", "sentence_transformers", "gliner")
    loaded = [mod for mod in forbidden if mod in sys.modules]
    assert not loaded, f"Forbidden ML modules loaded by app.main: {loaded}"


@pytest.fixture
async def isolate_mock_dates(client: httpx.AsyncClient) -> AsyncIterator[None]:
    """Hide live non-mock clusters on contract test dates without modifying stored data."""
    _ = client
    hidden_ids: list[object] = []
    async with AsyncSessionLocal() as session:
        async with session.begin():
            result = await session.execute(
                text(
                    """
                    SELECT id FROM news_clusters
                    WHERE is_seeded_mock IS FALSE
                      AND content_type = 'news'
                      AND (
                        (event_time >= '2026-11-25 16:00:00+00'
                         AND event_time < '2026-11-26 18:00:00+00')
                        OR (event_time >= '2025-12-31 16:00:00+00'
                            AND event_time < '2026-01-01 18:00:00+00')
                      )
                    """
                )
            )
            hidden_ids = [row[0] for row in result.all()]
            if hidden_ids:
                await session.execute(
                    text(
                        "UPDATE news_clusters SET content_type = 'analysis' "
                        "WHERE id = ANY(:ids)"
                    ),
                    {"ids": hidden_ids},
                )
    cache = getattr(app.state, "day_slice_cache", None)
    if cache is not None:
        cache.clear()
    try:
        yield
    finally:
        if hidden_ids:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    await session.execute(
                        text(
                            "UPDATE news_clusters SET content_type = 'news' "
                            "WHERE id = ANY(:ids)"
                        ),
                        {"ids": hidden_ids},
                    )
        cache = getattr(app.state, "day_slice_cache", None)
        if cache is not None:
            cache.clear()


@pytest.mark.usefixtures("isolate_mock_dates")
async def test_day_slice_exact_mock_parity(client: httpx.AsyncClient) -> None:
    """GET /api/v1/pins?overlay=news&date=2026-11-26&mode=day_slice matches mock 100%."""
    expected = _load_mock("news_day_slice.geojson.json")
    resp = await client.get(
        "/api/v1/pins",
        params={"overlay": "news", "date": "2026-11-26", "mode": "day_slice"},
    )
    assert resp.status_code == 200
    assert resp.json() == expected
    assert "ETag" in resp.headers


@pytest.mark.usefixtures("isolate_mock_dates")
async def test_day_slice_filters_and_empty_day(client: httpx.AsyncClient) -> None:
    """Verify travel_alerts_only, district_id filtering, and empty-day 200 behavior."""
    resp_travel = await client.get(
        "/api/v1/pins",
        params={
            "overlay": "news",
            "date": "2026-11-26",
            "mode": "day_slice",
            "travel_alerts_only": "true",
        },
    )
    assert resp_travel.status_code == 200
    travel_data = resp_travel.json()
    assert len(travel_data["features"]) == 4
    assert [f["id"] for f in travel_data["features"]] == [
        "c1a7e8f0-4b2d-4c9a-9f1e-000000000005",
        "c1a7e8f0-4b2d-4c9a-9f1e-000000000003",
        "c1a7e8f0-4b2d-4c9a-9f1e-000000000001",
        "c1a7e8f0-4b2d-4c9a-9f1e-000000000002",
    ]
    assert all(f["properties"]["is_travel_alert"] is True for f in travel_data["features"])

    resp_dist = await client.get(
        "/api/v1/pins",
        params={
            "overlay": "news",
            "date": "2026-11-26",
            "mode": "day_slice",
            "district_id": "BD3093",
        },
    )
    assert resp_dist.status_code == 200
    assert [f["id"] for f in resp_dist.json()["features"]] == [
        "c1a7e8f0-4b2d-4c9a-9f1e-000000000001"
    ]

    resp_empty = await client.get(
        "/api/v1/pins",
        params={"overlay": "news", "date": "2026-01-01", "mode": "day_slice"},
    )
    assert resp_empty.status_code == 200
    assert resp_empty.json()["features"] == []


async def test_pin_detail_exact_mock_parity(client: httpx.AsyncClient) -> None:
    """GET /api/v1/pins/news/{id} matches mocks/news_pin_detail.json 100%."""
    expected = _load_mock("news_pin_detail.json")
    resp = await client.get("/api/v1/pins/news/c1a7e8f0-4b2d-4c9a-9f1e-000000000001")
    assert resp.status_code == 200
    assert resp.json() == expected
    assert "ETag" in resp.headers


@pytest.mark.usefixtures("isolate_mock_dates")
async def test_national_clusters_exact_mock_parity(client: httpx.AsyncClient) -> None:
    """GET /api/v1/news/clusters?precision=National&date=2026-11-26 matches mock 100%."""
    expected = _load_mock("news_national_clusters.json")
    resp = await client.get(
        "/api/v1/news/clusters",
        params={"precision": "National", "date": "2026-11-26"},
    )
    assert resp.status_code == 200
    assert resp.json() == expected
    assert "ETag" in resp.headers


async def test_portal_cluster_filters_pagination_and_hybrid_search(
    client: httpx.AsyncClient,
) -> None:
    """Verify archive listing, cursor pagination, and BM25+trgm+gazetteer RRF ?q= search."""
    # Archive query without date returns all seeded (+ any live) clusters across dates
    resp_all = await client.get("/api/v1/news/clusters", params={"limit": 3})
    assert resp_all.status_code == 200
    page1 = resp_all.json()
    assert page1["total_count"] >= 7
    assert len(page1["items"]) == 3
    assert page1["next_cursor"] is not None

    resp_page2 = await client.get(
        "/api/v1/news/clusters",
        params={"limit": 3, "cursor": page1["next_cursor"]},
    )
    assert resp_page2.status_code == 200
    page2 = resp_page2.json()
    assert len(page2["items"]) == 3
    assert set(i["id"] for i in page1["items"]).isdisjoint(
        i["id"] for i in page2["items"]
    )

    # Filter by division + min_corroboration (resilient with or without live clusters)
    div_items: list[dict] = []
    div_cursor: str | None = None
    for _ in range(10):
        div_params: dict[str, object] = {
            "division_id": "BD30",
            "min_corroboration": 80,
            "limit": 50,
        }
        if div_cursor is not None:
            div_params["cursor"] = div_cursor
        resp_div = await client.get("/api/v1/news/clusters", params=div_params)
        assert resp_div.status_code == 200
        div_page = resp_div.json()
        div_items.extend(div_page["items"])
        div_cursor = div_page["next_cursor"]
        if div_cursor is None:
            break
    assert all(i["corroboration_index"] >= 80 for i in div_items)
    assert "c1a7e8f0-4b2d-4c9a-9f1e-000000000001" in [i["id"] for i in div_items]

    # Hybrid search: English BM25, Bangla BM25, trigram typo, and outlet/gazetteer
    for q in ("Jamuna", "যমুনা", "Jamna", "Tangail"):
        resp_q = await client.get("/api/v1/news/clusters", params={"q": q})
        assert resp_q.status_code == 200
        q_items = resp_q.json()["items"]
        assert q_items, f"Expected hits for query {q!r}"

        resp_q_dist = await client.get(
            "/api/v1/news/clusters", params={"q": q, "district_id": "BD3093"}
        )
        assert resp_q_dist.status_code == 200
        q_dist_items = resp_q_dist.json()["items"]
        assert "c1a7e8f0-4b2d-4c9a-9f1e-000000000001" in [
            i["id"] for i in q_dist_items
        ]

        resp_q_date = await client.get(
            "/api/v1/news/clusters", params={"q": q, "date": "2026-11-26"}
        )
        assert resp_q_date.status_code == 200
        q_date_items = resp_q_date.json()["items"]
        assert q_date_items
        assert q_date_items[0]["id"] == "c1a7e8f0-4b2d-4c9a-9f1e-000000000001"


async def test_local_only_cluster_filter_excludes_mixed_and_empty(
    client: httpx.AsyncClient,
) -> None:
    """GET /api/v1/news/clusters?local_only=true returns strict local-only clusters only."""
    import uuid
    from datetime import UTC, datetime
    from decimal import Decimal
    from sqlalchemy import delete
    from app.db.models import NewsCluster

    now = datetime.now(UTC).replace(microsecond=0)
    local_only_id = uuid.uuid4()
    mixed_id = uuid.uuid4()
    empty_id = uuid.uuid4()
    created_ids = [local_only_id, mixed_id, empty_id]

    async with AsyncSessionLocal() as session:
        async with session.begin():
            session.add_all(
                [
                    NewsCluster(
                        id=local_only_id,
                        district_id="BD6091",
                        location_precision="District-wide",
                        geom="SRID=4326;POINT(91.8687 24.8949)",
                        category="civic",
                        content_type="news",
                        is_travel_alert=False,
                        event_time=now,
                        event_time_confidence="high",
                        published_time=now,
                        headline_en="Sylhet local drainage cleanup drive",
                        headline_bn="সিলেটে স্থানীয় ড্রেন পরিষ্কার অভিযান",
                        summary_en="Two local papers covered the municipal drive.",
                        summary_bn="দুটি স্থানীয় পত্রিকা খবর প্রকাশ করেছে।",
                        corroboration_index=Decimal("51.30"),
                        coverage_breakdown={
                            "international_count": 0,
                            "national_count": 0,
                            "local_count": 2,
                            "unique_original_count": 2,
                            "syndicated_duplicate_count": 0,
                        },
                        fact_attributions=[],
                        is_seeded_mock=False,
                    ),
                    NewsCluster(
                        id=mixed_id,
                        district_id="BD6091",
                        location_precision="District-wide",
                        geom="SRID=4326;POINT(91.8687 24.8949)",
                        category="civic",
                        content_type="news",
                        is_travel_alert=False,
                        event_time=now,
                        event_time_confidence="high",
                        published_time=now,
                        headline_en="Mixed national and local Sylhet report",
                        headline_bn="জাতীয় ও স্থানীয় মিলিত প্রতিবেদন",
                        summary_en="Both local and national outlets reported.",
                        summary_bn="উভয় মাধ্যম খবর দিয়েছে।",
                        corroboration_index=Decimal("57.30"),
                        coverage_breakdown={
                            "international_count": 0,
                            "national_count": 1,
                            "local_count": 1,
                            "unique_original_count": 2,
                            "syndicated_duplicate_count": 0,
                        },
                        fact_attributions=[],
                        is_seeded_mock=False,
                    ),
                    NewsCluster(
                        id=empty_id,
                        district_id="BD6091",
                        location_precision="District-wide",
                        geom="SRID=4326;POINT(91.8687 24.8949)",
                        category="civic",
                        content_type="news",
                        is_travel_alert=False,
                        event_time=now,
                        event_time_confidence="high",
                        published_time=now,
                        headline_en="Empty breakdown cluster",
                        headline_bn="খালি ব্রেকডাউন ক্লাস্টার",
                        summary_en="No breakdown counts yet.",
                        summary_bn="কোনো গণনা নেই।",
                        corroboration_index=Decimal("0.00"),
                        coverage_breakdown={},
                        fact_attributions=[],
                        is_seeded_mock=False,
                    ),
                ]
            )

    try:
        resp = await client.get(
            "/api/v1/news/clusters",
            params={"local_only": "true", "district_id": "BD6091", "limit": 50},
        )
        assert resp.status_code == 200
        items = resp.json()["items"]
        returned_ids = {item["id"] for item in items}
        assert str(local_only_id) in returned_ids
        assert str(mixed_id) not in returned_ids
        assert str(empty_id) not in returned_ids
        for item in items:
            cb = item["coverage_breakdown"]
            assert cb["local_count"] > 0
            assert cb["national_count"] == 0
            assert cb["international_count"] == 0
    finally:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await session.execute(
                    delete(NewsCluster).where(NewsCluster.id.in_(created_ids))
                )


async def test_cluster_trace_endpoint(client: httpx.AsyncClient) -> None:
    """GET /api/v1/news/clusters/{id}/trace returns revisions, evidence, and wire dups."""
    resp = await client.get(
        "/api/v1/news/clusters/c1a7e8f0-4b2d-4c9a-9f1e-000000000001/trace"
    )
    assert resp.status_code == 200
    data = resp.json()
    parsed = ClusterTraceResponse.model_validate(data)
    assert parsed.cluster.id == "c1a7e8f0-4b2d-4c9a-9f1e-000000000001"
    assert len(parsed.fact_attributions_detailed) == 3
    assert parsed.fact_attributions_detailed[0].evidence[0].verbatim_quote
    assert [r.revision_no for r in parsed.revisions] == [1, 2]
    assert len(parsed.all_articles) == 10
    assert sum(1 for a in parsed.all_articles if a.is_wire_duplicate) == 6
    assert sum(1 for a in parsed.all_articles if not a.is_wire_duplicate) == 4


async def test_etag_304_and_cors_expose_headers(client: httpx.AsyncClient) -> None:
    """Verify ETag + If-None-Match -> 304 and CORS Access-Control-Expose-Headers: ETag."""
    endpoints = [
        "/api/v1/pins?overlay=news&date=2026-11-26&mode=day_slice",
        "/api/v1/pins/news/c1a7e8f0-4b2d-4c9a-9f1e-000000000001",
        "/api/v1/news/clusters?precision=National&date=2026-11-26",
        "/api/v1/news/clusters/c1a7e8f0-4b2d-4c9a-9f1e-000000000001/trace",
        "/api/v1/news/events",
    ]
    assert app.version == "2.5.0"
    for url in endpoints:
        r1 = await client.get(url, headers={"Origin": "http://localhost:3000"})
        assert r1.status_code == 200
        etag = r1.headers.get("ETag")
        assert etag is not None
        assert "ETag" in r1.headers.get("Access-Control-Expose-Headers", "")

        r2 = await client.get(
            url,
            headers={"Origin": "http://localhost:3000", "If-None-Match": etag},
        )
        assert r2.status_code == 304
        assert r2.headers.get("ETag") == etag


async def test_error_responses_400_and_404(client: httpx.AsyncClient) -> None:
    """Invalid date/UUID must return HTTP 400 (not 422) in ApiErrorResponse format."""
    bad_date = await client.get(
        "/api/v1/pins",
        params={"overlay": "news", "date": "26-11-2026", "mode": "day_slice"},
    )
    assert bad_date.status_code == 400
    assert bad_date.json()["error"]["code"] == "INVALID_DATE"

    bad_cluster_date = await client.get(
        "/api/v1/news/clusters", params={"date": "not-a-date"}
    )
    assert bad_cluster_date.status_code == 400
    assert bad_cluster_date.json()["error"]["code"] == "INVALID_DATE"

    bad_uuid = await client.get("/api/v1/pins/news/not-a-uuid")
    assert bad_uuid.status_code == 400
    assert bad_uuid.json()["error"]["code"] == "INVALID_ID"

    bad_trace_uuid = await client.get("/api/v1/news/clusters/not-a-uuid/trace")
    assert bad_trace_uuid.status_code == 400
    assert bad_trace_uuid.json()["error"]["code"] == "INVALID_ID"

    missing = await client.get(
        "/api/v1/pins/news/00000000-0000-0000-0000-000000000999"
    )
    assert missing.status_code == 404
    assert missing.json()["error"]["code"] == "CLUSTER_NOT_FOUND"


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


async def test_sse_stream_connected_replay_and_cache_eviction(
    client: httpx.AsyncClient,
) -> None:
    """GET /api/v1/events/stream yields ': connected', replays Last-Event-ID, and evicts cache."""
    assert parse_last_event_id("1795660200-1") == 1795660200
    assert parse_last_event_id("42") == 42
    assert parse_last_event_id("not-numeric") is None
    assert parse_last_event_id("-5") is None

    # Populate day_slice TTLCache first
    warm = await client.get(
        "/api/v1/pins",
        params={"overlay": "news", "date": "2026-11-26", "mode": "day_slice"},
    )
    assert warm.status_code == 200
    assert ("2026-11-26", None, False) in app.state.day_slice_cache

    port = _free_port()
    config = uvicorn.Config(app, host="127.0.0.1", port=port, lifespan="off", log_level="error")
    server = uvicorn.Server(config)
    serve_task = asyncio.create_task(server.serve())
    inserted_seqs: list[int] = []

    try:
        while not server.started:
            await asyncio.sleep(0.02)

        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{port}",
            timeout=5.0,
            trust_env=False,
        ) as live:
            # 1. Stream immediately yields ': connected' even with invalid Last-Event-ID
            async with live.stream(
                "GET",
                "/api/v1/events/stream",
                params={"channels": "news:breaking"},
                headers={"Last-Event-ID": "invalid-header"},
            ) as resp:
                assert resp.status_code == 200
                assert "text/event-stream" in resp.headers.get("content-type", "")
                first_line = None
                async for line in resp.aiter_lines():
                    if line:
                        first_line = line
                        break
                assert first_line == ": connected"

            # 2. Insert outbox event -> triggers pg_notify -> evicts cache & delivers live/replay
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    row = await insert_outbox_event(
                        session,
                        event_type="cluster_removed",
                        district_id="BD3093",
                        affected_dates=["2026-11-26"],
                        payload={
                            "id": "c1a7e8f0-4b2d-4c9a-9f1e-000000000001",
                            "merged_into_id": None,
                            "date": "2026-11-26",
                        },
                    )
                    seq = int(row.seq)
                    inserted_seqs.append(seq)

            # Give asyncpg LISTEN task a moment to evict TTLCache
            for _ in range(30):
                if ("2026-11-26", None, False) not in app.state.day_slice_cache:
                    break
                await asyncio.sleep(0.05)
            assert ("2026-11-26", None, False) not in app.state.day_slice_cache

            # 3. Verify Last-Event-ID replay & channel deduplication
            async with live.stream(
                "GET",
                "/api/v1/events/stream",
                params={"channels": "news:breaking,district:BD3093"},
                headers={"Last-Event-ID": str(seq - 1)},
            ) as resp:
                assert resp.status_code == 200
                lines: list[str] = []
                async for line in resp.aiter_lines():
                    lines.append(line)
                    if line.startswith("data:"):
                        break
                assert lines[0] == ": connected"
                assert f"id: {seq}" in lines
                assert "event: cluster_removed" in lines

            # 4. Verify live push over open SSE connection via pg_notify -> SseHub
            async with live.stream(
                "GET",
                "/api/v1/events/stream",
                params={"channels": "district:BD3093"},
            ) as resp:
                assert resp.status_code == 200
                line_iter = resp.aiter_lines()
                assert await anext(line_iter) == ": connected"
                assert await anext(line_iter) == ""

                async with AsyncSessionLocal() as session:
                    async with session.begin():
                        live_row = await insert_outbox_event(
                            session,
                            event_type="cluster_removed",
                            district_id="BD3093",
                            affected_dates=["2026-11-26"],
                            payload={
                                "id": "c1a7e8f0-4b2d-4c9a-9f1e-000000000001",
                                "merged_into_id": None,
                                "date": "2026-11-26",
                            },
                        )
                        live_seq = int(live_row.seq)
                        inserted_seqs.append(live_seq)

                live_lines: list[str] = []
                async for line in line_iter:
                    live_lines.append(line)
                    if line.startswith("data:"):
                        break
                assert f"id: {live_seq}" in live_lines
                assert "event: cluster_removed" in live_lines
    finally:
        server.should_exit = True
        with contextlib.suppress(asyncio.CancelledError):
            await serve_task
        if inserted_seqs:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    await session.execute(
                        text("DELETE FROM realtime_outbox WHERE seq = ANY(:seqs)"),
                        {"seqs": inserted_seqs},
                    )
