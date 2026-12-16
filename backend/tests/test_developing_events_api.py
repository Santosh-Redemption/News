"""API, Cluster Trace, SSE channel, Admin auth, and Zero-ML tests for Developing Events (v2.5)."""

import asyncio
import contextlib
import socket
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import httpx
import pytest
import uvicorn
from sqlalchemy import delete, text

from app.config import settings
from app.db.models import DevelopingEvent, NewsArticle, NewsCluster
from app.db.repositories import insert_outbox_event
from app.db.session import AsyncSessionLocal
from app.main import app
from app.schemas.map_contract import DevelopingEventDetail, DevelopingEventListResponse
from app.schemas.portal_api import ClusterTraceResponse


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@pytest.fixture
async def sample_developing_event(seeded_db: None):
    """Create a realistic 2-day DevelopingEvent with 2 clusters and original articles."""
    _ = seeded_db
    ev_id = uuid.uuid4()
    c1_id = uuid.uuid4()
    c2_id = uuid.uuid4()
    a1_id = uuid.uuid4()
    a2_id = uuid.uuid4()
    now = datetime.now(UTC).replace(microsecond=0)
    day1 = now - timedelta(days=1)
    day2 = now

    async with AsyncSessionLocal() as session:
        async with session.begin():
            outlet_id = (
                await session.execute(
                    text(
                        "SELECT id FROM outlets WHERE is_active IS TRUE "
                        "ORDER BY scope ASC, id ASC LIMIT 1"
                    )
                )
            ).scalar_one()

            ev = DevelopingEvent(
                id=ev_id,
                status="developing",
                sensitivity_tier="crisis",
                primary_category="crime",
                alert_category="law_enforcement",
                title_en="Bandarban Security Crisis: Joint Operation",
                title_bn="বান্দরবান নিরাপত্তা সংকট: যৌথ অভিযান",
                situation_summary_en="Armed attack in Ruma triggered joint sweeps [Prothom Alo].",
                situation_summary_bn="রুমায় সশস্ত্র হামলার পর যৌথ অভিযান শুরু হয়েছে [প্রথম আলো]।",
                fact_attributions=[
                    {
                        "claim_en": "Joint forces launched sweeps in Ruma.",
                        "claim_bn": "রুমায় যৌথ বাহিনী অভিযান শুরু করেছে।",
                        "outlet_ids": [outlet_id],
                    }
                ],
                primary_district_id="BD2003",
                affected_district_ids=["BD2003", "BD2084"],
                cluster_count=2,
                distinct_bst_days=2,
                unique_original_sources_count=1,
                coverage_breakdown={
                    "international_count": 0,
                    "national_count": 1,
                    "local_count": 0,
                    "unique_original_count": 1,
                    "syndicated_duplicate_count": 0,
                },
                max_corroboration_index=Decimal("88.00"),
                spotlight_score=Decimal("1100.00"),
                started_at=day1,
                last_development_at=day2,
                entity_anchors=["bandarban", "ruma"],
            )
            session.add(ev)
            await session.flush()

            c1 = NewsCluster(
                id=c1_id,
                developing_event_id=ev_id,
                location_precision="Upazila",
                district_id="BD2003",
                upazila_id="BD20030091",
                geom="SRID=4326;POINT(92.448552 22.007778)",
                category="crime",
                content_type="news",
                is_travel_alert=True,
                event_time=day1,
                event_time_confidence="high",
                published_time=day1,
                headline_en="Attack reported in Ruma",
                headline_bn="রুমায় হামলার ঘটনা",
                summary_en="Attack occurred in Ruma [Prothom Alo].",
                summary_bn="রুমায় হামলা হয়েছে [প্রথম আলো]।",
                corroboration_index=Decimal("84.00"),
                coverage_breakdown={
                    "international_count": 0,
                    "national_count": 1,
                    "local_count": 0,
                    "unique_original_count": 1,
                    "syndicated_duplicate_count": 0,
                },
                fact_attributions=[],
            )
            c2 = NewsCluster(
                id=c2_id,
                developing_event_id=ev_id,
                parent_cluster_id=c1_id,
                location_precision="National",
                category="crime",
                content_type="news",
                is_travel_alert=False,
                event_time=day2,
                event_time_confidence="high",
                published_time=day2,
                headline_en="ISPR briefing in Dhaka",
                headline_bn="ঢাকায় আইএসপিআর ব্রিফিং",
                summary_en="ISPR confirmed ongoing operation [Prothom Alo].",
                summary_bn="আইএসপিআর চলমান অভিযানের কথা জানিয়েছে [প্রথম আলো]।",
                corroboration_index=Decimal("88.00"),
                coverage_breakdown={
                    "international_count": 0,
                    "national_count": 1,
                    "local_count": 0,
                    "unique_original_count": 1,
                    "syndicated_duplicate_count": 0,
                },
                fact_attributions=[],
            )
            session.add_all([c1, c2])
            await session.flush()

            ev.root_cluster_id = c1_id
            ev.latest_cluster_id = c2_id

            session.add_all(
                [
                    NewsArticle(
                        id=a1_id,
                        outlet_id=outlet_id,
                        url=f"https://example.com/dev-ev-1/{a1_id}",
                        title="Day 1 Ruma Report",
                        title_norm="day 1 ruma report",
                        body="Ruma report body",
                        body_norm="ruma report body",
                        language="en",
                        published_time=day1,
                        minhash_sig=b"\x00" * 16,
                        cluster_id=c1_id,
                        is_wire_duplicate=False,
                        pipeline_status="completed",
                    ),
                    NewsArticle(
                        id=a2_id,
                        outlet_id=outlet_id,
                        url=f"https://example.com/dev-ev-2/{a2_id}",
                        title="Day 2 ISPR Report",
                        title_norm="day 2 ispr report",
                        body="ISPR report body",
                        body_norm="ispr report body",
                        language="en",
                        published_time=day2,
                        minhash_sig=b"\x00" * 16,
                        cluster_id=c2_id,
                        is_wire_duplicate=False,
                        pipeline_status="completed",
                    ),
                ]
            )

    cache = getattr(app.state, "developing_events_cache", None)
    if cache is not None:
        cache.clear()

    try:
        yield {
            "event_id": str(ev_id),
            "c1_id": str(c1_id),
            "c2_id": str(c2_id),
            "outlet_id": outlet_id,
        }
    finally:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await session.execute(delete(NewsArticle).where(NewsArticle.id.in_([a1_id, a2_id])))
                await session.execute(delete(NewsCluster).where(NewsCluster.id.in_([c1_id, c2_id])))
                await session.execute(delete(DevelopingEvent).where(DevelopingEvent.id == ev_id))
        cache = getattr(app.state, "developing_events_cache", None)
        if cache is not None:
            cache.clear()


async def test_events_list_and_detail_etag_and_errors(
    client: httpx.AsyncClient,
    sample_developing_event: dict[str, str],
) -> None:
    """Verify /api/v1/news/events list & detail, ETag/304, 400 INVALID_ID, 404 EVENT_NOT_FOUND."""
    ev_id = sample_developing_event["event_id"]

    resp_list = await client.get("/api/v1/news/events")
    assert resp_list.status_code == 200
    assert "max-age=30" in resp_list.headers.get("Cache-Control", "")
    etag = resp_list.headers.get("ETag")
    assert etag is not None

    parsed_list = DevelopingEventListResponse.model_validate(resp_list.json())
    assert parsed_list.spotlight_event is not None
    all_ids = [parsed_list.spotlight_event.id, *(e.id for e in parsed_list.other_active_events)]
    assert ev_id in all_ids

    target_summary = next(
        e for e in [parsed_list.spotlight_event, *parsed_list.other_active_events] if e.id == ev_id
    )
    assert target_summary.sources, (
        "DevelopingEventSummary.sources must be populated from original articles"
    )
    assert all(src.is_wire_duplicate is False for src in target_summary.sources)
    assert len(target_summary.recent_steps) == 2

    resp_304 = await client.get("/api/v1/news/events", headers={"If-None-Match": etag})
    assert resp_304.status_code == 304

    resp_detail = await client.get(f"/api/v1/news/events/{ev_id}")
    assert resp_detail.status_code == 200
    detail_etag = resp_detail.headers.get("ETag")
    assert detail_etag is not None
    parsed_detail = DevelopingEventDetail.model_validate(resp_detail.json())
    assert parsed_detail.id == ev_id
    assert [d.step_no for d in parsed_detail.developments] == [1, 2]
    assert parsed_detail.developments[1].cluster.location_precision == "National"
    assert parsed_detail.developments[1].cluster.coordinates is None

    resp_detail_304 = await client.get(
        f"/api/v1/news/events/{ev_id}", headers={"If-None-Match": detail_etag}
    )
    assert resp_detail_304.status_code == 304

    bad_uuid = await client.get("/api/v1/news/events/not-a-uuid")
    assert bad_uuid.status_code == 400
    assert bad_uuid.json()["error"]["code"] == "INVALID_ID"

    missing = await client.get("/api/v1/news/events/00000000-0000-0000-0000-000000000999")
    assert missing.status_code == 404
    assert missing.json()["error"]["code"] == "EVENT_NOT_FOUND"


async def test_cluster_trace_includes_developing_event_summary(
    client: httpx.AsyncClient,
    sample_developing_event: dict[str, str],
) -> None:
    """ClusterTraceResponse.developing_event is set for member clusters and null otherwise."""
    ev_id = sample_developing_event["event_id"]
    c1_id = sample_developing_event["c1_id"]

    resp_member = await client.get(f"/api/v1/news/clusters/{c1_id}/trace")
    assert resp_member.status_code == 200
    parsed_member = ClusterTraceResponse.model_validate(resp_member.json())
    assert parsed_member.developing_event is not None
    assert parsed_member.developing_event.id == ev_id
    assert parsed_member.developing_event.cluster_count == 2
    assert parsed_member.developing_event.distinct_bst_days == 2

    resp_standalone = await client.get(
        "/api/v1/news/clusters/c1a7e8f0-4b2d-4c9a-9f1e-000000000001/trace"
    )
    assert resp_standalone.status_code == 200
    parsed_standalone = ClusterTraceResponse.model_validate(resp_standalone.json())
    assert parsed_standalone.developing_event is None


async def test_admin_events_auth_fail_closed_and_overrides(
    client: httpx.AsyncClient,
    sample_developing_event: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify fail-closed ADMIN_API_KEY auth (503/401) and POST/PATCH admin overrides."""
    c1_id = sample_developing_event["c1_id"]
    prior_ev_id = sample_developing_event["event_id"]
    created_ev_id: uuid.UUID | None = None
    extra_cluster_id = uuid.uuid4()
    now = datetime.now(UTC).replace(microsecond=0)

    # 1. Blank ADMIN_API_KEY fails closed with 503 even if Bearer header is sent
    monkeypatch.setattr(settings, "ADMIN_API_KEY", "")
    resp_disabled = await client.post(
        "/api/v1/admin/news/events",
        headers={"Authorization": "Bearer "},
        json={"cluster_ids": [c1_id], "sensitivity_tier": "crisis"},
    )
    assert resp_disabled.status_code == 503
    assert resp_disabled.json()["error"]["code"] == "ADMIN_DISABLED"

    # 2. Configured ADMIN_API_KEY rejects missing/wrong bearer with 401
    monkeypatch.setattr(settings, "ADMIN_API_KEY", "super-secret-admin-key")
    resp_unauth = await client.patch(
        f"/api/v1/admin/news/events/{prior_ev_id}",
        headers={"Authorization": "Bearer wrong-key"},
        json={"is_pinned_spotlight": True},
    )
    assert resp_unauth.status_code == 401
    assert resp_unauth.json()["error"]["code"] == "UNAUTHORIZED"

    # Seed an extra standalone cluster for POST creation
    async with AsyncSessionLocal() as session:
        async with session.begin():
            session.add(
                NewsCluster(
                    id=extra_cluster_id,
                    location_precision="National",
                    category="politics",
                    content_type="news",
                    is_travel_alert=False,
                    event_time=now,
                    event_time_confidence="high",
                    published_time=now,
                    headline_en="Manual Event Cluster",
                    headline_bn="ম্যানুয়াল ঘটনা ক্লাস্টার",
                    summary_en="Manual summary.",
                    summary_bn="ম্যানুয়াল সারাংশ।",
                    corroboration_index=Decimal("80.00"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 1,
                        "local_count": 0,
                        "unique_original_count": 1,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                )
            )

    try:
        # Pin prior event first
        pin_prior = await client.patch(
            f"/api/v1/admin/news/events/{prior_ev_id}",
            headers={"Authorization": "Bearer super-secret-admin-key"},
            json={"is_pinned_spotlight": True},
        )
        assert pin_prior.status_code == 200
        assert pin_prior.json()["is_pinned_spotlight"] is True

        # POST creates new pinned event and clears prior pin
        create_resp = await client.post(
            "/api/v1/admin/news/events",
            headers={"Authorization": "Bearer super-secret-admin-key"},
            json={
                "cluster_ids": [str(extra_cluster_id)],
                "sensitivity_tier": "trending",
                "is_pinned_spotlight": True,
                "title_en": "Pinned Manual Title",
            },
        )
        assert create_resp.status_code == 201
        created_data = create_resp.json()
        created_ev_id = uuid.UUID(created_data["id"])
        assert created_data["is_pinned_spotlight"] is True
        assert created_data["title_en"] == "Pinned Manual Title"

        # Verify prior event pin was cleared and cluster lock was applied
        async with AsyncSessionLocal() as session:
            prior_row = (
                await session.execute(
                    text("SELECT is_pinned_spotlight FROM developing_events WHERE id = :id"),
                    {"id": uuid.UUID(prior_ev_id)},
                )
            ).one()
            assert prior_row[0] is False
            created_locks = (
                await session.execute(
                    text(
                        "SELECT is_manual_title, is_manual_summary "
                        "FROM developing_events WHERE id = :id"
                    ),
                    {"id": created_ev_id},
                )
            ).one()
            assert created_locks[0] is True
            assert created_locks[1] is False
            cluster_lock = (
                await session.execute(
                    text("SELECT event_membership_locked FROM news_clusters WHERE id = :id"),
                    {"id": extra_cluster_id},
                )
            ).scalar_one()
            assert cluster_lock is True

        # PATCH with title_en: null clears manual title lock, and force retire emits retired status
        patch_resp = await client.patch(
            f"/api/v1/admin/news/events/{created_ev_id}",
            headers={"Authorization": "Bearer super-secret-admin-key"},
            json={"title_en": None, "is_force_retired": True, "status": "resolved"},
        )
        assert patch_resp.status_code == 200
        assert patch_resp.json()["status"] == "resolved"

        async with AsyncSessionLocal() as session:
            manual_title_after = (
                await session.execute(
                    text(
                        "SELECT is_manual_title, is_force_retired "
                        "FROM developing_events WHERE id = :id"
                    ),
                    {"id": created_ev_id},
                )
            ).one()
            assert manual_title_after[0] is False
            assert manual_title_after[1] is True
    finally:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await session.execute(delete(NewsCluster).where(NewsCluster.id == extra_cluster_id))
                if created_ev_id is not None:
                    await session.execute(
                        delete(DevelopingEvent).where(DevelopingEvent.id == created_ev_id)
                    )
                    await session.execute(
                        text(
                            "DELETE FROM realtime_outbox WHERE payload->>'id' = :eid"
                        ),
                        {"eid": str(created_ev_id)},
                    )
                await session.execute(
                    text("DELETE FROM realtime_outbox WHERE payload->>'id' = :eid"),
                    {"eid": prior_ev_id},
                )


async def test_sse_events_developing_channel_isolation(client: httpx.AsyncClient) -> None:
    """events:developing receives developing_event_upserted/retired while alerts:high does not."""
    _ = client
    port = _free_port()
    config = uvicorn.Config(app, host="127.0.0.1", port=port, lifespan="off", log_level="error")
    server = uvicorn.Server(config)
    serve_task = asyncio.create_task(server.serve())
    inserted_seqs: list[int] = []
    ev_id = str(uuid.uuid4())

    try:
        while not server.started:
            await asyncio.sleep(0.02)

        async with AsyncSessionLocal() as session:
            async with session.begin():
                row1 = await insert_outbox_event(
                    session,
                    event_type="developing_event_upserted",
                    district_id="BD2003",
                    affected_dates=["2026-12-12"],
                    payload={"id": ev_id, "status": "developing"},
                )
                row2 = await insert_outbox_event(
                    session,
                    event_type="developing_event_retired",
                    district_id="BD2003",
                    affected_dates=["2026-12-12"],
                    payload={"id": ev_id, "status": "archived"},
                )
                seq1, seq2 = int(row1.seq), int(row2.seq)
                inserted_seqs.extend([seq1, seq2])

        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{port}",
            timeout=5.0,
            trust_env=False,
        ) as live:
            # Verify events:developing receives both developing_event_* frames
            async with live.stream(
                "GET",
                "/api/v1/events/stream",
                params={"channels": "events:developing"},
                headers={"Last-Event-ID": str(seq1 - 1)},
            ) as resp:
                assert resp.status_code == 200
                frames: list[str] = []
                data_count = 0
                async for line in resp.aiter_lines():
                    frames.append(line)
                    if line.startswith("data:"):
                        data_count += 1
                        if data_count >= 2:
                            break
                joined = "\n".join(frames)
                assert "event: developing_event_upserted" in joined
                assert "event: developing_event_retired" in joined

            # Verify alerts:high does NOT receive developing_event_* frames
            async with live.stream(
                "GET",
                "/api/v1/events/stream",
                params={"channels": "alerts:high"},
                headers={"Last-Event-ID": str(seq1 - 1)},
            ) as resp_alerts:
                assert resp_alerts.status_code == 200
                line_iter = resp_alerts.aiter_lines()
                assert await anext(line_iter) == ": connected"
                assert await anext(line_iter) == ""
                with contextlib.suppress(TimeoutError):
                    extra = await asyncio.wait_for(anext(line_iter), timeout=0.35)
                    assert "developing_event_" not in extra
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


async def test_events_claim_preserves_14th_outlet_and_tier_filter_and_started_bst_date(
    client: httpx.AsyncClient,
    seeded_db: None,
) -> None:
    """Verify 14th outlet in claim stays in sources, ?tier filters SQL, min(event_time) Day 1."""
    _ = seeded_db
    now = datetime(2026, 12, 12, 12, 0, tzinfo=UTC)
    ev_crisis_id = uuid.uuid4()
    ev_trending_id = uuid.uuid4()
    c1_id = uuid.uuid4()
    c2_id = uuid.uuid4()
    c3_id = uuid.uuid4()
    article_ids: list[uuid.UUID] = []

    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                outlet_ids = list(
                    (
                        await session.execute(
                            text(
                                "SELECT id FROM outlets WHERE is_active IS TRUE "
                                "ORDER BY id ASC LIMIT 14"
                            )
                        )
                    )
                    .scalars()
                    .all()
                )
                assert len(outlet_ids) == 14
                fourteenth_outlet_id = outlet_ids[13]

                ev_crisis = DevelopingEvent(
                    id=ev_crisis_id,
                    status="developing",
                    sensitivity_tier="crisis",
                    primary_category="crime",
                    alert_category="law_enforcement",
                    title_en="14-Outlet Crisis Event",
                    title_bn="১৪-মাধ্যম সংকট ঘটনা",
                    situation_summary_en="Initial report from early outlet.",
                    situation_summary_bn="প্রাথমিক প্রতিবেদন।",
                    fact_attributions=[
                        {
                            "claim_en": "14th outlet reported late update.",
                            "claim_bn": "১৪তম মাধ্যম হালনাগাদ জানিয়েছে।",
                            "outlet_ids": [fourteenth_outlet_id],
                        }
                    ],
                    primary_district_id="BD2003",
                    affected_district_ids=["BD2003"],
                    cluster_count=2,
                    distinct_bst_days=2,
                    unique_original_sources_count=14,
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 14,
                        "local_count": 0,
                        "unique_original_count": 14,
                        "syndicated_duplicate_count": 0,
                    },
                    max_corroboration_index=Decimal("92.00"),
                    spotlight_score=Decimal("99000.00"),
                    # Intentionally set started_at to Day 2 while c1 is on Day 1
                    started_at=now,
                    last_development_at=now,
                )
                ev_trending = DevelopingEvent(
                    id=ev_trending_id,
                    status="developing",
                    sensitivity_tier="trending",
                    primary_category="economy",
                    title_en="Top Trending Economic Event",
                    title_bn="শীর্ষ ট্রেন্ডিং অর্থনৈতিক ঘটনা",
                    situation_summary_en="Economy summary.",
                    situation_summary_bn="অর্থনৈতিক সারাংশ।",
                    fact_attributions=[],
                    affected_district_ids=[],
                    cluster_count=1,
                    distinct_bst_days=2,
                    unique_original_sources_count=8,
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 8,
                        "local_count": 0,
                        "unique_original_count": 8,
                        "syndicated_duplicate_count": 0,
                    },
                    max_corroboration_index=Decimal("80.00"),
                    spotlight_score=Decimal("98000.00"),
                    started_at=now - timedelta(days=1),
                    last_development_at=now,
                )
                session.add_all([ev_crisis, ev_trending])
                await session.flush()

                c1 = NewsCluster(
                    id=c1_id,
                    developing_event_id=ev_crisis_id,
                    district_id="BD2003",
                    location_precision="District-wide",
                    geom="SRID=4326;POINT(92.2194 22.1953)",
                    category="crime",
                    content_type="news",
                    is_travel_alert=True,
                    event_time=now - timedelta(days=1),
                    event_time_confidence="high",
                    published_time=now - timedelta(days=1),
                    headline_en="Day 1 Crisis Cluster",
                    headline_bn="প্রথম দিন সংকট",
                    summary_en="Day 1 summary.",
                    summary_bn="প্রথম দিনের সারাংশ।",
                    corroboration_index=Decimal("88.00"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 13,
                        "local_count": 0,
                        "unique_original_count": 13,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                )
                c2 = NewsCluster(
                    id=c2_id,
                    developing_event_id=ev_crisis_id,
                    parent_cluster_id=c1_id,
                    district_id="BD2003",
                    location_precision="District-wide",
                    geom="SRID=4326;POINT(92.2194 22.1953)",
                    category="crime",
                    content_type="news",
                    is_travel_alert=True,
                    event_time=now,
                    event_time_confidence="high",
                    published_time=now,
                    headline_en="Day 2 Crisis Cluster",
                    headline_bn="দ্বিতীয় দিন সংকট",
                    summary_en="Day 2 summary.",
                    summary_bn="দ্বিতীয় দিনের সারাংশ।",
                    corroboration_index=Decimal("92.00"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 1,
                        "local_count": 0,
                        "unique_original_count": 1,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                )
                c3 = NewsCluster(
                    id=c3_id,
                    developing_event_id=ev_trending_id,
                    location_precision="National",
                    category="economy",
                    content_type="news",
                    is_travel_alert=False,
                    event_time=now,
                    event_time_confidence="high",
                    published_time=now,
                    headline_en="Trending Cluster",
                    headline_bn="ট্রেন্ডিং ক্লাস্টার",
                    summary_en="Trending summary.",
                    summary_bn="ট্রেন্ডিং সারাংশ।",
                    corroboration_index=Decimal("80.00"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 8,
                        "local_count": 0,
                        "unique_original_count": 8,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                )
                session.add_all([c1, c2, c3])
                await session.flush()

                for idx, oid in enumerate(outlet_ids):
                    aid = uuid.uuid4()
                    article_ids.append(aid)
                    session.add(
                        NewsArticle(
                            id=aid,
                            outlet_id=oid,
                            url=f"https://example.com/14th-outlet/{aid}",
                            title=f"Article {idx + 1}",
                            title_norm=f"article {idx + 1}",
                            body=f"Body {idx + 1}",
                            body_norm=f"body {idx + 1}",
                            language="en",
                            published_time=(now - timedelta(days=1)) + timedelta(minutes=idx),
                            minhash_sig=b"\x00" * 16,
                            cluster_id=c1_id if idx < 13 else c2_id,
                            is_wire_duplicate=False,
                            pipeline_status="completed",
                        )
                    )

        cache = getattr(app.state, "developing_events_cache", None)
        if cache is not None:
            cache.clear()

        # 1. Detail verifies 14th outlet preserved in event.sources & Day 1 / Day 2 not clamped
        detail_resp = await client.get(f"/api/v1/news/events/{ev_crisis_id}")
        assert detail_resp.status_code == 200
        detail = DevelopingEventDetail.model_validate(detail_resp.json())
        assert fourteenth_outlet_id in {s.outlet_id for s in detail.sources}
        assert len(detail.sources) == 12
        assert [d.day_number for d in detail.developments] == [1, 2]

        # 2. ?tier=trending with limit=1 filters server-side before LIMIT
        trending_resp = await client.get("/api/v1/news/events?tier=trending&limit=1")
        assert trending_resp.status_code == 200
        trending_list = DevelopingEventListResponse.model_validate(trending_resp.json())
        assert trending_list.spotlight_event is not None
        assert trending_list.spotlight_event.id == str(ev_trending_id)
        assert trending_list.spotlight_event.sensitivity_tier == "trending"
        assert trending_list.other_active_events == []

        # 3. ?tier=crisis with limit=1 returns crisis spotlight
        crisis_resp = await client.get("/api/v1/news/events?tier=crisis&limit=1")
        assert crisis_resp.status_code == 200
        crisis_list = DevelopingEventListResponse.model_validate(crisis_resp.json())
        assert crisis_list.spotlight_event is not None
        assert crisis_list.spotlight_event.id == str(ev_crisis_id)
        assert crisis_list.spotlight_event.sensitivity_tier == "crisis"
        assert [s.day_number for s in crisis_list.spotlight_event.recent_steps] == [1, 2]
    finally:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                if article_ids:
                    await session.execute(
                        delete(NewsArticle).where(NewsArticle.id.in_(article_ids))
                    )
                await session.execute(
                    delete(NewsCluster).where(NewsCluster.id.in_([c1_id, c2_id, c3_id]))
                )
                await session.execute(
                    delete(DevelopingEvent).where(
                        DevelopingEvent.id.in_([ev_crisis_id, ev_trending_id])
                    )
                )
        cache = getattr(app.state, "developing_events_cache", None)
        if cache is not None:
            cache.clear()


async def test_cluster_trace_returns_multihop_thread_and_event_siblings(
    client: httpx.AsyncClient,
    seeded_db: None,
) -> None:
    """Trace endpoint returns multi-hop thread + event siblings, and [] for standalone."""
    _ = seeded_db
    now = datetime.now(UTC).replace(microsecond=0)
    ev_id = uuid.uuid4()
    c_a_id = uuid.uuid4()
    c_b_id = uuid.uuid4()
    c_c_id = uuid.uuid4()
    c_sib_id = uuid.uuid4()
    c_standalone_id = uuid.uuid4()
    cids = [c_a_id, c_b_id, c_c_id, c_sib_id, c_standalone_id]

    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                session.add(
                    DevelopingEvent(
                        id=ev_id,
                        status="developing",
                        sensitivity_tier="crisis",
                        primary_category="crime",
                        title_en="Thread Trace Event",
                        title_bn="থ্রেড ট্রেস ঘটনা",
                        situation_summary_en="Summary [Prothom Alo].",
                        situation_summary_bn="সারাংশ [প্রথম আলো]।",
                        fact_attributions=[],
                        affected_district_ids=[],
                        cluster_count=4,
                        distinct_bst_days=2,
                        unique_original_sources_count=4,
                        coverage_breakdown={
                            "international_count": 0,
                            "national_count": 4,
                            "local_count": 0,
                            "unique_original_count": 4,
                            "syndicated_duplicate_count": 0,
                        },
                        max_corroboration_index=Decimal("75.00"),
                        spotlight_score=Decimal("1050.00"),
                        started_at=now - timedelta(hours=6),
                        last_development_at=now,
                        entity_anchors=[],
                    )
                )
                await session.flush()

                def _mk(
                    cid: uuid.UUID,
                    event_time: datetime,
                    headline: str,
                    *,
                    parent_id: uuid.UUID | None = None,
                    developing_event_id: uuid.UUID | None = None,
                ) -> NewsCluster:
                    return NewsCluster(
                        id=cid,
                        parent_cluster_id=parent_id,
                        developing_event_id=developing_event_id,
                        location_precision="National",
                        category="crime",
                        content_type="news",
                        is_travel_alert=False,
                        event_time=event_time,
                        event_time_confidence="high",
                        published_time=event_time,
                        headline_en=headline,
                        headline_bn=headline,
                        summary_en=headline,
                        summary_bn=headline,
                        corroboration_index=Decimal("70.00"),
                        coverage_breakdown={
                            "international_count": 0,
                            "national_count": 1,
                            "local_count": 0,
                            "unique_original_count": 1,
                            "syndicated_duplicate_count": 0,
                        },
                        fact_attributions=[],
                    )

                session.add_all(
                    [
                        _mk(c_a_id, now - timedelta(hours=6), "Step A", developing_event_id=ev_id),
                        _mk(
                            c_b_id,
                            now - timedelta(hours=4),
                            "Step B",
                            parent_id=c_a_id,
                            developing_event_id=ev_id,
                        ),
                        _mk(
                            c_c_id,
                            now - timedelta(hours=2),
                            "Step C",
                            parent_id=c_b_id,
                            developing_event_id=ev_id,
                        ),
                        _mk(c_sib_id, now, "Step A2 Sibling", developing_event_id=ev_id),
                        _mk(c_standalone_id, now - timedelta(hours=1), "Standalone"),
                    ]
                )

        trace_cache = getattr(app.state, "cluster_trace_cache", None)
        if trace_cache is not None:
            trace_cache.clear()

        expected_thread = [str(c_a_id), str(c_b_id), str(c_c_id), str(c_sib_id)]

        resp_c = await client.get(f"/api/v1/news/clusters/{c_c_id}/trace")
        assert resp_c.status_code == 200
        parsed_c = ClusterTraceResponse.model_validate(resp_c.json())
        assert [item.id for item in parsed_c.thread_clusters] == expected_thread

        resp_a = await client.get(f"/api/v1/news/clusters/{c_a_id}/trace")
        assert resp_a.status_code == 200
        parsed_a = ClusterTraceResponse.model_validate(resp_a.json())
        assert [item.id for item in parsed_a.thread_clusters] == expected_thread

        resp_s = await client.get(f"/api/v1/news/clusters/{c_standalone_id}/trace")
        assert resp_s.status_code == 200
        parsed_s = ClusterTraceResponse.model_validate(resp_s.json())
        assert parsed_s.thread_clusters == []
    finally:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await session.execute(delete(NewsCluster).where(NewsCluster.id.in_(cids)))
                await session.execute(delete(DevelopingEvent).where(DevelopingEvent.id == ev_id))
        trace_cache = getattr(app.state, "cluster_trace_cache", None)
        if trace_cache is not None:
            trace_cache.clear()
