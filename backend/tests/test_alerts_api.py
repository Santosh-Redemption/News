"""Tests for Alerts overlay API endpoints, /api/v1/alerts routes, and SSE channel isolation."""

from __future__ import annotations

import asyncio
import contextlib
import json
import socket
import subprocess
import sys
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
import uvicorn
from sqlalchemy import delete, text

from app.db.models import Alert, AlertSource
from app.db.repositories import insert_outbox_event, upsert_alert
from app.db.session import AsyncSessionLocal
from app.main import app
from app.schemas.alerts_api import (
    AlertDetail,
    AlertExpiredPayload,
    AlertListResponse,
    AlertOverlayFeatureCollection,
    AlertUpsertedPayload,
)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


async def _next_sse_event(line_iter: AsyncIterator[str]) -> tuple[int, str, dict]:
    """Read one SSE event frame (id, event, parsed JSON data) from an aiter_lines iterator."""
    event_id: int | None = None
    event_type: str | None = None
    data_str: str | None = None
    async for line in line_iter:
        if line == "":
            if event_id is not None and event_type is not None and data_str is not None:
                return event_id, event_type, json.loads(data_str)
            continue
        if line.startswith(":"):
            continue
        if line.startswith("id:"):
            event_id = int(line[3:].strip())
        elif line.startswith("event:"):
            event_type = line[6:].strip()
        elif line.startswith("data:"):
            data_str = line[5:].strip()
    raise AssertionError("SSE stream closed before yielding a complete event frame")


@pytest.fixture
async def seeded_alerts(client: httpx.AsyncClient) -> AsyncIterator[dict[str, str]]:
    """Seed temporary high-priority, low-priority, and National alerts and clean up after."""
    _ = client
    suffix = uuid4().hex[:8]
    src_id = f"test-alerts-api-{suffix}"
    now = datetime.now(UTC).replace(microsecond=0)

    async with AsyncSessionLocal() as session:
        async with session.begin():
            src = AlertSource(
                id=src_id,
                name_en="Test BMD Alerts API",
                name_bn="টেস্ট বিএমডি সতর্কতা",
                agency_en="BMD",
                agency_bn="বিএমডি",
                domain="bmd.gov.bd",
                source_url="https://cap.bmd.gov.bd/",
                adapter_type="cap_xml",
                alert_category="weather_cyclone",
                priority_tier=1,
                default_severity="severe",
                language="en",
                is_active=True,
            )
            session.add(src)
            await session.flush()

            high_alert, _ = await upsert_alert(
                session,
                {
                    "source_id": src_id,
                    "external_id": f"high-{suffix}",
                    "alert_category": "weather_cyclone",
                    "severity": "extreme",
                    "urgency": "immediate",
                    "certainty": "observed",
                    "is_high_priority": True,
                    "headline_en": "Cyclone Danger Signal 7",
                    "headline_bn": "ঘূর্ণিঝড় বিপৎসংকেত ৭",
                    "summary_en": "Severe storm approaching Chattogram and Cox's Bazar.",
                    "summary_bn": "চট্টগ্রাম ও কক্সবাজার উপকূলে প্রবল ঝড় এগিয়ে আসছে।",
                    "instruction_en": "Evacuate low-lying coastal areas.",
                    "instruction_bn": "নিচু উপকূলীয় এলাকা থেকে সরে যান।",
                    "source_url": "https://cap.bmd.gov.bd/alert-1",
                    "affected_district_ids": ["BD2015", "BD2022"],
                    "primary_district_id": "BD2015",
                    "location_precision": "District-wide",
                    "geom": "SRID=4326;POINT(91.7832 22.3569)",
                    "issued_at": now - timedelta(minutes=30),
                    "expires_at": now + timedelta(hours=6),
                    "is_active": True,
                    "raw_payload": {"test": True},
                },
            )

            low_alert, _ = await upsert_alert(
                session,
                {
                    "source_id": src_id,
                    "external_id": f"low-{suffix}",
                    "alert_category": "agriculture",
                    "severity": "minor",
                    "urgency": "future",
                    "certainty": "likely",
                    "is_high_priority": False,
                    "headline_en": "Light Rainfall Advisory for Sylhet",
                    "headline_bn": "সিলেটের জন্য হালকা বৃষ্টির পূর্বাভাস",
                    "summary_en": "Moderate rainfall expected over Sylhet.",
                    "summary_bn": "সিলেটে মাঝারি বৃষ্টির সম্ভাবনা রয়েছে।",
                    "instruction_en": None,
                    "instruction_bn": None,
                    "source_url": "https://bamis.gov.bd/alert-2",
                    "affected_district_ids": ["BD6091"],
                    "primary_district_id": "BD6091",
                    "location_precision": "District-wide",
                    "geom": "SRID=4326;POINT(91.8687 24.8949)",
                    "issued_at": now - timedelta(minutes=20),
                    "expires_at": now + timedelta(hours=12),
                    "is_active": True,
                    "raw_payload": {"test": True},
                },
            )

            national_alert, _ = await upsert_alert(
                session,
                {
                    "source_id": src_id,
                    "external_id": f"national-{suffix}",
                    "alert_category": "cyber",
                    "severity": "severe",
                    "urgency": "immediate",
                    "certainty": "observed",
                    "is_high_priority": True,
                    "headline_en": "National Critical Ransomware Advisory",
                    "headline_bn": "জাতীয় সাইবার নিরাপত্তা সতর্কতা",
                    "summary_en": "Nationwide phishing campaign targeting institutions.",
                    "summary_bn": "সারা দেশে ফিশিং আক্রমণ নিয়ে সতর্কতা।",
                    "instruction_en": "Patch affected gateways immediately.",
                    "instruction_bn": "দ্রুত সিস্টেম আপডেট করুন।",
                    "source_url": "https://cirt.gov.bd/alert-3",
                    "affected_district_ids": [],
                    "primary_district_id": None,
                    "location_precision": "National",
                    "geom": None,
                    "issued_at": now - timedelta(minutes=10),
                    "expires_at": None,
                    "is_active": True,
                    "raw_payload": {"test": True},
                },
            )

            ids = {
                "source_id": src_id,
                "high_id": str(high_alert.id),
                "low_id": str(low_alert.id),
                "national_id": str(national_alert.id),
            }

    alerts_cache = getattr(app.state, "alerts_overlay_cache", None)
    if alerts_cache is not None:
        alerts_cache.clear()

    try:
        yield ids
    finally:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await session.execute(
                    text("DELETE FROM alerts WHERE source_id = :sid"),
                    {"sid": src_id},
                )
                await session.execute(
                    text("DELETE FROM alert_sources WHERE id = :sid"),
                    {"sid": src_id},
                )
        alerts_cache = getattr(app.state, "alerts_overlay_cache", None)
        if alerts_cache is not None:
            alerts_cache.clear()


def test_app_main_and_alerts_routers_have_zero_ml_imports() -> None:
    """app.main, alerts_api, alerts, pins, and stream must remain free of ML/ONNX imports."""
    backend_dir = Path(__file__).resolve().parents[1]
    script = (
        "import sys; "
        "import app.main, app.api.alerts, app.api.pins, app.api.stream, app.schemas.alerts_api; "
        "bad = [m for m in ('torch', 'transformers', 'sentence_transformers', "
        "'gliner', 'onnxruntime', 'onnx') if m in sys.modules]; "
        "assert not bad, f'Forbidden modules loaded: {bad}'"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script],
        cwd=backend_dir,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"ML/ONNX import check failed: {proc.stderr}"


async def test_pins_overlay_alerts_filters_etag_and_caching(
    client: httpx.AsyncClient,
    seeded_alerts: dict[str, str],
) -> None:
    """GET /api/v1/pins?overlay=alerts supports priority, district, category, and ETag/304."""
    high_id = seeded_alerts["high_id"]
    low_id = seeded_alerts["low_id"]
    national_id = seeded_alerts["national_id"]

    # 1. Default high_priority_only=true excludes low-priority and National (geom=None) alerts
    resp = await client.get(
        "/api/v1/pins",
        params={"overlay": "alerts", "mode": "day_slice"},
        headers={"Origin": "http://localhost:3000"},
    )
    assert resp.status_code == 200
    payload = AlertOverlayFeatureCollection.model_validate(resp.json())
    assert payload.type == "FeatureCollection"
    assert payload.metadata.overlay == "alerts"
    assert payload.metadata.timezone == "Asia/Dhaka"
    assert payload.metadata.high_priority_only is True

    feature_ids = {f.id for f in payload.features}
    assert high_id in feature_ids
    assert low_id not in feature_ids
    assert national_id not in feature_ids
    for feat in payload.features:
        assert feat.properties.pin_type == "alert"
        assert feat.properties.issued_at.endswith("+06:00")
        assert len(feat.geometry.coordinates) == 2

    # Cache hit & ETag -> 304 Not Modified
    etag = resp.headers.get("ETag")
    assert etag is not None
    assert "ETag" in resp.headers.get("Access-Control-Expose-Headers", "")
    assert (True, None, None, None) in app.state.alerts_overlay_cache

    resp_304 = await client.get(
        "/api/v1/pins",
        params={"overlay": "alerts", "mode": "day_slice"},
        headers={"If-None-Match": etag},
    )
    assert resp_304.status_code == 304
    assert resp_304.headers.get("ETag") == etag

    # 2. high_priority_only=false includes low-priority localized alert (excludes National)
    resp_all = await client.get(
        "/api/v1/pins",
        params={"overlay": "alerts", "mode": "day_slice", "high_priority_only": "false"},
    )
    assert resp_all.status_code == 200
    all_payload = AlertOverlayFeatureCollection.model_validate(resp_all.json())
    all_ids = {f.id for f in all_payload.features}
    assert {high_id, low_id}.issubset(all_ids)
    assert national_id not in all_ids

    # 3. district_id matches both primary_district_id (BD2015) and affected_district_ids (BD2022)
    for target_district in ("BD2015", "BD2022"):
        resp_dist = await client.get(
            "/api/v1/pins",
            params={"overlay": "alerts", "district_id": target_district},
        )
        assert resp_dist.status_code == 200
        dist_ids = {f["id"] for f in resp_dist.json()["features"]}
        assert high_id in dist_ids
        assert low_id not in dist_ids

    # 4. category + severity filters & invalid parameter errors
    resp_cat = await client.get(
        "/api/v1/pins",
        params={
            "overlay": "alerts",
            "high_priority_only": "false",
            "category": "agriculture",
            "severity": "minor",
        },
    )
    assert resp_cat.status_code == 200
    cat_ids = {f["id"] for f in resp_cat.json()["features"]}
    assert low_id in cat_ids
    assert high_id not in cat_ids

    bad_overlay = await client.get("/api/v1/pins", params={"overlay": "unknown"})
    assert bad_overlay.status_code == 400
    assert bad_overlay.json()["error"]["code"] == "INVALID_PARAMETER"

    bad_sev = await client.get(
        "/api/v1/pins",
        params={"overlay": "alerts", "severity": "catastrophic"},
    )
    assert bad_sev.status_code == 400
    assert bad_sev.json()["error"]["code"] == "INVALID_PARAMETER"

    bad_mode = await client.get(
        "/api/v1/pins",
        params={"overlay": "alerts", "mode": "live"},
    )
    assert bad_mode.status_code == 400
    assert bad_mode.json()["error"]["code"] == "INVALID_PARAMETER"


async def test_alerts_list_and_detail_endpoints_and_errors(
    client: httpx.AsyncClient,
    seeded_alerts: dict[str, str],
) -> None:
    """GET /api/v1/alerts and /api/v1/alerts/{id} return BST responses, ETag/304, and 400/404."""
    high_id = seeded_alerts["high_id"]
    low_id = seeded_alerts["low_id"]
    national_id = seeded_alerts["national_id"]

    # Default GET /api/v1/alerts has high_priority_only=false and includes National alerts
    resp_list = await client.get(
        "/api/v1/alerts", headers={"Origin": "http://localhost:3000"}
    )
    assert resp_list.status_code == 200
    list_etag = resp_list.headers.get("ETag")
    assert list_etag is not None
    assert "ETag" in resp_list.headers.get("Access-Control-Expose-Headers", "")
    resp_list_304 = await client.get(
        "/api/v1/alerts",
        headers={"Origin": "http://localhost:3000", "If-None-Match": list_etag},
    )
    assert resp_list_304.status_code == 304
    assert resp_list_304.headers.get("ETag") == list_etag
    parsed_list = AlertListResponse.model_validate(resp_list.json())
    assert parsed_list.timezone == "Asia/Dhaka"

    # Fetch with limit=200 so low_priority alert is not truncated behind >50 live high-priority alerts
    resp_all = await client.get("/api/v1/alerts", params={"limit": 200})
    assert resp_all.status_code == 200
    parsed_all = AlertListResponse.model_validate(resp_all.json())

    by_id = {item.id: item for item in parsed_all.items}
    assert {high_id, low_id, national_id}.issubset(by_id.keys())
    assert by_id[national_id].location_precision == "National"
    assert by_id[national_id].coordinates is None
    assert by_id[high_id].coordinates is not None
    assert by_id[high_id].issued_at.endswith("+06:00")
    assert by_id[high_id].expires_at is not None and by_id[high_id].expires_at.endswith("+06:00")
    assert by_id[high_id].updated_at.endswith("+06:00")

    # high_priority_only=true excludes low_id
    resp_high = await client.get(
        "/api/v1/alerts", params={"high_priority_only": "true", "limit": 200}
    )
    assert resp_high.status_code == 200
    high_ids = {item["id"] for item in resp_high.json()["items"]}
    assert {high_id, national_id}.issubset(high_ids)
    assert low_id not in high_ids

    # district_id + category + severity + limit filters on /api/v1/alerts
    resp_filtered = await client.get(
        "/api/v1/alerts",
        params={
            "district_id": "BD2022",
            "category": "weather_cyclone",
            "severity": "extreme",
            "limit": 1,
        },
    )
    assert resp_filtered.status_code == 200
    filtered_items = resp_filtered.json()["items"]
    assert len(filtered_items) == 1
    assert filtered_items[0]["id"] == high_id

    bad_cat = await client.get("/api/v1/alerts", params={"category": "bogus_cat"})
    assert bad_cat.status_code == 400
    assert bad_cat.json()["error"]["code"] == "INVALID_PARAMETER"

    # GET /api/v1/alerts/{id} + ETag/304
    resp_detail = await client.get(f"/api/v1/alerts/{high_id}")
    assert resp_detail.status_code == 200
    detail = AlertDetail.model_validate(resp_detail.json())
    assert detail.id == high_id
    assert detail.pin_type == "alert"
    assert detail.agency_en == "BMD"
    assert detail.issued_at.endswith("+06:00")
    detail_etag = resp_detail.headers.get("ETag")
    assert detail_etag is not None

    resp_detail_304 = await client.get(
        f"/api/v1/alerts/{high_id}",
        headers={"If-None-Match": detail_etag},
    )
    assert resp_detail_304.status_code == 304

    # 400 INVALID_ID and 404 ALERT_NOT_FOUND
    bad_id = await client.get("/api/v1/alerts/not-a-uuid")
    assert bad_id.status_code == 400
    assert bad_id.json()["error"]["code"] == "INVALID_ID"

    missing = await client.get("/api/v1/alerts/00000000-0000-0000-0000-000000000999")
    assert missing.status_code == 404
    assert missing.json()["error"]["code"] == "ALERT_NOT_FOUND"


async def test_disabled_alert_source_excluded_from_api_and_pins(
    client: httpx.AsyncClient,
) -> None:
    """Alerts belonging to AlertSource(is_active=False) must not appear in overlay or list API."""
    src_id = f"disabled-src-{uuid4().hex[:8]}"
    alert_id = uuid4()
    now_utc = datetime.now(UTC)
    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                session.add(
                    AlertSource(
                        id=src_id,
                        name_en="Disabled Agency",
                        name_bn="নিষ্ক্রিয় সংস্থা",
                        agency_en="Disabled",
                        agency_bn="নিষ্ক্রিয়",
                        domain="disabled.gov.bd",
                        source_url="https://disabled.gov.bd/",
                        adapter_type="html_bulletin",
                        alert_category="cyber",
                        priority_tier=1,
                        default_severity="severe",
                        language="en",
                        is_active=False,
                    )
                )
                await session.flush()
                session.add(
                    Alert(
                        id=alert_id,
                        source_id=src_id,
                        external_id="disabled-alert-1",
                        alert_category="cyber",
                        severity="severe",
                        urgency="immediate",
                        certainty="observed",
                        is_high_priority=True,
                        headline_en="Should be hidden",
                        headline_bn="লুকানো থাকা উচিত",
                        summary_en="Hidden summary",
                        summary_bn="লুকানো সারাংশ",
                        source_url="https://disabled.gov.bd/1",
                        affected_district_ids=["BD3026"],
                        primary_district_id="BD3026",
                        location_precision="District-wide",
                        geom="SRID=4326;POINT(90.4125 23.8103)",
                        issued_at=now_utc,
                        is_active=True,
                    )
                )

        resp_list = await client.get("/api/v1/alerts")
        assert resp_list.status_code == 200
        assert str(alert_id) not in {item["id"] for item in resp_list.json()["items"]}

        resp_pins = await client.get(
            "/api/v1/pins",
            params={"overlay": "alerts", "high_priority_only": "false"},
        )
        assert resp_pins.status_code == 200
        assert str(alert_id) not in {f["id"] for f in resp_pins.json()["features"]}
    finally:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await session.execute(delete(Alert).where(Alert.id == alert_id))
                await session.execute(delete(AlertSource).where(AlertSource.id == src_id))


async def test_sse_alert_channel_isolation_and_cache_eviction(
    client: httpx.AsyncClient,
    seeded_alerts: dict[str, str],
) -> None:
    """Verify SSE channel isolation for news:breaking, district:*, alerts:high, alerts:all."""
    high_id = seeded_alerts["high_id"]
    low_id = seeded_alerts["low_id"]

    # Warm both caches to confirm alert outbox events evict alerts_overlay_cache only
    warm_news = await client.get(
        "/api/v1/pins",
        params={"overlay": "news", "date": "2026-11-26", "mode": "day_slice"},
    )
    assert warm_news.status_code == 200
    assert ("2026-11-26", None, False) in app.state.day_slice_cache

    warm_alerts = await client.get(
        "/api/v1/pins",
        params={"overlay": "alerts", "mode": "day_slice"},
    )
    assert warm_alerts.status_code == 200
    assert (True, None, None, None) in app.state.alerts_overlay_cache

    bad_chan = await client.get("/api/v1/events/stream", params={"channels": "alerts:invalid"})
    assert bad_chan.status_code == 400
    assert bad_chan.json()["error"]["code"] == "INVALID_PARAMETER"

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
            async with (
                live.stream(
                    "GET", "/api/v1/events/stream", params={"channels": "news:breaking"}
                ) as news_resp,
                live.stream(
                    "GET", "/api/v1/events/stream", params={"channels": "district:BD2015"}
                ) as dist_resp,
                live.stream(
                    "GET", "/api/v1/events/stream", params={"channels": "alerts:high"}
                ) as high_resp,
                live.stream(
                    "GET", "/api/v1/events/stream", params={"channels": "alerts:all"}
                ) as all_resp,
            ):
                news_iter = news_resp.aiter_lines()
                dist_iter = dist_resp.aiter_lines()
                high_iter = high_resp.aiter_lines()
                all_iter = all_resp.aiter_lines()

                for it in (news_iter, dist_iter, high_iter, all_iter):
                    assert await anext(it) == ": connected"
                    assert await anext(it) == ""

                # Emit low-priority alert, high-priority alert, expired alert, then news sentinel
                async with AsyncSessionLocal() as session:
                    async with session.begin():
                        r_low = await insert_outbox_event(
                            session,
                            event_type="alert_upserted",
                            district_id="BD6091",
                            affected_dates=["2026-12-08"],
                            payload={
                                "id": low_id,
                                "source_id": seeded_alerts["source_id"],
                                "alert_category": "agriculture",
                                "severity": "minor",
                                "is_high_priority": False,
                                "district_id": "BD6091",
                            },
                        )
                        r_high = await insert_outbox_event(
                            session,
                            event_type="alert_upserted",
                            district_id="BD2015",
                            affected_dates=["2026-12-08"],
                            payload={
                                "id": high_id,
                                "source_id": seeded_alerts["source_id"],
                                "alert_category": "weather_cyclone",
                                "severity": "extreme",
                                "is_high_priority": True,
                                "district_id": "BD2015",
                            },
                        )
                        r_exp = await insert_outbox_event(
                            session,
                            event_type="alert_expired",
                            district_id="BD2015",
                            affected_dates=["2026-12-08"],
                            payload={
                                "id": high_id,
                                "source_id": seeded_alerts["source_id"],
                                "alert_category": "weather_cyclone",
                                "severity": "extreme",
                                "is_high_priority": True,
                                "district_id": "BD2015",
                            },
                        )
                        seq_low = int(r_low.seq)
                        seq_high = int(r_high.seq)
                        seq_exp = int(r_exp.seq)
                        inserted_seqs.extend([seq_low, seq_high, seq_exp])

                # Wait for _outbox_listener_loop to evict alerts_overlay_cache
                for _ in range(30):
                    if (True, None, None, None) not in app.state.alerts_overlay_cache:
                        break
                    await asyncio.sleep(0.05)
                assert (True, None, None, None) not in app.state.alerts_overlay_cache
                # Alert events must NOT evict day_slice_cache
                assert ("2026-11-26", None, False) in app.state.day_slice_cache

                # Now emit a news sentinel on BD2015
                async with AsyncSessionLocal() as session:
                    async with session.begin():
                        r_news = await insert_outbox_event(
                            session,
                            event_type="cluster_removed",
                            district_id="BD2015",
                            affected_dates=["2026-11-26"],
                            payload={
                                "id": "c1a7e8f0-4b2d-4c9a-9f1e-000000000001",
                                "merged_into_id": None,
                                "date": "2026-11-26",
                            },
                        )
                        seq_news = int(r_news.seq)
                        inserted_seqs.append(seq_news)

                # news:breaking & district:BD2015 must ONLY see seq_news (skipping alerts)
                n_id, n_type, _ = await _next_sse_event(news_iter)
                assert (n_id, n_type) == (seq_news, "cluster_removed")

                d_id, d_type, _ = await _next_sse_event(dist_iter)
                assert (d_id, d_type) == (seq_news, "cluster_removed")

                # alerts:high must ONLY see seq_high and seq_exp (skipping seq_low and seq_news)
                h1_id, h1_type, h1_data = await _next_sse_event(high_iter)
                h2_id, h2_type, _ = await _next_sse_event(high_iter)
                assert [(h1_id, h1_type), (h2_id, h2_type)] == [
                    (seq_high, "alert_upserted"),
                    (seq_exp, "alert_expired"),
                ]
                assert h1_data["is_high_priority"] is True

                # alerts:all must see seq_low, seq_high, seq_exp (and never seq_news)
                a1_id, a1_type, _ = await _next_sse_event(all_iter)
                a2_id, a2_type, _ = await _next_sse_event(all_iter)
                a3_id, a3_type, _ = await _next_sse_event(all_iter)
                assert [(a1_id, a1_type), (a2_id, a2_type), (a3_id, a3_type)] == [
                    (seq_low, "alert_upserted"),
                    (seq_high, "alert_upserted"),
                    (seq_exp, "alert_expired"),
                ]

            # Also verify Last-Event-ID replay enforces the exact same channel isolation
            replay_base = seq_low - 1
            async with live.stream(
                "GET",
                "/api/v1/events/stream",
                params={"channels": "news:breaking"},
                headers={"Last-Event-ID": str(replay_base)},
            ) as replay_news:
                r_iter = replay_news.aiter_lines()
                assert await anext(r_iter) == ": connected"
                assert await anext(r_iter) == ""
                rn_id, rn_type, _ = await _next_sse_event(r_iter)
                assert (rn_id, rn_type) == (seq_news, "cluster_removed")

            async with live.stream(
                "GET",
                "/api/v1/events/stream",
                params={"channels": "alerts:high"},
                headers={"Last-Event-ID": str(replay_base)},
            ) as replay_high:
                rh_iter = replay_high.aiter_lines()
                assert await anext(rh_iter) == ": connected"
                assert await anext(rh_iter) == ""
                rh1_id, rh1_type, _ = await _next_sse_event(rh_iter)
                rh2_id, rh2_type, _ = await _next_sse_event(rh_iter)
                assert [(rh1_id, rh1_type), (rh2_id, rh2_type)] == [
                    (seq_high, "alert_upserted"),
                    (seq_exp, "alert_expired"),
                ]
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
        day_cache = getattr(app.state, "day_slice_cache", None)
        if day_cache is not None:
            day_cache.clear()
        alerts_cache = getattr(app.state, "alerts_overlay_cache", None)
        if alerts_cache is not None:
            alerts_cache.clear()


async def test_alert_outbox_payloads_match_contract_v22_schemas(
    seeded_alerts: dict[str, str],
) -> None:
    """poller outbox payload builders produce valid Contract v2.2 SSE payloads."""
    from app.pipeline.alerts.poller import (
        _build_expired_outbox_payload,
        _build_upserted_outbox_payload,
    )

    high_id = seeded_alerts["high_id"]
    national_id = seeded_alerts["national_id"]
    async with AsyncSessionLocal() as session:
        high_alert = await session.get(Alert, high_id)
        nat_alert = await session.get(Alert, national_id)
        assert high_alert is not None
        assert nat_alert is not None

        loc_upserted = AlertUpsertedPayload.model_validate(
            _build_upserted_outbox_payload(high_alert, [91.7832, 22.3569])
        )
        assert loc_upserted.district_id == "BD2015"
        assert loc_upserted.coordinates == (91.7832, 22.3569)
        assert loc_upserted.issued_at.endswith("+06:00")

        nat_upserted = AlertUpsertedPayload.model_validate(
            _build_upserted_outbox_payload(nat_alert, None)
        )
        assert nat_upserted.district_id is None
        assert nat_upserted.coordinates is None
        assert nat_upserted.location_precision == "National"

        expired = AlertExpiredPayload.model_validate(
            _build_expired_outbox_payload(high_alert)
        )
        assert expired.id == high_id
        assert expired.is_high_priority is True
