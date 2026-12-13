"""Tests for seed/alert_sources.json schema and idempotent deactivation seeding."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from sqlalchemy import select

from app.db.models import Alert, AlertSource
from app.db.session import AsyncSessionLocal, engine
from app.scripts.seed_all import seed_alert_sources

_ALERT_SOURCES_PATH = Path(__file__).resolve().parents[1] / "seed" / "alert_sources.json"
_VALID_CATEGORIES = {
    "weather_cyclone",
    "flood",
    "earthquake",
    "agriculture",
    "health",
    "cyber",
    "power",
    "transport",
    "fact_check",
    "unrest",
    "law_enforcement",
    "multi_hazard",
}


def test_alert_sources_json_schema_and_adapters() -> None:
    items = json.loads(_ALERT_SOURCES_PATH.read_text(encoding="utf-8"))
    assert len(items) >= 10
    seen: set[str] = set()
    adapters = set()
    for item in items:
        assert item["id"] not in seen
        seen.add(item["id"])
        assert item["adapter_type"] in (
            "cap_xml",
            "json_api",
            "rss_alert",
            "html_bulletin",
            "news_derived",
        )
        adapters.add(item["adapter_type"])
        assert item["alert_category"] in _VALID_CATEGORIES
        assert item["priority_tier"] in (1, 2, 3)
        assert item["default_severity"] in ("extreme", "severe", "moderate", "minor")
        assert item["language"] in ("bn", "en")
        assert item["source_url"].startswith("https://")
        assert isinstance(item["poll_interval_minutes"], int) and item["poll_interval_minutes"] > 0
        assert isinstance(item["rate_limit_rpm"], int) and item["rate_limit_rpm"] > 0
        assert isinstance(item["is_active"], bool)
        assert isinstance(item.get("adapter_config", {}), dict)
    assert adapters == {"cap_xml", "json_api", "rss_alert", "html_bulletin", "news_derived"}
    active_count = sum(1 for item in items if item["is_active"])
    inactive_count = sum(1 for item in items if not item["is_active"])
    assert active_count >= 2
    assert inactive_count >= 1
    news_src = next(item for item in items if item["id"] == "news-incident-alerts")
    assert news_src["adapter_config"]["min_corroboration"] == 50.0
    assert "min_trust_score" not in news_src["adapter_config"]


async def test_seed_alert_sources_deactivates_removed_rows() -> None:
    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                orphan = AlertSource(
                    id="removed-test-alert-source",
                    name_en="Removed",
                    name_bn="অপসারিত",
                    agency_en="Test",
                    agency_bn="টেস্ট",
                    domain="example.gov.bd",
                    source_url="https://example.gov.bd/alerts",
                    adapter_type="html_bulletin",
                    alert_category="multi_hazard",
                    priority_tier=2,
                    default_severity="moderate",
                    language="en",
                    is_active=True,
                )
                session.add(orphan)
                await session.flush()
                session.add(
                    Alert(
                        id=uuid4(),
                        source_id="removed-test-alert-source",
                        external_id="orphan-alert-1",
                        alert_category="multi_hazard",
                        severity="moderate",
                        urgency="expected",
                        certainty="likely",
                        is_high_priority=False,
                        headline_en="Orphan alert",
                        headline_bn="অরফ্যান সতর্কতা",
                        summary_en="Orphan summary",
                        summary_bn="অরফ্যান সারাংশ",
                        source_url="https://example.gov.bd/alerts/1",
                        affected_district_ids=[],
                        location_precision="National",
                        issued_at=datetime.now(UTC),
                        is_active=True,
                    )
                )
                await session.flush()

                seeded = await seed_alert_sources(session)
                assert isinstance(seeded, dict)
                assert len(seeded) >= 10
                refreshed = (
                    await session.execute(
                        select(AlertSource).where(AlertSource.id == "removed-test-alert-source")
                    )
                ).scalar_one()
                assert refreshed.is_active is False
                orphan_alert = (
                    await session.execute(
                        select(Alert).where(
                            Alert.source_id == "removed-test-alert-source",
                            Alert.external_id == "orphan-alert-1",
                        )
                    )
                ).scalar_one()
                assert orphan_alert.is_active is False
                bmd_cap = (
                    await session.execute(
                        select(AlertSource).where(AlertSource.id == "bmd-cap")
                    )
                ).scalar_one()
                assert bmd_cap.is_active is True
                assert bmd_cap.adapter_type == "cap_xml"
                await session.rollback()
    finally:
        await engine.dispose()
