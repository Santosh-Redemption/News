"""Tests for migration 0006 schema, Alert/AlertSource models, and repositories."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from app.db.models import Alert, AlertSource, Outlet, RealtimeOutbox
from app.db.repositories import (
    expire_stale_alerts,
    get_alert_by_id,
    get_table_counts,
    list_active_alert_sources,
    list_active_alerts,
    upsert_alert,
)
from app.db.session import AsyncSessionLocal, engine


def test_models_define_expected_columns_and_constraints() -> None:
    outlet_cols = set(Outlet.__table__.columns.keys())
    assert {"scope", "district_id", "division_id"}.issubset(outlet_cols)
    outlet_constraints = {c.name for c in Outlet.__table__.constraints if c.name}
    assert "ck_outlets_scope" in outlet_constraints

    source_cols = set(AlertSource.__table__.columns.keys())
    assert {
        "id",
        "name_en",
        "name_bn",
        "agency_en",
        "agency_bn",
        "domain",
        "source_url",
        "adapter_type",
        "alert_category",
        "priority_tier",
        "default_severity",
        "language",
        "poll_interval_minutes",
        "rate_limit_rpm",
        "adapter_config",
        "last_polled_at",
        "last_etag",
        "last_modified",
        "consecutive_failures",
        "is_active",
    }.issubset(source_cols)

    alert_cols = set(Alert.__table__.columns.keys())
    assert {
        "id",
        "source_id",
        "external_id",
        "alert_category",
        "severity",
        "urgency",
        "certainty",
        "is_high_priority",
        "headline_en",
        "headline_bn",
        "summary_en",
        "summary_bn",
        "instruction_en",
        "instruction_bn",
        "source_url",
        "affected_district_ids",
        "primary_district_id",
        "location_precision",
        "geom",
        "issued_at",
        "expires_at",
        "is_active",
        "raw_payload",
        "created_at",
        "updated_at",
    }.issubset(alert_cols)


async def test_alert_repository_upsert_query_and_expiry() -> None:
    src_id = f"test-src-{uuid4().hex[:8]}"
    outlet_id = f"test-outlet-{uuid4().hex[:8]}"
    now = datetime.now(UTC)
    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                # Verify migration 0006 indexes and outlet default scope exist in DB
                idx_rows = (
                    await session.execute(
                        text(
                            "SELECT indexname FROM pg_indexes "
                            "WHERE tablename IN ('outlets', 'alerts')"
                        )
                    )
                ).scalars().all()
                assert {
                    "idx_outlets_scope_active",
                    "idx_outlets_district_id",
                    "idx_alerts_geom",
                    "idx_alerts_active_priority_issued",
                    "idx_alerts_affected_districts",
                }.issubset(set(idx_rows))

                outlet = Outlet(
                    id=outlet_id,
                    name_en="Test Local",
                    name_bn="টেস্ট লোকাল",
                    domain="local.example.com",
                    feed_url="https://local.example.com/feed",
                    feed_type="rss",
                    tier=3,
                    language="bn",
                )
                session.add(outlet)
                await session.flush()
                assert outlet.scope == "national"
                assert outlet.district_id is None
                assert outlet.division_id is None

                with pytest.raises(IntegrityError):
                    async with session.begin_nested():
                        bad_outlet = Outlet(
                            id=f"bad-{outlet_id}",
                            name_en="Bad Scope",
                            name_bn="খারাপ",
                            domain="bad.example.com",
                            feed_url="https://bad.example.com/feed",
                            feed_type="rss",
                            tier=3,
                            language="bn",
                            scope="regional",
                        )
                        session.add(bad_outlet)
                        await session.flush()

                src = AlertSource(
                    id=src_id,
                    name_en="Test BMD",
                    name_bn="টেস্ট বিএমডি",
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

                sources = await list_active_alert_sources(session)
                assert any(s.id == src_id for s in sources)

                payload = {
                    "source_id": src_id,
                    "external_id": "cap-001",
                    "alert_category": "weather_cyclone",
                    "severity": "severe",
                    "urgency": "immediate",
                    "certainty": "observed",
                    "is_high_priority": True,
                    "headline_en": "Cyclone Warning Signal 7",
                    "headline_bn": "ঘূর্ণিঝড় সতর্কতা সংকেত ৭",
                    "summary_en": "Danger signal 7 issued for Chattogram.",
                    "summary_bn": "চট্টগ্রামের জন্য ৭ নম্বর বিপৎসংকেত জারি।",
                    "instruction_en": "Move to cyclone shelters.",
                    "instruction_bn": "আশ্রয়কেন্দ্রে যান।",
                    "source_url": "https://cap.bmd.gov.bd/1",
                    "affected_district_ids": ["BD2015"],
                    "primary_district_id": "BD2015",
                    "location_precision": "District-wide",
                    "geom": "SRID=4326;POINT(91.7832 22.3569)",
                    "issued_at": now - timedelta(hours=2),
                    "expires_at": now - timedelta(minutes=5),
                    "is_active": True,
                    "raw_payload": {"identifier": "cap-001"},
                }
                alert, changed = await upsert_alert(session, payload)
                assert changed is True

                # Identical re-upsert is idempotent (changed == False)
                same_alert, same_changed = await upsert_alert(session, payload)
                assert same_alert.id == alert.id
                assert same_changed is False

                # Updating a semantic field returns changed == True
                updated_payload = {
                    **payload,
                    "severity": "extreme",
                    "affected_district_ids": ["BD2015", "BD2022"],
                }
                upd_alert, upd_changed = await upsert_alert(session, updated_payload)
                assert upd_alert.id == alert.id
                assert upd_changed is True
                assert upd_alert.severity == "extreme"

                rows = await list_active_alerts(
                    session,
                    high_priority_only=True,
                    district_id="BD2022",
                    alert_category="weather_cyclone",
                    severity="extreme",
                )
                matched = [r for r in rows if r[0].id == alert.id]
                assert len(matched) == 1
                _, matched_src, lon, lat = matched[0]
                assert matched_src.id == src_id
                assert lon == pytest.approx(91.7832, abs=1e-4)
                assert lat == pytest.approx(22.3569, abs=1e-4)

                fetched = await get_alert_by_id(session, alert.id)
                assert fetched is not None and fetched[1].id == src_id
                assert fetched[2] == pytest.approx(91.7832, abs=1e-4)
                assert fetched[3] == pytest.approx(22.3569, abs=1e-4)

                # National low-priority alert with geom=None and expires_at=None
                national_payload = {
                    "source_id": src_id,
                    "external_id": "cap-national-002",
                    "alert_category": "fact_check",
                    "severity": "minor",
                    "urgency": "past",
                    "certainty": "observed",
                    "is_high_priority": False,
                    "headline_en": "Fact Check Notice",
                    "headline_bn": "ফ্যাক্ট চেক বিজ্ঞপ্তি",
                    "summary_en": "Claim clarified.",
                    "summary_bn": "দাবি যাচাই করা হয়েছে।",
                    "location_precision": "National",
                    "issued_at": now - timedelta(minutes=10),
                }
                nat_alert, nat_changed = await upsert_alert(session, national_payload)
                assert nat_changed is True
                assert nat_alert.geom is None

                high_only = await list_active_alerts(session, high_priority_only=True)
                assert any(a.id == alert.id for a, _, _, _ in high_only)
                assert all(a.id != nat_alert.id for a, _, _, _ in high_only)

                all_active = await list_active_alerts(session, high_priority_only=False)
                assert [a.id for a, _, _, _ in all_active if a.source_id == src_id] == [
                    alert.id,
                    nat_alert.id,
                ]
                nat_fetched = await get_alert_by_id(session, nat_alert.id)
                assert nat_fetched is not None
                assert nat_fetched[2] is None and nat_fetched[3] is None

                # Outbox supports alert event types
                outbox = RealtimeOutbox(
                    event_type="alert_upserted",
                    district_id="BD2015",
                    affected_dates=[now.date().isoformat()],
                    payload={"id": str(alert.id)},
                )
                session.add(outbox)
                await session.flush()

                expired = await expire_stale_alerts(session, now)
                assert any(a.id == alert.id and a.is_active is False for a in expired)
                assert all(a.id != nat_alert.id for a in expired)

                counts = await get_table_counts(session)
                assert "alert_sources" in counts and "alerts" in counts

                await session.rollback()
    finally:
        await engine.dispose()
