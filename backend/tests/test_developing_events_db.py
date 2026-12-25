"""Tests for DevelopingEvent DB schema, migration 0010, config, and repositories."""

from __future__ import annotations

import ast
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from sqlalchemy import delete, select, text
from sqlalchemy.exc import IntegrityError

from app.config import Settings
from app.db.models import DevelopingEvent, NewsCluster, RealtimeOutbox
from app.db.repositories import (
    get_developing_event_with_clusters,
    get_table_counts,
    list_active_developing_events,
)
from app.db.session import AsyncSessionLocal


def test_developing_event_settings_defaults() -> None:
    s = Settings(_env_file=None)
    assert s.EVENT_MONITORING_AFTER_HOURS == 48
    assert s.EVENT_ARCHIVE_AFTER_DAYS == 14


def test_config_and_db_modules_have_zero_ml_imports() -> None:
    forbidden = {"torch", "transformers", "sentence_transformers", "gliner"}
    backend_root = Path(__file__).resolve().parents[1]
    targets = [
        backend_root / "app" / "config.py",
        backend_root / "app" / "db" / "models.py",
        backend_root / "app" / "db" / "repositories.py",
    ]
    for path in targets:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        imported: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module.split(".")[0])
        assert imported.isdisjoint(forbidden), (
            f"{path} imported forbidden ML modules: {imported & forbidden}"
        )


async def test_developing_event_model_constraints_and_set_null_fk(seeded_db: None) -> None:
    _ = seeded_db
    ev_id = uuid.uuid4()
    cluster_id = uuid.uuid4()
    now = datetime.now(UTC)

    async with AsyncSessionLocal() as session:
        async with session.begin():
            idx_rows = (
                await session.execute(
                    text(
                        "SELECT indexname FROM pg_indexes "
                        "WHERE tablename IN ('developing_events', 'news_clusters')"
                    )
                )
            ).scalars().all()
            assert {
                "ix_developing_events_status_spotlight",
                "ix_developing_events_last_dev",
                "ix_news_clusters_developing_event_id",
            }.issubset(set(idx_rows))

            ev = DevelopingEvent(
                id=ev_id,
                status="developing",
                sensitivity_tier="crisis",
                primary_category="crime",
                alert_category="law_enforcement",
                title_en="Test Event",
                title_bn="পরীক্ষা ঘটনা",
                situation_summary_en="Summary",
                situation_summary_bn="সারাংশ",
                fact_attributions=[],
                primary_district_id=None,
                affected_district_ids=[],
                cluster_count=1,
                distinct_bst_days=1,
                unique_original_sources_count=4,
                coverage_breakdown={
                    "international_count": 1,
                    "national_count": 2,
                    "local_count": 1,
                    "unique_original_count": 4,
                    "syndicated_duplicate_count": 0,
                },
                max_corroboration_index=Decimal("82.50"),
                spotlight_score=Decimal("1050.00"),
                started_at=now,
                last_development_at=now,
                entity_anchors=["knf", "bgb"],
            )
            session.add(ev)
            await session.flush()

            session.add(
                NewsCluster(
                    id=cluster_id,
                    developing_event_id=ev_id,
                    event_membership_locked=True,
                    location_precision="National",
                    category="crime",
                    content_type="news",
                    is_travel_alert=False,
                    event_time=now,
                    event_time_confidence="high",
                    published_time=now,
                    headline_en="Test cluster",
                    headline_bn="পরীক্ষা",
                    summary_en="Summary",
                    summary_bn="সারাংশ",
                    corroboration_index=Decimal("82.50"),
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
            await session.flush()

            ev.root_cluster_id = cluster_id
            ev.latest_cluster_id = cluster_id

            session.add(
                RealtimeOutbox(
                    event_type="developing_event_upserted",
                    district_id=None,
                    affected_dates=[now.date().isoformat()],
                    payload={"id": str(ev_id)},
                )
            )
            session.add(
                RealtimeOutbox(
                    event_type="developing_event_retired",
                    district_id=None,
                    affected_dates=[now.date().isoformat()],
                    payload={"id": str(ev_id), "status": "resolved"},
                )
            )
            await session.flush()

            counts = await get_table_counts(session)
            assert "developing_events" in counts

        # Deleting event sets cluster.developing_event_id to NULL via ON DELETE SET NULL
        async with session.begin():
            await session.execute(delete(DevelopingEvent).where(DevelopingEvent.id == ev_id))
        async with session.begin():
            c = (
                await session.execute(select(NewsCluster).where(NewsCluster.id == cluster_id))
            ).scalar_one()
            assert c.developing_event_id is None
            assert c.event_membership_locked is True
            await session.execute(delete(NewsCluster).where(NewsCluster.id == cluster_id))
            await session.execute(
                delete(RealtimeOutbox).where(
                    RealtimeOutbox.event_type.in_(
                        ("developing_event_upserted", "developing_event_retired")
                    )
                )
            )


async def test_developing_event_check_constraints_reject_invalid_values(seeded_db: None) -> None:
    _ = seeded_db
    now = datetime.now(UTC)

    async with AsyncSessionLocal() as session:
        with pytest.raises(IntegrityError):
            async with session.begin():
                session.add(
                    DevelopingEvent(
                        id=uuid.uuid4(),
                        status="invalid_status",
                        sensitivity_tier="crisis",
                        primary_category="crime",
                        title_en="Invalid",
                        title_bn="অবৈধ",
                        situation_summary_en="Summary",
                        situation_summary_bn="সারাংশ",
                        fact_attributions=[],
                        affected_district_ids=[],
                        cluster_count=1,
                        distinct_bst_days=1,
                        unique_original_sources_count=1,
                        coverage_breakdown={},
                        max_corroboration_index=Decimal("70.00"),
                        spotlight_score=Decimal("100.00"),
                        started_at=now,
                        last_development_at=now,
                        entity_anchors=[],
                    )
                )

    async with AsyncSessionLocal() as session:
        with pytest.raises(IntegrityError):
            async with session.begin():
                session.add(
                    DevelopingEvent(
                        id=uuid.uuid4(),
                        status="developing",
                        sensitivity_tier="invalid_tier",
                        primary_category="crime",
                        title_en="Invalid",
                        title_bn="অবৈধ",
                        situation_summary_en="Summary",
                        situation_summary_bn="সারাংশ",
                        fact_attributions=[],
                        affected_district_ids=[],
                        cluster_count=1,
                        distinct_bst_days=1,
                        unique_original_sources_count=1,
                        coverage_breakdown={},
                        max_corroboration_index=Decimal("70.00"),
                        spotlight_score=Decimal("100.00"),
                        started_at=now,
                        last_development_at=now,
                        entity_anchors=[],
                    )
                )


async def test_developing_event_repositories_list_and_detail(seeded_db: None) -> None:
    _ = seeded_db
    now = datetime.now(UTC)
    ev_high_id = uuid.uuid4()
    ev_pinned_id = uuid.uuid4()
    ev_recent_id = uuid.uuid4()
    ev_old_archived_id = uuid.uuid4()
    c1_id = uuid.uuid4()
    c2_id = uuid.uuid4()
    created_event_ids = [ev_high_id, ev_pinned_id, ev_recent_id, ev_old_archived_id]

    def _make_event(
        ev_id: uuid.UUID,
        *,
        status: str,
        tier: str,
        score: str,
        last_dev: datetime,
        pinned: bool = False,
        pinned_at: datetime | None = None,
        district_id: str | None = None,
        is_approved: bool = True,
        is_force_retired: bool = False,
    ) -> DevelopingEvent:
        return DevelopingEvent(
            id=ev_id,
            status=status,
            sensitivity_tier=tier,
            primary_category="crime",
            alert_category="law_enforcement" if tier == "crisis" else None,
            title_en=f"Event {ev_id.hex[:6]}",
            title_bn="ঘটনা",
            situation_summary_en="Situation",
            situation_summary_bn="পরিস্থিতি",
            fact_attributions=[],
            primary_district_id=district_id,
            affected_district_ids=[district_id] if district_id else [],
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
            max_corroboration_index=Decimal("80.00"),
            spotlight_score=Decimal(score),
            started_at=last_dev - timedelta(days=1),
            last_development_at=last_dev,
            entity_anchors=["bandarban"],
            is_pinned_spotlight=pinned,
            pinned_at=pinned_at,
            is_approved=is_approved,
            is_force_retired=is_force_retired,
        )

    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                session.add_all(
                    [
                        _make_event(
                            ev_high_id,
                            status="developing",
                            tier="crisis",
                            score="1200.00",
                            last_dev=now,
                            district_id="BD2003",
                        ),
                        _make_event(
                            ev_pinned_id,
                            status="monitoring",
                            tier="trending",
                            score="300.00",
                            last_dev=now - timedelta(hours=50),
                            pinned=True,
                            pinned_at=now,
                        ),
                        _make_event(
                            ev_recent_id,
                            status="resolved",
                            tier="crisis",
                            score="400.00",
                            last_dev=now - timedelta(days=3),
                        ),
                        _make_event(
                            ev_old_archived_id,
                            status="archived",
                            tier="trending",
                            score="100.00",
                            last_dev=now - timedelta(days=20),
                        ),
                    ]
                )
                await session.flush()

                session.add_all(
                    [
                        NewsCluster(
                            id=c2_id,
                            developing_event_id=ev_high_id,
                            location_precision="National",
                            category="crime",
                            content_type="news",
                            is_travel_alert=False,
                            event_time=now,
                            event_time_confidence="high",
                            published_time=now,
                            headline_en="Day 2 Briefing",
                            headline_bn="দ্বিতীয় দিন",
                            summary_en="Day 2 summary",
                            summary_bn="দ্বিতীয় সারাংশ",
                            corroboration_index=Decimal("80.00"),
                            coverage_breakdown={
                                "international_count": 0,
                                "national_count": 1,
                                "local_count": 0,
                                "unique_original_count": 1,
                                "syndicated_duplicate_count": 0,
                            },
                            fact_attributions=[],
                        ),
                        NewsCluster(
                            id=c1_id,
                            developing_event_id=ev_high_id,
                            district_id="BD2003",
                            location_precision="District-wide",
                            geom="SRID=4326;POINT(92.2194 22.1953)",
                            category="crime",
                            content_type="news",
                            is_travel_alert=True,
                            event_time=now - timedelta(days=1),
                            event_time_confidence="high",
                            published_time=now - timedelta(days=1),
                            headline_en="Day 1 Bandarban",
                            headline_bn="প্রথম দিন বান্দরবান",
                            summary_en="Day 1 summary",
                            summary_bn="প্রথম সারাংশ",
                            corroboration_index=Decimal("78.00"),
                            coverage_breakdown={
                                "international_count": 0,
                                "national_count": 1,
                                "local_count": 0,
                                "unique_original_count": 1,
                                "syndicated_duplicate_count": 0,
                            },
                            fact_attributions=[],
                        ),
                    ]
                )

        async with AsyncSessionLocal() as session:
            active, recent = await list_active_developing_events(
                session, include_recent=False, limit=20
            )
            active_ids = [e.id for e in active if e.id in created_event_ids]
            assert active_ids == [ev_pinned_id, ev_high_id]
            assert recent == []

            active_2, recent_2 = await list_active_developing_events(
                session, include_recent=True, limit=20
            )
            recent_ids = [e.id for e in recent_2 if e.id in created_event_ids]
            assert ev_recent_id in recent_ids
            assert ev_old_archived_id not in recent_ids
            assert len(active_2) >= 2

            detail = await get_developing_event_with_clusters(session, ev_high_id)
            assert detail is not None
            ev_row, cluster_rows = detail
            assert ev_row.id == ev_high_id
            assert [row[0].id for row in cluster_rows] == [c1_id, c2_id]
            assert cluster_rows[0][1] == "Bandarban"
            assert cluster_rows[0][5] == pytest.approx(92.2194, abs=1e-4)
            assert cluster_rows[0][6] == pytest.approx(22.1953, abs=1e-4)
            assert cluster_rows[1][1] is None
            assert cluster_rows[1][5] is None

            missing = await get_developing_event_with_clusters(session, uuid.uuid4())
            assert missing is None
    finally:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await session.execute(delete(NewsCluster).where(NewsCluster.id.in_([c1_id, c2_id])))
                await session.execute(
                    delete(DevelopingEvent).where(DevelopingEvent.id.in_(created_event_ids))
                )


async def test_developing_event_approval_gate_and_force_retired_recent_filter(
    seeded_db: None,
) -> None:
    _ = seeded_db
    now = datetime.now(UTC)
    ev_pending_id = uuid.uuid4()
    ev_force_retired_id = uuid.uuid4()
    ev_unapproved_resolved_id = uuid.uuid4()
    ev_approved_resolved_id = uuid.uuid4()
    all_ids = [
        ev_pending_id,
        ev_force_retired_id,
        ev_unapproved_resolved_id,
        ev_approved_resolved_id,
    ]

    def _ev(
        ev_id: uuid.UUID,
        *,
        status: str,
        is_approved: bool,
        is_force_retired: bool = False,
    ) -> DevelopingEvent:
        return DevelopingEvent(
            id=ev_id,
            status=status,
            sensitivity_tier="crisis",
            primary_category="crime",
            title_en=f"Gate {ev_id.hex[:6]}",
            title_bn="গেট পরীক্ষা",
            situation_summary_en="Summary",
            situation_summary_bn="সারাংশ",
            fact_attributions=[],
            affected_district_ids=[],
            cluster_count=1,
            distinct_bst_days=1,
            unique_original_sources_count=2,
            coverage_breakdown={},
            max_corroboration_index=Decimal("75.00"),
            spotlight_score=Decimal("900.00"),
            started_at=now - timedelta(days=2),
            last_development_at=now - timedelta(hours=1),
            entity_anchors=[],
            is_approved=is_approved,
            is_force_retired=is_force_retired,
        )

    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                session.add_all(
                    [
                        _ev(ev_pending_id, status="developing", is_approved=False),
                        _ev(
                            ev_force_retired_id,
                            status="archived",
                            is_approved=True,
                            is_force_retired=True,
                        ),
                        _ev(ev_unapproved_resolved_id, status="resolved", is_approved=False),
                        _ev(ev_approved_resolved_id, status="resolved", is_approved=True),
                    ]
                )

        async with AsyncSessionLocal() as session:
            active, recent = await list_active_developing_events(
                session, include_recent=True, limit=50
            )
            active_ids = {e.id for e in active if e.id in all_ids}
            recent_ids = {e.id for e in recent if e.id in all_ids}
            assert active_ids == set()
            assert recent_ids == {ev_approved_resolved_id}

            hidden_detail = await get_developing_event_with_clusters(session, ev_pending_id)
            assert hidden_detail is None

            admin_detail = await get_developing_event_with_clusters(
                session, ev_pending_id, include_unapproved=True
            )
            assert admin_detail is not None
    finally:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await session.execute(
                    delete(DevelopingEvent).where(DevelopingEvent.id.in_(all_ids))
                )


async def test_developing_event_policy_manual_autopilot_open(seeded_db: None) -> None:
    """Policy modes filter active/recent events accurately without mutating is_approved."""
    from app.db.models import DevelopingEventPolicy

    _ = seeded_db
    now = datetime.now(UTC)
    ev_approved = uuid.uuid4()
    ev_crisis_hi = uuid.uuid4()
    ev_crisis_lo = uuid.uuid4()
    ev_trend_hi = uuid.uuid4()
    ev_retired = uuid.uuid4()
    ev_ids = [ev_approved, ev_crisis_hi, ev_crisis_lo, ev_trend_hi, ev_retired]

    def _mk(
        eid: uuid.UUID,
        *,
        tier: str,
        corr: str,
        sources: int,
        score: str,
        is_approved: bool = False,
        is_force_retired: bool = False,
        status: str = "developing",
    ) -> DevelopingEvent:
        return DevelopingEvent(
            id=eid,
            status=status,
            sensitivity_tier=tier,
            primary_category="crime",
            title_en=f"Policy {eid.hex[:6]}",
            title_bn="নীতি পরীক্ষা",
            situation_summary_en="Summary",
            situation_summary_bn="সারাংশ",
            fact_attributions=[],
            affected_district_ids=[],
            cluster_count=1,
            distinct_bst_days=1,
            unique_original_sources_count=sources,
            coverage_breakdown={},
            max_corroboration_index=Decimal(corr),
            spotlight_score=Decimal(score),
            started_at=now - timedelta(hours=3),
            last_development_at=now - timedelta(hours=1),
            entity_anchors=[],
            is_approved=is_approved,
            is_force_retired=is_force_retired,
        )

    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                session.add_all(
                    [
                        _mk(
                            ev_approved,
                            tier="trending",
                            corr="50.00",
                            sources=2,
                            score="100.00",
                            is_approved=True,
                        ),
                        _mk(
                            ev_crisis_hi,
                            tier="crisis",
                            corr="85.00",
                            sources=6,
                            score="99999.00",
                        ),
                        _mk(
                            ev_crisis_lo,
                            tier="crisis",
                            corr="60.00",
                            sources=6,
                            score="99998.00",
                        ),
                        _mk(
                            ev_trend_hi,
                            tier="trending",
                            corr="90.00",
                            sources=6,
                            score="99997.00",
                        ),
                        _mk(
                            ev_retired,
                            tier="crisis",
                            corr="95.00",
                            sources=8,
                            score="99999.50",
                            is_force_retired=True,
                            status="archived",
                        ),
                    ]
                )

                pol = await session.get(DevelopingEventPolicy, 1)
                assert pol is not None
                pol.mode = "autopilot"
                pol.allow_crisis = True
                pol.allow_trending = False
                pol.min_corroboration = Decimal("75.00")
                pol.min_sources = 4
                pol.max_auto_live = 1

        async with AsyncSessionLocal() as session:
            active, _ = await list_active_developing_events(session, limit=50)
            seen = {e.id for e in active if e.id in ev_ids}
            assert seen == {ev_approved, ev_crisis_hi}
            assert (await get_developing_event_with_clusters(session, ev_crisis_hi)) is not None
            assert (await get_developing_event_with_clusters(session, ev_crisis_lo)) is None
            assert (await get_developing_event_with_clusters(session, ev_trend_hi)) is None
            assert (await get_developing_event_with_clusters(session, ev_retired)) is None

        async with AsyncSessionLocal() as session:
            async with session.begin():
                pol = await session.get(DevelopingEventPolicy, 1)
                assert pol is not None
                pol.mode = "open"

        async with AsyncSessionLocal() as session:
            active, _ = await list_active_developing_events(session, limit=50)
            seen = {e.id for e in active if e.id in ev_ids}
            assert seen == {ev_approved, ev_crisis_hi, ev_crisis_lo, ev_trend_hi}

        async with AsyncSessionLocal() as session:
            async with session.begin():
                pol = await session.get(DevelopingEventPolicy, 1)
                assert pol is not None
                pol.mode = "manual"

        async with AsyncSessionLocal() as session:
            active, _ = await list_active_developing_events(session, limit=50)
            seen = {e.id for e in active if e.id in ev_ids}
            assert seen == {ev_approved}
    finally:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await session.execute(
                    text(
                        "UPDATE developing_event_policy "
                        "SET mode='manual', allow_crisis=TRUE, allow_trending=FALSE, "
                        "min_corroboration=75.00, min_sources=4, max_auto_live=5 "
                        "WHERE id=1"
                    )
                )
                await session.execute(
                    delete(DevelopingEvent).where(DevelopingEvent.id.in_(ev_ids))
                )


async def test_developing_event_policy_check_constraints(seeded_db: None) -> None:
    """developing_event_policy enforces singleton id=1, valid mode, and threshold bounds."""
    _ = seeded_db
    invalid_statements = [
        "INSERT INTO developing_event_policy (id, mode) VALUES (2, 'manual')",
        "UPDATE developing_event_policy SET mode='bogus' WHERE id=1",
        "UPDATE developing_event_policy SET min_corroboration=101.00 WHERE id=1",
        "UPDATE developing_event_policy SET min_corroboration=-0.01 WHERE id=1",
        "UPDATE developing_event_policy SET min_sources=0 WHERE id=1",
        "UPDATE developing_event_policy SET min_sources=51 WHERE id=1",
        "UPDATE developing_event_policy SET max_auto_live=0 WHERE id=1",
        "UPDATE developing_event_policy SET max_auto_live=51 WHERE id=1",
    ]
    try:
        for sql in invalid_statements:
            async with AsyncSessionLocal() as session:
                with pytest.raises(IntegrityError):
                    async with session.begin():
                        await session.execute(text(sql))
    finally:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await session.execute(
                    text(
                        "UPDATE developing_event_policy "
                        "SET mode='manual', allow_crisis=TRUE, allow_trending=FALSE, "
                        "min_corroboration=75.00, min_sources=4, max_auto_live=5 "
                        "WHERE id=1"
                    )
                )
