"""Tests for worker efficiency, DevelopingEvents optimization, and cooldown scheduling."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import numpy as np
import pytest
from apscheduler.events import EVENT_JOB_EXECUTED
from sqlalchemy import delete, select
from sqlalchemy import inspect as sa_inspect

from app import worker
from app.db.models import DevelopingEvent, NewsCluster, Outlet, RealtimeOutbox
from app.db.session import AsyncSessionLocal
from app.pipeline.developing_events import (
    _filter_step_a2_candidates_sync,
    _LlmEventSynthesisBatch,
    recompute_event_aggregates,
    sync_developing_events,
)
from app.pipeline.ingest import _align_polled_timestamp, poll_due_outlets
from app.pipeline.summarizer import _LlmClusterSummaryBatch


def _unit_vec(seed_idx: int) -> list[float]:
    vec = np.zeros(1024, dtype=np.float64)
    vec[seed_idx] = 1.0
    return vec.tolist()


def test_parse_args_cooldown_defaults_and_alert_override() -> None:
    """_parse_args defaults to 30m news / 10m alerts cooldowns and allows overriding both."""
    default_args = worker._parse_args([])
    assert default_args.interval_minutes == 30
    assert default_args.alert_interval_minutes == 10

    custom_args = worker._parse_args(
        ["--interval-minutes", "20", "--alert-interval-minutes", "5"]
    )
    assert custom_args.interval_minutes == 20
    assert custom_args.alert_interval_minutes == 5


def test_llm_batch_models_coerce_bare_json_lists() -> None:
    """Both summary and event batch models accept a bare list and wrap into items."""
    summary_batch = _LlmClusterSummaryBatch.model_validate(
        [
            {
                "cluster_id": "0",
                "headline_en": "Dhaka metro resumes service",
                "headline_bn": "ঢাকা মেট্রোরেল চলাচল শুরু",
                "summary_en": "Service resumed [Prothom Alo].",
                "summary_bn": "চলাচল শুরু হয়েছে [প্রথম আলো]।",
                "what_changed_en": "Resumed",
                "what_changed_bn": "শুরু হয়েছে",
                "claims": [],
            }
        ]
    )
    assert len(summary_batch.items) == 1
    assert summary_batch.items[0].cluster_id == "0"

    event_batch = _LlmEventSynthesisBatch.model_validate(
        [
            {
                "event_id": "0",
                "title_en": "Sylhet Floods",
                "title_bn": "সিলেট বন্যা",
                "situation_summary_en": "Flooding continues [Daily Star].",
                "situation_summary_bn": "বন্যা অব্যাহত [ডেইলি স্টার]।",
                "claims": [],
            }
        ]
    )
    assert len(event_batch.items) == 1
    assert event_batch.items[0].event_id == "0"


def test_align_polled_timestamp_staggers_deterministically_without_future_shift() -> None:
    """Phase-aligned last_polled_at is deterministic, <= polled_ts, and spreads outlets."""
    now = datetime(2026, 12, 16, 17, 0, 0, tzinfo=UTC)
    outlets = [f"outlet-{i}" for i in range(30)]
    aligned = [_align_polled_timestamp(now, oid, 45) for oid in outlets]

    assert all(ts <= now for ts in aligned)
    assert all((now - ts) < timedelta(minutes=45) for ts in aligned)
    assert aligned[0] == _align_polled_timestamp(now, outlets[0], 45)
    assert len({ts.minute for ts in aligned}) >= 10


@pytest.mark.asyncio
async def test_poll_due_outlets_stagger_polls_spreads_last_polled_at(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """poll_due_outlets(..., stagger_polls=True) writes distinct aligned timestamps."""
    outlets = [
        Outlet(
            id=f"stagger-outlet-{i}",
            name_en=f"Outlet {i}",
            name_bn=f"আউটলেট {i}",
            domain=f"example{i}.com",
            feed_url=f"https://example{i}.com/rss.xml",
            feed_type="rss",
            language="en",
            scope="national",
            is_active=True,
            poll_interval_minutes=60,
            last_polled_at=None,
            consecutive_failures=0,
            rate_limit_rpm=60,
        )
        for i in range(6)
    ]

    class _FakeScalarResult:
        def all(self) -> list[Outlet]:
            return outlets

    class _FakeExecResult:
        def scalars(self) -> _FakeScalarResult:
            return _FakeScalarResult()

    session = MagicMock()
    session.execute = AsyncMock(return_value=_FakeExecResult())
    session.flush = AsyncMock()
    session.commit = AsyncMock()

    async def _fake_collect(*_args: Any, **_kwargs: Any) -> tuple[bool, None, None, list[Any]]:
        return (True, None, None, [])

    monkeypatch.setattr("app.pipeline.ingest._collect_outlet_candidates", _fake_collect)
    monkeypatch.setattr("app.pipeline.ingest.emit", lambda *_a, **_kw: None)

    await poll_due_outlets(session, force_all=False, stagger_polls=True)

    stamps = [o.last_polled_at for o in outlets]
    assert all(ts is not None for ts in stamps)
    assert len({(ts.minute, ts.second) for ts in stamps if ts is not None}) > 1


@pytest.mark.asyncio
async def test_recompute_event_aggregates_unchanged_event_is_clean(seeded_db: None) -> None:
    """Unchanged DevelopingEvent must have zero SQLAlchemy dirty attributes and skip flush."""
    _ = seeded_db
    now = datetime.now(UTC)
    ev_id = uuid.uuid4()
    c_id = uuid.uuid4()
    vec = _unit_vec(17)

    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                ev = DevelopingEvent(
                    id=ev_id,
                    status="developing",
                    sensitivity_tier="crisis",
                    primary_category="crime",
                    alert_category="law_enforcement",
                    title_en="Chattogram Port Strike",
                    title_bn="চট্টগ্রাম বন্দর ধর্মঘট",
                    situation_summary_en="Operations halted [Prothom Alo].",
                    situation_summary_bn="কার্যক্রম বন্ধ [প্রথম আলো]।",
                    fact_attributions=[],
                    primary_district_id="BD2015",
                    affected_district_ids=["BD2015"],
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
                    max_corroboration_index=Decimal("80.00"),
                    spotlight_score=Decimal("1000.00"),
                    started_at=now - timedelta(hours=2),
                    last_development_at=now - timedelta(hours=2),
                    centroid_embedding=vec,
                    entity_anchors=[],
                    updated_at=now - timedelta(minutes=30),
                )
                session.add(ev)
                await session.flush()

                cl = NewsCluster(
                    id=c_id,
                    developing_event_id=ev_id,
                    event_membership_locked=False,
                    district_id="BD2015",
                    location_precision="District-wide",
                    geom="SRID=4326;POINT(91.8 22.3)",
                    category="crime",
                    content_type="news",
                    is_travel_alert=False,
                    event_time=now - timedelta(hours=2),
                    event_time_confidence="high",
                    published_time=now - timedelta(hours=2),
                    headline_en="Port strike halts containers in Chattogram",
                    headline_bn="চট্টগ্রাম বন্দরে কনটেইনার হ্যান্ডলিং বন্ধ",
                    summary_en="Operations halted [Prothom Alo].",
                    summary_bn="কার্যক্রম বন্ধ [প্রথম আলো]।",
                    corroboration_index=Decimal("80.00"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 2,
                        "local_count": 0,
                        "unique_original_count": 2,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                    centroid_embedding=vec,
                    title_centroid_embedding=vec,
                    cluster_languages=["en", "bn"],
                    is_seeded_mock=False,
                    updated_at=now - timedelta(hours=1),
                )
                session.add(cl)

        async with AsyncSessionLocal() as session:
            ev_row = await session.get(DevelopingEvent, ev_id)
            cl_row = await session.get(NewsCluster, c_id)
            assert ev_row is not None and cl_row is not None
            source_stats = (
                {
                    "international_count": 0,
                    "national_count": 2,
                    "local_count": 0,
                    "unique_original_count": 2,
                    "syndicated_duplicate_count": 0,
                },
                {c_id: ["Prothom Alo", "The Daily Star"]},
                [],
            )
            # First normalize entity_anchors & exact initial score
            await recompute_event_aggregates(
                session,
                ev_row,
                now_utc=now,
                allow_llm=False,
                preloaded_clusters=[cl_row],
                preloaded_source_stats=source_stats,
                flush=True,
            )
            await session.commit()

        async with AsyncSessionLocal() as session:
            ev_row = await session.get(DevelopingEvent, ev_id)
            cl_row = await session.get(NewsCluster, c_id)
            assert ev_row is not None and cl_row is not None
            source_stats = (
                {
                    "international_count": 0,
                    "national_count": 2,
                    "local_count": 0,
                    "unique_original_count": 2,
                    "syndicated_duplicate_count": 0,
                },
                {c_id: ["Prothom Alo", "The Daily Star"]},
                [],
            )
            # Re-run 5m later with zero cluster changes: tiny delta (<0.50), no centroid rewrite
            changed = await recompute_event_aggregates(
                session,
                ev_row,
                now_utc=now + timedelta(minutes=5),
                allow_llm=False,
                preloaded_clusters=[cl_row],
                preloaded_source_stats=source_stats,
                flush=False,
                centroid_by_cluster_id={c_id: vec},
            )
            assert changed is False
            state = sa_inspect(ev_row)
            assert state.modified is False
            assert len(session.dirty) == 0
    finally:
        async with AsyncSessionLocal() as cleanup:
            await cleanup.execute(delete(NewsCluster).where(NewsCluster.id == c_id))
            await cleanup.execute(delete(DevelopingEvent).where(DevelopingEvent.id == ev_id))
            await cleanup.commit()


def test_filter_step_a2_candidates_matches_geo_subcat_and_entity_gates() -> None:
    """Step A2 pre-filter admits only geo+entity-matching clusters and skips sports on trending."""
    cluster_meta = [
        (0, {"BD3026"}, False, "Dhaka Metro breakdown", "", "Train stopped", "", "governance"),
        (1, {"BD3026"}, False, "Dhaka Metro cricket win", "", "Match won", "", "sports"),
        (2, {"BD5077"}, False, "Rajshahi rain report", "", "Heavy rain", "", "weather"),
    ]
    event_meta = [
        ({"BD3026"}, {"metro", "dhaka"}, "trending"),
    ]
    assert _filter_step_a2_candidates_sync(cluster_meta, event_meta) == [0]


@pytest.mark.asyncio
async def test_sync_developing_events_lifecycle_only_transitions_without_unattached_scan(
    seeded_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """lifecycle_only=True transitions 48h->monitoring without querying unattached clusters."""
    _ = seeded_db
    now = datetime.now(UTC)
    ev_id = uuid.uuid4()
    c_id = uuid.uuid4()
    async with AsyncSessionLocal() as s:
        max_seq = (
            await s.execute(
                select(RealtimeOutbox.seq).order_by(RealtimeOutbox.seq.desc()).limit(1)
            )
        ).scalar() or 0

    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                ev = DevelopingEvent(
                    id=ev_id,
                    status="developing",
                    sensitivity_tier="crisis",
                    primary_category="crime",
                    alert_category="law_enforcement",
                    title_en="Old Crisis",
                    title_bn="পুরনো সংকট",
                    situation_summary_en="Summary [Prothom Alo].",
                    situation_summary_bn="সারাংশ [প্রথম আলো]।",
                    fact_attributions=[],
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
                    max_corroboration_index=Decimal("80.00"),
                    spotlight_score=Decimal("1000.00"),
                    started_at=now - timedelta(hours=50),
                    last_development_at=now - timedelta(hours=50),
                    centroid_embedding=_unit_vec(7),
                    entity_anchors=["dhaka"],
                    updated_at=now - timedelta(hours=49),
                )
                session.add(ev)
                await session.flush()

                cl = NewsCluster(
                    id=c_id,
                    developing_event_id=ev_id,
                    event_membership_locked=False,
                    district_id="BD3026",
                    location_precision="District-wide",
                    geom="SRID=4326;POINT(90.4125 23.8103)",
                    category="crime",
                    content_type="news",
                    is_travel_alert=False,
                    event_time=now - timedelta(hours=50),
                    event_time_confidence="high",
                    published_time=now - timedelta(hours=50),
                    headline_en="Dhaka incident",
                    headline_bn="ঢাকার ঘটনা",
                    summary_en="Summary [Prothom Alo].",
                    summary_bn="সারাংশ [প্রথম আলো]।",
                    corroboration_index=Decimal("80.00"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 2,
                        "local_count": 0,
                        "unique_original_count": 2,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                    centroid_embedding=_unit_vec(7),
                    title_centroid_embedding=_unit_vec(7),
                    cluster_languages=["en", "bn"],
                    is_seeded_mock=False,
                    updated_at=now - timedelta(hours=50),
                )
                session.add(cl)

        sql_statements: list[str] = []
        async with AsyncSessionLocal() as session:
            orig_exec = session.execute

            async def _spy_exec(stmt: Any, *args: Any, **kwargs: Any) -> Any:
                sql_statements.append(str(stmt))
                return await orig_exec(stmt, *args, **kwargs)

            monkeypatch.setattr(session, "execute", _spy_exec)
            stats = await sync_developing_events(
                session, now_utc=now, allow_llm=False, lifecycle_only=True
            )
            await session.commit()
            assert stats["updated_events"] >= 1
            assert not any("developing_event_id IS NULL" in s for s in sql_statements)

        async with AsyncSessionLocal() as session:
            refreshed = await session.get(DevelopingEvent, ev_id)
            assert refreshed is not None
            assert refreshed.status == "monitoring"
    finally:
        async with AsyncSessionLocal() as cleanup:
            await cleanup.execute(delete(NewsCluster).where(NewsCluster.id == c_id))
            await cleanup.execute(delete(DevelopingEvent).where(DevelopingEvent.id == ev_id))
            await cleanup.execute(delete(RealtimeOutbox).where(RealtimeOutbox.seq > max_seq))
            await cleanup.commit()


@pytest.mark.asyncio
async def test_run_daemon_post_completion_reschedule_and_cached_gazetteer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """run_daemon runs boot before scheduling, caches GeoGazetteer, and reschedules after finish."""
    recorded_jobs: dict[str, dict[str, Any]] = {}
    modified_jobs: list[tuple[str, datetime]] = []
    listeners: list[Any] = []
    gaz_loads = 0
    seen_gazetteers: list[Any] = []
    sentinel_gaz = MagicMock()
    sentinel_gaz.districts = {"BD3026": object()}

    class _FakeScheduler:
        def add_job(self, func: Any, trigger: str, **kwargs: Any) -> None:
            recorded_jobs[kwargs["id"]] = {"func": func, "trigger": trigger, **kwargs}

        def add_listener(self, cb: Any, mask: int) -> None:
            listeners.append((cb, mask))

        def modify_job(self, job_id: str, **changes: Any) -> None:
            modified_jobs.append((job_id, changes["next_run_time"]))

        def get_jobs(self) -> list[Any]:
            return []

        def start(self) -> None:
            return None

        def shutdown(self, wait: bool = False) -> None:
            return None

    async def _fake_from_db(_session: Any) -> Any:
        nonlocal gaz_loads
        gaz_loads += 1
        return sentinel_gaz

    async def _fake_news(**kwargs: Any) -> dict[str, int]:
        seen_gazetteers.append(("news", kwargs.get("gazetteer"), kwargs.get("stagger_polls")))
        return {"ingested": 0, "processed": 0, "filtered": 0, "failed": 0, "consolidated": 0}

    async def _fake_alerts(**kwargs: Any) -> dict[str, int]:
        seen_gazetteers.append(("alerts", kwargs.get("gazetteer"), None))
        return {"polled_sources": 0}

    stop_ev = asyncio.Event()

    async def _trigger_events_and_stop(self: asyncio.Event) -> bool:
        for cb, _mask in listeners:
            ev_news = MagicMock(job_id="news_pipeline_tick", code=EVENT_JOB_EXECUTED)
            ev_alert = MagicMock(job_id="alert_pipeline_tick", code=EVENT_JOB_EXECUTED)
            cb(ev_news)
            cb(ev_alert)
        return True

    monkeypatch.setattr("app.worker.BgeM3Embedder", lambda *a, **kw: object())
    monkeypatch.setattr("app.worker.LazyTransformerLocationNer", lambda *a, **kw: object())
    monkeypatch.setattr("app.worker.GeoGazetteer.from_db", _fake_from_db)
    monkeypatch.setattr("app.worker.AsyncIOScheduler", _FakeScheduler)
    monkeypatch.setattr("app.worker.run_pipeline_once", _fake_news)
    monkeypatch.setattr("app.worker.run_alert_pipeline_once", _fake_alerts)
    monkeypatch.setattr(asyncio.Event, "wait", _trigger_events_and_stop)

    await worker.run_daemon(interval_minutes=30, alert_interval_minutes=10, stop_event=stop_ev)

    assert gaz_loads == 1
    assert ("news", sentinel_gaz, True) in seen_gazetteers
    assert ("alerts", sentinel_gaz, None) in seen_gazetteers
    assert recorded_jobs["news_pipeline_tick"]["minutes"] == 30
    assert recorded_jobs["alert_pipeline_tick"]["minutes"] == 10
    assert recorded_jobs["news_pipeline_tick"]["kwargs"]["gazetteer"] is sentinel_gaz
    assert recorded_jobs["alert_pipeline_tick"]["kwargs"]["gazetteer"] is sentinel_gaz

    resched_by_id = dict(modified_jobs)
    now = datetime.now(UTC)
    assert "news_pipeline_tick" in resched_by_id
    assert "alert_pipeline_tick" in resched_by_id
    news_next = resched_by_id["news_pipeline_tick"]
    alert_next = resched_by_id["alert_pipeline_tick"]
    assert timedelta(minutes=29) < (news_next - now) <= timedelta(minutes=31)
    assert timedelta(minutes=9) < (alert_next - now) <= timedelta(minutes=11)


@pytest.mark.asyncio
async def test_daemon_state_gates_idle_event_sync_and_hourly_prune(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """daemon_state runs full/prune on boot, skips idle <60m, runs lifecycle+prune >=60m."""
    event_sync_calls: list[bool] = []
    prune_calls: list[bool] = []

    class _DummySession:
        async def __aenter__(self) -> _DummySession:
            return self

        async def __aexit__(self, *_args: Any) -> None:
            return None

        async def execute(self, *_args: Any, **_kwargs: Any) -> Any:
            res = MagicMock()
            res.all.return_value = []
            return res

        async def commit(self) -> None:
            return None

        async def rollback(self) -> None:
            return None

    async def _fake_poll(*_args: Any, **_kwargs: Any) -> list[Any]:
        return []

    async def _fake_sync(
        _session: Any,
        *,
        allow_llm: bool = True,
        lifecycle_only: bool = False,
        commit_before_llm: bool = False,
    ) -> dict[str, int]:
        event_sync_calls.append(lifecycle_only)
        return {
            "attached_clusters": 0,
            "promoted_events": 0,
            "updated_events": 0,
            "retired_events": 0,
        }

    async def _fake_prune(_session: Any) -> dict[str, int]:
        prune_calls.append(True)
        return {
            "cleared_html": 0,
            "pruned_articles": 0,
            "deleted_outbox": 0,
            "pruned_cluster_vectors": 0,
            "deleted_filtered": 0,
        }

    async def _fake_zero_int(*_args: Any, **_kwargs: Any) -> int:
        return 0

    async def _fake_zero_float(*_args: Any, **_kwargs: Any) -> float:
        return 0.0

    async def _fake_noop(*_args: Any, **_kwargs: Any) -> None:
        return None

    fake_gaz = MagicMock()
    fake_gaz.districts = {"BD3026": object()}
    monkeypatch.setattr("app.worker.AsyncSessionLocal", lambda: _DummySession())
    monkeypatch.setattr("app.worker.poll_due_outlets", _fake_poll)
    monkeypatch.setattr("app.worker.sync_developing_events", _fake_sync)
    monkeypatch.setattr("app.worker.prune_stale_storage", _fake_prune)
    monkeypatch.setattr("app.worker.prune_archived_event_vectors", _fake_zero_int)
    monkeypatch.setattr("app.worker.hydrate_model_quota_state", _fake_noop)
    monkeypatch.setattr("app.worker.get_today_llm_spend_usd", _fake_zero_float)
    monkeypatch.setattr("app.worker.build_pair_verifier", lambda: MagicMock())
    monkeypatch.setattr("app.worker.EmbeddingCategoryClassifier.load_default", lambda: None)

    daemon_state: dict[str, float] = {}
    # Pass 1 (boot): runs full event sync + prune
    await worker.run_pipeline_once(
        embedder=MagicMock(active_backend="mock"),
        ner=MagicMock(),
        gazetteer=fake_gaz,
        daemon_state=daemon_state,
    )
    assert event_sync_calls == [False]
    assert len(prune_calls) == 1

    # Pass 2 (idle < 60m later): skips both sync_developing_events and prune
    await worker.run_pipeline_once(
        embedder=MagicMock(active_backend="mock"),
        ner=MagicMock(),
        gazetteer=fake_gaz,
        daemon_state=daemon_state,
    )
    assert event_sync_calls == [False]
    assert len(prune_calls) == 1

    # Pass 3 (idle >= 60m later): runs lifecycle_only=True sync + prune
    daemon_state["last_event_sync_mono"] -= 3601.0
    daemon_state["last_prune_mono"] -= 3601.0
    await worker.run_pipeline_once(
        embedder=MagicMock(active_backend="mock"),
        ner=MagicMock(),
        gazetteer=fake_gaz,
        daemon_state=daemon_state,
    )
    assert event_sync_calls == [False, True]
    assert len(prune_calls) == 2


@pytest.mark.asyncio
async def test_idle_countdown_tracks_real_news_and_alert_schedules_in_tui(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Alert tick finishing must not reset the 30m news countdown in WorkerTuiApp."""
    from app.worker_telemetry import StageEvent
    from app.worker_tui import WorkerTuiApp

    emitted: list[StageEvent] = []
    monkeypatch.setattr("app.worker.emit", lambda ev: emitted.append(ev))

    now = datetime.now(UTC)
    fake_scheduler = MagicMock()
    fake_scheduler.get_jobs.return_value = [
        MagicMock(id="news_pipeline_tick", next_run_time=now + timedelta(seconds=373)),
        MagicMock(id="alert_pipeline_tick", next_run_time=now + timedelta(seconds=600)),
    ]

    worker._emit_idle_countdown(fake_scheduler, 30)
    assert len(emitted) == 1
    ev = emitted[0]
    assert ev.stage == "idle"
    assert ev.next_news_in_s is not None and 370.0 <= ev.next_news_in_s <= 374.0
    assert ev.next_alert_in_s is not None and 597.0 <= ev.next_alert_in_s <= 601.0
    assert "Next news in" in ev.detail and "alerts in" in ev.detail

    gate = asyncio.Event()

    async def _worker_coro(stop_ev: asyncio.Event, _trig_ev: asyncio.Event) -> None:
        gate.set()
        await stop_ev.wait()

    app = WorkerTuiApp(
        worker_coro_factory=_worker_coro,
        mode_label="daemon",
        db_target="localhost:5433",
        embedder_label="onnx_int8",
        daily_budget_usd=2.0,
        log_file=None,
        auto_exit_on_complete=False,
        interval_minutes=30,
        alert_interval_minutes=10,
    )
    async with app.run_test(size=(120, 36)) as pilot:
        await gate.wait()
        app._handle_stage_event(ev)
        app._refresh_clock()
        await pilot.pause()

        assert app._next_tick_at_mono is None
        assert app._next_news_at_mono is not None
        assert app._next_alert_at_mono is not None
        assert app._next_alert_at_mono - app._next_news_at_mono > 200.0
        from textual.widgets import Static

        stage_meta = str(app.query_one("#stage-meta", Static).render())
        assert "Next news in 06:" in stage_meta
        assert "alerts in" in stage_meta
        await app.action_quit()


@pytest.mark.asyncio
async def test_commit_article_chunk_marks_transient_error_and_retries_up_to_3_times(
    seeded_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Transient chunk errors mark 'transient_error' (retry_count += 1) and 'failed' at >= 3."""
    from sqlalchemy.ext.asyncio import AsyncSession

    from app.db.models import NewsArticle

    _ = seeded_db
    now = datetime.now(UTC)
    outlet_id = f"retry-outlet-{uuid.uuid4().hex[:8]}"
    art_id = uuid.uuid4()
    art_two_id = uuid.uuid4()

    try:
        async with AsyncSessionLocal() as session:
            session.add(
                Outlet(
                    id=outlet_id,
                    name_en="Retry Test Outlet",
                    name_bn="রিট্রাই টেস্ট আউটলেট",
                    domain=f"{outlet_id}.example.com",
                    feed_url=f"https://{outlet_id}.example.com/rss.xml",
                    feed_type="rss",
                    language="en",
                    scope="national",
                )
            )
            await session.flush()
            session.add_all(
                [
                    NewsArticle(
                        id=art_id,
                        outlet_id=outlet_id,
                        title="Retry Article 1",
                        title_norm="retry article 1",
                        body="Body text for retry test article 1.",
                        body_norm="body text for retry test article 1.",
                        url=f"https://{outlet_id}.example.com/1",
                        language="en",
                        published_time=now,
                        minhash_sig=b"\x01" * 16,
                        pipeline_status="ingested",
                    ),
                    NewsArticle(
                        id=art_two_id,
                        outlet_id=outlet_id,
                        title="Retry Article 2",
                        title_norm="retry article 2",
                        body="Body text for retry test article 2.",
                        body_norm="body text for retry test article 2.",
                        url=f"https://{outlet_id}.example.com/2",
                        language="en",
                        published_time=now,
                        minhash_sig=b"\x02" * 16,
                        pipeline_status="ingested",
                    ),
                ]
            )
            await session.commit()

        executed_updates: list[str] = []
        orig_execute = AsyncSession.execute

        async def _spy_execute(self: AsyncSession, stmt: Any, *args: Any, **kwargs: Any) -> Any:
            sql_text = str(stmt)
            if "UPDATE NEWS_ARTICLES" in sql_text.upper():
                executed_updates.append(sql_text)
            return await orig_execute(self, stmt, *args, **kwargs)

        monkeypatch.setattr(AsyncSession, "execute", _spy_execute)

        # Attempt 1: ONE bulk UPDATE -> transient_error, retry_count=1
        await worker._mark_articles_failed_safe([art_id, art_two_id])
        assert len(executed_updates) == 1, f"Expected 1 bulk UPDATE, got {len(executed_updates)}"

        async with AsyncSessionLocal() as session:
            db_a1 = await session.get(NewsArticle, art_id)
            db_a2 = await session.get(NewsArticle, art_two_id)
            assert db_a1 is not None and db_a1.pipeline_status == "transient_error"
            assert db_a1.retry_count == 1
            assert db_a2 is not None and db_a2.pipeline_status == "transient_error"
            assert db_a2.retry_count == 1

            # pending_stmt must pick transient_error back up
            pending_stmt = worker._build_pending_articles_stmt()
            picked_ids = {
                row[0].id for row in (await session.execute(pending_stmt)).all()
            }
            assert art_id in picked_ids
            assert art_two_id in picked_ids

        # Attempt 2: transient_error, retry_count=2
        await worker._mark_articles_failed_safe([art_id])
        async with AsyncSessionLocal() as session:
            db_a1 = await session.get(NewsArticle, art_id)
            assert db_a1 is not None and db_a1.pipeline_status == "transient_error"
            assert db_a1.retry_count == 2

        # Attempt 3: retry_count + 1 >= 3 -> failed, no longer picked up
        await worker._mark_articles_failed_safe([art_id])
        async with AsyncSessionLocal() as session:
            db_a1 = await session.get(NewsArticle, art_id)
            assert db_a1 is not None and db_a1.pipeline_status == "failed"
            assert db_a1.retry_count == 3

            pending_stmt = worker._build_pending_articles_stmt()
            picked_ids = {
                row[0].id for row in (await session.execute(pending_stmt)).all()
            }
            assert art_id not in picked_ids
            assert art_two_id in picked_ids
    finally:
        async with AsyncSessionLocal() as cleanup:
            await cleanup.execute(
                delete(NewsArticle).where(NewsArticle.id.in_([art_id, art_two_id]))
            )
            await cleanup.execute(delete(Outlet).where(Outlet.id == outlet_id))
            await cleanup.commit()

