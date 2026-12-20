"""Worker integration tests for alert polling isolation, CLI flags, daemon job, and local prior."""

from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import delete, select

from app.db.models import NewsArticle, NewsCluster, Outlet, RealtimeOutbox
from app.db.session import AsyncSessionLocal, engine
from app.pipeline.geocoder import GeocodeResult, GeoGazetteer, NullLocationNer
from app.pipeline.ingest import compute_minhash_bytes
from app.pipeline.normalize import normalize_bangla
from app.worker import (
    _async_main,
    _parse_args,
    run_alert_pipeline_once,
    run_daemon,
    run_pipeline_once,
)

BST = ZoneInfo("Asia/Dhaka")


class _DistinctFakeEmbedder:
    """Deterministic unit-norm 1024-dim embedder producing distinct orthogonal vectors."""

    def __init__(self) -> None:
        self._counter = 100

    def encode(self, texts: list[str]) -> list[list[float]]:
        out: list[list[float]] = []
        for _ in texts:
            vec = [0.0] * 1024
            vec[self._counter % 1024] = 1.0
            self._counter += 1
            out.append(vec)
        return out


def _make_article(
    *,
    outlet_id: str,
    url: str,
    title: str,
    body: str,
    language: str,
    published_time: datetime,
    body_quality: str = "full",
) -> NewsArticle:
    title_norm = normalize_bangla(title)
    body_norm = normalize_bangla(body)
    return NewsArticle(
        id=uuid4(),
        outlet_id=outlet_id,
        url=url,
        title=title,
        title_norm=title_norm,
        body=body,
        body_norm=body_norm,
        body_quality=body_quality,
        rss_categories=[],
        language=language,
        published_time=published_time,
        minhash_sig=compute_minhash_bytes(title_norm, body_norm),
        pipeline_status="ingested",
    )


async def _cleanup_articles_and_clusters(article_ids: list[UUID]) -> None:
    async with AsyncSessionLocal() as session:
        cluster_ids: list[UUID] = []
        if article_ids:
            cluster_ids = list(
                (
                    await session.execute(
                        select(NewsArticle.cluster_id).where(
                            NewsArticle.id.in_(article_ids),
                            NewsArticle.cluster_id.is_not(None),
                        )
                    )
                )
                .scalars()
                .all()
            )
        if cluster_ids:
            str_ids = [str(cid) for cid in cluster_ids]
            await session.execute(
                delete(RealtimeOutbox).where(RealtimeOutbox.payload["id"].astext.in_(str_ids))
            )
        if article_ids:
            await session.execute(delete(NewsArticle).where(NewsArticle.id.in_(article_ids)))
        if cluster_ids:
            await session.execute(delete(NewsCluster).where(NewsCluster.id.in_(cluster_ids)))
        await session.commit()


def test_parse_args_alert_flags() -> None:
    """_parse_args supports --alerts-only and --skip-alerts as mutually exclusive flags."""
    alerts_only_args = _parse_args(["--once", "--alerts-only"])
    assert alerts_only_args.once is True
    assert alerts_only_args.alerts_only is True
    assert alerts_only_args.skip_alerts is False

    skip_alerts_args = _parse_args(["--once", "--skip-alerts"])
    assert skip_alerts_args.once is True
    assert skip_alerts_args.alerts_only is False
    assert skip_alerts_args.skip_alerts is True

    default_args = _parse_args(["--once"])
    assert default_args.once is True
    assert default_args.alerts_only is False
    assert default_args.skip_alerts is False

    with pytest.raises(SystemExit):
        _parse_args(["--once", "--alerts-only", "--skip-alerts"])


@pytest.mark.asyncio
async def test_async_main_forwards_alert_flags(monkeypatch: pytest.MonkeyPatch) -> None:
    """_async_main forwards --alerts-only and --skip-alerts to run_pipeline_once."""
    calls: list[dict[str, Any]] = []

    async def _fake_run_pipeline_once(**kwargs: Any) -> dict[str, int]:
        calls.append(kwargs)
        return {"ingested": 0, "processed": 0, "failed": 0, "consolidated": 0}

    monkeypatch.setattr("app.worker.run_pipeline_once", _fake_run_pipeline_once)

    await _async_main(_parse_args(["--once", "--alerts-only"]))
    await _async_main(_parse_args(["--once", "--skip-alerts"]))

    assert len(calls) == 2
    assert calls[0]["alerts_only"] is True
    assert calls[0]["run_alerts"] is True
    assert calls[1]["alerts_only"] is False
    assert calls[1]["run_alerts"] is False


@pytest.mark.asyncio
async def test_run_alert_pipeline_once_polls_and_commits(
    seeded_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """run_alert_pipeline_once runs poll_due_alert_sources and returns its stats."""
    seen_force_all: list[bool] = []

    async def _fake_poll_alerts(
        session: Any,
        *,
        gazetteer: GeoGazetteer | None = None,
        force_all: bool = False,
        client_factory: Any = None,
    ) -> dict[str, int]:
        seen_force_all.append(force_all)
        return {
            "polled_sources": 3,
            "succeeded_sources": 3,
            "failed_sources": 0,
            "not_modified_sources": 1,
            "upserted_alerts": 4,
            "changed_alerts": 2,
            "expired_alerts": 1,
        }

    monkeypatch.setattr("app.worker.poll_due_alert_sources", _fake_poll_alerts)
    stats = await run_alert_pipeline_once(force_all=True)

    assert seen_force_all == [True]
    assert stats["polled_sources"] == 3
    assert stats["upserted_alerts"] == 4
    assert stats["changed_alerts"] == 2
    assert stats["expired_alerts"] == 1
    await engine.dispose()


@pytest.mark.asyncio
async def test_run_pipeline_once_alerts_only_skips_news_ingestion(
    seeded_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """run_pipeline_once(alerts_only=True) polls alerts without calling poll_due_outlets."""
    alert_calls: list[bool] = []

    async def _fake_poll_alerts(
        session: Any,
        *,
        gazetteer: GeoGazetteer | None = None,
        force_all: bool = False,
        client_factory: Any = None,
    ) -> dict[str, int]:
        alert_calls.append(force_all)
        return {
            "polled_sources": 2,
            "succeeded_sources": 2,
            "failed_sources": 0,
            "not_modified_sources": 0,
            "upserted_alerts": 3,
            "changed_alerts": 2,
            "expired_alerts": 1,
        }

    async def _fail_if_called(*args: Any, **kwargs: Any) -> list[UUID]:
        raise AssertionError("poll_due_outlets must not be called when alerts_only=True")

    monkeypatch.setattr("app.worker.poll_due_alert_sources", _fake_poll_alerts)
    monkeypatch.setattr("app.worker.poll_due_outlets", _fail_if_called)

    try:
        stats = await run_pipeline_once(alerts_only=True)
        assert alert_calls == [False]
        assert stats["ingested"] == 0
        assert stats["processed"] == 0
        assert stats["failed"] == 0
        assert stats["alerts_polled"] == 2
        assert stats["alerts_upserted"] == 3
        assert stats["alerts_changed"] == 2
        assert stats["alerts_expired"] == 1
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_run_pipeline_once_isolates_alert_poller_exception(
    seeded_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """run_pipeline_once(run_alerts=True) isolates alert errors so news finishes cleanly."""
    monkeypatch.setattr("app.pipeline.summarizer.settings.LLM_API_KEY", "")

    async def _failing_alert_poll(*args: Any, **kwargs: Any) -> dict[str, int]:
        raise RuntimeError("simulated alert source crash")

    async def _no_news_poll(*args: Any, **kwargs: Any) -> list[UUID]:
        return []

    monkeypatch.setattr("app.worker.poll_due_alert_sources", _failing_alert_poll)
    monkeypatch.setattr("app.worker.poll_due_outlets", _no_news_poll)

    tag = uuid4().hex[:8]
    now_bst = datetime.now(BST)
    art = _make_article(
        outlet_id="prothom-alo",
        url=f"https://www.prothomalo.com/bangladesh/test-alert-iso-{tag}",
        title=f"সিলেটে জলাবদ্ধতা নিরসনে উদ্যোগ {tag}",
        body=(
            "সিলেট নগরীর নিচু এলাকায় জলাবদ্ধতা নিরসনে খাল খনন ও ড্রেনেজ সংস্কার কাজ "
            "শুরু হয়েছে বলে জানিয়েছেন সংশ্লিষ্ট কর্মকর্তারা।"
        ),
        language="bn",
        published_time=now_bst,
    )
    article_ids = [art.id]

    try:
        async with AsyncSessionLocal() as session:
            session.add(art)
            await session.commit()

        stats = await run_pipeline_once(
            embedder=_DistinctFakeEmbedder(),
            ner=NullLocationNer(),
            run_alerts=True,
        )
        assert stats["processed"] >= 1
        assert stats["failed"] == 0

        async with AsyncSessionLocal() as session:
            db_art = await session.get(NewsArticle, art.id)
            assert db_art is not None
            assert db_art.pipeline_status == "completed"
            assert db_art.cluster_id is not None
    finally:
        await _cleanup_articles_and_clusters(article_ids)
        await engine.dispose()


@pytest.mark.asyncio
async def test_run_pipeline_once_local_outlet_passes_district_prior_to_geocoder(
    seeded_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Local outlets pass tie-breaker-only prior; zero-place headline stays National."""
    monkeypatch.setattr("app.pipeline.summarizer.settings.LLM_API_KEY", "")

    async def _no_alerts(*args: Any, **kwargs: Any) -> dict[str, int]:
        return {
            "polled_sources": 0,
            "succeeded_sources": 0,
            "failed_sources": 0,
            "not_modified_sources": 0,
            "upserted_alerts": 0,
            "changed_alerts": 0,
            "expired_alerts": 0,
        }

    async def _no_news_poll(*args: Any, **kwargs: Any) -> list[UUID]:
        return []

    monkeypatch.setattr("app.worker.poll_due_alert_sources", _no_alerts)
    monkeypatch.setattr("app.worker.poll_due_outlets", _no_news_poll)

    observed_priors: list[tuple[str, str | None]] = []
    orig_geocode = GeoGazetteer.geocode

    def _spy_geocode(
        self: GeoGazetteer,
        title: str,
        body: str,
        *,
        language: str = "bn",
        ner: Any = None,
        outlet_district_id: str | None = None,
    ) -> GeocodeResult:
        observed_priors.append((title, outlet_district_id))
        return orig_geocode(
            self,
            title,
            body,
            language=language,
            ner=ner,
            outlet_district_id=outlet_district_id,
        )

    monkeypatch.setattr(GeoGazetteer, "geocode", _spy_geocode)

    tag = uuid4().hex[:8]
    now_bst = datetime.now(BST)

    async with AsyncSessionLocal() as session:
        local_outlet = await session.get(Outlet, "dainik-majlumer-kantha")
        assert local_outlet is not None
        assert local_outlet.scope == "local"
        assert local_outlet.district_id == "BD3093"

        national_outlet = await session.get(Outlet, "prothom-alo")
        assert national_outlet is not None
        assert national_outlet.scope == "national"

    local_title = f"বাজারে নিত্যপণ্যের দাম বৃদ্ধি, ক্রেতাদের ভোগান্তি {tag}"
    local_art = _make_article(
        outlet_id="dainik-majlumer-kantha",
        url=f"https://www.mozlumerkontha.com/news/test-local-prior-{tag}",
        title=local_title,
        body="ব্যবসায়ীরা জানিয়েছেন সরবরাহ কম থাকায় নিত্যপ্রয়োজনীয় পণ্যের দাম বেড়েছে।",
        language="bn",
        published_time=now_bst,
    )
    national_title = f"জাতীয় অর্থনীতিতে রপ্তানি আয়ে নতুন গতি {tag}"
    national_art = _make_article(
        outlet_id="prothom-alo",
        url=f"https://www.prothomalo.com/business/test-national-prior-{tag}",
        title=national_title,
        body="সংশ্লিষ্ট বিশ্লেষকরা জানিয়েছেন রপ্তানি খাতে প্রবৃদ্ধির ধারা বজায় রয়েছে।",
        language="bn",
        published_time=now_bst,
    )
    article_ids = [local_art.id, national_art.id]

    try:
        async with AsyncSessionLocal() as session:
            session.add_all([local_art, national_art])
            await session.commit()

        stats = await run_pipeline_once(
            embedder=_DistinctFakeEmbedder(),
            ner=NullLocationNer(),
            run_alerts=True,
        )
        assert stats["processed"] >= 2
        assert stats["failed"] == 0

        assert (local_title, "BD3093") in observed_priors
        assert (national_title, None) in observed_priors

        async with AsyncSessionLocal() as session:
            db_local = await session.get(NewsArticle, local_art.id)
            assert db_local is not None
            assert db_local.pipeline_status == "completed"
            assert db_local.primary_district_id is None
            assert db_local.extracted_district_ids == []
            assert db_local.cluster_id is not None

            local_cluster = await session.get(NewsCluster, db_local.cluster_id)
            assert local_cluster is not None
            assert local_cluster.location_precision == "National"
            assert local_cluster.district_id is None
            assert local_cluster.geom is None

            db_nat = await session.get(NewsArticle, national_art.id)
            assert db_nat is not None
            assert db_nat.primary_district_id is None
            assert db_nat.cluster_id is not None

            nat_cluster = await session.get(NewsCluster, db_nat.cluster_id)
            assert nat_cluster is not None
            assert nat_cluster.location_precision == "National"
            assert nat_cluster.district_id is None
    finally:
        await _cleanup_articles_and_clusters(article_ids)
        await engine.dispose()


@pytest.mark.asyncio
async def test_run_daemon_registers_independent_alert_pipeline_tick(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """run_daemon registers both news_pipeline_tick and alert_pipeline_tick APScheduler jobs."""
    recorded_jobs: dict[str, dict[str, Any]] = {}

    class _FakeScheduler:
        def add_job(self, func: Any, trigger: str, **kwargs: Any) -> None:
            recorded_jobs[kwargs["id"]] = {"func": func, "trigger": trigger, **kwargs}

        def start(self) -> None:
            return None

        def shutdown(self, wait: bool = False) -> None:
            return None

    async def _noop_news(*args: Any, **kwargs: Any) -> dict[str, int]:
        return {"ingested": 0, "processed": 0, "failed": 0, "consolidated": 0}

    alert_calls = 0

    async def _noop_alerts(*args: Any, **kwargs: Any) -> dict[str, int]:
        nonlocal alert_calls
        alert_calls += 1
        return {"polled_sources": 0}

    async def _immediate_wait(self: asyncio.Event) -> bool:
        return True

    monkeypatch.setattr("app.worker.BgeM3Embedder", lambda *a, **kw: object())
    monkeypatch.setattr("app.worker.LazyTransformerLocationNer", lambda *a, **kw: object())
    monkeypatch.setattr("app.worker.AsyncIOScheduler", _FakeScheduler)
    monkeypatch.setattr("app.worker.run_pipeline_once", _noop_news)
    monkeypatch.setattr("app.worker.run_alert_pipeline_once", _noop_alerts)
    monkeypatch.setattr(asyncio.Event, "wait", _immediate_wait)

    try:
        await run_daemon(interval_minutes=5)
    finally:
        await engine.dispose()

    assert "news_pipeline_tick" in recorded_jobs
    assert "alert_pipeline_tick" in recorded_jobs
    alert_calls_before_sched = alert_calls
    await recorded_jobs["alert_pipeline_tick"]["func"](
        **recorded_jobs["alert_pipeline_tick"]["kwargs"]
    )
    assert alert_calls == alert_calls_before_sched + 1
    assert recorded_jobs["news_pipeline_tick"]["kwargs"]["run_alerts"] is False
    assert recorded_jobs["news_pipeline_tick"]["misfire_grace_time"] == 60
    assert recorded_jobs["alert_pipeline_tick"]["misfire_grace_time"] == 60


@pytest.mark.asyncio
async def test_run_daemon_starts_scheduler_after_initial_pass_and_skips_overlapping_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Initial startup passes complete before scheduler.start(), and overlapping news runs skip."""
    from app import worker

    call_order: list[str] = []

    class _FakeScheduler:
        def add_job(self, func: Any, trigger: str, **kwargs: Any) -> None:
            call_order.append(f"add_job:{kwargs['id']}")

        def start(self) -> None:
            call_order.append("scheduler.start")

        def shutdown(self, wait: bool = False) -> None:
            call_order.append("scheduler.shutdown")

    async def _startup_news(*args: Any, **kwargs: Any) -> dict[str, int]:
        call_order.append("initial_news")
        return {"ingested": 0, "processed": 0, "failed": 0, "consolidated": 0}

    async def _startup_alerts(*args: Any, **kwargs: Any) -> dict[str, int]:
        call_order.append("initial_alerts")
        return {"polled_sources": 0}

    stop_ev = asyncio.Event()
    stop_ev.set()  # Won't start scheduler if already set; test non-set path via mocked wait.
    stop_ev2 = asyncio.Event()

    async def _immediate_wait(self: asyncio.Event) -> bool:
        return True

    monkeypatch.setattr("app.worker.BgeM3Embedder", lambda *a, **kw: object())
    monkeypatch.setattr("app.worker.LazyTransformerLocationNer", lambda *a, **kw: object())
    monkeypatch.setattr("app.worker.AsyncIOScheduler", _FakeScheduler)
    monkeypatch.setattr("app.worker.run_pipeline_once", _startup_news)
    monkeypatch.setattr("app.worker.run_alert_pipeline_once", _startup_alerts)
    monkeypatch.setattr(asyncio.Event, "wait", _immediate_wait)

    try:
        await run_daemon(interval_minutes=5, stop_event=stop_ev2)
    finally:
        await engine.dispose()

    assert call_order.index("initial_alerts") < call_order.index("scheduler.start")
    assert call_order.index("initial_news") < call_order.index("scheduler.start")
    assert call_order[-1] == "scheduler.shutdown"

    # Also verify single-flight lock inside real run_pipeline_once skips concurrent call.
    monkeypatch.undo()
    entered = asyncio.Event()
    release = asyncio.Event()
    unlocked_calls = 0

    async def _slow_impl(**kwargs: Any) -> dict[str, int]:
        nonlocal unlocked_calls
        unlocked_calls += 1
        entered.set()
        await release.wait()
        return {"ingested": 1, "processed": 1, "filtered": 0, "failed": 0, "consolidated": 0}

    monkeypatch.setattr(worker, "_run_pipeline_once_unlocked", _slow_impl)
    t1 = asyncio.create_task(worker.run_pipeline_once())
    await entered.wait()
    overlap_stats = await worker.run_pipeline_once()
    assert overlap_stats["ingested"] == 0
    assert overlap_stats["processed"] == 0
    release.set()
    first_stats = await t1
    assert first_stats["ingested"] == 1
    assert unlocked_calls == 1


@pytest.mark.asyncio
async def test_run_daemon_survives_boot_and_trigger_exceptions(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Boot and manual trigger exceptions are logged without crashing run_daemon."""
    from app import worker

    events: list[str] = []
    modified_jobs: list[str] = []
    stop_ev = asyncio.Event()
    trig_ev = asyncio.Event()

    class _FakeScheduler:
        def add_job(self, func: Any, trigger: str, **kwargs: Any) -> None:
            events.append(f"add_job:{kwargs['id']}")

        def start(self) -> None:
            events.append("scheduler.start")

        def shutdown(self, wait: bool = False) -> None:
            events.append("scheduler.shutdown")

        def modify_job(self, job_id: str, **kwargs: Any) -> None:
            modified_jobs.append(job_id)

        def get_jobs(self) -> list[Any]:
            return []

    alert_calls = 0
    news_calls = 0

    async def _flaky_alerts(*args: Any, **kwargs: Any) -> dict[str, int]:
        nonlocal alert_calls
        alert_calls += 1
        events.append(f"alerts:{alert_calls}")
        if alert_calls in (1, 2):
            raise RuntimeError(f"alerts boom {alert_calls}")
        return {"polled_sources": 1}

    async def _flaky_news(*args: Any, **kwargs: Any) -> dict[str, int]:
        nonlocal news_calls
        news_calls += 1
        events.append(f"news:{news_calls}")
        if news_calls in (1, 2):
            raise RuntimeError(f"news boom {news_calls}")
        return {"ingested": 0, "processed": 0, "failed": 0, "consolidated": 0}

    monkeypatch.setattr("app.worker.BgeM3Embedder", lambda *a, **kw: object())
    monkeypatch.setattr("app.worker.LazyTransformerLocationNer", lambda *a, **kw: object())
    monkeypatch.setattr("app.worker.AsyncIOScheduler", _FakeScheduler)
    monkeypatch.setattr("app.worker.run_alert_pipeline_once", _flaky_alerts)
    monkeypatch.setattr("app.worker.run_pipeline_once", _flaky_news)

    caplog.set_level("ERROR", logger="app.worker")
    daemon_task = asyncio.create_task(
        run_daemon(interval_minutes=5, stop_event=stop_ev, trigger_event=trig_ev)
    )

    async def _wait_for(predicate: Any) -> None:
        for _ in range(100):
            if predicate():
                return
            await asyncio.sleep(0.01)
        raise AssertionError(f"Timed out waiting for condition; events={events}")

    try:
        # Boot passes both failed, yet scheduler still started.
        await _wait_for(lambda: "scheduler.start" in events)
        assert "alerts:1" in events
        assert "news:1" in events

        # Trigger #1: both raise, daemon survives.
        modified_jobs.clear()
        trig_ev.set()
        await _wait_for(lambda: news_calls >= 2)
        await asyncio.sleep(0.02)
        assert not daemon_task.done()
        assert "alert_pipeline_tick" not in modified_jobs
        assert "news_pipeline_tick" not in modified_jobs

        # Trigger #2: news lock already held -> skip rescheduling news_pipeline_tick.
        modified_jobs.clear()
        news_lock = worker._get_news_pipeline_lock()
        await news_lock.acquire()
        try:
            trig_ev.set()
            await _wait_for(lambda: news_calls >= 3)
            await asyncio.sleep(0.02)
        finally:
            news_lock.release()
        assert "alert_pipeline_tick" in modified_jobs
        assert "news_pipeline_tick" not in modified_jobs

        # Trigger #3: both succeed cleanly with unlocked news lock -> both reschedule.
        modified_jobs.clear()
        trig_ev.set()
        await _wait_for(lambda: news_calls >= 4)
        await asyncio.sleep(0.02)
        assert "alert_pipeline_tick" in modified_jobs
        assert "news_pipeline_tick" in modified_jobs
    finally:
        stop_ev.set()
        await asyncio.wait_for(daemon_task, timeout=2.0)
        await engine.dispose()

    assert "alerts boom 1" in caplog.text
    assert "news boom 1" in caplog.text
    assert "alerts boom 2" in caplog.text
    assert "news boom 2" in caplog.text
    assert events[-1] == "scheduler.shutdown"


@pytest.mark.asyncio
async def test_run_alert_pipeline_once_skips_overlapping_call_with_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Concurrent run_alert_pipeline_once calls are serialized by _get_alert_pipeline_lock()."""
    from app import worker

    assert hasattr(worker, "_get_alert_pipeline_lock")

    class _FakeSession:
        async def __aenter__(self) -> _FakeSession:
            return self

        async def __aexit__(self, *exc: Any) -> None:
            return None

        async def commit(self) -> None:
            return None

        async def rollback(self) -> None:
            return None

    async def _fake_hydrate(*args: Any, **kwargs: Any) -> None:
        return None

    async def _fake_spend(*args: Any, **kwargs: Any) -> float:
        return 0.0

    entered = asyncio.Event()
    release = asyncio.Event()
    poll_calls = 0

    async def _slow_poll(*args: Any, **kwargs: Any) -> dict[str, int]:
        nonlocal poll_calls
        poll_calls += 1
        entered.set()
        await release.wait()
        return {
            "polled_sources": 2,
            "succeeded_sources": 2,
            "failed_sources": 0,
            "not_modified_sources": 0,
            "upserted_alerts": 3,
            "changed_alerts": 1,
            "expired_alerts": 0,
        }

    monkeypatch.setattr(worker, "AsyncSessionLocal", lambda: _FakeSession())
    monkeypatch.setattr(worker, "hydrate_model_quota_state", _fake_hydrate)
    monkeypatch.setattr(worker, "get_today_llm_spend_usd", _fake_spend)
    monkeypatch.setattr(worker, "poll_due_alert_sources", _slow_poll)

    t1 = asyncio.create_task(worker.run_alert_pipeline_once())
    await entered.wait()
    overlap_stats = await worker.run_alert_pipeline_once()
    assert overlap_stats["polled_sources"] == 0
    assert overlap_stats["upserted_alerts"] == 0

    release.set()
    first_stats = await t1
    assert first_stats["polled_sources"] == 2
    assert first_stats["upserted_alerts"] == 3
    assert poll_calls == 1
