"""Unit and lifecycle tests for worker advisory locks, orphan recovery, and shutdown."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest

from app import worker
from app.config import settings


@pytest.mark.asyncio
async def test_advisory_lock_noops_on_non_postgresql_dialect() -> None:
    """WorkerAdvisoryLock must no-op cleanly when engine.dialect.name != 'postgresql'."""
    from app.db.worker_lock import WorkerAdvisoryLock

    executed: list[Any] = []

    class _SqliteEngine:
        dialect = SimpleNamespace(name="sqlite")

        async def connect(self) -> Any:
            executed.append("connect")
            raise AssertionError("connect() must not be called for non-postgresql dialect")

    lock = WorkerAdvisoryLock("news", engine=_SqliteEngine())  # type: ignore[arg-type]
    acquired = await lock.acquire()
    assert acquired is True
    assert executed == []
    await lock.release()
    assert executed == []

    async with WorkerAdvisoryLock("alerts", engine=_SqliteEngine()) as ctx_acquired:  # type: ignore[arg-type]
        assert ctx_acquired is True
    assert executed == []


@pytest.mark.asyncio
async def test_advisory_lock_uses_autocommit_and_blocks_second_holder() -> None:
    """Postgres advisory lock uses AUTOCOMMIT, blocks second holder, and unlocks on exit."""
    from app.db.worker_lock import (
        NEWS_WORKER_LOCK_KEY,
        WorkerAdvisoryLock,
        WorkerLockBusyError,
    )

    held_keys: set[int] = set()
    events: list[tuple[str, Any]] = []

    class _FakeResult:
        def __init__(self, val: Any) -> None:
            self._val = val

        def scalar(self) -> Any:
            return self._val

    class _FakeConn:
        def __init__(self, cid: int) -> None:
            self._cid = cid
            self.autocommit = False
            self.closed = False

        async def execution_options(self, **opts: Any) -> _FakeConn:
            if opts.get("isolation_level") == "AUTOCOMMIT":
                self.autocommit = True
            events.append(("exec_opts", (self._cid, opts)))
            return self

        async def execute(self, stmt: Any, params: dict[str, Any] | None = None) -> _FakeResult:
            sql = str(stmt)
            if "pg_try_advisory_lock" in sql:
                assert self.autocommit is True
                key = int((params or {})["key"])
                events.append(("try_lock", (self._cid, key)))
                if key in held_keys:
                    return _FakeResult(False)
                held_keys.add(key)
                return _FakeResult(True)
            if "pg_advisory_unlock" in sql:
                key = int((params or {})["key"])
                events.append(("unlock", (self._cid, key)))
                held_keys.discard(key)
                return _FakeResult(True)
            return _FakeResult(1)

        async def close(self) -> None:
            self.closed = True
            events.append(("close", self._cid))

    conns: list[_FakeConn] = []

    class _FakePgEngine:
        dialect = SimpleNamespace(name="postgresql")

        async def connect(self) -> _FakeConn:
            c = _FakeConn(len(conns) + 1)
            conns.append(c)
            return c

    eng = _FakePgEngine()

    async with WorkerAdvisoryLock(
        "news",
        engine=eng,  # type: ignore[arg-type]
        heartbeat_interval_s=0.0,
        raise_on_busy=True,
    ) as acquired_1:
        assert acquired_1 is True
        assert NEWS_WORKER_LOCK_KEY in held_keys

        # Second holder with raise_on_busy=False returns False and closes connection.
        async with WorkerAdvisoryLock(
            "news",
            engine=eng,  # type: ignore[arg-type]
            heartbeat_interval_s=0.0,
            raise_on_busy=False,
        ) as acquired_2:
            assert acquired_2 is False
        assert conns[1].closed is True

        # Second holder with raise_on_busy=True raises WorkerLockBusyError.
        with pytest.raises(WorkerLockBusyError):
            async with WorkerAdvisoryLock(
                "news",
                engine=eng,  # type: ignore[arg-type]
                heartbeat_interval_s=0.0,
                raise_on_busy=True,
            ):
                pass  # pragma: no cover
        assert conns[2].closed is True

    # First holder unlocked and closed on exit.
    assert NEWS_WORKER_LOCK_KEY not in held_keys
    assert conns[0].closed is True
    assert ("unlock", (1, NEWS_WORKER_LOCK_KEY)) in events

    # Unlock also happens when the context body raises.
    with pytest.raises(RuntimeError, match="boom"):
        async with WorkerAdvisoryLock(
            "news",
            engine=eng,  # type: ignore[arg-type]
            heartbeat_interval_s=0.0,
            raise_on_busy=True,
        ):
            assert NEWS_WORKER_LOCK_KEY in held_keys
            raise RuntimeError("boom")
    assert NEWS_WORKER_LOCK_KEY not in held_keys
    assert conns[3].closed is True


@pytest.mark.asyncio
async def test_run_daemon_recovers_orphaned_in_progress_summaries_after_acquiring_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """run_daemon acquires advisory locks, recovers orphaned summaries, then runs boot pass."""
    from app.db.worker_lock import WorkerAdvisoryLock

    order: list[str] = []
    seen_news_advisory_held: list[bool | None] = []
    seen_alert_advisory_held: list[bool | None] = []

    class _FakeLock:
        def __init__(self, scope: str, **_kw: Any) -> None:
            self._scope = scope

        async def __aenter__(self) -> bool:
            order.append(f"lock_acquire:{self._scope}")
            return True

        async def __aexit__(self, *_a: Any) -> None:
            order.append(f"lock_release:{self._scope}")

    class _FakeSched:
        def add_listener(self, *_a: Any, **_kw: Any) -> None:
            return None

        def add_job(self, *_a: Any, **_kw: Any) -> None:
            return None

        def get_jobs(self) -> list[Any]:
            return []

        def start(self) -> None:
            return None

        def shutdown(self, wait: bool = False) -> None:
            return None

    class _FakeRecSession:
        async def commit(self) -> None:
            order.append("recover_commit")

    @asynccontextmanager
    async def _fake_session_local():
        yield _FakeRecSession()

    async def _fake_recover(_session: Any, **_kw: Any) -> int:
        order.append("recover_orphans")
        return 3

    async def _fake_from_db(_session: Any) -> Any:
        return SimpleNamespace(districts=[1])

    async def _fake_alerts(**kwargs: Any) -> dict[str, int]:
        order.append("boot_alerts")
        seen_alert_advisory_held.append(kwargs.get("advisory_lock_held"))
        return {}

    async def _fake_news(**kwargs: Any) -> dict[str, int]:
        order.append("boot_news")
        seen_news_advisory_held.append(kwargs.get("advisory_lock_held"))
        stop_ev.set()
        return {}

    stop_ev = asyncio.Event()
    monkeypatch.setattr(worker, "WorkerAdvisoryLock", _FakeLock)
    monkeypatch.setattr(worker, "release_orphaned_in_progress_summaries", _fake_recover)
    monkeypatch.setattr(worker, "AsyncSessionLocal", _fake_session_local)
    monkeypatch.setattr(worker, "AsyncIOScheduler", _FakeSched)
    monkeypatch.setattr(worker, "BgeM3Embedder", lambda *a, **kw: object())
    monkeypatch.setattr(worker, "LazyTransformerLocationNer", lambda *a, **kw: object())
    monkeypatch.setattr(worker.GeoGazetteer, "from_db", _fake_from_db)
    monkeypatch.setattr(worker, "run_alert_pipeline_once", _fake_alerts)
    monkeypatch.setattr(worker, "run_pipeline_once", _fake_news)

    # Silence unused import check when patched.
    assert WorkerAdvisoryLock is not None

    await worker.run_daemon(
        interval_minutes=30,
        alert_interval_minutes=10,
        run_alerts=True,
        stop_event=stop_ev,
    )

    assert order.index("lock_acquire:news") < order.index("recover_orphans")
    assert order.index("recover_orphans") < order.index("recover_commit")
    assert order.index("recover_commit") < order.index("boot_news")
    assert seen_news_advisory_held == [True]
    assert seen_alert_advisory_held == [True]
    assert "lock_release:news" in order
    assert "lock_release:alerts" in order


@pytest.mark.asyncio
async def test_run_daemon_raises_busy_when_another_worker_holds_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Busy advisory lock raises WorkerLockBusyError before running any boot pass."""
    from app.db.worker_lock import WorkerLockBusyError

    boot_called = False

    class _BusyLock:
        def __init__(self, scope: str, *, raise_on_busy: bool = False, **_kw: Any) -> None:
            self._scope = scope
            self._raise_on_busy = raise_on_busy

        async def __aenter__(self) -> bool:
            if self._raise_on_busy:
                raise WorkerLockBusyError(f"{self._scope} busy")
            return False

        async def __aexit__(self, *_a: Any) -> None:
            return None

    async def _fake_news(**_kw: Any) -> dict[str, int]:
        nonlocal boot_called
        boot_called = True
        return {}

    monkeypatch.setattr(worker, "WorkerAdvisoryLock", _BusyLock)
    monkeypatch.setattr(worker, "run_pipeline_once", _fake_news)

    with pytest.raises(WorkerLockBusyError):
        await worker.run_daemon(run_alerts=False, stop_event=asyncio.Event())
    assert boot_called is False


def test_main_exits_2_when_another_worker_holds_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Headless main(['--no-tui']) catches WorkerLockBusyError and exits with status 2."""
    from app.db.worker_lock import WorkerLockBusyError

    async def _busy_async_main(*_a: Any, **_kw: Any) -> None:
        raise WorkerLockBusyError("news worker busy")

    monkeypatch.setattr(worker, "_async_main", _busy_async_main)
    monkeypatch.setattr(worker, "configure_worker_logging", lambda **_kw: None)
    monkeypatch.setattr(settings, "DATABASE_URL", "postgresql+asyncpg://localhost/test")

    with pytest.raises(SystemExit) as exc_info:
        worker.main(["--no-tui"])
    assert exc_info.value.code == 2


@pytest.mark.asyncio
async def test_run_pipeline_once_skips_cleanly_when_advisory_lock_busy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """run_pipeline_once returns zero stats without touching DB when advisory lock is busy."""
    db_touched = False

    class _BusyLock:
        def __init__(self, *_a: Any, **_kw: Any) -> None:
            return None

        async def __aenter__(self) -> bool:
            return False

        async def __aexit__(self, *_a: Any) -> None:
            return None

    def _fail_session_local() -> Any:
        nonlocal db_touched
        db_touched = True
        raise AssertionError("AsyncSessionLocal must not be opened when advisory lock is busy")

    monkeypatch.setattr(worker, "WorkerAdvisoryLock", _BusyLock)
    monkeypatch.setattr(worker, "AsyncSessionLocal", MagicMock(side_effect=_fail_session_local))

    stats = await worker.run_pipeline_once(advisory_lock_held=False)

    assert db_touched is False
    assert stats["ingested"] == 0
    assert stats["processed"] == 0
    assert stats["summarized"] == 0
    assert stats["failed"] == 0


@pytest.mark.asyncio
async def test_run_daemon_boot_pass_cancels_promptly_on_stop_event(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """stop_event cancels an in-flight boot pass promptly and awaits its finally cleanup."""
    import time

    started = asyncio.Event()
    cleanup_done = False

    class _NoopLock:
        def __init__(self, *_a: Any, **_kw: Any) -> None:
            return None

        async def __aenter__(self) -> bool:
            return True

        async def __aexit__(self, *_a: Any) -> None:
            return None

    class _FakeSched:
        def add_listener(self, *_a: Any, **_kw: Any) -> None:
            return None

        def add_job(self, *_a: Any, **_kw: Any) -> None:
            return None

        def get_jobs(self) -> list[Any]:
            return []

        def start(self) -> None:
            return None

        def pause(self) -> None:
            return None

        def shutdown(self, wait: bool = False) -> None:
            return None

    async def _fake_from_db(_session: Any) -> Any:
        return SimpleNamespace(districts=[1])

    async def _slow_boot(**_kw: Any) -> dict[str, int]:
        nonlocal cleanup_done
        started.set()
        try:
            await asyncio.sleep(5.0)
        finally:
            cleanup_done = True
        return {}

    @asynccontextmanager
    async def _noop_session():
        yield SimpleNamespace(commit=lambda: asyncio.sleep(0))

    async def _zero_recover(*_a: Any, **_kw: Any) -> int:
        return 0

    monkeypatch.setattr(worker, "WorkerAdvisoryLock", _NoopLock)
    monkeypatch.setattr(worker, "AsyncSessionLocal", _noop_session)
    monkeypatch.setattr(worker, "release_orphaned_in_progress_summaries", _zero_recover)
    monkeypatch.setattr(worker, "AsyncIOScheduler", _FakeSched)
    monkeypatch.setattr(worker, "BgeM3Embedder", lambda *a, **kw: object())
    monkeypatch.setattr(worker, "LazyTransformerLocationNer", lambda *a, **kw: object())
    monkeypatch.setattr(worker.GeoGazetteer, "from_db", _fake_from_db)
    monkeypatch.setattr(worker, "run_pipeline_once", _slow_boot)

    stop_ev = asyncio.Event()
    t0 = time.monotonic()

    async def _stop_soon() -> None:
        await started.wait()
        await asyncio.sleep(0.15)
        stop_ev.set()

    stopper = asyncio.create_task(_stop_soon())
    try:
        await asyncio.wait_for(
            worker.run_daemon(run_alerts=False, stop_event=stop_ev),
            timeout=2.0,
        )
    finally:
        await asyncio.gather(stopper, return_exceptions=True)

    elapsed = time.monotonic() - t0
    assert elapsed < 1.5
    assert cleanup_done is True


@pytest.mark.asyncio
async def test_run_daemon_scheduled_tick_drains_cleanup_before_engine_dispose(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """In-flight scheduled tick cleanup finishes before _async_main calls engine.dispose()."""
    import time

    tick_started = asyncio.Event()
    cleanup_finished_ts: float | None = None
    engine_dispose_ts: float | None = None
    sched_fn_ref: list[tuple[Any, dict[str, Any]]] = []
    bg_tick: list[asyncio.Task[Any]] = []
    paused = False

    class _NoopLock:
        def __init__(self, *_a: Any, **_kw: Any) -> None:
            return None

        async def __aenter__(self) -> bool:
            return True

        async def __aexit__(self, *_a: Any) -> None:
            return None

    class _FakeSched:
        def add_listener(self, *_a: Any, **_kw: Any) -> None:
            return None

        def add_job(self, fn: Any, *_a: Any, **kw: Any) -> None:
            sched_fn_ref.append((fn, kw.get("kwargs", {})))

        def get_jobs(self) -> list[Any]:
            return []

        def start(self) -> None:
            fn, kwargs = sched_fn_ref[0]
            bg_tick.append(asyncio.create_task(fn(**kwargs)))

        def pause(self) -> None:
            nonlocal paused
            paused = True

        def shutdown(self, wait: bool = False) -> None:
            return None

    pass_count = 0

    async def _boot_then_slow_tick(**_kw: Any) -> dict[str, int]:
        nonlocal pass_count, cleanup_finished_ts
        pass_count += 1
        if pass_count == 1:
            return {}
        tick_started.set()
        try:
            await asyncio.sleep(5.0)
        finally:
            await asyncio.sleep(0.25)
            cleanup_finished_ts = time.monotonic()
        return {}

    async def _fake_from_db(_session: Any) -> Any:
        return SimpleNamespace(districts=[1])

    async def _fake_dispose() -> None:
        nonlocal engine_dispose_ts
        engine_dispose_ts = time.monotonic()

    @asynccontextmanager
    async def _noop_session():
        yield SimpleNamespace(commit=lambda: asyncio.sleep(0))

    async def _zero_recover(*_a: Any, **_kw: Any) -> int:
        return 0

    monkeypatch.setattr(worker, "WorkerAdvisoryLock", _NoopLock)
    monkeypatch.setattr(worker, "AsyncSessionLocal", _noop_session)
    monkeypatch.setattr(worker, "release_orphaned_in_progress_summaries", _zero_recover)
    monkeypatch.setattr(worker, "AsyncIOScheduler", _FakeSched)
    monkeypatch.setattr(worker, "BgeM3Embedder", lambda *a, **kw: object())
    monkeypatch.setattr(worker, "LazyTransformerLocationNer", lambda *a, **kw: object())
    monkeypatch.setattr(worker.GeoGazetteer, "from_db", _fake_from_db)
    monkeypatch.setattr(worker, "run_pipeline_once", _boot_then_slow_tick)
    monkeypatch.setattr(
        worker,
        "engine",
        SimpleNamespace(dialect=SimpleNamespace(name="sqlite"), dispose=_fake_dispose),
    )

    stop_ev = asyncio.Event()
    args = worker._parse_args(["--no-tui", "--skip-alerts"])

    async def _stop_on_tick() -> None:
        await asyncio.wait_for(tick_started.wait(), timeout=2.0)
        stop_ev.set()

    stopper = asyncio.create_task(_stop_on_tick())
    try:
        await asyncio.wait_for(worker._async_main(args, stop_event=stop_ev), timeout=3.0)
    finally:
        await asyncio.gather(stopper, *bg_tick, return_exceptions=True)

    assert paused is True
    assert cleanup_finished_ts is not None
    assert engine_dispose_ts is not None
    assert cleanup_finished_ts <= engine_dispose_ts


@pytest.mark.asyncio
async def test_run_daemon_second_signal_aborts_stuck_drain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Second SIGINT during a stuck drain forces immediate exit (< 1.0s)."""
    import os
    import signal
    import time

    started = asyncio.Event()
    release_stuck = asyncio.Event()

    class _NoopLock:
        def __init__(self, *_a: Any, **_kw: Any) -> None:
            return None

        async def __aenter__(self) -> bool:
            return True

        async def __aexit__(self, *_a: Any) -> None:
            return None

    class _FakeSched:
        def add_listener(self, *_a: Any, **_kw: Any) -> None:
            return None

        def add_job(self, *_a: Any, **_kw: Any) -> None:
            return None

        def get_jobs(self) -> list[Any]:
            return []

        def start(self) -> None:
            return None

        def pause(self) -> None:
            return None

        def shutdown(self, wait: bool = False) -> None:
            return None

    async def _fake_from_db(_session: Any) -> Any:
        return SimpleNamespace(districts=[1])

    async def _stuck_boot(**_kw: Any) -> dict[str, int]:
        started.set()
        # Ignore first CancelledError and simulate a wedged cleanup.
        try:
            await asyncio.sleep(5.0)
        except asyncio.CancelledError:
            try:
                await asyncio.wait_for(release_stuck.wait(), timeout=5.0)
            except asyncio.CancelledError:
                await asyncio.wait_for(release_stuck.wait(), timeout=5.0)
        return {}

    @asynccontextmanager
    async def _noop_session():
        yield SimpleNamespace(commit=lambda: asyncio.sleep(0))

    async def _zero_recover(*_a: Any, **_kw: Any) -> int:
        return 0

    monkeypatch.setattr(worker, "WorkerAdvisoryLock", _NoopLock)
    monkeypatch.setattr(worker, "AsyncSessionLocal", _noop_session)
    monkeypatch.setattr(worker, "release_orphaned_in_progress_summaries", _zero_recover)
    monkeypatch.setattr(worker, "AsyncIOScheduler", _FakeSched)
    monkeypatch.setattr(worker, "BgeM3Embedder", lambda *a, **kw: object())
    monkeypatch.setattr(worker, "LazyTransformerLocationNer", lambda *a, **kw: object())
    monkeypatch.setattr(worker.GeoGazetteer, "from_db", _fake_from_db)
    monkeypatch.setattr(worker, "run_pipeline_once", _stuck_boot)

    sig_t0: float | None = None

    async def _send_two_sigints() -> None:
        nonlocal sig_t0
        await asyncio.wait_for(started.wait(), timeout=2.0)
        sig_t0 = time.monotonic()
        os.kill(os.getpid(), signal.SIGINT)
        await asyncio.sleep(0.15)
        os.kill(os.getpid(), signal.SIGINT)

    sender = asyncio.create_task(_send_two_sigints())
    try:
        await asyncio.wait_for(
            worker.run_daemon(run_alerts=False, stop_event=None, shutdown_drain_timeout_s=10.0),
            timeout=2.0,
        )
    finally:
        release_stuck.set()
        await asyncio.gather(sender, return_exceptions=True)

    assert sig_t0 is not None
    assert (time.monotonic() - sig_t0) < 1.0


@pytest.mark.asyncio
async def test_run_pipeline_once_checks_stop_event_between_chunks_and_saves_dirty_cache(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """stop_event stops processing after current chunk commit and persists dirty .npz cache."""
    from datetime import UTC, datetime
    from pathlib import Path
    from uuid import uuid4

    processed_ids: list[Any] = []
    cache_saved: list[Any] = []
    stop_ev = asyncio.Event()
    commit_calls = 0
    now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)

    outlet = SimpleNamespace(
        id="pa",
        name_en="PA",
        name_bn="পা",
        tier=1,
        scope="national",
        default_language="en",
        base_url="https://example.com",
    )
    articles = [
        SimpleNamespace(
            id=uuid4(),
            outlet_id="pa",
            language="en",
            title=f"Dhaka civic meeting update {i}",
            body=f"Officials discussed Dhaka road repairs and water supply plan item {i}.",
            url=f"https://example.com/{i}",
            rss_categories=[],
            content_type="news",
            is_wire_duplicate=False,
            body_quality="full",
            pipeline_status="pending",
            processing_attempts=0,
            update_count=0,
            published_time=now,
            cluster_id=None,
            minhash_sig=b"",
            title_clean_norm=f"dhaka civic meeting update {i}",
            title_norm=f"dhaka civic meeting update {i}",
            body_norm=f"officials discussed dhaka road repairs and water supply plan item {i}",
            dense_embedding=[0.1] * 4,
            title_embedding=[0.1] * 4,
        )
        for i in range(4)
    ]
    articles_by_id = {a.id: a for a in articles}
    pending_rows = [(a, outlet) for a in articles]

    class _FakeSess:
        is_active = True

        async def __aenter__(self) -> _FakeSess:
            return self

        async def __aexit__(self, *_a: Any) -> None:
            return None

        async def execute(self, stmt: Any, *_a: Any, **_kw: Any) -> Any:
            res = MagicMock()
            if stmt == "PENDING_STMT":
                res.all.return_value = pending_rows
            else:
                res.all.return_value = []
            res.scalars.return_value.all.return_value = []
            res.scalar_one_or_none.return_value = None
            return res

        async def get(self, _model: Any, pk: Any) -> Any:
            return articles_by_id.get(pk)

        def expunge_all(self) -> None:
            return None

        @asynccontextmanager
        async def begin_nested(self):
            yield self

        async def commit(self) -> None:
            return None

        async def rollback(self) -> None:
            return None

        async def flush(self) -> None:
            return None

    class _FakeIndex:
        def __init__(self) -> None:
            self._entries: dict[Any, Any] = {}

        def __len__(self) -> int:
            return 0

        def is_cache_dirty(self, _stem: Any) -> bool:
            return True

        def save_cache(self, stem: Any) -> None:
            cache_saved.append(stem)

        def clear(self) -> None:
            return None

    fake_index = _FakeIndex()

    async def _fake_sync_recent(*_a: Any, **_kw: Any) -> tuple[_FakeIndex, dict[str, int]]:
        return fake_index, {"fetched": 0, "reused": 0, "removed": 0}

    async def _fake_poll(*_a: Any, **_kw: Any) -> list[Any]:
        return []

    async def _fake_process_one(_s: Any, art: Any, *_a: Any, **_kw: Any) -> None:
        processed_ids.append(art.id)
        art.pipeline_status = "completed"

    async def _fake_commit_chunk(*_a: Any, **kw: Any) -> _FakeIndex:
        nonlocal commit_calls
        commit_calls += 1
        stop_ev.set()
        return kw["cluster_index"]

    async def _fake_noop(*_a: Any, **_kw: Any) -> None:
        return None

    async def _fake_zero_int(*_a: Any, **_kw: Any) -> int:
        return 0

    async def _fake_zero_float(*_a: Any, **_kw: Any) -> float:
        return 0.0

    fake_gaz = SimpleNamespace(districts={"BD3026": object()})
    monkeypatch.setattr(settings, "VECTOR_INDEX_CACHE_ENABLED", True)
    monkeypatch.setattr(worker, "_PROCESS_COMMIT_BATCH_SIZE", 2)
    monkeypatch.setattr(worker, "AsyncSessionLocal", lambda: _FakeSess())
    monkeypatch.setattr(worker, "_build_pending_articles_stmt", lambda: "PENDING_STMT")
    monkeypatch.setattr(worker, "poll_due_outlets", _fake_poll)
    monkeypatch.setattr(worker, "hydrate_model_quota_state", _fake_noop)
    monkeypatch.setattr(worker, "get_today_llm_spend_usd", _fake_zero_float)
    monkeypatch.setattr(worker, "build_pair_verifier", lambda: MagicMock())
    monkeypatch.setattr(worker.EmbeddingCategoryClassifier, "load_default", lambda: None)
    monkeypatch.setattr(worker, "_cleanup_filtered_clustered_articles", _fake_zero_int)
    monkeypatch.setattr(worker, "_process_single_article", _fake_process_one)
    monkeypatch.setattr(worker, "_commit_article_chunk", _fake_commit_chunk)
    monkeypatch.setattr(worker.ClusterVectorIndex, "sync_recent", _fake_sync_recent)
    monkeypatch.setattr(
        worker, "vector_index_cache_path", lambda *_a, **_kw: Path("/tmp/fake_cache")
    )

    fake_embedder = MagicMock(active_backend="mock")
    fake_embedder.encode_batch = MagicMock(
        side_effect=lambda texts: [[0.1] * 4 for _ in texts]
    )

    with pytest.raises(asyncio.CancelledError):
        await worker.run_pipeline_once(
            embedder=fake_embedder,
            ner=MagicMock(),
            gazetteer=fake_gaz,  # type: ignore[arg-type]
            cluster_index=fake_index,  # type: ignore[arg-type]
            advisory_lock_held=True,
            stop_event=stop_ev,
        )

    assert commit_calls == 1
    assert len(processed_ids) == 2
    assert cache_saved == [Path("/tmp/fake_cache")]


@pytest.mark.asyncio
async def test_boot_pass_runs_recent_cluster_consolidation_when_touched_empty(
    seeded_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Boot pass consolidates recent non-mock news clusters when touched is empty, once."""
    from datetime import UTC, datetime, timedelta
    from decimal import Decimal
    from uuid import uuid4

    from sqlalchemy import delete

    from app.db.models import NewsCluster
    from app.db.session import AsyncSessionLocal

    now = datetime.now(UTC).replace(microsecond=0)

    def _mk_cluster(*, updated_at: datetime, is_mock: bool = False) -> NewsCluster:
        return NewsCluster(
            id=uuid4(),
            location_precision="National",
            category="civic",
            event_time=updated_at,
            event_time_confidence="fallback",
            published_time=updated_at,
            headline_en="Boot consolidation cluster",
            headline_bn="বুট ক্লাস্টার",
            summary_en="Summary placeholder.",
            summary_bn="সারাংশ।",
            corroboration_index=Decimal("0.50"),
            coverage_breakdown={"unique_original_count": 1},
            fact_attributions=[],
            current_revision_no=1,
            summary_status="llm_ready",
            summary_attempts=0,
            is_seeded_mock=is_mock,
            content_type="news",
            updated_at=updated_at,
        )

    c_recent_1 = _mk_cluster(updated_at=now - timedelta(minutes=15))
    c_recent_2 = _mk_cluster(updated_at=now - timedelta(minutes=45))
    c_old = _mk_cluster(updated_at=now - timedelta(hours=5))
    c_mock = _mk_cluster(updated_at=now - timedelta(minutes=10), is_mock=True)
    all_ids = [c_recent_1.id, c_recent_2.id, c_old.id, c_mock.id]
    consolidation_anchors: list[list[Any]] = []

    async def _fake_poll(*_a: Any, **_kw: Any) -> list[Any]:
        return []

    async def _fake_consolidate(*_a: Any, **kw: Any) -> int:
        consolidation_anchors.append(list(kw.get("anchor_cluster_ids") or []))
        return 0

    async def _fake_noop(*_a: Any, **_kw: Any) -> None:
        return None

    async def _fake_zero_int(*_a: Any, **_kw: Any) -> int:
        return 0

    async def _fake_zero_float(*_a: Any, **_kw: Any) -> float:
        return 0.0

    async def _fake_prune(*_a: Any, **_kw: Any) -> dict[str, int]:
        return {
            "cleared_html": 0,
            "pruned_articles": 0,
            "deleted_outbox": 0,
            "pruned_cluster_vectors": 0,
            "deleted_filtered": 0,
        }

    async def _fake_sync(*_a: Any, **_kw: Any) -> dict[str, int]:
        return {
            "attached_clusters": 0,
            "promoted_events": 0,
            "updated_events": 0,
            "retired_events": 0,
        }

    monkeypatch.setattr(worker, "poll_due_outlets", _fake_poll)
    monkeypatch.setattr(worker, "consolidate_recent_clusters", _fake_consolidate)
    monkeypatch.setattr(worker, "sync_developing_events", _fake_sync)
    monkeypatch.setattr(worker, "prune_stale_storage", _fake_prune)
    monkeypatch.setattr(worker, "prune_archived_event_vectors", _fake_zero_int)
    monkeypatch.setattr(worker, "hydrate_model_quota_state", _fake_noop)
    monkeypatch.setattr(worker, "get_today_llm_spend_usd", _fake_zero_float)
    monkeypatch.setattr(worker, "build_pair_verifier", lambda: MagicMock())
    monkeypatch.setattr(worker.EmbeddingCategoryClassifier, "load_default", lambda: None)

    fake_gaz = SimpleNamespace(districts={"BD3026": object()})
    daemon_state: dict[str, float] = {}
    try:
        async with AsyncSessionLocal() as setup_sess:
            setup_sess.add_all([c_recent_1, c_recent_2, c_old, c_mock])
            await setup_sess.commit()

        # Tick 1 (boot) with 0 pending articles should anchor consolidation on recent clusters.
        await worker.run_pipeline_once(
            embedder=MagicMock(active_backend="mock"),
            ner=MagicMock(),
            gazetteer=fake_gaz,  # type: ignore[arg-type]
            daemon_state=daemon_state,
            advisory_lock_held=True,
        )
        assert len(consolidation_anchors) == 1
        assert c_recent_1.id in consolidation_anchors[0]
        assert c_recent_2.id in consolidation_anchors[0]
        assert c_old.id not in consolidation_anchors[0]
        assert c_mock.id not in consolidation_anchors[0]
        assert daemon_state.get("boot_consolidation_done")

        # Tick 2 with 0 pending articles must skip consolidation.
        await worker.run_pipeline_once(
            embedder=MagicMock(active_backend="mock"),
            ner=MagicMock(),
            gazetteer=fake_gaz,  # type: ignore[arg-type]
            daemon_state=daemon_state,
            advisory_lock_held=True,
        )
        assert len(consolidation_anchors) == 1
    finally:
        async with AsyncSessionLocal() as cleanup:
            await cleanup.execute(delete(NewsCluster).where(NewsCluster.id.in_(all_ids)))
            await cleanup.commit()


@pytest.mark.asyncio
async def test_advisory_lock_heartbeat_reconnects_and_reacquires_after_disconnect() -> None:
    """Heartbeat closes dead conn, opens fresh AUTOCOMMIT conn, and re-acquires advisory lock."""
    from app.db.worker_lock import WorkerAdvisoryLock

    held_keys: set[int] = set()
    events: list[tuple[str, Any]] = []
    hb_ok_on_conn2 = asyncio.Event()

    class _FakeResult:
        def __init__(self, val: Any) -> None:
            self._val = val

        def scalar(self) -> Any:
            return self._val

    class _FakeConn:
        def __init__(self, cid: int) -> None:
            self._cid = cid
            self.autocommit = False
            self.invalidated = False
            self.closed = False
            self.hb_count = 0

        async def execution_options(self, **opts: Any) -> _FakeConn:
            if opts.get("isolation_level") == "AUTOCOMMIT":
                self.autocommit = True
            return self

        async def execute(self, stmt: Any, params: dict[str, Any] | None = None) -> _FakeResult:
            sql = str(stmt)
            if "pg_try_advisory_lock" in sql:
                assert self.autocommit is True
                key = int((params or {})["key"])
                events.append(("try_lock", (self._cid, key)))
                if key in held_keys:
                    return _FakeResult(False)
                held_keys.add(key)
                return _FakeResult(True)
            if "pg_advisory_unlock" in sql:
                key = int((params or {})["key"])
                events.append(("unlock", (self._cid, key)))
                held_keys.discard(key)
                return _FakeResult(True)
            if "SELECT 1" in sql:
                self.hb_count += 1
                events.append(("select_1", (self._cid, self.hb_count)))
                if self._cid == 1:
                    # Simulate server dropping connection (and releasing lock).
                    held_keys.clear()
                    raise RuntimeError(
                        "cannot call PreparedStatement.fetch(): the underlying connection is closed"
                    )
                if self._cid == 2:
                    hb_ok_on_conn2.set()
                return _FakeResult(1)
            return _FakeResult(1)

        async def invalidate(self) -> None:
            self.invalidated = True
            events.append(("invalidate", self._cid))

        async def close(self) -> None:
            self.closed = True
            events.append(("close", self._cid))

    conns: list[_FakeConn] = []

    class _FakePgEngine:
        dialect = SimpleNamespace(name="postgresql")

        async def connect(self) -> _FakeConn:
            c = _FakeConn(len(conns) + 1)
            conns.append(c)
            return c

    async with WorkerAdvisoryLock(
        "alerts",
        engine=_FakePgEngine(),  # type: ignore[arg-type]
        heartbeat_interval_s=0.01,
        raise_on_busy=True,
    ) as acquired:
        assert acquired is True
        await asyncio.wait_for(hb_ok_on_conn2.wait(), timeout=2.0)
        assert len(conns) == 2
        assert conns[0].invalidated is True
        assert conns[0].closed is True
        assert conns[0].hb_count == 1
        assert conns[1].autocommit is True
        assert conns[1].hb_count >= 1
        assert len(held_keys) == 1

    assert held_keys == set()
    assert conns[1].closed is True
    assert any(ev[0] == "try_lock" and ev[1][0] == 2 for ev in events)
    assert any(ev[0] == "unlock" and ev[1][0] == 2 for ev in events)


@pytest.mark.asyncio
async def test_advisory_lock_heartbeat_retries_after_transient_reconnect_error() -> None:
    """Transient connect() error during reconnect retries cleanly on the next heartbeat."""
    from app.db.worker_lock import WorkerAdvisoryLock

    held_keys: set[int] = set()
    connect_attempts = 0
    recovered_hb = asyncio.Event()

    class _FakeResult:
        def __init__(self, val: Any) -> None:
            self._val = val

        def scalar(self) -> Any:
            return self._val

    class _FakeConn:
        def __init__(self, cid: int) -> None:
            self._cid = cid
            self.autocommit = False
            self.closed = False

        async def execution_options(self, **opts: Any) -> _FakeConn:
            if opts.get("isolation_level") == "AUTOCOMMIT":
                self.autocommit = True
            return self

        async def execute(self, stmt: Any, params: dict[str, Any] | None = None) -> _FakeResult:
            sql = str(stmt)
            if "pg_try_advisory_lock" in sql:
                key = int((params or {})["key"])
                held_keys.add(key)
                return _FakeResult(True)
            if "pg_advisory_unlock" in sql:
                key = int((params or {})["key"])
                held_keys.discard(key)
                return _FakeResult(True)
            if "SELECT 1" in sql:
                if self._cid == 1:
                    held_keys.clear()
                    raise RuntimeError("connection dropped")
                recovered_hb.set()
            return _FakeResult(1)

        async def invalidate(self) -> None:
            return None

        async def close(self) -> None:
            self.closed = True

    conns: list[_FakeConn] = []

    class _FlakyPgEngine:
        dialect = SimpleNamespace(name="postgresql")

        async def connect(self) -> _FakeConn:
            nonlocal connect_attempts
            connect_attempts += 1
            if connect_attempts == 2:
                raise OSError("network unreachable")
            c = _FakeConn(len(conns) + 1)
            conns.append(c)
            return c

    lock = WorkerAdvisoryLock(
        "news",
        engine=_FlakyPgEngine(),  # type: ignore[arg-type]
        heartbeat_interval_s=0.01,
        raise_on_busy=True,
    )
    async with lock as acquired:
        assert acquired is True
        await asyncio.wait_for(recovered_hb.wait(), timeout=2.0)
        assert lock.acquired is True
        assert connect_attempts == 3
        assert len(conns) == 2
        assert conns[0].closed is True
        assert len(held_keys) == 1

    assert held_keys == set()
    assert conns[1].closed is True


@pytest.mark.asyncio
async def test_advisory_lock_heartbeat_detects_lock_stolen_and_invokes_callback() -> None:
    """When another worker grabs the lock after disconnect, mark lost and call on_lock_lost."""
    from app.db.worker_lock import WorkerAdvisoryLock

    lost_calls: list[int] = []
    lock_lost_ev = asyncio.Event()

    def _on_lost() -> None:
        lost_calls.append(1)
        lock_lost_ev.set()

    class _FakeResult:
        def __init__(self, val: Any) -> None:
            self._val = val

        def scalar(self) -> Any:
            return self._val

    class _FakeConn:
        def __init__(self, cid: int) -> None:
            self._cid = cid
            self.closed = False

        async def execution_options(self, **_opts: Any) -> _FakeConn:
            return self

        async def execute(self, stmt: Any, _params: dict[str, Any] | None = None) -> _FakeResult:
            sql = str(stmt)
            if "pg_try_advisory_lock" in sql:
                return _FakeResult(self._cid == 1)
            if "SELECT 1" in sql and self._cid == 1:
                raise RuntimeError("connection dropped")
            return _FakeResult(1)

        async def invalidate(self) -> None:
            return None

        async def close(self) -> None:
            self.closed = True

    conns: list[_FakeConn] = []

    class _StolenPgEngine:
        dialect = SimpleNamespace(name="postgresql")

        async def connect(self) -> _FakeConn:
            c = _FakeConn(len(conns) + 1)
            conns.append(c)
            return c

    lock = WorkerAdvisoryLock(
        "alerts",
        engine=_StolenPgEngine(),  # type: ignore[arg-type]
        heartbeat_interval_s=0.01,
        raise_on_busy=True,
        on_lock_lost=_on_lost,
    )
    async with lock as acquired:
        assert acquired is True
        await asyncio.wait_for(lock_lost_ev.wait(), timeout=2.0)
        assert lock.acquired is False
        assert len(lost_calls) == 1
        assert len(conns) == 2
        assert conns[0].closed is True
        assert conns[1].closed is True
        # Heartbeat task should exit cleanly once lock is stolen.
        assert lock._heartbeat_task is not None
        await asyncio.wait_for(lock._heartbeat_task, timeout=2.0)
