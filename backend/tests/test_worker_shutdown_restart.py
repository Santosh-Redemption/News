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
