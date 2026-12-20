"""Regression tests for asyncpg TCP keepalive, pool config, and detached Outlet snapshots."""

from __future__ import annotations

import socket
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import numpy as np
import pytest
from sqlalchemy import delete, func, select
from sqlalchemy import inspect as sa_inspect

from app import worker
from app.db.models import (
    ClusterRevision,
    NewsArticle,
    NewsCluster,
    Outlet,
    RealtimeOutbox,
)
from app.db.session import (
    DB_POOL_RECYCLE_SECONDS,
    TCP_KEEPCNT,
    TCP_KEEPIDLE_SECONDS,
    TCP_KEEPINTVL_SECONDS,
    TCP_USER_TIMEOUT_MS,
    AsyncSessionLocal,
    _configure_asyncpg_tcp_keepalive,
    engine,
)
from app.pipeline.geocoder import GeoGazetteer, NullLocationNer
from app.pipeline.ingest import compute_minhash_bytes


def _unit_vec(dim: int, idx: int) -> list[float]:
    arr = np.zeros(dim, dtype=np.float32)
    arr[idx] = 1.0
    return arr.tolist()


def test_engine_pool_hardening_defaults() -> None:
    """Engine pool should recycle before Azure 240s idle drop and prefer warm LIFO sockets."""
    assert engine.pool._recycle == DB_POOL_RECYCLE_SECONDS
    assert engine.pool._recycle == 180
    assert engine.pool._pool.use_lifo is True
    assert engine.pool._pre_ping is True
    assert engine.pool._pool.maxsize == 4
    assert engine.pool._max_overflow == 4


@pytest.mark.asyncio
async def test_worker_session_sets_idle_in_transaction_timeout() -> None:
    """Worker DB sessions must enforce a non-zero idle_in_transaction_session_timeout."""
    from sqlalchemy import text

    try:
        async with AsyncSessionLocal() as session:
            val = (
                await session.execute(text("SHOW idle_in_transaction_session_timeout"))
            ).scalar_one()
            assert val != "0"
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_live_asyncpg_socket_has_keepalive_and_user_timeout() -> None:
    """New asyncpg TCP sockets against Postgres must enable keepalive and TCP_USER_TIMEOUT."""
    try:
        async with engine.connect() as conn:
            raw = await conn.get_raw_connection()
            driver_conn = getattr(raw, "driver_connection", None) or getattr(
                raw, "_connection", None
            )
            transport = getattr(driver_conn, "_transport", None)
            assert transport is not None
            sock = transport.get_extra_info("socket")
            assert sock is not None
            assert sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE) != 0
            if hasattr(socket, "TCP_KEEPIDLE"):
                assert (
                    sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE)
                    == TCP_KEEPIDLE_SECONDS
                )
            if hasattr(socket, "TCP_KEEPINTVL"):
                assert (
                    sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL)
                    == TCP_KEEPINTVL_SECONDS
                )
            if hasattr(socket, "TCP_KEEPCNT"):
                assert sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT) == TCP_KEEPCNT
            if hasattr(socket, "TCP_USER_TIMEOUT"):
                assert (
                    sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_USER_TIMEOUT)
                    == TCP_USER_TIMEOUT_MS
                )
    finally:
        await engine.dispose()


def test_configure_asyncpg_tcp_keepalive_tolerates_edge_cases() -> None:
    """Connect listener must tolerate missing transport, Unix sockets, and setsockopt OSErrors."""
    # 1. Missing transport / driver_connection
    _configure_asyncpg_tcp_keepalive(SimpleNamespace(), None)
    _configure_asyncpg_tcp_keepalive(
        SimpleNamespace(driver_connection=SimpleNamespace(_transport=None)),
        None,
    )

    # 2. Non-IP socket (e.g. AF_UNIX) should be skipped without calling setsockopt
    class _UnixSock:
        family = getattr(socket, "AF_UNIX", -1)

        def setsockopt(self, *_args: Any) -> None:
            raise AssertionError("setsockopt should not be called for AF_UNIX")

    _configure_asyncpg_tcp_keepalive(
        SimpleNamespace(
            driver_connection=SimpleNamespace(
                _transport=SimpleNamespace(get_extra_info=lambda _k: _UnixSock())
            )
        ),
        None,
    )

    # 3. IPv4 socket raising OSError on setsockopt must not propagate
    calls: list[tuple[int, int, int]] = []

    class _FailingIpSock:
        family = socket.AF_INET

        def setsockopt(self, level: int, optname: int, value: int) -> None:
            calls.append((level, optname, value))
            raise OSError("simulated unsupported socket option")

    _configure_asyncpg_tcp_keepalive(
        SimpleNamespace(
            driver_connection=SimpleNamespace(
                _transport=SimpleNamespace(get_extra_info=lambda _k: _FailingIpSock())
            )
        ),
        None,
    )
    assert len(calls) >= 1


@pytest.mark.asyncio
async def test_snapshot_detached_outlet_survives_rollback_and_passes_stubs(
    seeded_db: None,
) -> None:
    """_snapshot_detached_outlet must survive session rollback and leave non-ORM stubs intact."""
    stub = SimpleNamespace(id="stub", name_en="Stub")
    assert worker._snapshot_detached_outlet(stub) is stub  # type: ignore[arg-type]

    outlet_id = f"snap-outlet-{uuid4().hex[:8]}"
    outlet = Outlet(
        id=outlet_id,
        name_en="Snapshot Outlet",
        name_bn="স্ন্যাপশট আউটলেট",
        domain=f"{outlet_id}.example.com",
        feed_url=f"https://{outlet_id}.example.com/rss.xml",
        feed_type="rss",
        language="en",
        scope="national",
    )
    try:
        async with AsyncSessionLocal() as session:
            session.add(outlet)
            await session.commit()

        async with AsyncSessionLocal() as session:
            loaded = await session.get(Outlet, outlet_id)
            assert loaded is not None
            snap = worker._snapshot_detached_outlet(loaded)
            assert sa_inspect(snap).session is None
            await session.rollback()
            assert snap.id == outlet_id
            assert snap.name_en == "Snapshot Outlet"
            assert snap.domain == f"{outlet_id}.example.com"
            assert snap.scope == "national"
            assert snap.district_id is None
    finally:
        async with AsyncSessionLocal() as cleanup:
            await cleanup.execute(delete(Outlet).where(Outlet.id == outlet_id))
            await cleanup.commit()


@pytest.mark.asyncio
async def test_run_pipeline_once_does_not_open_concurrent_nested_session(
    seeded_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """run_pipeline_once must snapshot outlets in-memory without nested AsyncSessionLocal."""
    now = datetime.now(UTC)
    outlet_id = f"no-nested-{uuid4().hex[:8]}"
    outlet = Outlet(
        id=outlet_id,
        name_en="No Nested Session Outlet",
        name_bn="নেস্টেড সেশন নেই",
        domain=f"{outlet_id}.example.com",
        feed_url=f"https://{outlet_id}.example.com/rss.xml",
        feed_type="rss",
        language="en",
        scope="national",
    )
    title = "Traffic incident reported near Farmgate in Dhaka"
    body = "Police cleared traffic near Farmgate in Dhaka after a minor collision."
    article = NewsArticle(
        id=uuid4(),
        outlet_id=outlet_id,
        title=title,
        title_norm=title.lower(),
        body=body,
        body_norm=body.lower(),
        url=f"https://{outlet_id}.example.com/news/{uuid4().hex}",
        language="en",
        published_time=now,
        minhash_sig=compute_minhash_bytes(title.lower(), body.lower()),
        extracted_district_ids=[],
        pipeline_status="ingested",
    )
    created_cluster_ids: list[Any] = []
    max_outbox_seq = 0

    class _FakeEmbedder:
        def encode(self, texts: list[str], **_kwargs: Any) -> np.ndarray:
            return np.asarray([_unit_vec(1024, 5) for _ in texts], dtype=np.float32)

    async with AsyncSessionLocal() as session:
        max_outbox_seq = int(
            (await session.execute(select(func.coalesce(func.max(RealtimeOutbox.seq), 0)))).scalar()
            or 0
        )
        session.add(outlet)
        await session.flush()
        session.add(article)
        await session.commit()

    real_session_factory = worker.AsyncSessionLocal
    active_sessions = 0
    max_concurrent_sessions = 0

    class _TrackedSessionCtx:
        def __init__(self) -> None:
            self._inner = real_session_factory()

        async def __aenter__(self) -> Any:
            nonlocal active_sessions, max_concurrent_sessions
            active_sessions += 1
            max_concurrent_sessions = max(max_concurrent_sessions, active_sessions)
            return await self._inner.__aenter__()

        async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> Any:
            nonlocal active_sessions
            try:
                return await self._inner.__aexit__(exc_type, exc, tb)
            finally:
                active_sessions -= 1

    async def _no_poll(*_args: Any, **_kwargs: Any) -> list[Any]:
        return []

    async def _no_prune(_session: Any) -> dict[str, int]:
        return {}

    gazetteer = GeoGazetteer([], [], [], [])

    monkeypatch.setattr(worker, "AsyncSessionLocal", _TrackedSessionCtx)
    monkeypatch.setattr(worker, "poll_due_outlets", _no_poll)
    monkeypatch.setattr(worker, "prune_stale_storage", _no_prune)

    try:
        stats = await worker.run_pipeline_once(
            embedder=_FakeEmbedder(),  # type: ignore[arg-type]
            ner=NullLocationNer(),
            gazetteer=gazetteer,
            run_alerts=False,
        )
        assert stats["processed"] >= 1
        assert max_concurrent_sessions <= 1

        async with AsyncSessionLocal() as check_session:
            db_art = await check_session.get(NewsArticle, article.id)
            assert db_art is not None
            assert db_art.pipeline_status == "completed"
            if db_art.cluster_id is not None:
                created_cluster_ids.append(db_art.cluster_id)
    finally:
        async with AsyncSessionLocal() as cleanup:
            await cleanup.execute(delete(NewsArticle).where(NewsArticle.id == article.id))
            if created_cluster_ids:
                await cleanup.execute(
                    delete(ClusterRevision).where(
                        ClusterRevision.cluster_id.in_(created_cluster_ids)
                    )
                )
                await cleanup.execute(
                    delete(NewsCluster).where(NewsCluster.id.in_(created_cluster_ids))
                )
            await cleanup.execute(delete(Outlet).where(Outlet.id == outlet_id))
            await cleanup.execute(
                delete(RealtimeOutbox).where(RealtimeOutbox.seq > max_outbox_seq)
            )
            await cleanup.commit()


@pytest.mark.asyncio
async def test_mark_articles_transient_or_failed_never_regresses_terminal_statuses(
    seeded_db: None,
) -> None:
    """mark_articles_transient_or_failed must skip completed and filtered articles."""
    from app.db.repositories import mark_articles_transient_or_failed

    now = datetime.now(UTC)
    outlet_id = f"term-guard-{uuid4().hex[:8]}"
    outlet = Outlet(
        id=outlet_id,
        name_en="Terminal Guard Outlet",
        name_bn="টার্মিনাল গার্ড",
        domain=f"{outlet_id}.example.com",
        feed_url=f"https://{outlet_id}.example.com/rss.xml",
        feed_type="rss",
        language="en",
        scope="national",
    )
    statuses = ["completed", "filtered", "ingested", "transient_error"]
    arts = [
        NewsArticle(
            id=uuid4(),
            outlet_id=outlet_id,
            title=f"Article {st}",
            title_norm=f"article {st}",
            body="Body text.",
            body_norm="body text.",
            url=f"https://{outlet_id}.example.com/{st}-{uuid4().hex}",
            language="en",
            published_time=now,
            minhash_sig=b"\x00" * 16,
            pipeline_status=st,
            retry_count=0,
        )
        for st in statuses
    ]
    ids = [a.id for a in arts]
    try:
        async with AsyncSessionLocal() as session:
            session.add(outlet)
            await session.flush()
            session.add_all(arts)
            await session.commit()

        async with AsyncSessionLocal() as session:
            changed = await mark_articles_transient_or_failed(session, ids, max_attempts=2)
            await session.commit()
            assert changed == 2

        async with AsyncSessionLocal() as session:
            by_id = {
                row.id: (row.pipeline_status, row.retry_count)
                for row in (
                    await session.execute(select(NewsArticle).where(NewsArticle.id.in_(ids)))
                )
                .scalars()
                .all()
            }
            assert by_id[arts[0].id] == ("completed", 0)
            assert by_id[arts[1].id] == ("filtered", 0)
            assert by_id[arts[2].id] == ("transient_error", 1)
            assert by_id[arts[3].id] == ("transient_error", 1)
    finally:
        async with AsyncSessionLocal() as cleanup:
            await cleanup.execute(delete(NewsArticle).where(NewsArticle.id.in_(ids)))
            await cleanup.execute(delete(Outlet).where(Outlet.id == outlet_id))
            await cleanup.commit()
