"""PostgreSQL session-level advisory lock for single-writer news/alert workers."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import Any, Literal

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from app.db.session import engine as default_engine

logger = logging.getLogger(__name__)

# Signed 64-bit advisory lock keys for news and alert workers.
NEWS_WORKER_LOCK_KEY = 4_706_333_707_381_047_297  # 0x4150419256e50001
ALERT_WORKER_LOCK_KEY = 4_706_333_707_381_047_298  # 0x4150419256e50002

_SCOPE_LOCK_KEYS: dict[Literal["news", "alerts"], int] = {
    "news": NEWS_WORKER_LOCK_KEY,
    "alerts": ALERT_WORKER_LOCK_KEY,
}


class WorkerLockBusyError(RuntimeError):
    """Raised when another worker process already holds the requested advisory lock."""


class WorkerAdvisoryLock:
    """Async context manager holding a Postgres session-level advisory lock.

    Uses a dedicated ``AUTOCOMMIT`` connection with a lightweight keepalive heartbeat
    so idle workers never hold an open DB transaction. Cleanly no-ops when the
    engine dialect is not PostgreSQL (for unit tests and mocked engines).
    """

    def __init__(
        self,
        scope: Literal["news", "alerts"],
        *,
        engine: AsyncEngine | None = None,
        heartbeat_interval_s: float = 90.0,
        raise_on_busy: bool = False,
        on_lock_lost: Callable[[], Any] | None = None,
    ) -> None:
        if scope not in _SCOPE_LOCK_KEYS:
            raise ValueError(f"Unsupported advisory lock scope: {scope!r}")
        self._scope = scope
        self._key = _SCOPE_LOCK_KEYS[scope]
        self._engine: AsyncEngine = default_engine if engine is None else engine
        self._heartbeat_interval_s = heartbeat_interval_s
        self._raise_on_busy = raise_on_busy
        self._on_lock_lost = on_lock_lost
        self._conn: AsyncConnection | None = None
        self._heartbeat_task: asyncio.Task[None] | None = None
        self._acquired = False
        self._released = False
        self._dialect_noop = False

    @property
    def key(self) -> int:
        return self._key

    @property
    def acquired(self) -> bool:
        return self._acquired

    async def _connect_and_try_lock(self) -> tuple[AsyncConnection | None, bool]:
        """Open a dedicated AUTOCOMMIT connection and attempt pg_try_advisory_lock."""
        conn = await self._engine.connect()
        autocommit_conn = conn
        try:
            autocommit_conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
            res = await autocommit_conn.execute(
                text("SELECT pg_try_advisory_lock(:key)"),
                {"key": self._key},
            )
            locked = bool(res.scalar())
        except BaseException:
            await self._safe_close(autocommit_conn)
            raise

        if not locked:
            await self._safe_close(autocommit_conn)
            return (None, False)
        return (autocommit_conn, True)

    async def acquire(self) -> bool:
        """Acquire the session-level advisory lock, or no-op on non-Postgres dialects."""
        if self._acquired:
            return True
        dialect_name = getattr(getattr(self._engine, "dialect", None), "name", None)
        if dialect_name != "postgresql":
            self._acquired = True
            self._released = False
            self._dialect_noop = True
            return True

        autocommit_conn, locked = await self._connect_and_try_lock()
        if not locked or autocommit_conn is None:
            if self._raise_on_busy:
                raise WorkerLockBusyError(
                    f"Another {self._scope} worker process holds advisory lock {self._key}."
                )
            return False

        self._conn = autocommit_conn
        self._acquired = True
        self._released = False
        if self._heartbeat_interval_s > 0:
            self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())
        return True

    async def release(self) -> None:
        """Stop keepalive heartbeat, unlock advisory lock, and close dedicated connection."""
        self._released = True
        was_acquired = self._acquired
        self._acquired = False

        task = self._heartbeat_task
        self._heartbeat_task = None
        if task is not None:
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass

        conn = self._conn
        self._conn = None
        if conn is None:
            self._dialect_noop = False
            return

        try:
            if was_acquired and not self._dialect_noop:
                try:
                    await conn.execute(
                        text("SELECT pg_advisory_unlock(:key)"),
                        {"key": self._key},
                    )
                except Exception as exc:
                    logger.warning(
                        "Failed to release advisory lock (scope=%s, key=%d): %s",
                        self._scope,
                        self._key,
                        exc,
                    )
        finally:
            self._dialect_noop = False
            await self._safe_close(conn)

    async def _heartbeat_loop(self) -> None:
        try:
            while not self._released:
                await asyncio.sleep(self._heartbeat_interval_s)
                if self._released:
                    break
                if self._conn is not None:
                    try:
                        await self._conn.execute(text("SELECT 1"))
                        continue
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        logger.warning(
                            "Advisory lock heartbeat failed (scope=%s, key=%d): %s; "
                            "attempting reconnect and lock re-acquisition.",
                            self._scope,
                            self._key,
                            exc,
                        )
                        old_conn = self._conn
                        self._conn = None
                        await self._safe_close(old_conn)
                        if self._released:
                            break

                try:
                    new_conn, locked = await self._connect_and_try_lock()
                except asyncio.CancelledError:
                    raise
                except Exception as re_exc:
                    self._acquired = False
                    logger.warning(
                        "Advisory lock reconnect failed (scope=%s, key=%d): %s; "
                        "will retry on next heartbeat.",
                        self._scope,
                        self._key,
                        re_exc,
                    )
                    continue

                if self._released:
                    if new_conn is not None:
                        if locked:
                            try:
                                await new_conn.execute(
                                    text("SELECT pg_advisory_unlock(:key)"),
                                    {"key": self._key},
                                )
                            except Exception:
                                pass
                        await self._safe_close(new_conn)
                    break

                if locked and new_conn is not None:
                    self._conn = new_conn
                    self._acquired = True
                    logger.info(
                        "Reconnected and re-acquired advisory lock (scope=%s, key=%d).",
                        self._scope,
                        self._key,
                    )
                else:
                    self._acquired = False
                    logger.error(
                        "Failed to re-acquire advisory lock after disconnect "
                        "(scope=%s, key=%d): another process holds the lock.",
                        self._scope,
                        self._key,
                    )
                    if self._on_lock_lost is not None:
                        try:
                            self._on_lock_lost()
                        except Exception:
                            logger.exception(
                                "on_lock_lost callback failed (scope=%s, key=%d).",
                                self._scope,
                                self._key,
                            )
                    break
        except asyncio.CancelledError:
            return

    @staticmethod
    async def _safe_close(conn: AsyncConnection | None) -> None:
        if conn is None:
            return
        try:
            # Never return a dedicated AUTOCOMMIT/advisory-lock connection to the shared pool:
            # invalidating ensures Postgres drops the session if unlock failed and prevents
            # cross-event-loop pool contamination in tests.
            invalidate = getattr(conn, "invalidate", None)
            if callable(invalidate):
                await invalidate()
        except Exception as exc:
            logger.debug("Ignoring error invalidating advisory lock connection: %s", exc)
        try:
            await conn.close()
        except Exception as exc:
            logger.debug("Ignoring error closing advisory lock connection: %s", exc)

    async def __aenter__(self) -> bool:
        return await self.acquire()

    async def __aexit__(self, _exc_type: Any, _exc: Any, _tb: Any) -> None:
        await self.release()
