"""Async SQLAlchemy engine and session factory."""

import logging
import socket
from collections.abc import AsyncGenerator
from typing import Any

from sqlalchemy import event
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.config import settings

logger = logging.getLogger(__name__)

# Azure closes idle TCP connections silently after ~240s; recycle below that threshold.
DB_POOL_RECYCLE_SECONDS = 180
DB_CONNECT_TIMEOUT_SECONDS = 15
# Large preload queries (e.g., ClusterVectorIndex) can stream ~175 MB over ~95s.
DB_COMMAND_TIMEOUT_SECONDS = 180
DB_IDLE_IN_TRANSACTION_TIMEOUT = "60s"
TCP_KEEPIDLE_SECONDS = 60
TCP_KEEPINTVL_SECONDS = 10
TCP_KEEPCNT = 3
TCP_USER_TIMEOUT_MS = 30_000

engine = create_async_engine(
    settings.ASYNC_DATABASE_URL,
    pool_pre_ping=True,
    pool_recycle=DB_POOL_RECYCLE_SECONDS,
    pool_use_lifo=True,
    pool_size=4,
    max_overflow=4,
    connect_args={
        "timeout": DB_CONNECT_TIMEOUT_SECONDS,
        "command_timeout": DB_COMMAND_TIMEOUT_SECONDS,
        "server_settings": {
            "idle_in_transaction_session_timeout": DB_IDLE_IN_TRANSACTION_TIMEOUT,
        },
    },
)


def _set_socket_option(
    sock: Any,
    level: int,
    optname: int,
    value: int,
    label: str,
) -> None:
    """Apply a single TCP/socket option, logging OS errors without aborting connection setup."""
    try:
        sock.setsockopt(level, optname, value)
    except OSError as exc:
        logger.debug("Skipping socket option %s (%s): %s", label, optname, exc)


@event.listens_for(engine.sync_engine, "connect")
def _configure_asyncpg_tcp_keepalive(
    dbapi_connection: Any,
    _connection_record: Any,
) -> None:
    """Enable TCP keepalive and user timeout on new IPv4/IPv6 asyncpg sockets."""
    raw_conn = getattr(dbapi_connection, "driver_connection", None) or getattr(
        dbapi_connection, "_connection", None
    )
    transport = getattr(raw_conn, "_transport", None)
    sock = (
        transport.get_extra_info("socket")
        if transport is not None and hasattr(transport, "get_extra_info")
        else None
    )
    if sock is None or getattr(sock, "family", None) not in (
        socket.AF_INET,
        socket.AF_INET6,
    ):
        return

    _set_socket_option(sock, socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1, "SO_KEEPALIVE")
    if hasattr(socket, "TCP_KEEPIDLE"):
        _set_socket_option(
            sock,
            socket.IPPROTO_TCP,
            socket.TCP_KEEPIDLE,
            TCP_KEEPIDLE_SECONDS,
            "TCP_KEEPIDLE",
        )
    elif hasattr(socket, "TCP_KEEPALIVE"):
        _set_socket_option(
            sock,
            socket.IPPROTO_TCP,
            socket.TCP_KEEPALIVE,
            TCP_KEEPIDLE_SECONDS,
            "TCP_KEEPALIVE",
        )
    if hasattr(socket, "TCP_KEEPINTVL"):
        _set_socket_option(
            sock,
            socket.IPPROTO_TCP,
            socket.TCP_KEEPINTVL,
            TCP_KEEPINTVL_SECONDS,
            "TCP_KEEPINTVL",
        )
    if hasattr(socket, "TCP_KEEPCNT"):
        _set_socket_option(
            sock,
            socket.IPPROTO_TCP,
            socket.TCP_KEEPCNT,
            TCP_KEEPCNT,
            "TCP_KEEPCNT",
        )
    if hasattr(socket, "TCP_USER_TIMEOUT"):
        _set_socket_option(
            sock,
            socket.IPPROTO_TCP,
            socket.TCP_USER_TIMEOUT,
            TCP_USER_TIMEOUT_MS,
            "TCP_USER_TIMEOUT",
        )


AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
)


async def get_db() -> AsyncGenerator[AsyncSession, None]:
    """Yield an async database session."""
    async with AsyncSessionLocal() as session:
        yield session
