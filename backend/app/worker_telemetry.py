"""Lightweight, zero-ML worker telemetry event bus and logging configuration.

This module intentionally avoids importing ML libraries or Textual so it can be
imported safely by pipeline modules, tests, and non-TTY worker runs.
"""

from __future__ import annotations

import logging
import os
import sys
import threading
import traceback as tb_mod
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import datetime
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Literal
from zoneinfo import ZoneInfo

_BST = ZoneInfo("Asia/Dhaka")

_NOISY_LOGGER_PREFIXES: tuple[str, ...] = (
    "httpx",
    "httpcore",
    "LiteLLM",
    "litellm",
    "trafilatura",
    "htmldate",
    "courlan",
    "charset_normalizer",
    "urllib3",
    "transformers",
    "sentence_transformers",
    "huggingface_hub",
    "filelock",
    "numba",
    "newspaper",
    "lxml",
)


@dataclass(frozen=True, slots=True)
class StageEvent:
    stage: str
    status: Literal["started", "progress", "done", "error"]
    current: int = 0
    total: int = 0
    detail: str = ""
    elapsed_s: float = 0.0
    next_news_in_s: float | None = None
    next_alert_in_s: float | None = None


@dataclass(frozen=True, slots=True)
class AlertSourceEvent:
    source_id: str
    adapter_type: str
    status: Literal["ok", "not_modified", "error"]
    upserted: int = 0
    changed: int = 0
    expired: int = 0
    duration_s: float = 0.0
    error: str = ""


@dataclass(frozen=True, slots=True)
class OutletPollEvent:
    outlet_id: str
    feed_type: str
    status: Literal["ok", "error"]
    candidates: int = 0
    inserted: int = 0
    filtered: int = 0
    error: str = ""


@dataclass(frozen=True, slots=True)
class OutletPollSummaryEvent:
    total_outlets: int
    ok_outlets: int
    failed_outlets: int
    new_articles: int
    filtered_tombstones: int
    updated_edits: int
    duration_s: float


@dataclass(frozen=True, slots=True)
class LlmCallEvent:
    caller: str
    model: str
    status: Literal["ok", "fallback", "cooldown", "budget_skip", "error"]
    items: int = 1
    prompt_tokens: int = 0
    completion_tokens: int = 0
    cost_usd: float = 0.0
    detail: str = ""


@dataclass(frozen=True, slots=True)
class TickSummaryEvent:
    kind: Literal["news", "alerts"]
    stats: dict[str, int]
    duration_s: float
    daily_spend_usd: float | None = None
    daily_budget_usd: float | None = None


@dataclass(frozen=True, slots=True)
class LogEvent:
    timestamp: str
    level: str
    logger_name: str
    message: str
    traceback: str = ""
    is_noise: bool = False


@dataclass(frozen=True, slots=True)
class JobEvent:
    job_id: str
    kind: Literal["tick", "stage", "task", "subprocess", "model_load", "scheduler"]
    name: str
    status: Literal["queued", "running", "done", "error", "skipped"]
    current: int = 0
    total: int = 0
    detail: str = ""
    elapsed_s: float = 0.0
    parent: str = ""


TelemetryEvent = (
    StageEvent
    | AlertSourceEvent
    | OutletPollEvent
    | OutletPollSummaryEvent
    | LlmCallEvent
    | TickSummaryEvent
    | LogEvent
    | JobEvent
)


_MAX_FAILED_OUTLETS = 200
_MAX_ISSUES = 1000
_MAX_TRACEBACK_CHARS = 4096


def _truncate_traceback(tb_text: str, limit: int = _MAX_TRACEBACK_CHARS) -> str:
    """Clamp traceback strings to at most ``limit`` characters including truncation notice."""
    if len(tb_text) <= limit:
        return tb_text
    suffix = "\n... [truncated]"
    if limit <= len(suffix):
        return tb_text[:limit]
    return tb_text[: limit - len(suffix)] + suffix


@dataclass(slots=True)
class SessionSummary:
    """Aggregated summary of a worker run (used for exit cards in --once/--no-tui)."""

    mode: str
    started_at: datetime
    finished_at: datetime | None = None
    elapsed_s: float = 0.0
    stats: dict[str, int] = field(default_factory=dict)
    alert_sources: dict[str, AlertSourceEvent] = field(default_factory=dict)
    failed_outlets: deque[OutletPollEvent] = field(
        default_factory=lambda: deque(maxlen=_MAX_FAILED_OUTLETS)
    )
    warnings_and_errors: deque[LogEvent] = field(
        default_factory=lambda: deque(maxlen=_MAX_ISSUES)
    )
    llm_calls: int = 0
    llm_fallbacks: int = 0
    llm_errors: int = 0
    llm_budget_skips: int = 0
    alert_llm_calls: int = 0
    daily_spend_usd: float | None = None
    daily_budget_usd: float = 0.0
    log_file: Path | None = None
    ticks_completed: int = 0
    llm_profile: str = "paid"
    llm_quota_summary: str = ""


_lock = threading.RLock()
_subscribers: list[Callable[[Any], None]] = []
_event_history: deque[Any] = deque(maxlen=2000)


def subscribe(cb: Callable[[Any], None], *, replay: bool = False) -> None:
    """Register a telemetry event callback, optionally replaying buffered history."""
    with _lock:
        if cb not in _subscribers:
            _subscribers.append(cb)
        history = list(_event_history) if replay else []
    for event in history:
        try:
            cb(event)
        except Exception:
            pass


def unsubscribe(cb: Callable[[Any], None]) -> None:
    """Remove a previously registered telemetry callback if present."""
    with _lock:
        try:
            _subscribers.remove(cb)
        except ValueError:
            pass


def clear_event_history() -> None:
    """Clear the bounded pre-subscriber telemetry replay buffer."""
    with _lock:
        _event_history.clear()


def has_subscribers() -> bool:
    """Return True when at least one telemetry subscriber is attached."""
    with _lock:
        return bool(_subscribers)


def emit(event: Any) -> None:
    """Broadcast a telemetry event to all active subscribers without raising."""
    with _lock:
        _event_history.append(event)
        cbs = list(_subscribers)
    for cb in cbs:
        try:
            cb(event)
        except Exception:
            pass


def is_noisy_logger(logger_name: str) -> bool:
    """Return True if logger_name belongs to a verbose third-party library."""
    return any(
        logger_name == prefix or logger_name.startswith(f"{prefix}.")
        for prefix in _NOISY_LOGGER_PREFIXES
    )


class TelemetryLogHandler(logging.Handler):
    """Forward formatted logging records + tracebacks into the telemetry event bus."""

    _MAX_TRACEBACK_CHARS = _MAX_TRACEBACK_CHARS

    def __init__(self, level: int = logging.INFO) -> None:
        super().__init__(level=level)

    def emit(self, record: logging.LogRecord) -> None:
        try:
            ts = datetime.fromtimestamp(record.created, tz=_BST).strftime("%H:%M:%S")
            message = record.getMessage()
            tb_text = ""
            if record.exc_info and any(record.exc_info):
                tb_text = _truncate_traceback(
                    "".join(tb_mod.format_exception(*record.exc_info)),
                    self._MAX_TRACEBACK_CHARS,
                )
            elif record.exc_text:
                tb_text = _truncate_traceback(str(record.exc_text), self._MAX_TRACEBACK_CHARS)
            noise = is_noisy_logger(record.name) and record.levelno < logging.WARNING
            emit(
                LogEvent(
                    timestamp=ts,
                    level=record.levelname,
                    logger_name=record.name,
                    message=message,
                    traceback=tb_text,
                    is_noise=noise,
                )
            )
        except Exception:
            pass


def _short_quota_model_name(model: str) -> str:
    """Shorten a LiteLLM model identifier for compact quota display."""
    short = model.split("/")[-1]
    if short.startswith("gemini-"):
        short = short.removeprefix("gemini-")
    return short


def format_llm_quota_summary(llm_profile: str) -> str:
    """Format a compact free-tier RPD/parked summary from ``get_quota_snapshot``."""
    if (llm_profile or "").strip().lower() != "free":
        return ""
    try:
        # Lazy imports avoid a circular import (llm_utils imports worker_telemetry)
        # and keep worker_telemetry strictly zero-ML.
        from app.pipeline.llm_profiles import get_llm_profile
        from app.pipeline.llm_utils import get_quota_snapshot

        snapshot = get_quota_snapshot(get_llm_profile("free"))
    except Exception:
        return ""

    parts: list[str] = []
    for model, info in snapshot.items():
        rpd_used = int(info.get("rpd_used", 0) or 0)
        daily_exhausted = bool(info.get("daily_exhausted", False))
        if rpd_used <= 0 and not daily_exhausted:
            continue
        short = _short_quota_model_name(model)
        rpd_limit = info.get("rpd_limit")
        usage = f"{rpd_used}/{rpd_limit}" if rpd_limit is not None else str(rpd_used)
        if daily_exhausted:
            parts.append(f"{short} {usage} (parked)")
        else:
            parts.append(f"{short} {usage}")
    return " · ".join(parts)


class SummaryCollector:
    """Collects telemetry events into a SessionSummary for non-TUI --once runs."""

    _MAX_FAILED_OUTLETS = _MAX_FAILED_OUTLETS
    _MAX_ISSUES = _MAX_ISSUES
    _MAX_TRACEBACK_CHARS = _MAX_TRACEBACK_CHARS

    def __init__(
        self,
        *,
        mode: str,
        daily_budget_usd: float,
        log_file: Path | None,
        llm_profile: str = "paid",
    ) -> None:
        self._started_monotonic = datetime.now(_BST)
        normalized_profile = (llm_profile or "paid").strip().lower() or "paid"
        self.summary = SessionSummary(
            mode=mode,
            started_at=self._started_monotonic,
            daily_budget_usd=daily_budget_usd,
            log_file=log_file,
            llm_profile=normalized_profile,
        )

    def on_event(self, event: Any) -> None:
        if isinstance(event, AlertSourceEvent):
            self.summary.alert_sources[event.source_id] = event
        elif isinstance(event, OutletPollEvent):
            if event.status == "error":
                self.summary.failed_outlets.append(event)
        elif isinstance(event, LlmCallEvent):
            if event.status == "ok":
                self.summary.llm_calls += 1
                if event.caller in ("alert_batch", "alert_bilingual"):
                    self.summary.alert_llm_calls += 1
            elif event.status in ("fallback", "cooldown"):
                self.summary.llm_fallbacks += 1
            elif event.status == "error":
                self.summary.llm_errors += 1
            elif event.status == "budget_skip":
                self.summary.llm_budget_skips += 1
        elif isinstance(event, TickSummaryEvent):
            self.summary.ticks_completed += 1
            self.summary.stats.update(event.stats)
            if event.daily_spend_usd is not None:
                self.summary.daily_spend_usd = event.daily_spend_usd
            if event.daily_budget_usd is not None:
                self.summary.daily_budget_usd = event.daily_budget_usd
        elif isinstance(event, LogEvent):
            if event.level in ("WARNING", "ERROR", "CRITICAL"):
                if len(event.traceback) > self._MAX_TRACEBACK_CHARS:
                    event = replace(
                        event,
                        traceback=_truncate_traceback(
                            event.traceback, self._MAX_TRACEBACK_CHARS
                        ),
                    )
                self.summary.warnings_and_errors.append(event)

    def build_summary(self) -> SessionSummary:
        now_bst = datetime.now(_BST)
        self.summary.finished_at = now_bst
        self.summary.elapsed_s = max(
            0.0, (now_bst - self.summary.started_at).total_seconds()
        )
        self.summary.llm_quota_summary = format_llm_quota_summary(self.summary.llm_profile)
        return self.summary


def configure_worker_logging(
    *,
    tui_mode: bool,
    log_file: Path | None,
    verbose: bool = False,
    max_bytes: int = 50 * 1024 * 1024,
    backup_count: int = 10,
) -> logging.Handler | None:
    """Configure clean worker logging, rotating file persistence, and telemetry capture."""
    logging.captureWarnings(True)
    handler_level = logging.DEBUG if verbose else logging.INFO

    root = logging.getLogger()
    root.handlers.clear()
    root.setLevel(handler_level)

    noisy_level = logging.INFO if verbose else logging.WARNING
    for prefix in _NOISY_LOGGER_PREFIXES:
        logging.getLogger(prefix).setLevel(noisy_level)
    logging.getLogger("apscheduler").setLevel(logging.NOTSET)
    logging.getLogger("apscheduler.scheduler").setLevel(logging.NOTSET)

    detailed_fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")

    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        file_handler = RotatingFileHandler(
            log_file,
            maxBytes=max_bytes,
            backupCount=backup_count,
            encoding="utf-8",
        )
        file_handler.setLevel(handler_level)
        file_handler.setFormatter(detailed_fmt)
        root.addHandler(file_handler)

    telemetry_handler: TelemetryLogHandler | None = None

    if tui_mode:
        os.environ["HF_HUB_DISABLE_PROGRESS_BARS"] = "1"
        os.environ["TQDM_DISABLE"] = "1"
        telemetry_handler = TelemetryLogHandler(level=handler_level)
        root.addHandler(telemetry_handler)
        return telemetry_handler

    # Non-TUI console output: clean Rich logs when stderr is a TTY, plain lines when piped.
    if sys.stderr.isatty():
        from rich.logging import RichHandler

        console_handler: logging.Handler = RichHandler(
            rich_tracebacks=True,
            show_path=False,
            markup=False,
        )
    else:
        console_handler = logging.StreamHandler(sys.stderr)
        console_handler.setFormatter(detailed_fmt)
    console_handler.setLevel(handler_level)
    root.addHandler(console_handler)

    if has_subscribers():
        telemetry_handler = TelemetryLogHandler(level=handler_level)
        root.addHandler(telemetry_handler)

    return telemetry_handler
