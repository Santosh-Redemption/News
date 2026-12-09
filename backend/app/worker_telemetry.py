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
from collections.abc import Callable
from dataclasses import dataclass, field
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
    "apscheduler",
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


TelemetryEvent = (
    StageEvent
    | AlertSourceEvent
    | OutletPollEvent
    | OutletPollSummaryEvent
    | LlmCallEvent
    | TickSummaryEvent
    | LogEvent
)


@dataclass(slots=True)
class SessionSummary:
    """Aggregated summary of a worker run (used for exit cards in --once/--no-tui)."""

    mode: str
    started_at: datetime
    finished_at: datetime | None = None
    elapsed_s: float = 0.0
    stats: dict[str, int] = field(default_factory=dict)
    alert_sources: dict[str, AlertSourceEvent] = field(default_factory=dict)
    failed_outlets: list[OutletPollEvent] = field(default_factory=list)
    warnings_and_errors: list[LogEvent] = field(default_factory=list)
    llm_calls: int = 0
    llm_fallbacks: int = 0
    daily_spend_usd: float | None = None
    daily_budget_usd: float = 0.0
    log_file: Path | None = None
    ticks_completed: int = 0


_lock = threading.RLock()
_subscribers: list[Callable[[Any], None]] = []


def subscribe(cb: Callable[[Any], None]) -> None:
    """Register a telemetry event callback (no-op if already registered)."""
    with _lock:
        if cb not in _subscribers:
            _subscribers.append(cb)


def unsubscribe(cb: Callable[[Any], None]) -> None:
    """Remove a previously registered telemetry callback if present."""
    with _lock:
        try:
            _subscribers.remove(cb)
        except ValueError:
            pass


def has_subscribers() -> bool:
    """Return True when at least one telemetry subscriber is attached."""
    with _lock:
        return bool(_subscribers)


def emit(event: Any) -> None:
    """Broadcast a telemetry event to all active subscribers without raising."""
    with _lock:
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

    _MAX_TRACEBACK_CHARS = 8000

    def __init__(self, level: int = logging.INFO) -> None:
        super().__init__(level=level)

    def emit(self, record: logging.LogRecord) -> None:
        if not has_subscribers():
            return
        try:
            ts = datetime.fromtimestamp(record.created, tz=_BST).strftime("%H:%M:%S")
            message = record.getMessage()
            tb_text = ""
            if record.exc_info and any(record.exc_info):
                tb_text = "".join(tb_mod.format_exception(*record.exc_info))
                if len(tb_text) > self._MAX_TRACEBACK_CHARS:
                    tb_text = tb_text[: self._MAX_TRACEBACK_CHARS] + "\n... [truncated]"
            elif record.exc_text:
                tb_text = str(record.exc_text)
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


class SummaryCollector:
    """Collects telemetry events into a SessionSummary for non-TUI --once runs."""

    _MAX_ISSUES = 5000

    def __init__(
        self,
        *,
        mode: str,
        daily_budget_usd: float,
        log_file: Path | None,
    ) -> None:
        self._started_monotonic = datetime.now(_BST)
        self.summary = SessionSummary(
            mode=mode,
            started_at=self._started_monotonic,
            daily_budget_usd=daily_budget_usd,
            log_file=log_file,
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
            elif event.status in ("fallback", "cooldown"):
                self.summary.llm_fallbacks += 1
        elif isinstance(event, TickSummaryEvent):
            self.summary.ticks_completed += 1
            self.summary.stats.update(event.stats)
            if event.daily_spend_usd is not None:
                self.summary.daily_spend_usd = event.daily_spend_usd
            if event.daily_budget_usd is not None:
                self.summary.daily_budget_usd = event.daily_budget_usd
        elif isinstance(event, LogEvent):
            if (
                event.level in ("WARNING", "ERROR", "CRITICAL")
                and len(self.summary.warnings_and_errors) < self._MAX_ISSUES
            ):
                self.summary.warnings_and_errors.append(event)

    def build_summary(self) -> SessionSummary:
        now_bst = datetime.now(_BST)
        self.summary.finished_at = now_bst
        self.summary.elapsed_s = max(
            0.0, (now_bst - self.summary.started_at).total_seconds()
        )
        return self.summary


def configure_worker_logging(
    *,
    tui_mode: bool,
    log_file: Path | None,
    verbose: bool = False,
) -> logging.Handler | None:
    """Configure clean worker logging, rotating file persistence, and telemetry capture."""
    root = logging.getLogger()
    root.handlers.clear()
    root.setLevel(logging.DEBUG if verbose else logging.INFO)

    noisy_level = logging.INFO if verbose else logging.WARNING
    for prefix in _NOISY_LOGGER_PREFIXES:
        logging.getLogger(prefix).setLevel(noisy_level)

    detailed_fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")

    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        file_handler = RotatingFileHandler(
            log_file,
            maxBytes=10 * 1024 * 1024,
            backupCount=5,
            encoding="utf-8",
        )
        file_handler.setLevel(logging.DEBUG if verbose else logging.INFO)
        file_handler.setFormatter(detailed_fmt)
        root.addHandler(file_handler)

    telemetry_handler: TelemetryLogHandler | None = None

    if tui_mode:
        os.environ["HF_HUB_DISABLE_PROGRESS_BARS"] = "1"
        os.environ["TQDM_DISABLE"] = "1"
        telemetry_handler = TelemetryLogHandler(level=logging.INFO)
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
    console_handler.setLevel(logging.INFO)
    root.addHandler(console_handler)

    if has_subscribers():
        telemetry_handler = TelemetryLogHandler(level=logging.INFO)
        root.addHandler(telemetry_handler)

    return telemetry_handler
