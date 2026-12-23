"""Unit and headless Textual integration tests for the worker TUI & telemetry."""

from __future__ import annotations

import asyncio
import logging
import subprocess
import sys
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any

import pytest
from rich.console import Console
from textual.widgets import DataTable, Input, RichLog, Static, TabbedContent

from app import worker
from app.pipeline.llm_utils import (
    get_cooldown_snapshot,
    mark_model_daily_exhausted_local,
    record_model_failure,
    record_model_success,
    reset_model_cooldowns,
)
from app.worker_telemetry import (
    _NOISY_LOGGER_PREFIXES,
    AlertSourceEvent,
    JobEvent,
    LlmCallEvent,
    LogEvent,
    OutletPollEvent,
    OutletPollSummaryEvent,
    SessionSummary,
    StageEvent,
    SummaryCollector,
    TelemetryLogHandler,
    TickSummaryEvent,
    clear_event_history,
    configure_worker_logging,
    emit,
    is_noisy_logger,
    subscribe,
    unsubscribe,
)
from app.worker_tui import (
    _PIPELINE_STAGES,
    _STAGE_LABELS,
    WorkerTuiApp,
    _mask_db_target,
    render_final_summary,
)


@pytest.fixture(autouse=True)
def _reset_telemetry_history() -> Iterator[None]:
    clear_event_history()
    yield
    clear_event_history()


def test_telemetry_pubsub_and_log_handler_noise_and_traceback() -> None:
    events: list[object] = []
    subscribe(events.append)
    handler = TelemetryLogHandler(level=logging.INFO)

    test_root = logging.getLogger("telemetry_test_dummy")
    httpx_logger = logging.getLogger("httpx.test")
    app_logger = logging.getLogger("app.worker.test")
    httpx_logger.setLevel(logging.INFO)
    app_logger.setLevel(logging.INFO)

    try:
        httpx_logger.addHandler(handler)
        app_logger.addHandler(handler)
        test_root.addHandler(handler)

        emit(StageEvent("alerts", "started"))
        httpx_logger.info("HTTP Request: GET https://example.com 200 OK")
        httpx_logger.warning("HTTP timeout on upstream")
        app_logger.info("Important worker milestone")
        try:
            raise RuntimeError("boom traceback")
        except RuntimeError:
            app_logger.exception("Unhandled error during parse")
    finally:
        httpx_logger.removeHandler(handler)
        app_logger.removeHandler(handler)
        test_root.removeHandler(handler)
        unsubscribe(events.append)

    log_events = [e for e in events if isinstance(e, LogEvent)]
    assert len(log_events) == 4
    assert log_events[0].is_noise is True
    assert log_events[1].is_noise is False
    assert log_events[1].level == "WARNING"
    assert log_events[2].is_noise is False
    assert log_events[2].level == "INFO"
    assert log_events[3].level == "ERROR"
    assert "RuntimeError: boom traceback" in log_events[3].traceback


def test_llm_cooldown_snapshot_and_reset() -> None:
    reset_model_cooldowns()
    assert get_cooldown_snapshot() == {}
    record_model_failure("gemini/gemini-3.5-flash-lite", threshold=2, cooldown_seconds=90.0)
    assert get_cooldown_snapshot() == {}
    record_model_failure("gemini/gemini-3.5-flash-lite", threshold=2, cooldown_seconds=90.0)
    snap = get_cooldown_snapshot()
    assert "gemini/gemini-3.5-flash-lite" in snap
    assert 1.0 <= snap["gemini/gemini-3.5-flash-lite"] <= 90.0
    reset_model_cooldowns()
    assert get_cooldown_snapshot() == {}


def test_parse_args_tui_and_log_flags() -> None:
    args_default = worker._parse_args(["--once"])
    assert args_default.tui is None
    assert args_default.hold is False
    assert args_default.log_file == "logs/worker.log"
    assert args_default.verbose is False

    args_custom = worker._parse_args(
        ["--once", "--tui", "--hold", "--log-file", "custom.log", "--verbose"]
    )
    assert args_custom.tui is True
    assert args_custom.hold is True
    assert args_custom.log_file == "custom.log"
    assert args_custom.verbose is True

    args_no_tui = worker._parse_args(["--no-tui", "--log-file", "none"])
    assert args_no_tui.tui is False
    assert worker._resolve_log_path(args_no_tui.log_file) is None

    with pytest.raises(SystemExit):
        worker._parse_args(["--tui", "--no-tui"])


def test_mask_db_target_hides_credentials() -> None:
    masked = _mask_db_target("postgresql+asyncpg://postgres:supersecretpw@localhost:5433/postgres")
    assert masked == "localhost:5433"
    assert "supersecretpw" not in masked
    assert "postgres" not in masked
    assert _mask_db_target("") == "db"


def test_configure_worker_logging_writes_rotating_file(tmp_path: Path) -> None:
    log_path = tmp_path / "worker.log"
    root_before = list(logging.getLogger().handlers)
    try:
        configure_worker_logging(tui_mode=False, log_file=log_path, verbose=False)
        logging.getLogger("app.worker").info("Persisted line check")
        for h in logging.getLogger().handlers:
            h.flush()
        content = log_path.read_text(encoding="utf-8")
        assert "Persisted line check" in content
    finally:
        root = logging.getLogger()
        for h in list(root.handlers):
            if h not in root_before:
                h.close()
        root.handlers = root_before


@pytest.mark.asyncio
async def test_worker_tui_interactive_tabs_filter_pause_and_hold() -> None:
    gate = asyncio.Event()

    async def _worker_coro(stop_ev: asyncio.Event, trig_ev: asyncio.Event) -> None:
        emit(StageEvent("alerts", "started", total=3))
        emit(
            AlertSourceEvent(
                source_id="bmd-usf-weather",
                adapter_type="json_api",
                status="ok",
                upserted=63,
                changed=63,
                duration_s=0.4,
            )
        )
        emit(
            AlertSourceEvent(
                source_id="dismislab",
                adapter_type="rss_alert",
                status="not_modified",
                duration_s=0.2,
            )
        )
        emit(
            AlertSourceEvent(
                source_id="fact-watch",
                adapter_type="rss_alert",
                status="error",
                duration_s=1.1,
                error="ConnectTimeout",
            )
        )
        emit(
            StageEvent(
                "alerts",
                "done",
                current=3,
                total=3,
                detail="up=63 chg=63 exp=0",
                elapsed_s=1.7,
            )
        )
        emit(StageEvent("feed_poll", "started", total=10))
        emit(
            OutletPollEvent(
                outlet_id="prothom-alo",
                feed_type="rss",
                status="ok",
                candidates=15,
                inserted=2,
            )
        )
        emit(
            OutletPollEvent(
                outlet_id="broken-outlet",
                feed_type="sitemap",
                status="error",
                error="HTTP 503",
            )
        )
        emit(OutletPollSummaryEvent(10, 9, 1, 2, 1, 0, 2.3))
        emit(
            LlmCallEvent(
                caller="alert_batch",
                model="gemini/gemini-3.5-flash-lite",
                status="ok",
                items=4,
                prompt_tokens=200,
                completion_tokens=150,
                cost_usd=0.00012,
            )
        )
        emit(LogEvent("17:59:00", "INFO", "httpx", "GET 200 OK noise", is_noise=True))
        emit(LogEvent("17:59:01", "INFO", "app.worker", "Visible worker milestone"))
        emit(LogEvent("17:59:02", "WARNING", "app.pipeline.alerts", "Warning: rate limit near"))
        emit(
            LogEvent(
                "17:59:03",
                "ERROR",
                "app.worker",
                "Failed article parse",
                traceback="Traceback...\nValueError: bad payload",
            )
        )
        emit(
            TickSummaryEvent(
                kind="news",
                stats={
                    "ingested": 2,
                    "processed": 2,
                    "filtered": 1,
                    "failed": 0,
                    "consolidated": 0,
                    "alerts_polled": 3,
                    "alerts_succeeded": 2,
                    "alerts_failed": 1,
                    "alerts_upserted": 63,
                    "alerts_changed": 63,
                    "alerts_expired": 0,
                },
                duration_s=4.0,
                daily_spend_usd=0.00012,
                daily_budget_usd=2.0,
            )
        )
        await gate.wait()

    app = WorkerTuiApp(
        worker_coro_factory=_worker_coro,
        mode_label="once",
        db_target="localhost:5433",
        embedder_label="onnx_int8",
        daily_budget_usd=2.0,
        log_file=Path("logs/worker.log"),
        auto_exit_on_complete=False,
    )

    async with app.run_test(size=(120, 40)) as pilot:
        await pilot.pause()

        tabs = app.query_one("#main-tabs", TabbedContent)
        issues_tab = tabs.get_tab("tab-issues")
        assert "Warnings & Errors (2)" in str(issues_tab.label)

        alerts_table = app.query_one("#alerts-table", DataTable)
        assert alerts_table.row_count == 3

        ticks_table = app.query_one("#ticks-table", DataTable)
        assert ticks_table.row_count == 1

        # Switch tabs with number keys
        await pilot.press("2")
        assert tabs.active == "tab-sources"
        await pilot.press("3")
        assert tabs.active == "tab-issues"
        await pilot.press("4")
        assert tabs.active == "tab-ticks"
        await pilot.press("1")
        assert tabs.active == "tab-live"

        # Toggle filter bar with / and filter live log
        filter_inp = app.query_one("#live-filter", Input)
        assert filter_inp.has_class("hidden")
        await pilot.press("slash")
        assert not filter_inp.has_class("hidden")
        await pilot.press("m", "i", "l", "e", "s", "t", "o", "n", "e")
        await pilot.pause()
        await pilot.press("escape")
        assert filter_inp.has_class("hidden")

        # Toggle pause
        live_log = app.query_one("#live-log", RichLog)
        assert live_log.auto_scroll is True
        await pilot.press("p")
        assert live_log.auto_scroll is False

        # Complete worker pass while --hold (auto_exit_on_complete=False): stays open until q
        gate.set()
        await pilot.pause()
        assert app.is_running
        await pilot.press("q")

    assert app.return_value is not None
    summary = app.return_value
    assert summary.stats["ingested"] == 2
    assert len(summary.warnings_and_errors) == 2
    assert len(summary.alert_sources) == 3

    rec_console = Console(record=True, width=120)
    render_final_summary(summary, console=rec_console)
    rendered = rec_console.export_text()
    assert "Aparajeyo Worker Summary" in rendered
    assert "bmd-usf-weather" in rendered
    assert "Warning: rate limit near" in rendered
    assert "Failed article parse" in rendered
    assert "logs/worker.log" in rendered


@pytest.mark.asyncio
async def test_worker_tui_once_auto_exits_and_returns_summary() -> None:
    async def _fast_worker(stop_ev: asyncio.Event, trig_ev: asyncio.Event) -> None:
        emit(
            AlertSourceEvent(
                source_id="usgs-bd-quakes",
                adapter_type="json_api",
                status="not_modified",
                duration_s=0.1,
            )
        )
        emit(
            TickSummaryEvent(
                kind="alerts",
                stats={
                    "polled_sources": 1,
                    "succeeded_sources": 1,
                    "failed_sources": 0,
                    "upserted_alerts": 0,
                    "changed_alerts": 0,
                    "expired_alerts": 0,
                },
                duration_s=0.1,
                daily_spend_usd=0.0,
                daily_budget_usd=2.0,
            )
        )

    app = WorkerTuiApp(
        worker_coro_factory=_fast_worker,
        mode_label="alerts-only",
        db_target="localhost:5433",
        embedder_label="none",
        daily_budget_usd=2.0,
        log_file=None,
        auto_exit_on_complete=True,
    )

    async with app.run_test(size=(100, 30)) as pilot:
        await pilot.pause()

    assert app.return_value is not None
    rec_console = Console(record=True, width=100)
    render_final_summary(app.return_value, console=rec_console)
    rendered = rec_console.export_text()
    assert "alerts-only" in rendered
    assert "usgs-bd-quakes" in rendered
    assert "0 warnings, 0 errors" in rendered


def test_db_and_config_isolation_from_textual_and_ml() -> None:
    backend_dir = Path(__file__).resolve().parents[1]
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, app.config, app.db.session; "
                "bad = [m for m in ('torch', 'transformers', 'textual', 'app.worker_tui') "
                "if m in sys.modules]; "
                "assert not bad, bad; print('OK')"
            ),
        ],
        cwd=backend_dir,
        capture_output=True,
        text=True,
        check=True,
    )
    assert proc.stdout.strip() == "OK"


def test_summary_collector_counts_issues_without_tui() -> None:
    collector = SummaryCollector(mode="once", daily_budget_usd=2.0, log_file=None)
    subscribe(collector.on_event)
    try:
        emit(LogEvent("12:00:00", "INFO", "httpx", "noisy", is_noise=True))
        emit(LogEvent("12:00:01", "WARNING", "app.worker", "real warning"))
        emit(LlmCallEvent("summarizer", "gemini/gemini-3.5-flash-lite", "fallback"))
    finally:
        unsubscribe(collector.on_event)
    summary = collector.build_summary()
    assert len(summary.warnings_and_errors) == 1
    assert summary.llm_fallbacks == 1


@pytest.mark.asyncio
async def test_worker_tui_masthead_badge_stepper_empty_states_and_highlight() -> None:
    gate = asyncio.Event()
    phase_gate = asyncio.Event()

    async def _worker_coro(stop_ev: asyncio.Event, trig_ev: asyncio.Event) -> None:
        await phase_gate.wait()
        emit(StageEvent("alerts", "started", total=1))
        emit(AlertSourceEvent("bmd-usf-weather", "json_api", "ok", upserted=2, duration_s=0.1))
        emit(StageEvent("alerts", "done", current=1, total=1, elapsed_s=0.1))
        emit(StageEvent("feed_poll", "started", total=2))
        emit(OutletPollEvent("prothom-alo", "rss", "ok", candidates=4, inserted=1))
        emit(StageEvent("feed_poll", "done", current=2, total=2, elapsed_s=0.2))
        emit(StageEvent("process", "started", current=1, total=1))
        emit(LogEvent("18:00:00", "WARNING", "app.worker", "Test warning"))
        emit(
            TickSummaryEvent(
                kind="news",
                stats={
                    "ingested": 1,
                    "processed": 1,
                    "filtered": 0,
                    "failed": 0,
                    "consolidated": 0,
                },
                duration_s=0.4,
            )
        )
        emit(StageEvent("idle", "started", detail="Every 5m"))
        await gate.wait()

    app = WorkerTuiApp(
        worker_coro_factory=_worker_coro,
        mode_label="daemon",
        db_target="localhost:5433",
        embedder_label="onnx_int8",
        daily_budget_usd=2.0,
        log_file=None,
        auto_exit_on_complete=False,
        interval_minutes=5,
    )

    async with app.run_test(size=(120, 36)) as pilot:
        await pilot.pause()

        # 1. Mode badge is visibly rendered (not swallowed as Rich markup)
        bar_title = str(app.query_one("#bar-title", Static).render())
        assert "APARAJEYO" in bar_title
        assert "DAEMON" in bar_title

        # 2. RichLog highlight=False prevents ReprHighlighter color soup
        assert app.query_one("#live-log", RichLog).highlight is False
        assert app.query_one("#issues-log", RichLog).highlight is False

        # 3. Empty states visible initially
        assert not app.query_one("#alerts-empty", Static).has_class("hidden")
        assert not app.query_one("#outlets-empty", Static).has_class("hidden")
        assert not app.query_one("#issues-empty", Static).has_class("hidden")
        assert not app.query_one("#ticks-empty", Static).has_class("hidden")
        assert not app.screen.has_class("compact")

        # 4. Feed telemetry -> stepper transitions & empty states hide
        phase_gate.set()
        await pilot.pause()

        stepper_txt = str(app.query_one("#pipeline-stepper", Static).render())
        assert "● Alerts" in stepper_txt
        assert "● Feeds" in stepper_txt
        assert "◉ Process" in stepper_txt
        assert "○ Merge" in stepper_txt

        assert app.query_one("#alerts-empty", Static).has_class("hidden")
        assert app.query_one("#outlets-empty", Static).has_class("hidden")
        assert app.query_one("#issues-empty", Static).has_class("hidden")
        assert app.query_one("#ticks-empty", Static).has_class("hidden")
        assert app.query_one("#alerts-table", DataTable).row_count == 1
        assert app.query_one("#outlets-table", DataTable).row_count == 1
        assert app.query_one("#ticks-table", DataTable).row_count == 1

        gate.set()
        await pilot.press("q")


@pytest.mark.asyncio
async def test_worker_tui_compact_viewport_and_alerts_only_stepper() -> None:
    gate = asyncio.Event()

    async def _worker_coro(stop_ev: asyncio.Event, trig_ev: asyncio.Event) -> None:
        emit(StageEvent("alerts", "started", total=1))
        await gate.wait()

    app = WorkerTuiApp(
        worker_coro_factory=_worker_coro,
        mode_label="alerts-only",
        db_target="localhost:5433",
        embedder_label="none",
        daily_budget_usd=2.0,
        log_file=None,
        auto_exit_on_complete=False,
    )

    async with app.run_test(size=(88, 26)) as pilot:
        await pilot.pause()

        assert app.screen.has_class("compact")
        bar_title = str(app.query_one("#bar-title", Static).render())
        assert "ALERTS-ONLY" in bar_title

        stepper_txt = str(app.query_one("#pipeline-stepper", Static).render())
        assert "Alerts" in stepper_txt
        assert "Dedup" not in stepper_txt

        gate.set()
        await pilot.press("q")


def test_render_final_summary_shows_llm_profile_and_free_quota_line() -> None:
    summary = SessionSummary(
        mode="once",
        started_at=datetime.now(UTC),
        stats={
            "ingested": 10,
            "processed": 9,
            "filtered": 1,
            "failed": 0,
            "consolidated": 2,
            "summarized": 7,
        },
        llm_profile="free",
        llm_quota_summary="3.5-flash-lite 12/500 · gemma-4-31b-it 4/14400",
    )
    rec_console = Console(record=True, width=120)
    render_final_summary(summary, console=rec_console)
    rendered = rec_console.export_text()
    assert "summarized=7" in rendered
    assert "profile=free" in rendered
    assert "Quota" in rendered
    assert "3.5-flash-lite 12/500 · gemma-4-31b-it 4/14400" in rendered


def test_render_final_summary_paid_default_backward_compat() -> None:
    summary = SessionSummary(mode="once", started_at=datetime.now(UTC))
    assert summary.llm_profile == "paid"
    assert summary.llm_quota_summary == ""

    rec_console = Console(record=True, width=120)
    render_final_summary(summary, console=rec_console)
    rendered = rec_console.export_text()
    assert "profile=paid" in rendered
    assert "Quota" not in rendered


def test_worker_tui_pipeline_stages_includes_summarize() -> None:
    assert _STAGE_LABELS.get("summarize") == "LLM Summarization"
    stage_keys = [key for key, _, _ in _PIPELINE_STAGES]
    assert "summarize" in stage_keys
    assert ("summarize", "Summ", "Summ") in _PIPELINE_STAGES
    assert (
        stage_keys.index("consolidate")
        < stage_keys.index("summarize")
        < stage_keys.index("prune")
    )


def test_worker_telemetry_quota_summary_stays_zero_ml() -> None:
    backend_dir = Path(__file__).resolve().parents[1]
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys; "
                "from app.worker_telemetry import SummaryCollector; "
                "SummaryCollector(mode='once', daily_budget_usd=2.0, "
                "log_file=None, llm_profile='free').build_summary(); "
                "bad = [m for m in ('torch', 'transformers', 'sentence_transformers', "
                "'onnxruntime', 'gliner', 'textual', 'app.worker_tui') if m in sys.modules]; "
                "assert not bad, bad; print('OK')"
            ),
        ],
        cwd=backend_dir,
        capture_output=True,
        text=True,
        check=True,
    )
    assert proc.stdout.strip() == "OK"


def test_summary_collector_formats_free_quota_summary_and_skips_paid() -> None:
    reset_model_cooldowns()
    try:
        record_model_success("gemini/gemini-3.5-flash-lite")
        record_model_success("gemini/gemini-3.5-flash-lite")
        record_model_success("gemini/gemma-4-31b-it")
        mark_model_daily_exhausted_local(
            "gemini/gemini-3.1-flash-lite",
            until_utc=datetime.now(UTC) + timedelta(hours=6),
        )

        free_collector = SummaryCollector(
            mode="once",
            daily_budget_usd=2.0,
            log_file=None,
            llm_profile="free",
        )
        free_summary = free_collector.build_summary()
        assert free_summary.llm_profile == "free"
        assert free_summary.llm_quota_summary == (
            "3.5-flash-lite 2/500 · 3.1-flash-lite 0/500 (parked) · gemma-4-31b-it 1/14400"
        )

        paid_default = SummaryCollector(mode="once", daily_budget_usd=2.0, log_file=None)
        paid_summary = paid_default.build_summary()
        assert paid_summary.llm_profile == "paid"
        assert paid_summary.llm_quota_summary == ""
    finally:
        reset_model_cooldowns()


@pytest.mark.asyncio
async def test_worker_tui_displays_llm_profile_and_populates_free_summary() -> None:
    reset_model_cooldowns()
    gate = asyncio.Event()

    async def _worker_coro(stop_ev: asyncio.Event, trig_ev: asyncio.Event) -> None:
        emit(StageEvent("summarize", "started", total=1))
        record_model_success("gemini/gemini-3.5-flash-lite")
        await gate.wait()

    app = WorkerTuiApp(
        worker_coro_factory=_worker_coro,
        mode_label="once",
        db_target="localhost:5433",
        embedder_label="onnx_int8",
        daily_budget_usd=2.0,
        log_file=None,
        auto_exit_on_complete=False,
        llm_profile="free",
    )

    try:
        async with app.run_test(size=(120, 36)) as pilot:
            await pilot.pause()

            bar_meta = str(app.query_one("#bar-meta", Static).render())
            assert "profile=free" in bar_meta

            stepper_txt = str(app.query_one("#pipeline-stepper", Static).render())
            assert "◉ Summ" in stepper_txt

            gate.set()
            await pilot.press("q")

        assert app.return_value is not None
        assert app.return_value.llm_profile == "free"
        assert "3.5-flash-lite 1/500" in app.return_value.llm_quota_summary
    finally:
        reset_model_cooldowns()


def test_telemetry_replay_pre_mount_logs_and_raised_caps(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert "apscheduler" not in _NOISY_LOGGER_PREFIXES
    assert not is_noisy_logger("apscheduler.scheduler")
    assert TelemetryLogHandler._MAX_TRACEBACK_CHARS == 4096
    assert SummaryCollector._MAX_ISSUES == 1000

    capture_calls: list[bool] = []
    orig_capture = logging.captureWarnings

    def _spy_capture(flag: bool) -> None:
        capture_calls.append(flag)
        orig_capture(flag)

    monkeypatch.setattr(logging, "captureWarnings", _spy_capture)

    log_path = tmp_path / "worker.log"
    root_before = list(logging.getLogger().handlers)
    try:
        handler = configure_worker_logging(tui_mode=True, log_file=log_path, verbose=True)
        assert capture_calls == [True]
        assert isinstance(handler, TelemetryLogHandler)
        assert handler.level == logging.DEBUG

        file_handlers = [
            h for h in logging.getLogger().handlers if isinstance(h, RotatingFileHandler)
        ]
        assert len(file_handlers) == 1
        assert file_handlers[0].maxBytes == 50 * 1024 * 1024
        assert file_handlers[0].backupCount == 10

        logging.getLogger("app.worker.pre").debug("Pre-mount debug record")
        logging.getLogger("apscheduler.scheduler").info("Scheduler started")
        logging.getLogger("py.warnings").warning("Pre-mount python warning")

        replayed: list[object] = []
        subscribe(replayed.append, replay=True)
        try:
            msgs = [e.message for e in replayed if isinstance(e, LogEvent)]
            assert any("Pre-mount debug record" in m for m in msgs)
            assert any("Scheduler started" in m for m in msgs)
            assert any("Pre-mount python warning" in m for m in msgs)
            ap_events = [
                e
                for e in replayed
                if isinstance(e, LogEvent) and e.logger_name == "apscheduler.scheduler"
            ]
            assert ap_events and ap_events[0].is_noise is False
        finally:
            unsubscribe(replayed.append)
    finally:
        root = logging.getLogger()
        for h in list(root.handlers):
            if h not in root_before:
                h.close()
        root.handlers = root_before

    # Also verify real warnings.warn -> py.warnings -> TelemetryLogHandler outside pytest's hook
    backend_dir = Path(__file__).resolve().parents[1]
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import warnings; "
                "from app.worker_telemetry import configure_worker_logging, subscribe, LogEvent; "
                "configure_worker_logging(tui_mode=True, log_file=None, verbose=False); "
                "warnings.warn('Captured real warning', UserWarning); "
                "ev = []; subscribe(ev.append, replay=True); "
                "assert any('Captured real warning' in e.message "
                "for e in ev if isinstance(e, LogEvent)); "
                "print('OK')"
            ),
        ],
        cwd=backend_dir,
        capture_output=True,
        text=True,
        check=True,
    )
    assert proc.stdout.strip() == "OK"


def test_worker_tui_pipeline_stages_includes_developing_events() -> None:
    assert _STAGE_LABELS.get("developing_events") == "Developing Events"
    stage_keys = [key for key, _, _ in _PIPELINE_STAGES]
    assert "developing_events" in stage_keys
    assert ("developing_events", "Events", "Evts") in _PIPELINE_STAGES
    assert (
        stage_keys.index("summarize")
        < stage_keys.index("developing_events")
        < stage_keys.index("prune")
    )


def test_summary_collector_tracks_llm_errors_and_budget_skips() -> None:
    collector = SummaryCollector(mode="once", daily_budget_usd=2.0, log_file=None)
    subscribe(collector.on_event)
    try:
        emit(LlmCallEvent("summarizer", "gemini/gemini-3.5-flash-lite", "ok"))
        emit(LlmCallEvent("alert_batch", "gemini/gemini-3.5-flash-lite", "ok"))
        emit(LlmCallEvent("pair_verifier", "gemini/gemini-3.5-flash-lite", "error"))
        emit(LlmCallEvent("developing_events", "gemini/gemini-3.5-flash-lite", "budget_skip"))
        emit(LlmCallEvent("summarizer", "gemini/gemini-3.5-flash-lite", "cooldown"))
    finally:
        unsubscribe(collector.on_event)

    summary = collector.build_summary()
    assert summary.llm_calls == 2
    assert summary.alert_llm_calls == 1
    assert summary.llm_fallbacks == 1
    assert summary.llm_errors == 1
    assert summary.llm_budget_skips == 1

    summary.stats["events_synced"] = 4
    summary.failed_outlets = [
        OutletPollEvent(
            outlet_id=f"outlet-{i}",
            feed_type="rss",
            status="error",
            error="E" * 120,
        )
        for i in range(55)
    ]
    summary.warnings_and_errors = [
        LogEvent(
            "12:00:00",
            "ERROR",
            "app.worker",
            f"err-{i}",
            traceback="L1\nL2\nL3\nL4",
        )
        for i in range(105)
    ]

    rec_console = Console(record=True, width=160)
    render_final_summary(summary, console=rec_console)
    rendered = rec_console.export_text()
    assert "events_synced=4" in rendered
    assert "errors=1" in rendered
    assert "budget_skips=1" in rendered
    assert "llm_calls=1" in rendered
    assert "and 5 more failed outlets" in rendered
    assert "and 5 more issues" in rendered
    assert "L2" in rendered and "L3" in rendered and "L4" in rendered


@pytest.mark.asyncio
async def test_worker_tui_jobs_tab_concurrent_stages_outlets_ticks_and_verbose() -> None:
    gate = asyncio.Event()
    emit(LogEvent("17:58:00", "DEBUG", "app.worker", "Pre-mount debug boot"))

    async def _worker_coro(stop_ev: asyncio.Event, trig_ev: asyncio.Event) -> None:
        emit(
            JobEvent(
                job_id="task:embed",
                kind="task",
                name="BGE-M3 encode",
                status="running",
                current=1,
                total=4,
                detail="batch 1",
            )
        )
        emit(
            JobEvent(
                job_id="subprocess:pdftotext",
                kind="subprocess",
                name="pdftotext",
                status="done",
                elapsed_s=0.3,
                detail="extracted 2 pages",
            )
        )

        # Concurrent news & alerts stages must not clobber each other
        emit(StageEvent("process", "started", current=1, total=5, detail="prothom-alo"))
        emit(StageEvent("alerts", "started", total=2))
        emit(StageEvent("alerts", "done", current=2, total=2, elapsed_s=0.4))
        emit(StageEvent("idle", "started", detail="Every 5m"))
        emit(StageEvent("developing_events", "started", total=2))
        emit(StageEvent("developing_events", "done", current=2, total=2, elapsed_s=0.2))

        # Quiet outlet with 0 inserts/filtered must still show in #outlets-table;
        # multi-tick OutletPollSummaryEvent must accumulate, not overwrite.
        emit(OutletPollEvent("quiet-outlet", "rss", "ok", candidates=5, inserted=0, filtered=0))
        emit(OutletPollSummaryEvent(1, 1, 0, 0, 0, 1, 0.5))
        emit(OutletPollEvent("active-outlet", "rss", "ok", candidates=4, inserted=3, filtered=1))
        emit(OutletPollSummaryEvent(1, 1, 0, 3, 1, 2, 0.7))

        emit(LogEvent("17:59:00", "DEBUG", "app.worker", "Hidden until verbose"))
        emit(LogEvent("17:59:01", "INFO", "httpx", "GET 200 OK noisy", is_noise=True))

        emit(
            TickSummaryEvent(
                kind="news",
                stats={
                    "ingested": 3,
                    "processed": 3,
                    "filtered": 1,
                    "failed": 0,
                    "consolidated": 1,
                    "summarized": 2,
                    "events_synced": 5,
                },
                duration_s=1.2,
                daily_spend_usd=0.01,
                daily_budget_usd=2.0,
            )
        )
        await gate.wait()

    app = WorkerTuiApp(
        worker_coro_factory=_worker_coro,
        mode_label="daemon",
        db_target="localhost:5433",
        embedder_label="onnx_int8",
        daily_budget_usd=2.0,
        log_file=None,
        auto_exit_on_complete=False,
        interval_minutes=5,
        alert_interval_minutes=5,
        verbose=False,
    )

    async with app.run_test(size=(130, 40)) as pilot:
        await pilot.pause()

        assert app._live_entries.maxlen == 2000
        assert app.query_one("#live-log", RichLog).max_lines == 2000
        assert app.query_one("#issues-log", RichLog).max_lines == 2000

        # Jobs tab & table populated including active/total counts
        tabs = app.query_one("#main-tabs", TabbedContent)
        jobs_tab = tabs.get_tab("tab-jobs")
        assert "Jobs (1/2)" in str(jobs_tab.label)
        assert app.query_one("#jobs-table", DataTable).row_count == 2
        await pilot.press("5")
        assert tabs.active == "tab-jobs"

        # Process was not reset by alerts starting, and idle did not activate while process active
        assert app._stage_states["process"] == "active"
        assert app._stage_states["alerts"] == "done"
        assert app._stage_states["developing_events"] == "done"
        assert app._is_idle is False
        assert str(app.query_one("#stage-label", Static).render()) == "Processing Articles"

        # Quiet outlet shown & cumulative counts across ticks preserved
        assert app.query_one("#outlets-table", DataTable).row_count == 2
        assert app._outlet_ok == 2
        assert app._ingested_new == 3
        assert app._ingested_edits == 3
        assert "3 ed" in str(app.query_one("#kpi-news", Static).render())

        # #ticks-table has Summ (idx 8) and Evts (idx 9) columns
        ticks_table = app.query_one("#ticks-table", DataTable)
        assert len(ticks_table.columns) == 12
        row_cells = ticks_table.get_row_at(0)
        assert str(row_cells[8]) == "2"
        assert str(row_cells[9]) == "5"

        # Verbose off hides DEBUG & noise; pressing 'v' reveals pre-mount & runtime DEBUG/noise
        live_log = app.query_one("#live-log", RichLog)
        before_lines = "\n".join(line.text for line in live_log.lines)
        assert "Pre-mount debug boot" not in before_lines
        assert "Hidden until verbose" not in before_lines
        assert "GET 200 OK noisy" not in before_lines

        await pilot.press("v")
        await pilot.pause()
        after_lines = "\n".join(line.text for line in live_log.lines)
        assert "Pre-mount debug boot" in after_lines
        assert "Hidden until verbose" in after_lines
        assert "GET 200 OK noisy" in after_lines

        gate.set()
        await pilot.press("q")


def test_summary_collector_caps_failed_outlets_and_warnings() -> None:
    from collections import deque

    collector = SummaryCollector(mode="daemon", daily_budget_usd=2.0, log_file=None)
    big_tb = "Traceback line\n" * 800  # > 10KB

    for i in range(5000):
        collector.on_event(
            OutletPollEvent(
                outlet_id=f"outlet-{i}",
                feed_type="rss",
                status="error",
                error=f"HTTP 500 #{i}",
            )
        )
        collector.on_event(
            LogEvent(
                timestamp="12:00:00",
                level="ERROR",
                logger_name="app.worker",
                message=f"err-{i}",
                traceback=big_tb,
            )
        )

    summary = collector.build_summary()
    assert len(summary.failed_outlets) == 200
    assert summary.failed_outlets[-1].outlet_id == "outlet-4999"
    assert isinstance(summary.warnings_and_errors, deque)
    assert summary.warnings_and_errors.maxlen == 1000
    assert len(summary.warnings_and_errors) == 1000
    assert summary.warnings_and_errors[-1].message == "err-4999"
    assert all(len(e.traceback) <= 4096 for e in summary.warnings_and_errors)
    assert TelemetryLogHandler._MAX_TRACEBACK_CHARS == 4096

    # TelemetryLogHandler must also truncate exc_text and exc_info to <= 4096 chars.
    captured: list[object] = []
    subscribe(captured.append)
    handler = TelemetryLogHandler(level=logging.INFO)
    try:
        rec = logging.LogRecord("app.worker", logging.ERROR, "", 0, "huge exc_text", (), None)
        rec.exc_text = "T" * 10000
        handler.emit(rec)
    finally:
        unsubscribe(captured.append)
    log_events = [e for e in captured if isinstance(e, LogEvent)]
    assert len(log_events) == 1
    assert len(log_events[0].traceback) <= 4096

    # render_final_summary must work cleanly with deque fields.
    rec_console = Console(record=True, width=120)
    render_final_summary(summary, console=rec_console)
    rendered = rec_console.export_text()
    assert "Failed Outlets (200)" in rendered
    assert "Warnings & Errors (1000)" in rendered


@pytest.mark.asyncio
async def test_worker_tui_bounds_live_entries_richlogs_and_ticks_table() -> None:
    gate = asyncio.Event()

    async def _worker_coro(stop_ev: asyncio.Event, trig_ev: asyncio.Event) -> None:
        for i in range(250):
            emit(
                TickSummaryEvent(
                    kind="news",
                    stats={
                        "ingested": i,
                        "processed": i,
                        "filtered": 0,
                        "failed": 0,
                        "consolidated": 0,
                    },
                    duration_s=0.1,
                )
            )
        await gate.wait()

    app = WorkerTuiApp(
        worker_coro_factory=_worker_coro,
        mode_label="daemon",
        db_target="localhost:5433",
        embedder_label="onnx_int8",
        daily_budget_usd=2.0,
        log_file=None,
        auto_exit_on_complete=False,
    )

    async with app.run_test(size=(120, 36)) as pilot:
        await pilot.pause()

        assert app._live_entries.maxlen == 2000
        assert app.query_one("#live-log", RichLog).max_lines == 2000
        assert app.query_one("#issues-log", RichLog).max_lines == 2000
        ticks_table = app.query_one("#ticks-table", DataTable)
        assert ticks_table.row_count == 200

        gate.set()
        await pilot.press("q")


@pytest.mark.asyncio
async def test_worker_tui_quit_awaits_graceful_cleanup_before_exit() -> None:
    """First q press waits for graceful worker cleanup before calling self.exit()."""
    started = asyncio.Event()
    cleanup_done = False
    cleanup_state_at_exit: list[bool] = []

    async def _worker_coro(stop_ev: asyncio.Event, _trig_ev: asyncio.Event) -> None:
        nonlocal cleanup_done
        started.set()
        await stop_ev.wait()
        await asyncio.sleep(0.4)
        cleanup_done = True

    app = WorkerTuiApp(
        worker_coro_factory=_worker_coro,
        mode_label="daemon",
        db_target="localhost:5433",
        embedder_label="onnx_int8",
        daily_budget_usd=2.0,
        log_file=None,
        auto_exit_on_complete=False,
    )
    orig_exit = app.exit

    def _spy_exit(result: Any = None, **kwargs: Any) -> None:
        cleanup_state_at_exit.append(cleanup_done)
        orig_exit(result, **kwargs)

    app.exit = _spy_exit  # type: ignore[method-assign]

    async with app.run_test(size=(120, 36)) as pilot:
        await asyncio.wait_for(started.wait(), timeout=2.0)
        await pilot.press("q")
        await pilot.pause(0.6)

    assert cleanup_state_at_exit
    assert cleanup_state_at_exit[0] is True


@pytest.mark.asyncio
async def test_worker_tui_second_quit_press_force_exits() -> None:
    """Second q press during a stuck graceful drain forces immediate exit (< 1.0s)."""
    import time

    started = asyncio.Event()
    release_hung = asyncio.Event()
    exited_at: list[float] = []

    async def _hung_coro(_stop_ev: asyncio.Event, _trig_ev: asyncio.Event) -> None:
        started.set()
        try:
            await asyncio.wait_for(release_hung.wait(), timeout=5.0)
        except asyncio.CancelledError:
            return

    app = WorkerTuiApp(
        worker_coro_factory=_hung_coro,
        mode_label="daemon",
        db_target="localhost:5433",
        embedder_label="onnx_int8",
        daily_budget_usd=2.0,
        log_file=None,
        auto_exit_on_complete=False,
    )
    orig_exit = app.exit

    def _spy_exit(result: Any = None, **kwargs: Any) -> None:
        exited_at.append(time.monotonic())
        orig_exit(result, **kwargs)

    app.exit = _spy_exit  # type: ignore[method-assign]

    t0 = 0.0
    async with app.run_test(size=(120, 36)) as pilot:
        await asyncio.wait_for(started.wait(), timeout=2.0)
        t0 = time.monotonic()
        await pilot.press("q")
        await asyncio.sleep(0.1)
        await pilot.press("q")
        for _ in range(20):
            if exited_at:
                break
            await asyncio.sleep(0.05)
        release_hung.set()

    assert exited_at
    assert (exited_at[0] - t0) < 1.0
