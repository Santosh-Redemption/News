"""Interactive Textual TUI and clean post-run Rich summary for ``app.worker``."""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

from rich.console import Console
from rich.markup import escape
from rich.panel import Panel
from rich.table import Table
from textual.app import App, ComposeResult
from textual.containers import Horizontal, Vertical
from textual.widgets import (
    DataTable,
    Footer,
    Input,
    ProgressBar,
    RichLog,
    Static,
    TabbedContent,
    TabPane,
)

from app.pipeline.llm_utils import get_cooldown_snapshot
from app.worker_telemetry import (
    AlertSourceEvent,
    LlmCallEvent,
    LogEvent,
    OutletPollEvent,
    OutletPollSummaryEvent,
    SessionSummary,
    StageEvent,
    SummaryCollector,
    TickSummaryEvent,
    subscribe,
    unsubscribe,
)

__all__ = ["SessionSummary", "WorkerTuiApp", "_mask_db_target", "render_final_summary"]

_BST = ZoneInfo("Asia/Dhaka")
logger = logging.getLogger("app.worker.tui")

_STAGE_LABELS: dict[str, str] = {
    "alerts": "Official Alerts",
    "feed_poll": "Feed Polling",
    "pre_dedup": "Pre-Dedup & Scope",
    "embed": "BGE-M3 Embedding",
    "process": "Processing Articles",
    "consolidate": "Cluster Consolidation",
    "prune": "Storage Pruning",
    "idle": "Waiting for Next Tick",
}


def _mask_db_target(database_url: str) -> str:
    """Extract only host[:port] from a DB URL so credentials are never printed."""
    raw = (database_url or "").strip()
    if not raw:
        return "db"
    try:
        parsed = urlparse(raw)
        if parsed.hostname:
            return f"{parsed.hostname}:{parsed.port}" if parsed.port else parsed.hostname
    except Exception:
        pass
    return "db"


def _fmt_duration(seconds: float) -> str:
    total = max(0, int(seconds))
    mins, secs = divmod(total, 60)
    hours, mins = divmod(mins, 60)
    if hours:
        return f"{hours:02d}:{mins:02d}:{secs:02d}"
    return f"{mins:02d}:{secs:02d}"


def _now_bst_hms() -> str:
    return datetime.now(_BST).strftime("%H:%M:%S")


@dataclass(frozen=True, slots=True)
class _LiveEntry:
    plain: str
    rich_markup: str


class WorkerTuiApp(App[SessionSummary]):
    """Full-screen live operations dashboard for the Aparajeyo News worker."""

    TITLE = "Aparajeyo Worker"
    CSS = """
    Screen {
        background: #0b1117;
        color: #e6edf3;
    }
    #top-bar {
        height: 2;
        background: #121b24;
        border-bottom: solid #1f3347;
        padding: 0 1;
    }
    #bar-title {
        width: 34;
        color: #58d1eb;
        text-style: bold;
    }
    #bar-meta {
        width: 1fr;
        text-align: right;
        color: #9fb3c8;
    }
    #kpi-strip {
        height: 5;
        background: #0f1720;
        border-bottom: solid #1f3347;
        padding: 0 1;
    }
    #stage-row {
        height: 2;
        padding-top: 0;
    }
    #stage-label {
        width: 36;
        color: #f0c674;
        text-style: bold;
    }
    #stage-progress {
        width: 1fr;
        padding: 0 1;
    }
    #stage-meta {
        width: 32;
        text-align: right;
        color: #9fb3c8;
    }
    #kpi-cards {
        height: 2;
    }
    #news-kpi {
        width: 1fr;
        color: #c9d1d9;
    }
    #alerts-kpi {
        width: 1fr;
        text-align: right;
        color: #c9d1d9;
    }
    #main-tabs {
        height: 1fr;
    }
    #live-filter {
        height: 3;
        border: tall #2d4f6c;
        margin: 0 0 1 0;
    }
    .hidden {
        display: none;
    }
    RichLog {
        background: #0b1117;
        border: round #1f3347;
        padding: 0 1;
        height: 1fr;
    }
    DataTable {
        background: #0b1117;
        border: round #1f3347;
        height: 1fr;
    }
    .section-title {
        height: 1;
        color: #58d1eb;
        text-style: bold;
        padding: 0 1;
    }
    #alerts-table {
        height: 1fr;
    }
    #outlets-table {
        height: 1fr;
    }
    """

    BINDINGS = [
        ("1", "switch_tab('tab-live')", "Live Feed"),
        ("2", "switch_tab('tab-sources')", "Alerts & Outlets"),
        ("3", "switch_tab('tab-issues')", "Issues"),
        ("4", "switch_tab('tab-ticks')", "Tick History"),
        ("slash", "toggle_filter", "Filter"),
        ("escape", "clear_or_hide_filter", "Clear"),
        ("p", "toggle_pause", "Pause"),
        ("r", "trigger_tick", "Run Now"),
        ("q", "quit_worker", "Quit"),
        ("ctrl+c", "quit_worker", "Quit"),
    ]

    def __init__(
        self,
        worker_coro_factory: Callable[[asyncio.Event, asyncio.Event], Awaitable[Any]],
        *,
        mode_label: str = "daemon",
        db_target: str = "localhost:5433",
        embedder_label: str = "auto",
        daily_budget_usd: float = 2.0,
        log_file: Path | None = None,
        auto_exit_on_complete: bool = False,
        interval_minutes: int | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self._worker_coro_factory = worker_coro_factory
        self._mode_label = mode_label
        self._db_target = db_target
        self._embedder_label = embedder_label
        self._daily_budget_usd = daily_budget_usd
        self._log_file = log_file
        self._auto_exit_on_complete = auto_exit_on_complete
        self._interval_minutes = interval_minutes

        self._stop_event = asyncio.Event()
        self._trigger_event = asyncio.Event()
        self._collector = SummaryCollector(
            mode=mode_label,
            daily_budget_usd=daily_budget_usd,
            log_file=log_file,
        )
        self._started_mono = time.monotonic()
        self._stage_started_mono = self._started_mono
        self._current_stage = "Starting"
        self._next_tick_at_mono: float | None = None
        self._completed = False
        self._paused = False
        self._filter_text = ""

        self._live_entries: deque[_LiveEntry] = deque(maxlen=2000)
        self._issue_count = 0
        self._outlet_ok = 0
        self._outlet_err = 0
        self._ingested_new = 0
        self._ingested_edits = 0
        self._ingested_filtered = 0
        self._alert_llm_calls = 0

        self._alert_row_keys: set[str] = set()
        self._outlet_row_keys: set[str] = set()
        self._main_thread_id = threading.get_ident()
        self._worker_task: Any = None
        self._subscribed = False

    def compose(self) -> ComposeResult:
        with Horizontal(id="top-bar"):
            yield Static(
                f"APARAJEYO WORKER [{escape(self._mode_label.upper())}]",
                id="bar-title",
            )
            yield Static("", id="bar-meta")
        with Vertical(id="kpi-strip"):
            with Horizontal(id="stage-row"):
                yield Static("Initializing...", id="stage-label")
                yield ProgressBar(total=100, show_eta=False, id="stage-progress")
                yield Static("00:00", id="stage-meta")
            with Horizontal(id="kpi-cards"):
                yield Static(
                    "NEWS: waiting...",
                    id="news-kpi",
                )
                yield Static(
                    "ALERTS: waiting...",
                    id="alerts-kpi",
                )
        with TabbedContent(initial="tab-live", id="main-tabs"):
            with TabPane("Live Feed", id="tab-live"):
                yield Input(
                    placeholder="Filter live feed (press Esc to clear/close)...",
                    id="live-filter",
                    classes="hidden",
                )
                yield RichLog(
                    id="live-log",
                    highlight=True,
                    markup=True,
                    wrap=True,
                    max_lines=2000,
                )
            with TabPane("Alerts & Outlets", id="tab-sources"):
                yield Static("Alert Sources", classes="section-title")
                yield DataTable(id="alerts-table", zebra_stripes=True)
                yield Static("Outlets (Errors / Poll Activity)", classes="section-title")
                yield DataTable(id="outlets-table", zebra_stripes=True)
            with TabPane("Warnings & Errors (0)", id="tab-issues"):
                yield RichLog(
                    id="issues-log",
                    highlight=True,
                    markup=True,
                    wrap=True,
                    max_lines=5000,
                )
            with TabPane("Tick History", id="tab-ticks"):
                yield DataTable(id="ticks-table", zebra_stripes=True)
        yield Footer()

    def on_mount(self) -> None:
        self._main_thread_id = threading.get_ident()

        alerts_table = self.query_one("#alerts-table", DataTable)
        alerts_table.add_column("Source", key="source")
        alerts_table.add_column("Adapter", key="adapter")
        alerts_table.add_column("Status", key="status")
        alerts_table.add_column("Up", key="upserted")
        alerts_table.add_column("Chg", key="changed")
        alerts_table.add_column("Exp", key="expired")
        alerts_table.add_column("Time", key="duration")
        alerts_table.add_column("Last Error", key="error")

        outlets_table = self.query_one("#outlets-table", DataTable)
        outlets_table.add_column("Outlet", key="outlet")
        outlets_table.add_column("Feed", key="feed")
        outlets_table.add_column("Status", key="status")
        outlets_table.add_column("Cand", key="candidates")
        outlets_table.add_column("New", key="inserted")
        outlets_table.add_column("Filt", key="filtered")
        outlets_table.add_column("Error", key="error")

        ticks_table = self.query_one("#ticks-table", DataTable)
        for col in (
            "Time (BST)",
            "Kind",
            "Duration",
            "Ingested",
            "Processed",
            "Filtered",
            "Failed",
            "Merged",
            "Alerts Up/Chg/Exp",
            "Spend",
        ):
            ticks_table.add_column(col)

        subscribe(self._on_telemetry_event)
        self._subscribed = True
        self._refresh_header_meta()
        self.set_interval(1.0, self._refresh_clock)
        self._worker_task = self.run_worker(
            self._run_backend_worker(),
            name="aparajeyo-worker-loop",
            exclusive=False,
        )

    def on_unmount(self) -> None:
        self._stop_event.set()
        if self._subscribed:
            unsubscribe(self._on_telemetry_event)
            self._subscribed = False

    async def _run_backend_worker(self) -> None:
        try:
            await self._worker_coro_factory(self._stop_event, self._trigger_event)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception("Worker loop terminated with error: %s", exc)
        finally:
            self._completed = True
            self._collector.summary.finished_at = datetime.now(_BST)

        if self._auto_exit_on_complete and not self._stop_event.is_set():
            self.exit(self.build_summary())
            return

        if not self._stop_event.is_set():
            self._current_stage = "Complete (press q to exit)"
            self._update_stage_bar(progress=100.0, detail="Finished")

    def build_summary(self) -> SessionSummary:
        """Return latest aggregated SessionSummary."""
        return self._collector.build_summary()

    def _on_telemetry_event(self, event: Any) -> None:
        if threading.get_ident() == self._main_thread_id:
            self._handle_event(event)
        else:
            try:
                self.call_from_thread(self._handle_event, event)
            except Exception:
                pass

    def _handle_event(self, event: Any) -> None:
        self._collector.on_event(event)

        if isinstance(event, StageEvent):
            self._handle_stage_event(event)
        elif isinstance(event, AlertSourceEvent):
            self._handle_alert_source_event(event)
        elif isinstance(event, OutletPollEvent):
            self._handle_outlet_event(event)
        elif isinstance(event, OutletPollSummaryEvent):
            self._handle_outlet_summary_event(event)
        elif isinstance(event, LlmCallEvent):
            self._handle_llm_event(event)
        elif isinstance(event, TickSummaryEvent):
            self._handle_tick_summary_event(event)
        elif isinstance(event, LogEvent):
            self._handle_log_event(event)

    def _append_live_entry(self, plain: str, rich_markup: str) -> None:
        entry = _LiveEntry(plain=plain, rich_markup=rich_markup)
        self._live_entries.append(entry)
        if self._filter_text and self._filter_text.lower() not in plain.lower():
            return
        try:
            live_log = self.query_one("#live-log", RichLog)
            live_log.write(rich_markup, scroll_end=not self._paused)
        except Exception:
            pass

    def _rebuild_live_log(self) -> None:
        try:
            live_log = self.query_one("#live-log", RichLog)
            live_log.clear()
            needle = self._filter_text.lower().strip()
            for entry in self._live_entries:
                if not needle or needle in entry.plain.lower():
                    live_log.write(entry.rich_markup, scroll_end=False)
            if not self._paused:
                live_log.scroll_end(animate=False)
        except Exception:
            pass

    def _handle_stage_event(self, event: StageEvent) -> None:
        label = _STAGE_LABELS.get(event.stage, event.stage)
        if event.status == "started":
            self._current_stage = label
            self._stage_started_mono = time.monotonic()
            self._next_tick_at_mono = None
        elif event.stage == "idle" and self._interval_minutes:
            self._current_stage = label
            self._next_tick_at_mono = time.monotonic() + (self._interval_minutes * 60)

        pct: float | None = None
        if event.total > 0:
            pct = max(0.0, min(100.0, (event.current / event.total) * 100.0))
        elif event.status == "done":
            pct = 100.0

        detail_parts: list[str] = []
        if event.total > 0:
            detail_parts.append(f"{event.current}/{event.total}")
        if event.detail:
            detail_parts.append(event.detail)
        if event.elapsed_s > 0:
            detail_parts.append(f"{event.elapsed_s:.1f}s")
        self._update_stage_bar(progress=pct, detail=" · ".join(detail_parts))

        if event.status in ("done", "error"):
            ts = _now_bst_hms()
            color = "red" if event.status == "error" else "cyan"
            msg = f"[{ts}] {label}: {event.detail or event.status}"
            rich_msg = (
                f"[dim]{ts}[/dim] [{color}]{escape(label)}[/{color}] "
                f"{escape(event.detail or event.status)}"
            )
            if event.elapsed_s > 0:
                msg += f" ({event.elapsed_s:.1f}s)"
                rich_msg += f" [dim]({event.elapsed_s:.1f}s)[/dim]"
            self._append_live_entry(msg, rich_msg)

    def _update_stage_bar(
        self,
        *,
        progress: float | None = None,
        detail: str = "",
    ) -> None:
        try:
            stage_label = self.query_one("#stage-label", Static)
            stage_label.update(escape(self._current_stage))
            if progress is not None:
                bar = self.query_one("#stage-progress", ProgressBar)
                bar.update(total=100, progress=progress)
            stage_meta = self.query_one("#stage-meta", Static)
            if detail:
                stage_meta.update(escape(detail))
            else:
                stage_meta.update(_fmt_duration(time.monotonic() - self._stage_started_mono))
        except Exception:
            pass

    def _handle_alert_source_event(self, event: AlertSourceEvent) -> None:
        try:
            table = self.query_one("#alerts-table", DataTable)
            status_cell = {
                "ok": "[green]ok[/green]",
                "not_modified": "[yellow]304[/yellow]",
                "error": "[red]ERR[/red]",
            }.get(event.status, escape(event.status))
            err_short = escape(event.error[:60]) if event.error else ""
            row_values = (
                escape(event.source_id),
                escape(event.adapter_type),
                status_cell,
                str(event.upserted),
                str(event.changed),
                str(event.expired),
                f"{event.duration_s:.1f}s",
                err_short,
            )
            if event.source_id in self._alert_row_keys:
                col_keys = (
                    "source",
                    "adapter",
                    "status",
                    "upserted",
                    "changed",
                    "expired",
                    "duration",
                    "error",
                )
                for col_key, val in zip(col_keys, row_values, strict=True):
                    table.update_cell(event.source_id, col_key, val)
            else:
                table.add_row(*row_values, key=event.source_id)
                self._alert_row_keys.add(event.source_id)
        except Exception:
            pass

        self._refresh_kpi_cards()

    def _handle_outlet_event(self, event: OutletPollEvent) -> None:
        if event.status == "ok":
            self._outlet_ok += 1
        else:
            self._outlet_err += 1
        self._ingested_new += event.inserted
        self._ingested_filtered += event.filtered

        # Keep outlets table crisp: always show errors and active inserts
        if event.status == "error" or event.inserted > 0 or event.filtered > 0:
            try:
                table = self.query_one("#outlets-table", DataTable)
                status_cell = "[red]ERR[/red]" if event.status == "error" else "[green]ok[/green]"
                vals = (
                    escape(event.outlet_id),
                    escape(event.feed_type),
                    status_cell,
                    str(event.candidates),
                    str(event.inserted),
                    str(event.filtered),
                    escape(event.error[:50]),
                )
                if event.outlet_id in self._outlet_row_keys:
                    cols = (
                        "outlet",
                        "feed",
                        "status",
                        "candidates",
                        "inserted",
                        "filtered",
                        "error",
                    )
                    for col_key, val in zip(cols, vals, strict=True):
                        table.update_cell(event.outlet_id, col_key, val)
                else:
                    table.add_row(*vals, key=event.outlet_id)
                    self._outlet_row_keys.add(event.outlet_id)
            except Exception:
                pass
        self._refresh_kpi_cards()

    def _handle_outlet_summary_event(self, event: OutletPollSummaryEvent) -> None:
        self._outlet_ok = event.ok_outlets
        self._outlet_err = event.failed_outlets
        self._ingested_new = event.new_articles
        self._ingested_edits = event.updated_edits
        self._ingested_filtered = event.filtered_tombstones
        self._refresh_kpi_cards()

    def _handle_llm_event(self, event: LlmCallEvent) -> None:
        if event.caller == "alert_batch" and event.status == "ok":
            self._alert_llm_calls += 1
        ts = _now_bst_hms()
        color = {
            "ok": "green",
            "fallback": "yellow",
            "cooldown": "red",
            "budget_skip": "yellow",
            "error": "red",
        }.get(event.status, "cyan")
        detail = f" · {event.detail}" if event.detail else ""
        if event.status == "ok":
            detail = (
                f" ({event.items} items, {event.prompt_tokens}+{event.completion_tokens} tok, "
                f"${event.cost_usd:.5f})"
            )
        plain = f"[{ts}] LLM {event.caller} {event.model} [{event.status}]{detail}"
        rich_msg = (
            f"[dim]{ts}[/dim] [bold]LLM[/bold] {escape(event.caller)} "
            f"[{color}]{escape(event.model)} ({escape(event.status)})[/{color}]"
            f"{escape(detail)}"
        )
        self._append_live_entry(plain, rich_msg)
        self._refresh_kpi_cards()
        self._refresh_header_meta()

    def _handle_tick_summary_event(self, event: TickSummaryEvent) -> None:
        self._refresh_kpi_cards()
        self._refresh_header_meta()
        try:
            ticks_table = self.query_one("#ticks-table", DataTable)
            s = event.stats
            spend = (
                f"${event.daily_spend_usd:.4f}"
                if event.daily_spend_usd is not None
                else "-"
            )
            alerts_triplet = (
                f"{s.get('alerts_upserted', s.get('upserted_alerts', 0))}/"
                f"{s.get('alerts_changed', s.get('changed_alerts', 0))}/"
                f"{s.get('alerts_expired', s.get('expired_alerts', 0))}"
            )
            ticks_table.add_row(
                _now_bst_hms(),
                escape(event.kind),
                f"{event.duration_s:.1f}s",
                str(s.get("ingested", 0)),
                str(s.get("processed", 0)),
                str(s.get("filtered", 0)),
                str(s.get("failed", 0)),
                str(s.get("consolidated", 0)),
                alerts_triplet,
                spend,
            )
        except Exception:
            pass

    def _handle_log_event(self, event: LogEvent) -> None:
        if event.level in ("WARNING", "ERROR", "CRITICAL"):
            self._issue_count += 1
            color = "yellow" if event.level == "WARNING" else "bold red"
            try:
                tabs = self.query_one("#main-tabs", TabbedContent)
                tab = tabs.get_tab("tab-issues")
                tab.label = f"Warnings & Errors ({self._issue_count})"
                issues_log = self.query_one("#issues-log", RichLog)
                issues_log.write(
                    f"[dim]{event.timestamp}[/dim] [{color}]{escape(event.level)}[/{color}] "
                    f"[cyan]{escape(event.logger_name)}[/cyan]: {escape(event.message)}"
                )
                if event.traceback:
                    issues_log.write(f"[red]{escape(event.traceback)}[/red]")
            except Exception:
                pass
            plain = f"[{event.timestamp}] {event.level} {event.logger_name}: {event.message}"
            rich_msg = (
                f"[dim]{event.timestamp}[/dim] [{color}]{escape(event.level)}[/{color}] "
                f"[cyan]{escape(event.logger_name)}[/cyan]: {escape(event.message)}"
            )
            self._append_live_entry(plain, rich_msg)
            return

        if event.is_noise:
            return

        plain = f"[{event.timestamp}] {event.logger_name}: {event.message}"
        rich_msg = (
            f"[dim]{event.timestamp}[/dim] [green]{escape(event.logger_name)}[/green]: "
            f"{escape(event.message)}"
        )
        self._append_live_entry(plain, rich_msg)

    def _refresh_kpi_cards(self) -> None:
        stats = self._collector.summary.stats
        sources = list(self._collector.summary.alert_sources.values())
        a_ok = sum(1 for src in sources if src.status == "ok")
        a_304 = sum(1 for src in sources if src.status == "not_modified")
        a_err = sum(1 for src in sources if src.status == "error")
        up = stats.get("alerts_upserted", sum(src.upserted for src in sources))
        chg = stats.get("alerts_changed", sum(src.changed for src in sources))
        exp = stats.get("alerts_expired", sum(src.expired for src in sources))

        try:
            self.query_one("#news-kpi", Static).update(
                f"NEWS: Outlets {self._outlet_ok}ok/{self._outlet_err}err · "
                f"Ing {self._ingested_new}new/{self._ingested_edits}upd/"
                f"{self._ingested_filtered}filt · "
                f"Proc {stats.get('processed', 0)} ({stats.get('failed', 0)}fail) · "
                f"Merged {stats.get('consolidated', 0)}"
            )
            self.query_one("#alerts-kpi", Static).update(
                f"ALERTS: Src {a_ok}ok/{a_304}·304/{a_err}err · "
                f"Up {up} · Chg {chg} · Exp {exp} · LLM {self._alert_llm_calls}"
            )
        except Exception:
            pass

    def _refresh_header_meta(self) -> None:
        uptime = _fmt_duration(time.monotonic() - self._started_mono)
        spend = self._collector.summary.daily_spend_usd
        spend_str = f"${spend:.4f}" if spend is not None else "$0.0000"
        cooldowns = get_cooldown_snapshot()
        if cooldowns:
            cd_txt = ", ".join(f"{m.split('/')[-1]}:{s:.0f}s" for m, s in cooldowns.items())
            cd_badge = f"[red]CD:{escape(cd_txt)}[/red]"
        else:
            cd_badge = "[green]LLM:OK[/green]"

        pause_badge = " · [yellow]PAUSED[/yellow]" if self._paused else ""
        try:
            self.query_one("#bar-meta", Static).update(
                f"DB {escape(self._db_target)} · {escape(self._embedder_label)} · "
                f"Up {uptime} · Spend {spend_str}/${self._daily_budget_usd:.2f} · "
                f"{cd_badge}{pause_badge}"
            )
        except Exception:
            pass

    def _refresh_clock(self) -> None:
        self._refresh_header_meta()
        if self._completed:
            return
        if self._next_tick_at_mono is not None:
            rem = max(0.0, self._next_tick_at_mono - time.monotonic())
            self._update_stage_bar(detail=f"Next tick in {_fmt_duration(rem)}")
        else:
            try:
                stage_meta = self.query_one("#stage-meta", Static)
                cur = str(stage_meta.render())
                if not cur:
                    stage_meta.update(_fmt_duration(time.monotonic() - self._stage_started_mono))
            except Exception:
                pass

    def action_switch_tab(self, tab_id: str) -> None:
        try:
            tabs = self.query_one("#main-tabs", TabbedContent)
            tabs.active = tab_id
        except Exception:
            pass

    def action_toggle_filter(self) -> None:
        try:
            tabs = self.query_one("#main-tabs", TabbedContent)
            tabs.active = "tab-live"
            inp = self.query_one("#live-filter", Input)
            if inp.has_class("hidden"):
                inp.remove_class("hidden")
                inp.focus()
            else:
                inp.focus()
        except Exception:
            pass

    def action_clear_or_hide_filter(self) -> None:
        try:
            inp = self.query_one("#live-filter", Input)
            if not inp.has_class("hidden"):
                inp.value = ""
                self._filter_text = ""
                inp.add_class("hidden")
                self._rebuild_live_log()
                self.query_one("#live-log", RichLog).focus()
        except Exception:
            pass

    def on_input_changed(self, event: Input.Changed) -> None:
        if event.input.id == "live-filter":
            self._filter_text = event.value.strip()
            self._rebuild_live_log()

    def action_toggle_pause(self) -> None:
        self._paused = not self._paused
        try:
            live_log = self.query_one("#live-log", RichLog)
            live_log.auto_scroll = not self._paused
        except Exception:
            pass
        self._refresh_header_meta()

    def action_trigger_tick(self) -> None:
        self._trigger_event.set()
        self._append_live_entry(
            f"[{_now_bst_hms()}] Manual tick requested (r)",
            f"[dim]{_now_bst_hms()}[/dim] [cyan]Manual tick requested (r)[/cyan]",
        )

    async def action_quit_worker(self) -> None:
        self._stop_event.set()
        self._current_stage = "Shutting down..."
        self._update_stage_bar(detail="Stopping")
        if self._worker_task is not None and not self._worker_task.is_finished:
            try:
                await asyncio.wait_for(self._worker_task.wait(), timeout=2.0)
            except Exception:
                self._worker_task.cancel()
        self.exit(self.build_summary())


def render_final_summary(
    summary: SessionSummary,
    *,
    console: Console | None = None,
) -> None:
    """Print a compact, lossless Rich summary card to normal scrollback after a run."""
    con = console or Console()
    s = summary.stats
    spend_str = (
        f"${summary.daily_spend_usd:.4f} / ${summary.daily_budget_usd:.2f}"
        if summary.daily_spend_usd is not None
        else f"- / ${summary.daily_budget_usd:.2f}"
    )

    alerts_polled = s.get("alerts_polled", s.get("polled_sources", 0))
    alerts_ok = s.get("alerts_succeeded", s.get("succeeded_sources", 0))
    alerts_fail = s.get("alerts_failed", s.get("failed_sources", 0))
    alerts_up = s.get("alerts_upserted", s.get("upserted_alerts", 0))
    alerts_chg = s.get("alerts_changed", s.get("changed_alerts", 0))
    alerts_exp = s.get("alerts_expired", s.get("expired_alerts", 0))

    lines = [
        f"[bold]Mode:[/bold] {escape(summary.mode)}   "
        f"[bold]Elapsed:[/bold] {summary.elapsed_s:.1f}s   "
        f"[bold]Ticks:[/bold] {summary.ticks_completed}",
        f"[bold]News:[/bold] ingested={s.get('ingested', 0)} · processed={s.get('processed', 0)} "
        f"· filtered={s.get('filtered', 0)} · failed={s.get('failed', 0)} "
        f"· consolidated={s.get('consolidated', 0)}",
        f"[bold]Alerts:[/bold] polled={alerts_polled} "
        f"· ok={alerts_ok} · failed={alerts_fail} "
        f"· upserted={alerts_up} · changed={alerts_chg} "
        f"· expired={alerts_exp}",
        f"[bold]LLM:[/bold] calls={summary.llm_calls} "
        f"· fallbacks/cooldowns={summary.llm_fallbacks} "
        f"· spend={escape(spend_str)}",
    ]
    if summary.log_file is not None:
        lines.append(f"[bold]Log file:[/bold] {escape(str(summary.log_file))}")

    con.print(Panel("\n".join(lines), title="Aparajeyo Worker Summary", border_style="cyan"))

    if summary.alert_sources:
        tbl = Table(title="Alert Sources", show_header=True, header_style="bold cyan")
        for col in ("Source", "Adapter", "Status", "Up", "Chg", "Exp", "Time", "Error"):
            tbl.add_column(col)
        for src in summary.alert_sources.values():
            st = {
                "ok": "[green]ok[/green]",
                "not_modified": "[yellow]304[/yellow]",
                "error": "[red]ERR[/red]",
            }.get(src.status, escape(src.status))
            tbl.add_row(
                escape(src.source_id),
                escape(src.adapter_type),
                st,
                str(src.upserted),
                str(src.changed),
                str(src.expired),
                f"{src.duration_s:.1f}s",
                escape(src.error[:60]),
            )
        con.print(tbl)

    if summary.failed_outlets:
        out_lines = [
            f"- {escape(o.outlet_id)} ({escape(o.feed_type)}): {escape(o.error)}"
            for o in summary.failed_outlets[:15]
        ]
        if len(summary.failed_outlets) > 15:
            out_lines.append(f"... and {len(summary.failed_outlets) - 15} more failed outlets")
        con.print(
            Panel(
                "\n".join(out_lines),
                title=f"Failed Outlets ({len(summary.failed_outlets)})",
                border_style="yellow",
            )
        )

    if summary.warnings_and_errors:
        issue_lines: list[str] = []
        for idx, issue in enumerate(summary.warnings_and_errors[:30], start=1):
            lvl_color = "yellow" if issue.level == "WARNING" else "red"
            issue_lines.append(
                f"{idx}. [dim]{issue.timestamp}[/dim] "
                f"[{lvl_color}]{escape(issue.level)}[/{lvl_color}] "
                f"[cyan]{escape(issue.logger_name)}[/cyan]: {escape(issue.message)}"
            )
            if issue.traceback:
                last_tb = issue.traceback.strip().splitlines()[-1]
                issue_lines.append(f"   [red]{escape(last_tb)}[/red]")
        if len(summary.warnings_and_errors) > 30:
            rem = len(summary.warnings_and_errors) - 30
            issue_lines.append(f"... and {rem} more issues (see full log file)")
        con.print(
            Panel(
                "\n".join(issue_lines),
                title=f"Warnings & Errors ({len(summary.warnings_and_errors)})",
                border_style="red",
            )
        )
    else:
        con.print("[green]✓ 0 warnings, 0 errors[/green]")
