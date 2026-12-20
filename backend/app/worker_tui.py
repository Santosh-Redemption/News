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
from itertools import islice
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

from rich import box
from rich.console import Console
from rich.markup import escape
from rich.panel import Panel
from rich.table import Table
from rich.text import Text
from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.containers import Horizontal, Vertical
from textual.events import Resize
from textual.theme import Theme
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
    JobEvent,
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

_MAX_LIVE_LINES = 2000
_MAX_ISSUE_LINES = 2000
_MAX_TICK_ROWS = 200

# Bengal Forest Ops palette tokens (derived from DESIGN.md)
BG_CANVAS = "#061410"
BG_SUBTLE = "#0b201a"
BG_SURFACE = "#0e2b23"
BG_HOVER = "#13332a"
BG_ELEVATED = "#163b31"
BORDER_RULE = "#1f4a3e"
BORDER_FOCUS = "#3b8f75"

INK_PRIMARY = "#f5f2eb"
INK_SECONDARY = "#b7cec6"
INK_MUTED = "#769a8d"

SEM_OK = "#52c49b"
SEM_OK_BG = "#0a4d36"
SEM_INFO = "#6bb0eb"
SEM_INFO_BG = "#0f4377"
SEM_WARN = "#e6b96c"
SEM_WARN_BG = "#423012"
SEM_ERR = "#ef7b6f"
SEM_ERR_BG = "#4c100a"

COMPACT_BREAKPOINT = 102

APARAJEYO_FOREST_THEME = Theme(
    name="aparajeyo-forest",
    primary=BORDER_FOCUS,
    secondary=SEM_INFO,
    accent="#7bc4ab",
    success=SEM_OK,
    warning=SEM_WARN,
    error=SEM_ERR,
    foreground=INK_PRIMARY,
    background=BG_CANVAS,
    surface=BG_SURFACE,
    panel=BG_HOVER,
    dark=True,
    variables={
        "block-cursor-background": BG_ELEVATED,
        "block-cursor-foreground": INK_PRIMARY,
        "block-cursor-text-style": "bold",
        "block-cursor-blurred-background": BG_HOVER,
        "block-cursor-blurred-foreground": INK_SECONDARY,
        "block-hover-background": BG_HOVER,
        "footer-background": BG_SURFACE,
        "footer-foreground": INK_SECONDARY,
        "footer-key-foreground": INK_PRIMARY,
        "footer-key-background": BORDER_RULE,
        "footer-description-foreground": INK_SECONDARY,
        "footer-description-background": BG_SURFACE,
        "footer-item-background": BG_SURFACE,
        "scrollbar": BORDER_RULE,
        "scrollbar-hover": BORDER_FOCUS,
        "scrollbar-active": "#76b8a2",
        "scrollbar-background": BG_CANVAS,
        "scrollbar-corner-color": BG_CANVAS,
        "border": BORDER_FOCUS,
        "border-blurred": BORDER_RULE,
        "input-cursor-background": INK_PRIMARY,
        "input-cursor-foreground": BG_CANVAS,
        "input-selection-background": f"{BORDER_FOCUS} 40%",
    },
)

_PIPELINE_STAGES: tuple[tuple[str, str, str], ...] = (
    ("alerts", "Alerts", "Alrt"),
    ("feed_poll", "Feeds", "Feed"),
    ("pre_dedup", "Dedup", "Ddup"),
    ("embed", "Embed", "Embd"),
    ("process", "Process", "Proc"),
    ("consolidate", "Merge", "Mrge"),
    ("summarize", "Summ", "Summ"),
    ("developing_events", "Events", "Evts"),
    ("prune", "Prune", "Prun"),
)

_STAGE_LABELS: dict[str, str] = {
    "alerts": "Official Alerts",
    "feed_poll": "Feed Polling",
    "pre_dedup": "Pre-Dedup & Scope",
    "embed": "BGE-M3 Embedding",
    "process": "Processing Articles",
    "consolidate": "Cluster Consolidation",
    "summarize": "LLM Summarization",
    "developing_events": "Developing Events",
    "prune": "Storage Pruning",
    "idle": "Waiting for Next Tick",
}

StageState = Literal["pending", "active", "done", "error"]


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


def _truncate_pad(text: str, width: int) -> str:
    cleaned = text.strip()
    if len(cleaned) > width:
        if width <= 1:
            return cleaned[:width]
        return f"{cleaned[: width - 1]}…"
    return cleaned.ljust(width)


def _format_live_line(
    ts: str,
    badge_markup: str,
    source: str,
    message: str,
    *,
    source_width: int = 18,
) -> str:
    """Format a live-feed event with tabular timestamp, fixed badge, and source column."""
    src_col = escape(_truncate_pad(source, source_width))
    return (
        f"[{INK_MUTED}]{escape(ts)}[/]  {badge_markup}  "
        f"[{INK_SECONDARY}]{src_col}[/]  [{INK_PRIMARY}]{message}[/]"
    )


def _num_cell(value: int | str) -> Text:
    return Text(str(value), justify="right", style=INK_PRIMARY)


def _err_cell(value: int) -> Text:
    style = f"bold {SEM_ERR}" if value > 0 else INK_MUTED
    return Text(str(value), justify="right", style=style)


@dataclass(frozen=True, slots=True)
class _LiveEntry:
    plain: str
    rich_markup: str
    level: str = "INFO"
    is_noise: bool = False


class WorkerTuiApp(App[SessionSummary]):
    """Full-screen live operations dashboard for the Aparajeyo News worker."""

    TITLE = "Aparajeyo Worker"
    CSS = f"""
    Screen {{
        background: {BG_CANVAS};
        color: {INK_PRIMARY};
    }}

    #top-bar {{
        height: 2;
        background: {BG_SURFACE};
        border-bottom: solid {BORDER_RULE};
        padding: 0 1;
    }}
    #bar-title {{
        width: auto;
        color: {INK_PRIMARY};
    }}
    #bar-meta {{
        width: 1fr;
        text-align: right;
        color: {INK_SECONDARY};
    }}

    #pipeline-box {{
        height: auto;
        background: {BG_SUBTLE};
        border-bottom: solid {BORDER_RULE};
        padding: 0 1;
    }}
    #pipeline-stepper {{
        height: 1;
        width: 1fr;
        color: {INK_SECONDARY};
    }}
    #stage-row {{
        height: 1;
        width: 1fr;
    }}
    #stage-label {{
        width: 24;
        color: {INK_PRIMARY};
        text-style: bold;
    }}
    Screen.compact #stage-label {{
        width: 19;
    }}
    #stage-progress {{
        width: 1fr;
        padding: 0 1;
    }}
    #stage-progress Bar {{
        width: 1fr;
    }}
    #stage-progress Bar > .bar--bar {{
        color: {BORDER_FOCUS};
        background: {BG_ELEVATED};
    }}
    #stage-progress Bar > .bar--complete {{
        color: {SEM_OK};
        background: {BG_ELEVATED};
    }}
    #stage-progress Bar > .bar--indeterminate {{
        color: {SEM_INFO};
        background: {BG_ELEVATED};
    }}
    #stage-progress PercentageStatus {{
        color: {INK_SECONDARY};
    }}
    #stage-meta {{
        width: auto;
        max-width: 40;
        text-align: right;
        color: {INK_SECONDARY};
    }}
    Screen.compact #stage-meta {{
        max-width: 26;
    }}

    #kpi-cards {{
        height: 3;
        background: {BG_CANVAS};
        border-bottom: solid {BORDER_RULE};
        padding: 0 1;
    }}
    .kpi-tile {{
        width: 1fr;
        height: 2;
        background: {BG_SURFACE};
        padding: 0 1;
        margin-right: 1;
        color: {INK_PRIMARY};
    }}
    #kpi-llm {{
        margin-right: 0;
    }}

    #main-tabs {{
        height: 1fr;
        background: {BG_CANVAS};
    }}
    #main-tabs > ContentTabs {{
        background: {BG_SURFACE};
        border-bottom: solid {BORDER_RULE};
    }}
    #main-tabs Tabs {{
        background: {BG_SURFACE};
    }}
    #main-tabs Tab {{
        color: {INK_SECONDARY};
        background: {BG_SURFACE};
        padding: 0 2;
    }}
    Screen.compact #main-tabs Tab {{
        padding: 0 1;
    }}
    #main-tabs Tab:hover {{
        color: {INK_PRIMARY};
        background: {BG_HOVER};
    }}
    #main-tabs Tab.-active {{
        color: {INK_PRIMARY};
        background: {BG_ELEVATED};
        text-style: bold;
    }}
    #main-tabs Underline > .underline--bar {{
        color: {SEM_OK};
        background: {BORDER_RULE};
    }}
    #main-tabs TabPane {{
        height: 1fr;
        padding: 0;
        background: {BG_CANVAS};
    }}

    #live-banner {{
        height: 1;
        padding: 0 1;
        background: {SEM_WARN_BG};
        color: {SEM_WARN};
        text-style: bold;
    }}
    #live-banner.banner-complete {{
        background: {SEM_OK_BG};
        color: {SEM_OK};
    }}
    #live-filter {{
        height: 3;
        border: tall {BORDER_FOCUS};
        background: {BG_SUBTLE};
        color: {INK_PRIMARY};
        margin: 0;
    }}
    #live-filter-status {{
        height: 1;
        padding: 0 1;
        background: {BG_ELEVATED};
        color: {INK_SECONDARY};
    }}
    .empty-state {{
        height: 1;
        padding: 0 1;
        color: {INK_MUTED};
        background: {BG_CANVAS};
    }}
    .empty-ok {{
        color: {SEM_OK};
    }}
    .hidden {{
        display: none;
    }}

    RichLog {{
        background: {BG_CANVAS};
        color: {INK_PRIMARY};
        border: none;
        padding: 0 1;
        height: 1fr;
    }}
    RichLog:focus {{
        background-tint: {BG_HOVER} 20%;
    }}

    DataTable {{
        background: {BG_CANVAS};
        color: {INK_PRIMARY};
        border: none;
        height: 1fr;
    }}
    DataTable > .datatable--header {{
        background: {BG_SURFACE};
        color: {INK_SECONDARY};
        text-style: bold;
    }}
    DataTable > .datatable--odd-row {{
        background: {BG_SUBTLE};
    }}
    DataTable > .datatable--even-row {{
        background: {BG_CANVAS};
    }}
    DataTable > .datatable--cursor {{
        background: #1b4d3e;
        color: {INK_PRIMARY};
        text-style: bold;
    }}
    DataTable > .datatable--hover {{
        background: {BG_HOVER};
    }}

    .section-title {{
        height: 1;
        background: {BG_SURFACE};
        color: {INK_SECONDARY};
        text-style: bold;
        padding: 0 1;
    }}
    #outlets-section-title {{
        height: 2;
        border-top: solid {BORDER_RULE};
    }}
    #alerts-table,
    #outlets-table,
    #ticks-table,
    #jobs-table {{
        height: 1fr;
    }}

    Footer {{
        background: {BG_SURFACE};
        color: {INK_SECONDARY};
    }}
    """

    BINDINGS = [
        Binding("1", "switch_tab('tab-live')", "Feed"),
        Binding("2", "switch_tab('tab-sources')", "Sources"),
        Binding("3", "switch_tab('tab-issues')", "Issues"),
        Binding("4", "switch_tab('tab-ticks')", "Ticks"),
        Binding("5", "switch_tab('tab-jobs')", "Jobs"),
        Binding("slash", "toggle_filter", "Filter"),
        Binding("escape", "clear_or_hide_filter", "Clear", show=False),
        Binding("p", "toggle_pause", "Pause"),
        Binding("v", "toggle_verbose", "Verbose"),
        Binding("r", "trigger_tick", "Run Now"),
        Binding("q", "quit_worker", "Quit"),
        Binding("ctrl+c", "quit_worker", "Quit", show=False),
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
        alert_interval_minutes: int | None = None,
        llm_profile: str = "paid",
        verbose: bool = False,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.register_theme(APARAJEYO_FOREST_THEME)
        self.theme = APARAJEYO_FOREST_THEME.name

        self._worker_coro_factory = worker_coro_factory
        self._mode_label = mode_label
        self._db_target = db_target
        self._embedder_label = embedder_label
        self._daily_budget_usd = daily_budget_usd
        self._log_file = log_file
        self._auto_exit_on_complete = auto_exit_on_complete
        self._interval_minutes = interval_minutes
        self._alert_interval_minutes = alert_interval_minutes
        self._llm_profile = (llm_profile or "paid").strip().lower() or "paid"
        self._verbose = bool(verbose)

        self._stop_event = asyncio.Event()
        self._trigger_event = asyncio.Event()
        self._collector = SummaryCollector(
            mode=mode_label,
            daily_budget_usd=daily_budget_usd,
            log_file=log_file,
            llm_profile=self._llm_profile,
        )
        self._started_mono = time.monotonic()
        self._stage_started_mono = self._started_mono
        self._current_stage = "Initializing…"
        self._next_tick_at_mono: float | None = None
        self._next_news_at_mono: float | None = None
        self._next_alert_at_mono: float | None = None
        self._completed = False
        self._paused = False
        self._is_idle = False
        self._shutting_down = False
        self._shutdown_task: asyncio.Task[None] | None = None
        self._is_compact = False
        self._filter_text = ""

        self._stages_spec: tuple[tuple[str, str, str], ...] = (
            (("alerts", "Official Alerts", "Official Alerts"),)
            if mode_label == "alerts-only"
            else _PIPELINE_STAGES
        )
        self._stage_states: dict[str, StageState] = {
            key: "pending" for key, _, _ in self._stages_spec
        }
        self._active_stages: dict[str, StageEvent] = {}
        self._stage_started_mono_by_key: dict[str, float] = {}

        self._live_entries: deque[_LiveEntry] = deque(maxlen=_MAX_LIVE_LINES)
        self._issue_count = 0
        self._warning_count = 0
        self._error_count = 0
        self._outlet_ok = 0
        self._outlet_err = 0
        self._ingested_new = 0
        self._ingested_edits = 0
        self._ingested_filtered = 0
        self._tick_outlet_ok = 0
        self._tick_outlet_err = 0
        self._tick_ingested_new = 0
        self._tick_ingested_filtered = 0
        self._alert_llm_calls = 0

        self._alert_row_keys: set[str] = set()
        self._outlet_row_keys: set[str] = set()
        self._tick_row_keys: deque[Any] = deque()
        self._jobs: dict[str, JobEvent] = {}
        self._job_row_keys: set[str] = set()
        self._main_thread_id = threading.get_ident()
        self._worker_task: Any = None
        self._subscribed = False

    def compose(self) -> ComposeResult:
        with Horizontal(id="top-bar"):
            yield Static("", id="bar-title")
            yield Static("", id="bar-meta")
        with Vertical(id="pipeline-box"):
            yield Static("", id="pipeline-stepper")
            with Horizontal(id="stage-row"):
                yield Static("Initializing…", id="stage-label")
                yield ProgressBar(total=100, show_eta=False, id="stage-progress")
                yield Static("00:00", id="stage-meta")
        with Horizontal(id="kpi-cards"):
            yield Static("", id="kpi-outlets", classes="kpi-tile")
            yield Static("", id="kpi-news", classes="kpi-tile")
            yield Static("", id="kpi-alerts", classes="kpi-tile")
            yield Static("", id="kpi-llm", classes="kpi-tile")
        with TabbedContent(initial="tab-live", id="main-tabs"):
            with TabPane("Live Feed", id="tab-live"):
                yield Static("", id="live-banner", classes="hidden")
                yield Input(
                    placeholder="Filter live feed (type to filter, Esc to clear)…",
                    id="live-filter",
                    classes="hidden",
                )
                yield Static("", id="live-filter-status", classes="hidden")
                yield Static(
                    "Waiting for worker telemetry — milestones, LLM calls, and logs appear here.",
                    id="live-empty",
                    classes="empty-state",
                )
                yield RichLog(
                    id="live-log",
                    highlight=False,
                    markup=True,
                    wrap=True,
                    max_lines=_MAX_LIVE_LINES,
                )
            with TabPane("Alerts & Outlets", id="tab-sources"):
                yield Static(
                    "OFFICIAL ALERT SOURCES",
                    id="alerts-section-title",
                    classes="section-title",
                )
                yield Static(
                    "No alert sources polled yet.",
                    id="alerts-empty",
                    classes="empty-state",
                )
                yield DataTable(id="alerts-table", zebra_stripes=True, cursor_type="row")
                yield Static(
                    "OUTLET FEED ACTIVITY",
                    id="outlets-section-title",
                    classes="section-title",
                )
                yield Static(
                    "No active inserts or outlet errors yet.",
                    id="outlets-empty",
                    classes="empty-state",
                )
                yield DataTable(id="outlets-table", zebra_stripes=True, cursor_type="row")
            with TabPane("Warnings & Errors (0)", id="tab-issues"):
                yield Static(
                    "0 warnings · 0 errors",
                    id="issues-header",
                    classes="section-title",
                )
                yield Static(
                    "✓ No warnings or errors recorded in this session.",
                    id="issues-empty",
                    classes="empty-state empty-ok",
                )
                yield RichLog(
                    id="issues-log",
                    highlight=False,
                    markup=True,
                    wrap=True,
                    max_lines=_MAX_ISSUE_LINES,
                )
            with TabPane("Tick History", id="tab-ticks"):
                yield Static(
                    "COMPLETED TICKS  ·  0 runs",
                    id="ticks-header",
                    classes="section-title",
                )
                yield Static(
                    "No ticks completed yet — press r to trigger an immediate run.",
                    id="ticks-empty",
                    classes="empty-state",
                )
                yield DataTable(id="ticks-table", zebra_stripes=True, cursor_type="row")
            with TabPane("Jobs (0)", id="tab-jobs"):
                yield Static(
                    "0 active · 0 total",
                    id="jobs-header",
                    classes="section-title",
                )
                yield Static(
                    "No jobs or background tasks recorded yet.",
                    id="jobs-empty",
                    classes="empty-state",
                )
                yield DataTable(id="jobs-table", zebra_stripes=True, cursor_type="row")
        yield Footer(compact=True, show_command_palette=False)

    def on_mount(self) -> None:
        self._main_thread_id = threading.get_ident()
        self._apply_compact_mode(self.size.width < COMPACT_BREAKPOINT)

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
            "Summ",
            "Evts",
            "Alerts Up/Chg/Exp",
            "Spend",
        ):
            ticks_table.add_column(col)

        jobs_table = self.query_one("#jobs-table", DataTable)
        jobs_table.add_column("Job", key="job")
        jobs_table.add_column("Kind", key="kind")
        jobs_table.add_column("Status", key="status")
        jobs_table.add_column("Progress", key="progress")
        jobs_table.add_column("Elapsed", key="elapsed")
        jobs_table.add_column("Detail", key="detail")

        subscribe(self._on_telemetry_event, replay=True)
        self._subscribed = True
        self._refresh_header_meta()
        self._refresh_stepper()
        self._refresh_kpi_cards()
        self._refresh_live_banner()
        self.set_interval(1.0, self._refresh_clock)
        self._worker_task = self.run_worker(
            self._run_backend_worker(),
            name="aparajeyo-worker-loop",
            exclusive=False,
        )

    def on_resize(self, event: Resize) -> None:
        self._apply_compact_mode(event.size.width < COMPACT_BREAKPOINT)

    def _apply_compact_mode(self, compact: bool) -> None:
        if compact == self._is_compact and self.screen.has_class("compact") == compact:
            return
        self._is_compact = compact
        self.screen.set_class(compact, "compact")
        self._refresh_header_meta()
        self._refresh_stepper()
        self._refresh_kpi_cards()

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
            self._is_idle = False
            self._current_stage = "Complete (press q to exit)"
            self._update_stage_bar(progress=100.0, detail="Finished")
            self._refresh_header_meta()
            self._refresh_live_banner()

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
        elif isinstance(event, JobEvent):
            self._handle_job_event(event)
        elif isinstance(event, LogEvent):
            self._handle_log_event(event)

    def _is_entry_visible(self, entry: _LiveEntry) -> bool:
        if not self._verbose and (entry.is_noise or entry.level == "DEBUG"):
            return False
        if self._filter_text and self._filter_text.lower() not in entry.plain.lower():
            return False
        return True

    def _append_live_entry(
        self,
        plain: str,
        rich_markup: str,
        *,
        level: str = "INFO",
        is_noise: bool = False,
    ) -> None:
        entry = _LiveEntry(
            plain=plain,
            rich_markup=rich_markup,
            level=level,
            is_noise=is_noise,
        )
        self._live_entries.append(entry)
        if not self._verbose and (is_noise or level == "DEBUG"):
            return
        try:
            self.query_one("#live-empty", Static).add_class("hidden")
        except Exception:
            pass
        if self._filter_text:
            self._refresh_filter_status()
            if self._filter_text.lower() not in plain.lower():
                return
        try:
            live_log = self.query_one("#live-log", RichLog)
            live_log.write(rich_markup, scroll_end=not self._paused)
        except Exception:
            pass

    def _refresh_filter_status(self) -> None:
        try:
            status = self.query_one("#live-filter-status", Static)
            needle = self._filter_text.strip()
            if not needle:
                status.add_class("hidden")
                return
            low = needle.lower()
            visible_pool = [
                entry
                for entry in self._live_entries
                if self._verbose or (not entry.is_noise and entry.level != "DEBUG")
            ]
            total = len(visible_pool)
            matches = sum(1 for entry in visible_pool if low in entry.plain.lower())
            status.remove_class("hidden")
            status.update(
                f"[{INK_SECONDARY}]Showing [bold {INK_PRIMARY}]{matches}[/] / {total} "
                f"events matching [bold {SEM_OK}]“{escape(needle)}”[/]  ·  Esc to clear[/]"
            )
        except Exception:
            pass

    def _rebuild_live_log(self) -> None:
        try:
            live_log = self.query_one("#live-log", RichLog)
            live_log.clear()
            any_visible = False
            for entry in self._live_entries:
                if self._is_entry_visible(entry):
                    live_log.write(entry.rich_markup, scroll_end=False)
                    any_visible = True
            try:
                empty = self.query_one("#live-empty", Static)
                if any_visible:
                    empty.add_class("hidden")
                else:
                    empty.remove_class("hidden")
            except Exception:
                pass
            if not self._paused:
                live_log.scroll_end(animate=False)
            self._refresh_filter_status()
        except Exception:
            pass

    def _stage_bar_values(self, event: StageEvent) -> tuple[float | None, str]:
        pct: float | None = None
        if event.total > 0:
            pct = max(0.0, min(100.0, (event.current / event.total) * 100.0))
        elif event.status == "done" or event.stage == "idle":
            pct = 100.0

        detail_parts: list[str] = []
        if event.total > 0:
            detail_parts.append(f"{event.current}/{event.total}")
        if event.detail:
            detail_parts.append(event.detail)
        if event.elapsed_s > 0:
            detail_parts.append(f"{event.elapsed_s:.1f}s")
        return pct, " · ".join(detail_parts)

    def _select_primary_active_stage(self) -> StageEvent | None:
        if not self._active_stages:
            return None
        news_active = [ev for k, ev in self._active_stages.items() if k != "alerts"]
        if news_active:
            return news_active[-1]
        return self._active_stages.get("alerts")

    def _handle_stage_event(self, event: StageEvent) -> None:
        label = _STAGE_LABELS.get(event.stage, event.stage)
        stage_keys = [k for k, _, _ in self._stages_spec]

        if event.stage == "idle":
            if self._active_stages:
                return
            self._is_idle = True
            self._current_stage = label
            now_mono = time.monotonic()
            if event.next_news_in_s is not None or event.next_alert_in_s is not None:
                self._next_news_at_mono = (
                    now_mono + max(0.0, event.next_news_in_s)
                    if event.next_news_in_s is not None
                    else None
                )
                self._next_alert_at_mono = (
                    now_mono + max(0.0, event.next_alert_in_s)
                    if event.next_alert_in_s is not None
                    else None
                )
                self._next_tick_at_mono = None
            else:
                self._next_news_at_mono = None
                self._next_alert_at_mono = None
                if self._interval_minutes:
                    self._next_tick_at_mono = now_mono + (self._interval_minutes * 60)
            self._refresh_header_meta()
            self._refresh_stepper()
            pct, detail = self._stage_bar_values(event)
            self._update_stage_bar(progress=pct, detail=detail)
            return

        self._is_idle = False
        self._next_tick_at_mono = None
        self._next_news_at_mono = None
        self._next_alert_at_mono = None
        now_mono = time.monotonic()

        if event.status == "started":
            if event.stage in stage_keys:
                if event.stage == "alerts":
                    self._stage_states["alerts"] = "active"
                else:
                    news_keys = [k for k in stage_keys if k != "alerts"]
                    if event.stage in news_keys:
                        idx = news_keys.index(event.stage)
                        if self._stage_states.get(event.stage) in ("done", "error") or any(
                            self._stage_states.get(k) != "pending" for k in news_keys[idx:]
                        ):
                            for k in news_keys[idx:]:
                                self._stage_states[k] = "pending"
                    self._stage_states[event.stage] = "active"
            self._active_stages[event.stage] = event
            self._stage_started_mono_by_key[event.stage] = now_mono
            self._refresh_header_meta()
        elif event.status == "progress":
            if event.stage in stage_keys:
                self._stage_states[event.stage] = "active"
            self._active_stages[event.stage] = event
            self._stage_started_mono_by_key.setdefault(event.stage, now_mono)
        elif event.status == "done":
            if event.stage in stage_keys:
                self._stage_states[event.stage] = "done"
            self._active_stages.pop(event.stage, None)
        elif event.status == "error":
            if event.stage in stage_keys:
                self._stage_states[event.stage] = "error"
            self._active_stages.pop(event.stage, None)

        self._refresh_stepper()

        primary = self._select_primary_active_stage()
        if primary is not None:
            self._current_stage = _STAGE_LABELS.get(primary.stage, primary.stage)
            self._stage_started_mono = self._stage_started_mono_by_key.get(
                primary.stage, now_mono
            )
            pct, detail = self._stage_bar_values(primary)
            self._update_stage_bar(progress=pct, detail=detail)
        else:
            self._current_stage = label
            self._stage_started_mono = self._stage_started_mono_by_key.get(
                event.stage, now_mono
            )
            pct, detail = self._stage_bar_values(event)
            self._update_stage_bar(progress=pct, detail=detail)

        if event.status in ("started", "done", "error"):
            ts = _now_bst_hms()
            is_err = event.status == "error"
            badge = (
                f"[bold {SEM_ERR} on {SEM_ERR_BG}] ERR [/]"
                if is_err
                else f"[bold {SEM_INFO} on {SEM_INFO_BG}] STG [/]"
            )
            if event.status == "started":
                detail_txt = event.detail or (
                    f"started ({event.total})" if event.total > 0 else "started"
                )
            else:
                detail_txt = event.detail or event.status
            suffix = f" · {event.elapsed_s:.1f}s" if event.elapsed_s > 0 else ""
            plain = f"[{ts}] {label}: {detail_txt}{suffix}"
            msg_markup = (
                f"[{SEM_ERR if is_err else INK_PRIMARY}]{escape(detail_txt)}[/]"
                f"[{INK_MUTED}]{escape(suffix)}[/]"
            )
            rich_msg = _format_live_line(
                ts,
                badge,
                label,
                msg_markup,
                source_width=14 if self._is_compact else 18,
            )
            self._append_live_entry(plain, rich_msg)

    def _refresh_stepper(self) -> None:
        parts: list[str] = []
        for key, wide_label, short_label in self._stages_spec:
            lbl = short_label if self._is_compact else wide_label
            state = self._stage_states.get(key, "pending")
            if state == "done":
                parts.append(f"[{SEM_OK}]● {escape(lbl)}[/]")
            elif state == "active":
                parts.append(f"[bold {INK_PRIMARY} on #1f6e56] ◉ {escape(lbl)} [/]")
            elif state == "error":
                parts.append(f"[bold {SEM_ERR} on {SEM_ERR_BG}] ✕ {escape(lbl)} [/]")
            else:
                parts.append(f"[{INK_MUTED}]○ {escape(lbl)}[/]")
        sep = f" [{BORDER_RULE}]›[/] "
        try:
            self.query_one("#pipeline-stepper", Static).update(sep.join(parts))
        except Exception:
            pass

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
            self.query_one("#alerts-empty", Static).add_class("hidden")
            table = self.query_one("#alerts-table", DataTable)
            status_cell = {
                "ok": Text("● ok", style=SEM_OK),
                "not_modified": Text("◌ 304", style=SEM_WARN),
                "error": Text("✕ ERR", style=f"bold {SEM_ERR}"),
            }.get(event.status, Text(event.status, style=INK_PRIMARY))
            err_cell = (
                Text(event.error[:160], style=SEM_ERR)
                if event.error
                else Text("—", style=INK_MUTED)
            )
            row_values = (
                Text(event.source_id, style=INK_PRIMARY),
                Text(event.adapter_type, style=INK_SECONDARY),
                status_cell,
                _num_cell(event.upserted),
                _num_cell(event.changed),
                _num_cell(event.expired),
                Text(f"{event.duration_s:.1f}s", justify="right", style=INK_SECONDARY),
                err_cell,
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
            sources = list(self._collector.summary.alert_sources.values())
            ok_c = sum(1 for src in sources if src.status == "ok")
            err_c = sum(1 for src in sources if src.status == "error")
            self.query_one("#alerts-section-title", Static).update(
                f"OFFICIAL ALERT SOURCES  ·  {len(sources)} polled ({ok_c} ok, {err_c} err)"
            )
        except Exception:
            pass

        self._refresh_kpi_cards()

    def _handle_outlet_event(self, event: OutletPollEvent) -> None:
        if event.status == "ok":
            self._outlet_ok += 1
            self._tick_outlet_ok += 1
        else:
            self._outlet_err += 1
            self._tick_outlet_err += 1
        self._ingested_new += event.inserted
        self._tick_ingested_new += event.inserted
        self._ingested_filtered += event.filtered
        self._tick_ingested_filtered += event.filtered

        try:
            self.query_one("#outlets-empty", Static).add_class("hidden")
            table = self.query_one("#outlets-table", DataTable)
            status_cell = (
                Text("✕ ERR", style=f"bold {SEM_ERR}")
                if event.status == "error"
                else Text("● ok", style=SEM_OK)
            )
            err_cell = (
                Text(event.error[:160], style=SEM_ERR)
                if event.error
                else Text("—", style=INK_MUTED)
            )
            vals = (
                Text(event.outlet_id, style=INK_PRIMARY),
                Text(event.feed_type, style=INK_SECONDARY),
                status_cell,
                _num_cell(event.candidates),
                _num_cell(event.inserted),
                _num_cell(event.filtered),
                err_cell,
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
            self.query_one("#outlets-section-title", Static).update(
                f"OUTLET FEED ACTIVITY  ·  {self._outlet_ok} ok, {self._outlet_err} err"
            )
        except Exception:
            pass
        self._refresh_kpi_cards()

    def _handle_outlet_summary_event(self, event: OutletPollSummaryEvent) -> None:
        self._outlet_ok = max(0, self._outlet_ok - self._tick_outlet_ok) + event.ok_outlets
        self._outlet_err = max(0, self._outlet_err - self._tick_outlet_err) + event.failed_outlets
        self._ingested_new = (
            max(0, self._ingested_new - self._tick_ingested_new) + event.new_articles
        )
        self._ingested_filtered = (
            max(0, self._ingested_filtered - self._tick_ingested_filtered)
            + event.filtered_tombstones
        )
        self._ingested_edits += event.updated_edits
        self._tick_outlet_ok = 0
        self._tick_outlet_err = 0
        self._tick_ingested_new = 0
        self._tick_ingested_filtered = 0
        try:
            self.query_one("#outlets-section-title", Static).update(
                f"OUTLET FEED ACTIVITY  ·  {event.ok_outlets}/{event.total_outlets} ok, "
                f"{event.failed_outlets} err (session {self._outlet_ok} ok, {self._outlet_err} err)"
            )
        except Exception:
            pass
        self._refresh_kpi_cards()

    def _handle_llm_event(self, event: LlmCallEvent) -> None:
        if event.caller in ("alert_batch", "alert_bilingual") and event.status == "ok":
            self._alert_llm_calls += 1
        ts = _now_bst_hms()
        badge_map = {
            "ok": f"[bold {SEM_OK} on {SEM_OK_BG}] LLM [/]",
            "fallback": f"[bold {SEM_WARN} on {SEM_WARN_BG}] FLB [/]",
            "cooldown": f"[bold {SEM_ERR} on {SEM_ERR_BG}] CD  [/]",
            "budget_skip": f"[bold {SEM_WARN} on {SEM_WARN_BG}] CAP [/]",
            "error": f"[bold {SEM_ERR} on {SEM_ERR_BG}] ERR [/]",
        }
        badge = badge_map.get(event.status, f"[bold {SEM_INFO} on {SEM_INFO_BG}] LLM [/]")
        short_model = event.model.split("/")[-1]
        if event.status == "ok":
            detail = (
                f"{short_model} · {event.items}it · "
                f"{event.prompt_tokens}+{event.completion_tokens}t · ${event.cost_usd:.5f}"
            )
        else:
            extra = f" · {event.detail}" if event.detail else ""
            detail = f"{short_model} ({event.status}){extra}"

        plain = f"[{ts}] LLM {event.caller} {event.model} [{event.status}] {detail}"
        rich_msg = _format_live_line(
            ts,
            badge,
            event.caller,
            escape(detail),
            source_width=14 if self._is_compact else 18,
        )
        self._append_live_entry(plain, rich_msg)
        self._refresh_kpi_cards()
        self._refresh_header_meta()

    def _handle_tick_summary_event(self, event: TickSummaryEvent) -> None:
        self._refresh_kpi_cards()
        self._refresh_header_meta()
        try:
            self.query_one("#ticks-empty", Static).add_class("hidden")
            ticks_table = self.query_one("#ticks-table", DataTable)
            s = event.stats
            spend = (
                f"${event.daily_spend_usd:.4f}"
                if event.daily_spend_usd is not None
                else "—"
            )
            alerts_triplet = (
                f"{s.get('alerts_upserted', s.get('upserted_alerts', 0))}/"
                f"{s.get('alerts_changed', s.get('changed_alerts', 0))}/"
                f"{s.get('alerts_expired', s.get('expired_alerts', 0))}"
            )
            kind_style = SEM_INFO if event.kind == "news" else SEM_OK
            failed_cnt = int(s.get("failed", 0))
            row_key = ticks_table.add_row(
                Text(_now_bst_hms(), style=INK_MUTED),
                Text(event.kind, style=f"bold {kind_style}"),
                Text(f"{event.duration_s:.1f}s", justify="right", style=INK_SECONDARY),
                _num_cell(s.get("ingested", 0)),
                _num_cell(s.get("processed", 0)),
                _num_cell(s.get("filtered", 0)),
                _err_cell(failed_cnt),
                _num_cell(s.get("consolidated", 0)),
                _num_cell(s.get("summarized", 0)),
                _num_cell(s.get("events_synced", 0)),
                Text(alerts_triplet, justify="right", style=INK_PRIMARY),
                Text(spend, justify="right", style=INK_SECONDARY),
            )
            self._tick_row_keys.append(row_key)
            while len(self._tick_row_keys) > _MAX_TICK_ROWS:
                oldest_key = self._tick_row_keys.popleft()
                try:
                    ticks_table.remove_row(oldest_key)
                except Exception:
                    pass
            self.query_one("#ticks-header", Static).update(
                f"COMPLETED TICKS  ·  {ticks_table.row_count} runs"
            )
        except Exception:
            pass

    def _handle_job_event(self, event: JobEvent) -> None:
        prev = self._jobs.get(event.job_id)
        self._jobs[event.job_id] = event
        total_jobs = len(self._jobs)
        active_jobs = sum(
            1 for job in self._jobs.values() if job.status in ("queued", "running")
        )
        try:
            tabs = self.query_one("#main-tabs", TabbedContent)
            tab = tabs.get_tab("tab-jobs")
            tab.label = f"Jobs ({active_jobs}/{total_jobs})"
            self.query_one("#jobs-empty", Static).add_class("hidden")
            self.query_one("#jobs-header", Static).update(
                f"{active_jobs} active · {total_jobs} total"
            )
            jobs_table = self.query_one("#jobs-table", DataTable)
            status_cell = {
                "queued": Text("◌ queued", style=INK_MUTED),
                "running": Text("◉ running", style=SEM_INFO),
                "done": Text("● done", style=SEM_OK),
                "error": Text("✕ ERR", style=f"bold {SEM_ERR}"),
                "skipped": Text("◌ skip", style=SEM_WARN),
            }.get(event.status, Text(event.status, style=INK_PRIMARY))
            if event.total > 0:
                prog_txt = f"{event.current}/{event.total}"
            elif event.current > 0:
                prog_txt = str(event.current)
            else:
                prog_txt = "—"
            elapsed_txt = f"{event.elapsed_s:.1f}s" if event.elapsed_s > 0 else "—"
            detail_clean = event.detail.strip()
            if len(detail_clean) > 160:
                detail_clean = f"{detail_clean[:159]}…"
            detail_cell = (
                Text(detail_clean, style=SEM_ERR if event.status == "error" else INK_SECONDARY)
                if detail_clean
                else Text("—", style=INK_MUTED)
            )
            row_values = (
                Text(event.name, style=INK_PRIMARY),
                Text(event.kind, style=INK_SECONDARY),
                status_cell,
                Text(prog_txt, justify="right", style=INK_PRIMARY),
                Text(elapsed_txt, justify="right", style=INK_SECONDARY),
                detail_cell,
            )
            if event.job_id in self._job_row_keys:
                cols = ("job", "kind", "status", "progress", "elapsed", "detail")
                for col_key, val in zip(cols, row_values, strict=True):
                    jobs_table.update_cell(event.job_id, col_key, val)
            else:
                jobs_table.add_row(*row_values, key=event.job_id)
                self._job_row_keys.add(event.job_id)
        except Exception:
            pass

        if event.status in ("running", "done", "error") and (
            prev is None or prev.status != event.status
        ):
            ts = _now_bst_hms()
            badge_map = {
                "running": f"[bold {SEM_INFO} on {SEM_INFO_BG}] JOB [/]",
                "done": f"[bold {SEM_OK} on {SEM_OK_BG}] JOB [/]",
                "error": f"[bold {SEM_ERR} on {SEM_ERR_BG}] ERR [/]",
            }
            detail_part = f" · {event.detail}" if event.detail else ""
            elapsed_part = f" · {event.elapsed_s:.1f}s" if event.elapsed_s > 0 else ""
            plain = (
                f"[{ts}] JOB {event.kind} {event.name} ({event.status})"
                f"{detail_part}{elapsed_part}"
            )
            msg_color = SEM_ERR if event.status == "error" else INK_PRIMARY
            msg_markup = (
                f"[{msg_color}]{escape(event.name)} ({escape(event.status)})"
                f"{escape(detail_part)}[/][{INK_MUTED}]{escape(elapsed_part)}[/]"
            )
            rich_msg = _format_live_line(
                ts,
                badge_map[event.status],
                event.kind,
                msg_markup,
                source_width=14 if self._is_compact else 18,
            )
            self._append_live_entry(plain, rich_msg)

    def _handle_log_event(self, event: LogEvent) -> None:
        src_w = 14 if self._is_compact else 18
        if event.level in ("WARNING", "ERROR", "CRITICAL"):
            self._issue_count += 1
            if event.level == "WARNING":
                self._warning_count += 1
                badge = f"[bold {SEM_WARN} on {SEM_WARN_BG}] WRN [/]"
                msg_color = SEM_WARN
            else:
                self._error_count += 1
                badge = f"[bold {SEM_ERR} on {SEM_ERR_BG}] ERR [/]"
                msg_color = SEM_ERR

            try:
                tabs = self.query_one("#main-tabs", TabbedContent)
                tab = tabs.get_tab("tab-issues")
                tab.label = f"Warnings & Errors ({self._issue_count})"
                self.query_one("#issues-empty", Static).add_class("hidden")
                err_hdr = SEM_ERR if self._error_count else INK_SECONDARY
                self.query_one("#issues-header", Static).update(
                    f"[{SEM_WARN}]{self._warning_count} warnings[/]  ·  "
                    f"[{err_hdr}]{self._error_count} errors[/]"
                )
                issues_log = self.query_one("#issues-log", RichLog)
                issues_log.write(
                    _format_live_line(
                        event.timestamp,
                        badge,
                        event.logger_name,
                        f"[{msg_color}]{escape(event.message)}[/]",
                        source_width=22,
                    )
                )
                if event.traceback:
                    for tb_line in event.traceback.strip().splitlines():
                        issues_log.write(f"          [{SEM_ERR}]{escape(tb_line)}[/]")
            except Exception:
                pass

            plain = f"[{event.timestamp}] {event.level} {event.logger_name}: {event.message}"
            rich_msg = _format_live_line(
                event.timestamp,
                badge,
                event.logger_name,
                f"[{msg_color}]{escape(event.message)}[/]",
                source_width=src_w,
            )
            self._append_live_entry(plain, rich_msg, level=event.level, is_noise=False)
            return

        if event.level == "DEBUG":
            badge = f"[bold {INK_SECONDARY} on {BG_ELEVATED}] DBG [/]"
            plain = f"[{event.timestamp}] DEBUG {event.logger_name}: {event.message}"
            msg_markup = f"[{INK_MUTED}]{escape(event.message)}[/]"
        elif event.is_noise:
            badge = f"[bold {INK_MUTED} on {BG_ELEVATED}] NOI [/]"
            plain = f"[{event.timestamp}] {event.logger_name}: {event.message}"
            msg_markup = f"[{INK_SECONDARY}]{escape(event.message)}[/]"
        else:
            badge = f"[bold {SEM_OK} on {SEM_OK_BG}] LOG [/]"
            plain = f"[{event.timestamp}] {event.logger_name}: {event.message}"
            msg_markup = escape(event.message)

        rich_msg = _format_live_line(
            event.timestamp,
            badge,
            event.logger_name,
            msg_markup,
            source_width=src_w,
        )
        self._append_live_entry(
            plain,
            rich_msg,
            level=event.level,
            is_noise=event.is_noise,
        )

    def _refresh_kpi_cards(self) -> None:
        stats = self._collector.summary.stats
        sources = list(self._collector.summary.alert_sources.values())
        a_ok = sum(1 for src in sources if src.status == "ok")
        a_304 = sum(1 for src in sources if src.status == "not_modified")
        a_err = sum(1 for src in sources if src.status == "error")
        up = stats.get("alerts_upserted", sum(src.upserted for src in sources))
        proc = stats.get("processed", 0)
        fail = stats.get("failed", 0)
        merged = stats.get("consolidated", 0)

        spend = self._collector.summary.daily_spend_usd
        spend_str = f"${spend:.4f}" if spend is not None else "$0.0000"
        llm_calls = self._collector.summary.llm_calls
        llm_fb = self._collector.summary.llm_fallbacks
        llm_err = self._collector.summary.llm_errors
        llm_skip = self._collector.summary.llm_budget_skips

        compact = self._is_compact

        if self._outlet_ok == 0 and self._outlet_err == 0:
            outlets_val = f"[{INK_MUTED}]waiting…[/]"
        elif compact:
            err_part = (
                f"[{SEM_ERR}]{self._outlet_err}err[/]"
                if self._outlet_err
                else f"[{INK_MUTED}]0e[/]"
            )
            outlets_val = f"[{SEM_OK}]{self._outlet_ok}ok[/] · {err_part}"
        else:
            err_part = (
                f"[{SEM_ERR}]{self._outlet_err} err[/]"
                if self._outlet_err
                else f"[{INK_MUTED}]0 err[/]"
            )
            outlets_val = f"[{SEM_OK}]{self._outlet_ok} ok[/] · {err_part}"

        if compact:
            news_val = f"[bold {INK_PRIMARY}]{self._ingested_new}n[/]·{proc}p·{merged}m"
            if self._ingested_edits:
                news_val += f"·{self._ingested_edits}e"
            if fail:
                news_val += f"·[{SEM_ERR}]{fail}f[/]"
        else:
            news_val = (
                f"[bold {INK_PRIMARY}]{self._ingested_new}n[/] · "
                f"[bold {INK_PRIMARY}]{proc}p[/] · "
                f"[bold {INK_PRIMARY}]{merged}m[/]"
            )
            if self._ingested_edits:
                news_val += f" · {self._ingested_edits} ed"
            if fail:
                news_val += f" · [{SEM_ERR}]{fail} fail[/]"

        if not sources:
            alerts_val = f"[{INK_MUTED}]waiting…[/]"
        elif compact:
            err_a = f"[{SEM_ERR}]{a_err}e[/]" if a_err else f"[{INK_MUTED}]0e[/]"
            alerts_val = f"[{SEM_OK}]{a_ok}[/]/{a_304}/{err_a} · [{SEM_INFO}]{up}↑[/]"
            if self._alert_llm_calls:
                alerts_val += f"·{self._alert_llm_calls}llm"
        else:
            err_a = f"[{SEM_ERR}]{a_err}e[/]" if a_err else f"[{INK_MUTED}]0e[/]"
            alerts_val = (
                f"[{SEM_OK}]{a_ok}ok[/] [{SEM_WARN}]{a_304}·304[/] "
                f"{err_a} · [{SEM_INFO}]{up} up[/]"
            )
            if self._alert_llm_calls:
                alerts_val += f" · {self._alert_llm_calls} llm"

        if compact:
            llm_val = f"[bold {INK_PRIMARY}]{spend_str}[/]·{llm_calls}c"
            if llm_fb:
                llm_val += f"·[{SEM_WARN}]{llm_fb}fb[/]"
            if llm_err:
                llm_val += f"·[{SEM_ERR}]{llm_err}e[/]"
            if llm_skip:
                llm_val += f"·[{SEM_WARN}]{llm_skip}cap[/]"
        else:
            budget_short = (
                f"${self._daily_budget_usd:.0f}"
                if self._daily_budget_usd.is_integer()
                else f"${self._daily_budget_usd:.2f}"
            )
            llm_val = (
                f"[bold {INK_PRIMARY}]{spend_str}[/][{INK_MUTED}]/{budget_short}[/]"
                f" · {llm_calls}c"
            )
            if llm_fb:
                llm_val += f" · [{SEM_WARN}]{llm_fb} fb[/]"
            if llm_err:
                llm_val += f" · [{SEM_ERR}]{llm_err} err[/]"
            if llm_skip:
                llm_val += f" · [{SEM_WARN}]{llm_skip} cap[/]"

        try:
            self.query_one("#kpi-outlets", Static).update(
                f"[{INK_MUTED}]OUTLETS[/]\n{outlets_val}"
            )
            self.query_one("#kpi-news", Static).update(
                f"[{INK_MUTED}]ARTICLES[/]\n{news_val}"
            )
            self.query_one("#kpi-alerts", Static).update(
                f"[{INK_MUTED}]ALERTS[/]\n{alerts_val}"
            )
            self.query_one("#kpi-llm", Static).update(
                f"[{INK_MUTED}]LLM & BUDGET[/]\n{llm_val}"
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
            cd_badge = f"[bold {SEM_ERR} on {SEM_ERR_BG}] CD:{escape(cd_txt)} [/]"
        else:
            cd_badge = f"[bold {SEM_OK} on {SEM_OK_BG}] LLM OK [/]"

        if self._shutting_down:
            state_pill = f"[bold {SEM_ERR} on {SEM_ERR_BG}] ■ STOPPING [/]"
        elif self._paused:
            state_pill = f"[bold {SEM_WARN} on {SEM_WARN_BG}] ❚❚ PAUSED [/]"
        elif self._completed:
            state_pill = f"[bold {SEM_OK} on {SEM_OK_BG}] ✓ DONE [/]"
        elif self._is_idle:
            state_pill = f"[{SEM_INFO}]◉ IDLE[/]"
        else:
            state_pill = f"[{SEM_OK}]● LIVE[/]"

        mode_txt = escape(self._mode_label.upper())
        title_markup = (
            f"[bold {INK_PRIMARY}]APARAJEYO[/] [{INK_SECONDARY}]WORKER[/]  "
            f"[bold {INK_PRIMARY} on {BORDER_RULE}] {mode_txt} [/]  {state_pill}"
        )

        if self._is_compact:
            meta_markup = (
                f"[{INK_SECONDARY}]{escape(self._db_target)} · "
                f"profile={escape(self._llm_profile)} · "
                f"{uptime} · {spend_str}/${self._daily_budget_usd:.2f}[/] · {cd_badge}"
            )
        else:
            meta_markup = (
                f"[{INK_SECONDARY}]DB {escape(self._db_target)} · "
                f"{escape(self._embedder_label)} · "
                f"profile={escape(self._llm_profile)} · Up {uptime} · "
                f"Spend {spend_str}/${self._daily_budget_usd:.2f}[/] · {cd_badge}"
            )

        try:
            self.query_one("#bar-title", Static).update(title_markup)
            self.query_one("#bar-meta", Static).update(meta_markup)
        except Exception:
            pass

    def _refresh_live_banner(self) -> None:
        try:
            banner = self.query_one("#live-banner", Static)
            if self._paused:
                banner.remove_class("hidden")
                banner.remove_class("banner-complete")
                banner.update("❚❚ AUTO-SCROLL PAUSED — press p to resume live tailing")
            elif self._completed and not self._auto_exit_on_complete:
                banner.remove_class("hidden")
                banner.add_class("banner-complete")
                banner.update("✓ RUN COMPLETE — inspect tabs or press q to exit")
            else:
                banner.add_class("hidden")
                banner.remove_class("banner-complete")
        except Exception:
            pass

    def _refresh_clock(self) -> None:
        self._refresh_header_meta()
        if self._completed:
            return
        now_mono = time.monotonic()
        if self._next_news_at_mono is not None or self._next_alert_at_mono is not None:
            parts: list[str] = []
            if self._next_news_at_mono is not None:
                news_rem = max(0.0, self._next_news_at_mono - now_mono)
                parts.append(f"Next news in {_fmt_duration(news_rem)}")
            if self._next_alert_at_mono is not None:
                alert_rem = max(0.0, self._next_alert_at_mono - now_mono)
                label = (
                    f"alerts in {_fmt_duration(alert_rem)}"
                    if parts
                    else f"Next alerts in {_fmt_duration(alert_rem)}"
                )
                parts.append(label)
            self._update_stage_bar(detail=" · ".join(parts))
        elif self._next_tick_at_mono is not None:
            rem = max(0.0, self._next_tick_at_mono - now_mono)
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
            self._refresh_filter_status()
        except Exception:
            pass

    def action_clear_or_hide_filter(self) -> None:
        try:
            inp = self.query_one("#live-filter", Input)
            if not inp.has_class("hidden"):
                inp.value = ""
                self._filter_text = ""
                inp.add_class("hidden")
                self.query_one("#live-filter-status", Static).add_class("hidden")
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
        self._refresh_live_banner()

    def action_toggle_verbose(self) -> None:
        self._verbose = not self._verbose
        self._rebuild_live_log()
        self._refresh_header_meta()

    def action_trigger_tick(self) -> None:
        self._trigger_event.set()
        ts = _now_bst_hms()
        plain = f"[{ts}] Manual tick requested (r)"
        rich_msg = _format_live_line(
            ts,
            f"[bold {SEM_INFO} on {SEM_INFO_BG}] CMD [/]",
            "operator",
            f"[{SEM_INFO}]Manual tick requested (r)[/]",
            source_width=14 if self._is_compact else 18,
        )
        self._append_live_entry(plain, rich_msg)

    async def _drain_and_exit(self) -> None:
        try:
            if self._worker_task is not None and not self._worker_task.is_finished:
                try:
                    await asyncio.wait_for(self._worker_task.wait(), timeout=12.0)
                except TimeoutError:
                    self._worker_task.cancel()
                    try:
                        await asyncio.wait_for(self._worker_task.wait(), timeout=3.0)
                    except (asyncio.CancelledError, TimeoutError, Exception):
                        pass
                except asyncio.CancelledError:
                    raise
                except Exception:
                    pass
            self.exit(self.build_summary())
        except asyncio.CancelledError:
            return

    async def action_quit_worker(self) -> None:
        if self._shutting_down:
            if self._shutdown_task is not None and not self._shutdown_task.done():
                self._shutdown_task.cancel()
                try:
                    await self._shutdown_task
                except (asyncio.CancelledError, Exception):
                    pass
            if self._worker_task is not None and not self._worker_task.is_finished:
                self._worker_task.cancel()
                try:
                    await asyncio.wait_for(self._worker_task.wait(), timeout=0.5)
                except (asyncio.CancelledError, TimeoutError, Exception):
                    pass
            self.exit(self.build_summary())
            return

        self._shutting_down = True
        self._stop_event.set()
        self._current_stage = "Shutting down cleanly… (q again to force)"
        self._refresh_header_meta()
        self._update_stage_bar(detail="Stopping")
        self._shutdown_task = asyncio.create_task(self._drain_and_exit())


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
        else f"— / ${summary.daily_budget_usd:.2f}"
    )

    alerts_polled = s.get("alerts_polled", s.get("polled_sources", 0))
    alerts_ok = s.get("alerts_succeeded", s.get("succeeded_sources", 0))
    alerts_fail = s.get("alerts_failed", s.get("failed_sources", 0))
    alerts_up = s.get("alerts_upserted", s.get("upserted_alerts", 0))
    alerts_chg = s.get("alerts_changed", s.get("changed_alerts", 0))
    alerts_exp = s.get("alerts_expired", s.get("expired_alerts", 0))

    grid = Table.grid(padding=(0, 2))
    grid.add_column(style=f"bold {INK_SECONDARY}", no_wrap=True)
    grid.add_column(style=INK_PRIMARY)
    grid.add_row(
        "Session",
        f"mode={escape(summary.mode)}   elapsed={summary.elapsed_s:.1f}s   "
        f"ticks={summary.ticks_completed}",
    )
    grid.add_row(
        "News",
        f"ingested={s.get('ingested', 0)} · processed={s.get('processed', 0)} · "
        f"filtered={s.get('filtered', 0)} · failed={s.get('failed', 0)} · "
        f"consolidated={s.get('consolidated', 0)} · summarized={s.get('summarized', 0)} · "
        f"events_synced={s.get('events_synced', 0)}",
    )
    alerts_line = (
        f"polled={alerts_polled} · ok={alerts_ok} · failed={alerts_fail} · "
        f"upserted={alerts_up} · changed={alerts_chg} · expired={alerts_exp}"
    )
    if summary.alert_llm_calls:
        alerts_line += f" · llm_calls={summary.alert_llm_calls}"
    grid.add_row("Alerts", alerts_line)
    llm_line = (
        f"profile={escape(summary.llm_profile)} · "
        f"calls={summary.llm_calls} · fallbacks/cooldowns={summary.llm_fallbacks}"
    )
    if summary.llm_errors:
        llm_line += f" · errors={summary.llm_errors}"
    if summary.llm_budget_skips:
        llm_line += f" · budget_skips={summary.llm_budget_skips}"
    llm_line += f" · spend={escape(spend_str)}"
    grid.add_row("LLM", llm_line)
    if summary.llm_quota_summary:
        grid.add_row("Quota", escape(summary.llm_quota_summary))
    if summary.log_file is not None:
        grid.add_row("Log file", escape(str(summary.log_file)))

    con.print(
        Panel(
            grid,
            title=f"[bold {INK_PRIMARY}]Aparajeyo Worker Summary[/]",
            border_style=BORDER_FOCUS,
            box=box.ROUNDED,
            padding=(0, 1),
        )
    )

    if summary.alert_sources:
        tbl = Table(
            title=f"[bold {INK_PRIMARY}]Alert Sources[/]",
            show_header=True,
            header_style=f"bold {INK_SECONDARY}",
            border_style=BORDER_RULE,
            box=box.SIMPLE_HEAVY,
        )
        tbl.add_column("Source", style=INK_PRIMARY, no_wrap=True)
        tbl.add_column("Adapter", style=INK_SECONDARY, no_wrap=True)
        tbl.add_column("Status", no_wrap=True)
        tbl.add_column("Up", justify="right", no_wrap=True)
        tbl.add_column("Chg", justify="right", no_wrap=True)
        tbl.add_column("Exp", justify="right", no_wrap=True)
        tbl.add_column("Time", justify="right", style=INK_SECONDARY, no_wrap=True)
        tbl.add_column("Error")
        for src in summary.alert_sources.values():
            st = {
                "ok": f"[{SEM_OK}]● ok[/]",
                "not_modified": f"[{SEM_WARN}]◌ 304[/]",
                "error": f"[bold {SEM_ERR}]✕ ERR[/]",
            }.get(src.status, escape(src.status))
            err_str = (
                f"[{SEM_ERR}]{escape(src.error[:160])}[/]"
                if src.error
                else f"[{INK_MUTED}]—[/]"
            )
            tbl.add_row(
                escape(src.source_id),
                escape(src.adapter_type),
                st,
                str(src.upserted),
                str(src.changed),
                str(src.expired),
                f"{src.duration_s:.1f}s",
                err_str,
            )
        con.print(tbl)

    if summary.failed_outlets:
        out_lines = [
            f"• [bold {INK_PRIMARY}]{escape(o.outlet_id)}[/] "
            f"[{INK_SECONDARY}]({escape(o.feed_type)})[/]: "
            f"[{SEM_ERR}]{escape(o.error)}[/]"
            for o in islice(summary.failed_outlets, 50)
        ]
        if len(summary.failed_outlets) > 50:
            out_lines.append(
                f"[{INK_MUTED}]… and {len(summary.failed_outlets) - 50} more failed outlets[/]"
            )
        con.print(
            Panel(
                "\n".join(out_lines),
                title=f"[bold {SEM_WARN}]Failed Outlets ({len(summary.failed_outlets)})[/]",
                border_style=SEM_WARN,
                box=box.ROUNDED,
                padding=(0, 1),
            )
        )

    if summary.warnings_and_errors:
        issue_lines: list[str] = []
        for idx, issue in enumerate(islice(summary.warnings_and_errors, 100), start=1):
            lvl_color = SEM_WARN if issue.level == "WARNING" else SEM_ERR
            issue_lines.append(
                f"[{INK_MUTED}]{idx}.[/] [{INK_MUTED}]{issue.timestamp}[/] "
                f"[{lvl_color}]{escape(issue.level)}[/] "
                f"[{INK_SECONDARY}]{escape(issue.logger_name)}[/]: {escape(issue.message)}"
            )
            if issue.traceback:
                for tb_line in issue.traceback.strip().splitlines()[-3:]:
                    issue_lines.append(f"   [{SEM_ERR}]{escape(tb_line)}[/]")
        if len(summary.warnings_and_errors) > 100:
            rem = len(summary.warnings_and_errors) - 100
            issue_lines.append(f"[{INK_MUTED}]… and {rem} more issues (see full log file)[/]")
        con.print(
            Panel(
                "\n".join(issue_lines),
                title=f"[bold {SEM_ERR}]Warnings & Errors ({len(summary.warnings_and_errors)})[/]",
                border_style=SEM_ERR,
                box=box.ROUNDED,
                padding=(0, 1),
            )
        )
    else:
        con.print(f"[{SEM_OK}]✓ 0 warnings, 0 errors[/]")
