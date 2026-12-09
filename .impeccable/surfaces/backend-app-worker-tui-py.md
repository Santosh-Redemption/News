---
version: 1
slug: "backend-app-worker-tui-py"
primary_target: "backend/app/worker_tui.py"
related_targets: []
---

# Surface Brief: Aparajeyo Worker TUI (`backend/app/worker_tui.py`)

- **Scope:** Full Operate redesign of `WorkerTuiApp` (Textual 8.2.8) and `render_final_summary` (Rich 15.0.0)
- **Mode:** Operate
- **Audience:** Worker operators and backend engineers monitoring live ingestion, NLP clustering, official alerts, LLM spend, and failures across standard (`120+` cols) and narrow (`80–101` cols) terminals.
- **Constraints:**
  - Preserve `__all__ = ["SessionSummary", "WorkerTuiApp", "_mask_db_target", "render_final_summary"]` and exact `WorkerTuiApp.__init__` signature and defaults.
  - Preserve widget IDs (`#top-bar`, `#bar-title`, `#bar-meta`, `#stage-row`, `#stage-label`, `#stage-progress`, `#stage-meta`, `#kpi-cards`, `#main-tabs`, `#live-filter`, `#live-log`, `#alerts-table`, `#outlets-table`, `#issues-log`, `#ticks-table`), tab IDs (`tab-live`, `tab-sources`, `tab-issues`, `tab-ticks`), `"Warnings & Errors ({count})"` tab label format, keybindings (`1–4`, `/`, `Esc`, `p`, `r`, `q`, `Ctrl+C`), and `app.main` Textual/ML isolation.
  - Preserve strings asserted by `tests/test_worker_tui.py` in `render_final_summary`.

## Direction contract

- **THESIS:** An authored Bengal Forest Ops terminal workbench that treats the 7-stage ingestion-to-consolidation cycle as a live press-wire pipeline rather than a generic blue Textual log viewer.
- **OWN-WORLD:** Deep Bengal forest-ink surfaces (`#061410` canvas, `#0e2b23` masthead/chrome, `#163b31` elevated selection, `#1f4a3e` hairline rules), warm archival paper primary text (`#f5f2eb`), hue-tinted sage-mist secondary text (`#b7cec6` / `#769a8d`), and strictly semantic data colors (Emerald `#52c49b`, Tier-1 Cobalt `#6bb0eb`, Warm Press Ochre `#e6b96c`, Press Vermilion `#ef7b6f`).
- **STORY:** An operator opens the worker, immediately sees the mode badge, live/idle/paused state, active pipeline stage on the 7-stage press wire, four scannable KPI tiles (Outlets, Articles, Alerts, LLM & Budget), and tabular-aligned events with zero color-soup noise, then inspects alerts/outlets, errors, or tick history without clipping down to 80 columns.
- **FIRST VIEWPORT:** Masthead bar (brand + mode badge + state pill + DB/embedder/uptime/spend/LLM badge), followed by the Press Wire Pipeline Stepper + progress bar + 4 equal-width 2-line KPI tiles, above the 4-tab workspace (`Live Feed` active) and compact 1-line Footer.
- **FORM:** Tabular Operate Dashboard with Horizontal Press-Wire Stepper; `seed: none (pinned) "Bengal Forest Ops (Dark) + Full Operate redesign"`.
- **FINISH:** unreviewed and undocumented is unfinished; this build ends with the finish review, the verdict, DESIGN.md, and every shipping raster carrying its provenance
