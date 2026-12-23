# Rust News API Cutover, Python API Retirement & Full Railway Removal Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Verify `news-api` (Rust) achieves full functional, edge-case, and performance parity with Python FastAPI on local ParadeDB, then cleanly retire the Python API from `News`, align Azure compose to `news-api-rust`, and purge all Railway.app footprints across `News` and `master_plan`.

**Architecture:** Verification runs first against the shared local ParadeDB (`localhost:5433`) as a hard gate before any Python code is removed, adding Rust integration tests for every behavior previously guarded only by Python API tests. After tagging `legacy/python-api-final`, `News/backend` is decoupled from `app.api`/`app.main`/`app.schemas` so it becomes a pure worker + Alembic repository, while `news-api` remains a standalone repository. Finally, every Railway.app config, env template, and doc reference is removed across `News` and `master_plan` without touching Bangladesh Railway domain data.

**Tech Stack:** Rust Edition 2024 (`axum 0.8.9`, `sqlx 0.9.1`, `moka 0.12.16`, `cargo test`, `clippy`), Python 3.12 (`uv`, `pytest`, `ruff`, SQLAlchemy/Alembic), ParadeDB PostgreSQL 17 (`localhost:5433`), Docker (`linux/amd64`).

**Spec:** `News/docs/superpowers/specs/2026-12-23-rust-api-cutover-and-railway-removal-design.md`

## Global Constraints

- Keep `/home/bad/Documents/Labs/Hackathon/news-api` as a separate repository (never merge into `News`).
- Never delete Python API code in `News` before `news-api` passes `cargo test`, `cargo clippy --all-targets -- -D warnings`, live `parity_diff.py` (0 diffs), and latency/RSS benchmark vs Python FastAPI.
- Create annotated git tag `legacy/python-api-final` in `News` immediately prior to deleting Python API files.
- Never SSH into or modify live Azure VMs (`vm-api` / `vm-db`) and never `git push` to remotes.
- Never touch `aparajeyo-bangla` (out of scope).
- Never modify or remove **Bangladesh Railway** domain data (`classifier.py`, `landmarks_seed.json`, `export_bge_m3_onnx.py`, `fetch_adm4_and_osm.py`, `curatedList.md`, `gold_*.jsonl`).
- Never leak or commit secrets from `.env`, `.env.azure`, or `deploy/azure/NOTES.local.md`.
- Keep `News/deploy/azure/api/docker-compose.yml` pinned to `ghcr.io/santosh-redemption/news-api-rust:latest` with `["CMD", "/app/news_api", "--healthcheck"]`.

## Review Focus

1. **Opinion/non-news content leakage on map endpoints:** `content_type = 'opinion'` clusters with valid coordinates or `National` precision must never appear in `GET /api/v1/pins?overlay=news`, `GET /api/v1/pins/news/{id}` (must return `404`), or legacy National Banner `GET /api/v1/news/clusters?precision=National` (unless explicitly requested via `content_type=opinion`). Pinned in Task 2 (`opinion_excluded_from_pins_and_national_banner`).
2. **Admin force-retire alert expiration:** `PATCH /api/v1/admin/news/events/{id}` with `{"is_force_retired": true}` must deactivate active `news-incident-alerts` rows with `external_id = "event:{id}"` and insert an `alert_expired` row into `realtime_outbox` with BST D+1 rollover handling. Pinned in Task 2 (`admin_force_retire_expires_incident_alert_and_emits_outbox`).
3. **SSE `Last-Event-ID` replay, dedup & channel isolation:** `GET /api/v1/events/stream` must replay only matching `realtime_outbox` rows after `Last-Event-ID`, enforce `alerts:high` (`is_high_priority=true`) vs `alerts:all` vs `news:breaking`, and emit live notified rows without duplicating replayed `seq` IDs. Pinned in Task 2 (`sse_last_event_id_replay_channel_isolation_and_live_push`).
4. **Cluster merge redirect & verbatim Bangla quote trace:** `GET /api/v1/pins/news/{merged_id}` and `GET /api/v1/news/clusters/{merged_id}/trace` must follow multi-hop `cluster_merges` redirects (returning the surviving cluster) and preserve verbatim Bangla evidence quotes and digits in `fact_attributions_detailed`. Pinned in Task 2 (`cluster_merge_redirect_and_trace_verbatim_bangla_quotes`).
5. **Developing Events v2.5 mock contract parity:** Rust contract structs (`DevelopingEventListResponse`, `DevelopingEventDetail`, `ClusterTraceResponse`) must round-trip the canonical fixtures in `master_plan/contracts/news_map/mocks/developing_events_list.json` and `developing_event_detail.json` without losing fields or failing deserialization. Pinned in Task 2 (`developing_events_mock_contract_json_parity`).

---

### Task 1: Rust API Baseline Verification, Live Parity Sweep & Performance Benchmark

**Files:**
- Inspect/Run: `/home/bad/Documents/Labs/Hackathon/news-api/scripts/parity_diff.py`
- Modify (only if bugs/diffs found or to record fresh benchmark numbers): `/home/bad/Documents/Labs/Hackathon/news-api/src/**`, `/home/bad/Documents/Labs/Hackathon/news-api/README.md`

**Interfaces:**
- Consumes: Running local ParadeDB (`aparajeyo-news-db` on `localhost:5433`), Python FastAPI (`News/backend/app/main.py` on `:8001`), Rust `news_api` release binary (`:8002`).
- Produces: Verified `news_api` release binary + Docker image, 0-diff parity report, and comparative latency/RSS metrics gating Tasks 2–4.

- [ ] **Step 1: Run Rust unit + integration tests and clippy**

Run:
```bash
cd /home/bad/Documents/Labs/Hackathon/news-api && \
DATABASE_URL=postgres://postgres:postgres@localhost:5433/postgres cargo test && \
cargo clippy --all-targets -- -D warnings && \
cargo build --release --locked --bin news_api
```
Expected: All existing unit + integration tests pass, 0 clippy warnings/errors, release binary built at `target/release/news_api`.

- [ ] **Step 2: Run live side-by-side parity sweep (`parity_diff.py`)**

Start Python FastAPI (`:8001`) and Rust `news_api` (`:8002`) with identical environment (`DATABASE_URL=postgresql+asyncpg://postgres:postgres@localhost:5433/postgres`, `ADMIN_API_KEY=parity-test-secret`, `CORS_ORIGINS=http://localhost:3000,http://localhost:3001`, `MAP_BASE_URL=http://localhost:3000`, `NEWS_PORTAL_BASE_URL=https://news.aparajeyo.com`), wait for `/health` on both, run `parity_diff.py`, and stop both servers cleanly:
```bash
cd /home/bad/Documents/Labs/Hackathon/News/backend && \
ADMIN_API_KEY=parity-test-secret CORS_ORIGINS="http://localhost:3000,http://localhost:3001" \
DATABASE_URL="postgresql+asyncpg://postgres:postgres@localhost:5433/postgres" \
MAP_BASE_URL="http://localhost:3000" NEWS_PORTAL_BASE_URL="https://news.aparajeyo.com" \
uv run uvicorn app.main:app --host 127.0.0.1 --port 8001 --workers 1 >/tmp/py_api.log 2>&1 &
PY_PID=$!

cd /home/bad/Documents/Labs/Hackathon/news-api && \
HOST=127.0.0.1 PORT=8002 ADMIN_API_KEY=parity-test-secret \
CORS_ORIGINS="http://localhost:3000,http://localhost:3001" \
DATABASE_URL="postgresql+asyncpg://postgres:postgres@localhost:5433/postgres" \
MAP_BASE_URL="http://localhost:3000" NEWS_PORTAL_BASE_URL="https://news.aparajeyo.com" \
./target/release/news_api >/tmp/rs_api.log 2>&1 &
RS_PID=$!

# Wait for both /health endpoints, then run parity_diff.py
python3 /home/bad/Documents/Labs/Hackathon/news-api/scripts/parity_diff.py \
  --py-url http://127.0.0.1:8001 \
  --rs-url http://127.0.0.1:8002 \
  --admin-key parity-test-secret
```
Expected: Exit code `0`, `0 diffs` across all checks. If any diff appears, fix the root cause in `news-api/src/`, add a regression test, rebuild release binary, and re-run until `0 diffs`.

- [ ] **Step 3: Run side-by-side latency & RSS benchmark against both live servers**

With both servers running on `:8001` (Python) and `:8002` (Rust), run a quick Python stdlib benchmark (30 sequential requests per route across `/health`, `/api/v1/pins?overlay=news&mode=day_slice`, `/api/v1/pins?overlay=alerts&mode=day_slice`, `/api/v1/news/clusters?limit=20`, `/api/v1/news/facets`, `/api/v1/news/search?q=Dhaka`, `/api/v1/news/events?include_recent=true`), printing cold (req 1), warm p50, warm p95 in ms, plus `VmRSS` from `/proc/$PY_PID/status` and `/proc/$RS_PID/status`. Then stop both servers (`kill $PY_PID $RS_PID`).
Expected: Rust warm RSS `< 50 MiB` (dramatically lower than Python) and Rust p50/p95 latencies equal to or faster than Python on every endpoint.

- [ ] **Step 4: Verify Docker `linux/amd64` build & built-in `--healthcheck`**

Run:
```bash
cd /home/bad/Documents/Labs/Hackathon/news-api && \
docker build --platform linux/amd64 -t news-api-rust:verify .
```
Expected: Build succeeds and image includes `/app/news_api` with `HEALTHCHECK CMD ["/app/news_api", "--healthcheck"]`. Clean up local verification tag (`docker rmi news-api-rust:verify`) once checked.

- [ ] **Step 5: Commit any fixes or updated benchmark notes in `news-api`**

If Step 1–4 produced any bug fix or benchmark note update in `news-api`, stage and commit cleanly in `/home/bad/Documents/Labs/Hackathon/news-api`. Otherwise proceed directly to Task 2.

---

### Task 2: Close Rust Integration Test Gaps Before Retiring Python API Tests

**Files:**
- Create: `/home/bad/Documents/Labs/Hackathon/news-api/tests/cutover_parity_coverage.rs`
- Modify (only if any newly written test exposes a Rust defect): `/home/bad/Documents/Labs/Hackathon/news-api/src/**`

**Interfaces:**
- Consumes: `news_api::{build_app, AppState, config::Config, db::pool::create_pool, db::listener::spawn_listener, cache::AppCaches, sse::SseHub}`, plus `news_api::models::{map_contract::{DevelopingEventDetail, DevelopingEventListResponse}, portal_api::ClusterTraceResponse}`.
- Produces: 5 integration/contract tests pinning all Review Focus behaviors previously covered only by Python API tests.

- [ ] **Step 1: Create `news-api/tests/cutover_parity_coverage.rs` with the 5 parity tests**

Follow the server-spawning and DB-cleanup pattern in `news-api/tests/phase4_to_6_smoke.rs` (every inserted fixture row uses fresh `Uuid::new_v4()` IDs and is deleted in cleanup before asserting, or cleaned up reliably regardless of failure). Include these 5 tests:
1. `opinion_excluded_from_pins_and_national_banner`:
   - Insert 1 localized (`District-wide`, `geom` set) cluster and 1 `National` cluster with `content_type = 'opinion'` on a fresh test date (e.g., `2026-12-10` BST) and clean up afterward.
   - Assert `GET /api/v1/pins?overlay=news&mode=day_slice&date=2026-12-10` excludes the opinion cluster ID.
   - Assert `GET /api/v1/pins/news/{loc_opinion_id}` returns `404` with `error.code == "CLUSTER_NOT_FOUND"`.
   - Assert `GET /api/v1/news/clusters?precision=National&date=2026-12-10` excludes the national opinion cluster ID, whereas `GET /api/v1/news/clusters?precision=National&date=2026-12-10&content_type=opinion` includes it.
2. `admin_force_retire_expires_incident_alert_and_emits_outbox`:
   - Insert a `developing_events` row (`status = 'developing'`), attached `news_clusters` row, and an active `alerts` row with `source_id = 'news-incident-alerts'`, `external_id = format!("event:{ev_id}")`, `is_active = true`.
   - Send `PATCH /api/v1/admin/news/events/{ev_id}` with `Authorization: Bearer <key>` and body `{"is_force_retired": true}`.
   - Assert `200 OK`, returned `status == "archived"`, DB `alerts.is_active == false`, and a `realtime_outbox` row with `event_type == "alert_expired"` exists for that alert. Clean up all inserted rows.
3. `sse_last_event_id_replay_channel_isolation_and_live_push`:
   - Spawn server WITH background `PgListener` task (`spawn_listener`) running.
   - Capture `max_seq` from `realtime_outbox`, insert 2 synthetic outbox rows: one `alert_upserted` with `is_high_priority: false` (`seq_low`) and one `alert_upserted` with `is_high_priority: true` (`seq_high`).
   - Connect to `GET /api/v1/events/stream?channels=alerts:high` with header `Last-Event-ID: {max_seq}-0`.
   - Assert stream starts with `: connected\n\n`, replays `seq_high` (`id: {seq_high}`), does NOT emit `seq_low`, and when a new `alert_upserted` (`is_high_priority: true`) row is inserted + `NOTIFY news_events` fires, receives the live frame without duplicating `seq_high`. Clean up synthetic outbox rows.
4. `cluster_merge_redirect_and_trace_verbatim_bangla_quotes`:
   - Insert surviving cluster `surv_id` with `fact_attributions` containing an `evidence` entry with Bangla digits (`"২৪ ঘণ্টায় ৫ জন আহত"`) and `published_time`, plus a `cluster_merges` row mapping `merged_id -> surv_id`.
   - Assert `GET /api/v1/pins/news/{merged_id}` returns `200` with `id == surv_id` and stripped `fact_attributions` (no `evidence` key).
   - Assert `GET /api/v1/news/clusters/{merged_id}/trace` returns `200` with `cluster.id == surv_id` and `fact_attributions_detailed` retaining `"২৪ ঘণ্টায় ৫ জন আহত"`. Clean up inserted rows.
5. `developing_events_mock_contract_json_parity`:
   - Load `/home/bad/Documents/Labs/Hackathon/master_plan/contracts/news_map/mocks/developing_events_list.json` and `developing_event_detail.json` (skip gracefully only if sibling `master_plan` path does not exist, e.g. in standalone CI).
   - Deserialize into `DevelopingEventListResponse` and `DevelopingEventDetail`, asserting `timezone == "Asia/Dhaka"`, `spotlight_event.is_some()`, `spotlight_event.id == detail.id`, and at least one `National` step with `coordinates.is_none()`.

- [ ] **Step 2: Run the new integration tests and full Rust suite**

Run:
```bash
cd /home/bad/Documents/Labs/Hackathon/news-api && \
DATABASE_URL=postgres://postgres:postgres@localhost:5433/postgres cargo test && \
cargo clippy --all-targets -- -D warnings
```
Expected: All 5 new tests in `cutover_parity_coverage.rs` PASS alongside all existing unit + integration tests; 0 clippy warnings. If any test uncovers a real bug in `news-api/src/`, fix the bug first and re-run Step 2 + `parity_diff.py`.

- [ ] **Step 3: Commit in `news-api`**

```bash
git -C /home/bad/Documents/Labs/Hackathon/news-api add tests/cutover_parity_coverage.rs src/ && \
git -C /home/bad/Documents/Labs/Hackathon/news-api commit -m "test(parity): add cutover coverage for opinion scope, force-retire alerts, SSE replay, merges, and contract mocks"
```
(Stage `src/` only if modified.)

---

### Task 3: Tag Legacy Snapshot & Decouple Worker and Remaining Tests from Python API (`News`)

**Files:**
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/app/pipeline/developing_events.py`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/conftest.py`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/test_onnx_embedder.py`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/test_worker_tui.py`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/test_citations_and_trace.py`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/test_news_incident_alerts.py`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/test_developing_events_pipeline.py`

**Interfaces:**
- Produces: `partition_cited_sources(event: DevelopingEvent, sources: Sequence[SourceT], *, deduplicate: bool = False) -> tuple[list[SourceT], list[SourceT]]` defined directly in `app.pipeline.developing_events` (zero imports from `app.api` or `app.schemas`).
- Produces: Annotated git tag `legacy/python-api-final` in `News` prior to any Python API deletion.

- [ ] **Step 1: Create annotated git tag `legacy/python-api-final` in `News`**

Run:
```bash
git -C /home/bad/Documents/Labs/Hackathon/News tag -a legacy/python-api-final -m "Snapshot before removing Python FastAPI server (replaced by news-api Rust)" && \
git -C /home/bad/Documents/Labs/Hackathon/News tag -l legacy/python-api-final
```
Expected: Prints `legacy/python-api-final`.

- [ ] **Step 2: Move `partition_cited_sources` and `_source_field` into `app/pipeline/developing_events.py`**

In `/home/bad/Documents/Labs/Hackathon/News/backend/app/pipeline/developing_events.py`:
- Remove `from app.api.events import partition_cited_sources`.
- Add `_source_field(src: Any, field: str) -> str` and `partition_cited_sources[SourceT](event: DevelopingEvent, sources: Sequence[SourceT], *, deduplicate: bool = False) -> tuple[list[SourceT], list[SourceT]]` with the exact citation matching logic (`claim_outlet_ids` from `event.fact_attributions`, plus case-insensitive `[outlet_id]`, `[outlet_name_en]`, `[outlet_name_bn]` in `situation_summary_en`/`situation_summary_bn`, optional `deduplicate` on `outlet_id`).

- [ ] **Step 3: Decouple the 6 non-API test files**

Edit each file in `/home/bad/Documents/Labs/Hackathon/News/backend/tests/`:
1. `conftest.py`: remove `httpx`, `LifespanManager`, `from app.main import app`, and the `client` fixture. Keep `FakeEmbedder`, `FakeNer`, `fake_embedder`, `fake_ner`, and `seeded_db`.
2. `test_onnx_embedder.py`: in `test_lazy_import_guarantee_in_clean_subprocess`, remove `"import app.main; "` from the inline subprocess script and update docstring to reflect `BgeM3Embedder` lazy-import isolation.
3. `test_worker_tui.py`: update `test_app_main_isolation_from_textual_and_ml` (rename to `test_db_and_config_isolation_from_textual_and_ml`) so it imports `app.config, app.db.session` instead of `app.main` and verifies `('torch', 'transformers', 'textual', 'app.worker_tui')` are not loaded.
4. `test_citations_and_trace.py`: remove ONLY the 2 HTTP API tests (`test_trace_endpoint_verbatim_quote_bangla_digits` and `test_map_content_scope_excludes_opinion_from_pins_and_national_banner`) and the unused `from httpx import AsyncClient` import. Keep all 12 worker/summarizer/outbox tests intact.
5. `test_news_incident_alerts.py`: inside `test_retire_incident_alerts_for_refs_and_lifecycle_retirement`, remove ONLY sub-case `#4` (`patch_developing_event_admin` force-retire), its import (`from app.api.admin_events import ...`), and its fixture IDs (`ev_force_id`, `c_force_id`, `f"event:{ev_force_id}"`). Keep all worker/pipeline retirement sub-cases intact.
6. `test_developing_events_pipeline.py`: remove `from app.schemas.map_contract import DevelopingEventSummary` and replace `parsed_summary = DevelopingEventSummary.model_validate(ob.payload); assert parsed_summary.id == str(ev_id)` with direct structural assertions checking `ob.payload["id"] == str(ev_id)` and required contract keys (`status`, `sensitivity_tier`, `title_en`, `title_bn`, `situation_summary_en`, `situation_summary_bn`, `cluster_count`, `distinct_bst_days`, `unique_original_sources_count`, `started_at`, `last_development_at`, `sources`, `recent_steps`).

- [ ] **Step 4: Run decoupled tests and ruff**

Run:
```bash
cd /home/bad/Documents/Labs/Hackathon/News/backend && \
uv run pytest tests/test_onnx_embedder.py tests/test_worker_tui.py tests/test_citations_and_trace.py tests/test_news_incident_alerts.py tests/test_developing_events_pipeline.py -q && \
uv run ruff check app/pipeline/developing_events.py tests/conftest.py tests/test_onnx_embedder.py tests/test_worker_tui.py tests/test_citations_and_trace.py tests/test_news_incident_alerts.py tests/test_developing_events_pipeline.py
```
Expected: All tests PASS, 0 ruff errors.

- [ ] **Step 5: Commit in `News`**

```bash
git -C /home/bad/Documents/Labs/Hackathon/News add backend/app/pipeline/developing_events.py backend/tests/ && \
git -C /home/bad/Documents/Labs/Hackathon/News commit -m "refactor(backend): decouple worker and pipeline tests from Python API"
```

---

### Task 4: Remove Python API Code, CI Workflow & Dependencies + Align Azure Deploy (`News`)

**Files:**
- Delete: `/home/bad/Documents/Labs/Hackathon/News/backend/app/main.py`
- Delete: `/home/bad/Documents/Labs/Hackathon/News/backend/app/api/` (entire directory)
- Delete: `/home/bad/Documents/Labs/Hackathon/News/backend/app/schemas/` (entire directory)
- Delete: `/home/bad/Documents/Labs/Hackathon/News/backend/Dockerfile.api`
- Delete: `/home/bad/Documents/Labs/Hackathon/News/backend/requirements-api.txt`
- Delete: `/home/bad/Documents/Labs/Hackathon/News/.github/workflows/publish-api-image.yml`
- Delete: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/test_alerts_api.py`
- Delete: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/test_search_api.py`
- Delete: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/test_advanced_feed_filters_api.py`
- Delete: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/test_developing_events_api.py`
- Delete: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/test_contract_parity.py`
- Delete: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/test_developing_events_contract.py`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/app/config.py`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/pyproject.toml` (+ `uv.lock`)
- Modify: `/home/bad/Documents/Labs/Hackathon/News/deploy/azure/api/docker-compose.yml`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/README.md`

**Interfaces:**
- Consumes: Task 3 decoupled worker/tests; `news-api` GHCR image `ghcr.io/santosh-redemption/news-api-rust:latest` and `--healthcheck` CLI flag.
- Produces: Pure Python worker + Alembic `News/backend`, updated Azure compose pointing at `news-api-rust:latest`, and updated `News/README.md`.

- [ ] **Step 1: Delete Python API runtime, tests, Dockerfile, and GHCR workflow**

Run:
```bash
git -C /home/bad/Documents/Labs/Hackathon/News rm -r \
  backend/app/main.py \
  backend/app/api \
  backend/app/schemas \
  backend/Dockerfile.api \
  backend/requirements-api.txt \
  .github/workflows/publish-api-image.yml \
  backend/tests/test_alerts_api.py \
  backend/tests/test_search_api.py \
  backend/tests/test_advanced_feed_filters_api.py \
  backend/tests/test_developing_events_api.py \
  backend/tests/test_contract_parity.py \
  backend/tests/test_developing_events_contract.py
```
Verify no remaining imports of `app.api`, `app.main`, or `app.schemas` exist anywhere in `News/backend`:
```bash
grep -rn --exclude-dir=__pycache__ -E "app\.(api|main|schemas)" /home/bad/Documents/Labs/Hackathon/News/backend/app /home/bad/Documents/Labs/Hackathon/News/backend/tests || true
```
Expected: Zero matches.

- [ ] **Step 2: Trim API-only settings in `backend/app/config.py` and API-only deps in `backend/pyproject.toml`**

1. In `News/backend/app/config.py`: remove `CORS_ORIGINS`, `ADMIN_API_KEY`, and `cors_origins_list`. Keep `NEWS_PORTAL_BASE_URL` (used by worker/alerts/summarizer) and `MAP_BASE_URL`.
2. In `News/backend/pyproject.toml`: remove `fastapi`, `uvicorn[standard]`, `cachetools` from `dependencies`, and `asgi-lifespan` from `[dependency-groups].dev` (keep `httpx`).
3. Refresh lockfile and sync environment:
   ```bash
   cd /home/bad/Documents/Labs/Hackathon/News/backend && uv lock && uv sync --group dev
   ```
   Expected: Clean lock + sync without errors.

- [ ] **Step 3: Update `News/deploy/azure/api/docker-compose.yml` and `News/README.md`**

1. In `/home/bad/Documents/Labs/Hackathon/News/deploy/azure/api/docker-compose.yml`:
   - Change `image: ghcr.io/santosh-redemption/news-api:latest` -> `image: ghcr.io/santosh-redemption/news-api-rust:latest`.
   - Change `healthcheck.test` to `["CMD", "/app/news_api", "--healthcheck"]`.
2. In `/home/bad/Documents/Labs/Hackathon/News/README.md`:
   - Replace references to `backend/Dockerfile.api`, `backend/requirements-api.txt`, `backend/app/main.py`, `backend/app/api/`, `backend/app/schemas/`, FastAPI/uvicorn API server, and `.github/workflows/publish-api-image.yml` with the standalone Rust `news-api` repo (`ghcr.io/santosh-redemption/news-api-rust:latest`, `axum` + `sqlx` + `moka`, `/app/news_api --healthcheck`) and pure worker + Alembic `News/backend` layout. (Also remove any `uvicorn app.main:app` quickstart commands and legacy Railway tree entries.)

- [ ] **Step 4: Run full `News/backend` pytest suite and ruff check**

Run:
```bash
cd /home/bad/Documents/Labs/Hackathon/News/backend && \
uv run pytest -q && \
uv run ruff check .
```
Expected: All ~600 remaining worker/pipeline/DB/TUI tests PASS; 0 ruff warnings/errors.

- [ ] **Step 5: Commit in `News`**

```bash
git -C /home/bad/Documents/Labs/Hackathon/News add -A && \
git -C /home/bad/Documents/Labs/Hackathon/News status -sb
```
Verify no untracked secret files (`.env`, `.env.azure`, `NOTES.local.md`) are staged, then commit:
```bash
git -C /home/bad/Documents/Labs/Hackathon/News commit -m "feat(api): retire Python FastAPI server in favor of Rust news-api"
```

---

### Task 5: Complete Railway.app Removal Across `News` (Code, Local Env & Docs)

**Files:**
- Delete (tracked): `/home/bad/Documents/Labs/Hackathon/News/backend/railway.toml`, `/home/bad/Documents/Labs/Hackathon/News/.env.railway.example`
- Delete (untracked local): `/home/bad/Documents/Labs/Hackathon/News/.env.railway`
- Modify (untracked local): `/home/bad/Documents/Labs/Hackathon/News/.env.azure` (line 2 comment only; keep credentials intact and never stage)
- Modify (tracked):
  - `/home/bad/Documents/Labs/Hackathon/News/.gitignore`
  - `/home/bad/Documents/Labs/Hackathon/News/.env.azure.example`
  - `/home/bad/Documents/Labs/Hackathon/News/README.md` (if any Railway mention remains)
  - `/home/bad/Documents/Labs/Hackathon/News/docs/superpowers/plans/2026-12-09-llm-key-profiles.md`
  - `/home/bad/Documents/Labs/Hackathon/News/docs/superpowers/plans/2026-12-12-freellmapi-proxy.md`
  - `/home/bad/Documents/Labs/Hackathon/News/docs/superpowers/plans/2026-12-13-advanced-feed-filter-system.md`
  - `/home/bad/Documents/Labs/Hackathon/News/docs/superpowers/plans/2026-12-13-azure-deployment.md`
  - `/home/bad/Documents/Labs/Hackathon/News/docs/superpowers/plans/2026-12-13-developing-events.md`
  - `/home/bad/Documents/Labs/Hackathon/News/docs/superpowers/specs/2026-12-09-llm-key-profiles-design.md`
  - `/home/bad/Documents/Labs/Hackathon/News/docs/superpowers/specs/2026-12-12-freellmapi-proxy-design.md`
  - `/home/bad/Documents/Labs/Hackathon/News/docs/superpowers/specs/2026-12-13-azure-deployment-design.md`

**Interfaces:**
- Produces: `News` repository completely free of Railway.app configs, credentials, proxy hostnames, and doc mentions (while preserving all Bangladesh Railway domain terms).

- [ ] **Step 1: Delete tracked and local Railway files and clean `.gitignore` / env templates**

1. Remove tracked files:
   ```bash
   git -C /home/bad/Documents/Labs/Hackathon/News rm backend/railway.toml .env.railway.example
   ```
2. Delete untracked local credential file `/home/bad/Documents/Labs/Hackathon/News/.env.railway` (`rm -f /home/bad/Documents/Labs/Hackathon/News/.env.railway`).
3. Edit `/home/bad/Documents/Labs/Hackathon/News/.env.azure` line 2 comment so it references Azure ParadeDB instead of `.env.railway` (keep every credential value unchanged; confirm `.env.azure` remains gitignored).
4. Edit `/home/bad/Documents/Labs/Hackathon/News/.gitignore` to remove `.env.railway` and `!.env.railway.example`.
5. Edit `/home/bad/Documents/Labs/Hackathon/News/.env.azure.example` line 5 comment to reference `.env.example` instead of `.env.railway`.

- [ ] **Step 2: Scrub Railway.app references across all 8 files in `News/docs/superpowers/`**

For each of the 8 spec/plan files listed above, read every matching line (`grep -ni -E "railway|rlwy"`) and rewrite in place to remove Railway.app references, `.env.railway`, and legacy proxy hostnames (e.g., `centerbeam.proxy.rlwy.net`) while keeping all non-Railway technical details accurate (framing production DB/API as Azure ParadeDB / Azure `vm-api` where applicable).

- [ ] **Step 3: Verify zero Railway.app references remain in `News`**

Run:
```bash
grep -rni --exclude='*.jsonl' --exclude='2026-12-23-rust-api-cutover-and-railway-removal*' \
  --exclude-dir=.git --exclude-dir=.venv --exclude-dir=venv --exclude-dir=node_modules --exclude-dir=graphify-out --exclude-dir=__pycache__ \
  -E "railway|rlwy" /home/bad/Documents/Labs/Hackathon/News
```
Expected: Every single remaining match is strictly a **Bangladesh Railway** domain term inside `backend/app/pipeline/classifier.py`, `backend/app/scripts/export_bge_m3_onnx.py`, `backend/app/scripts/fetch_adm4_and_osm.py`, `backend/seed/landmarks_seed.json`, or `curatedList.md`. Zero matches in any config, env file, `.gitignore`, `README.md`, or historical `docs/superpowers/` file.

- [ ] **Step 4: Commit in `News`**

```bash
git -C /home/bad/Documents/Labs/Hackathon/News add -A && \
git -C /home/bad/Documents/Labs/Hackathon/News status -sb && \
git -C /home/bad/Documents/Labs/Hackathon/News commit -m "chore: remove all Railway configurations and documentation references"
```
Confirm `.env.azure` is NOT listed in `git status`.

---

### Task 6: Complete Railway.app Removal & API Runtime Alignment in `master_plan`

**Files:**
- Modify: `/home/bad/Documents/Labs/Hackathon/master_plan/contracts/rag_chatbot/news_v2.4_search_proposal.md`
- Modify: `/home/bad/Documents/Labs/Hackathon/master_plan/contracts/rag_chatbot/news_v2.4_search_types.ts`
- Modify: `/home/bad/Documents/Labs/Hackathon/master_plan/docs/superpowers/plans/2026-12-13-aparajeyo-pitch-video.md`
- Modify: `/home/bad/Documents/Labs/Hackathon/master_plan/xo9a8/news_map_deployment_implementation_plan.md`
- Modify: `/home/bad/Documents/Labs/Hackathon/master_plan/xo9a8/News_Spec.md`
- Modify: `/home/bad/Documents/Labs/Hackathon/master_plan/xo9a8/news_storage_optimization_runbook.md`

**Interfaces:**
- Produces: `master_plan` repository with zero Railway.app mentions and accurate Azure + Rust `news-api` infrastructure descriptions.

- [ ] **Step 1: Inspect and update all 6 files in `master_plan`**

For each of the 6 files:
- `contracts/rag_chatbot/news_v2.4_search_proposal.md` & `news_v2.4_search_types.ts`: replace Railway references with live Azure (`vm-api` Rust `news-api` + `vm-db` ParadeDB PostgreSQL 17, ML/ONNX-free, in-process Moka TTL caches + PostgreSQL `LISTEN/NOTIFY`).
- `xo9a8/News_Spec.md`: replace Railway reference with Azure ParadeDB / Rust `news-api`.
- `xo9a8/news_storage_optimization_runbook.md`: reframe storage pruning runbook generically around ParadeDB disk/WAL budgeting on Azure VM (removing Railway trial limits, Railway CLI/proxy commands, and Railway hostnames while preserving the exact Postgres tuning, Alembic `0005`, and `PRUNE_*` operational parameters).
- `xo9a8/news_map_deployment_implementation_plan.md`: replace Railway deployment instructions with the current Azure VM (`vm-db` ParadeDB + `vm-api` Rust `news-api` behind Caddy) + Vercel portal/map architecture.
- `docs/superpowers/plans/2026-12-13-aparajeyo-pitch-video.md`: replace Railway infrastructure mentions with Azure.

- [ ] **Step 2: Verify zero Railway.app references remain in `master_plan`**

Run:
```bash
grep -rni --exclude-dir=.git --exclude-dir=node_modules -E "railway|rlwy" /home/bad/Documents/Labs/Hackathon/master_plan || echo "CLEAN: 0 matches"
```
Expected: `CLEAN: 0 matches`.

- [ ] **Step 3: Commit in `master_plan`**

```bash
git -C /home/bad/Documents/Labs/Hackathon/master_plan status -sb && \
git -C /home/bad/Documents/Labs/Hackathon/master_plan add \
  contracts/rag_chatbot/news_v2.4_search_proposal.md \
  contracts/rag_chatbot/news_v2.4_search_types.ts \
  docs/superpowers/plans/2026-12-13-aparajeyo-pitch-video.md \
  xo9a8/news_map_deployment_implementation_plan.md \
  xo9a8/News_Spec.md \
  xo9a8/news_storage_optimization_runbook.md && \
git -C /home/bad/Documents/Labs/Hackathon/master_plan commit -m "docs: remove Railway references and align News infra docs to Azure and Rust news-api"
```
