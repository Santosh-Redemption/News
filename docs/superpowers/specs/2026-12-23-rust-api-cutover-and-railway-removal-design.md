# Design: Rust News API Cutover, Python API Retirement & Full Railway Removal

**Date:** 2026-12-23
**Status:** Draft (pending approval)
**Repositories in scope:**
- `/home/bad/Documents/Labs/Hackathon/news-api` (Rust HTTP + SSE API — remains a separate repository)
- `/home/bad/Documents/Labs/Hackathon/News` (Python ingestion/ML/LLM worker + Alembic + Next.js portal + Azure deploy configs)
- `/home/bad/Documents/Labs/Hackathon/master_plan` (cross-repo architecture specs, contracts, runbooks)

## 1. Intent & Why

The `News` API server (15 HTTP/SSE routes) has been rewritten 1:1 in Rust (`news-api`) to replace the heavier Python FastAPI server (`News/backend/app/main.py` + `app/api/*`) on the memory-constrained Azure `vm-api` (1 GiB RAM). Before retiring Python's HTTP/SSE code, we must verify that `news-api` is functionally identical (or strictly better) in behavior, edge-case handling, bug freedom, and performance against the live Python FastAPI server on the same ParadeDB database.

Once verified, retiring the Python API cleanly from `News/backend` leaves `News/backend` as a pure Python worker + Alembic repository, preparing for a future split separating `News/backend` from `News/portal`. In parallel, the project migrated off Railway to Azure, so every remaining Railway.app configuration, template, and documentation reference must be removed from `News` and `master_plan` to eliminate stale deployment drift.

## 2. Goals, Non-Goals & Anti-Goals

### Goals
1. **Live parity, bug & performance verification (`news-api` vs Python FastAPI)**:
   - Run full Rust test suite (`cargo test`) and `cargo clippy --all-targets` against local ParadeDB (`localhost:5433`).
   - Run side-by-side live `scripts/parity_diff.py` comparing Python FastAPI and `news-api` across all 15 routes, headers, conditional `304`, CORS, error envelopes, cursors, and SSE framing.
   - Audit and close any missing edge-case coverage (specifically verifying admin `POST`/`PATCH` developing event writes + alert retirement, merge redirects, `Last-Event-ID` SSE replay, verbatim Bangla quote trace, opinion exclusion on pins/national banner, `master_plan/contracts/news_map/mocks/` contract compatibility, and Azure `?ssl=require` DSN parsing) so Rust tests cover every behavior previously tested in Python API tests.
   - Measure and record cold/warm latency (p50/p95) and RSS memory footprint for both servers on identical workloads against local ParadeDB.
   - Fix any bug or parity diff discovered in `news-api` and re-verify before removing any Python API code.
2. **Clean Python API retirement in `News`**:
   - Create an annotated git tag `legacy/python-api-final` on `News` immediately prior to deleting Python API files so the old API remains one `git checkout` away.
   - Decouple the Python worker and remaining test suite from `app.main`, `app.api`, and `app.schemas`.
   - Delete Python API runtime files (`app/main.py`, `app/api/`, `app/schemas/`, `Dockerfile.api`, `requirements-api.txt`, API-only tests, `.github/workflows/publish-api-image.yml`) and remove API-only dependencies (`fastapi`, `uvicorn`, `cachetools`, `asgi-lifespan`) from `News/backend/pyproject.toml` (+ refresh `uv.lock`).
   - Keep all ~600+ worker/pipeline/DB/Alembic/TUI tests passing (`pytest` + `ruff`).
3. **Azure deploy config alignment (repo-only)**:
   - Update `News/deploy/azure/api/docker-compose.yml` to reference `ghcr.io/santosh-redemption/news-api-rust:latest` and replace the Python `urllib.request` healthcheck with `["CMD", "/app/news_api", "--healthcheck"]`.
   - Update `News/README.md` to document the standalone Rust `news-api` repository and the pure worker/Alembic role of `News/backend`.
4. **Complete Railway.app footprint removal**:
   - Remove all Railway.app deployment configs, env templates, gitignore rules, comments, and documentation mentions across `News/` (code, configs, `README.md`, 8 files in `News/docs/superpowers/`) and `master_plan/` (6 files).
   - Remove the local untracked `News/.env.railway` file (which holds stale Railway DB credentials) and clean the stale Railway comment in local `News/.env.azure`.

### Non-Goals
- **No live Azure VM cutover or SSH** during this task (`api.aparajeyobangla.live` stays untouched until the user pushes `news-api` to a GitHub remote and pulls the new image on `vm-api`).
- **No `News` backend/frontend repo split** (planned for a future task).
- **No rewrite of Python worker, ML/LLM pipeline, TUI, or Alembic migrations**.
- **No changes to `aparajeyo-bangla`** (its 3 old chatbot agent docs mentioning Railway are out of scope).
- **No `git push`** to any remote unless explicitly requested later.

### Anti-Goals
- Deleting Python API files before `news-api` passes 100% parity + performance verification with 0 unexplained diffs.
- Breaking any Python worker runtime import (`developing_events.py` -> `partition_cited_sources`) or silently deleting non-API tests (especially the 12 worker/summarizer/outbox tests inside `test_citations_and_trace.py` and the pipeline alert-retirement tests in `test_news_incident_alerts.py`).
- Accidentally scrubbing **Bangladesh Railway** domain data (`classifier.py`, `landmarks_seed.json`, `export_bge_m3_onnx.py`, `fetch_adm4_and_osm.py`, `curatedList.md`, `gold_*.jsonl`).
- Leaking secrets from `.env.azure` or `deploy/azure/NOTES.local.md` into tracked files or commits.

## 3. Constraints

- Local ParadeDB container (`aparajeyo-news-db` on `localhost:5433`) is available and healthy for live parity/perf runs and pytest/cargo integration tests.
- `news-api` has no GitHub remote yet; its GHCR workflow publishes `ghcr.io/${{ github.repository_owner }}/news-api-rust:latest`.
- `News` currently has 1 local commit ahead of `origin/main` (`22fa378`); preserve existing git history cleanly.
- `News/backend` uses `uv` (`pyproject.toml` + `uv.lock`) with Python 3.12 and `ruff` linting.
- `news-api` uses Rust Edition 2024 (`cargo test`, `cargo clippy`, `cargo build --release --locked`).

## 4. Approaches Considered

| Approach | Summary | Trade-offs |
|---|---|---|
| **Approach 1: Verify-First Repo Cutover, No Live Azure Touch (Selected)** | Verify `news-api` locally (tests + `parity_diff.py` + perf + bug audit), tag `legacy/python-api-final`, delete Python API from `News`, update Azure compose to `news-api-rust:latest`, and purge all Railway footprints in `News` and `master_plan`. | Zero risk to live production (`api.aparajeyobangla.live`); completes verification, cleanup, and Railway purge in one pass. Live VM swap waits until `news-api` is pushed to GitHub. |
| **Approach 2: Verify + Live Azure `vm-api` Cutover Before Deleting Python** | Same as Approach 1 plus SSH deploy to Azure `vm-api` and live HTTPS smoke test before deleting Python API. | Proves production VM cutover immediately, but requires live SSH/remote push and modifies live production infra in this session. |
| **Approach 3: Two-Stage Split (Bake-In Before Deletion)** | Verify + purge Railway + update compose now, defer deleting Python API until after multi-day Azure bake-in. | Longest in-tree rollback window, but leaves dead Python API code in `News` requiring a second cleanup pass. |

**Why Approach 1 was chosen:** `news-api` has no GitHub remote yet, the annotated git tag `legacy/python-api-final` + separate `news-api-rust` GHCR package already provide zero-loss rollback, and Approach 1 finishes all repo changes cleanly without risking live production.

## 5. Detailed Design

### 5.1 Decided by User
- Keep `news-api` as a **separate repository** (do not merge into `News`).
- **Delete** Python API code cleanly in `News` after verification (do not keep an in-tree `legacy/` folder), tagging git history first.
- Remove **every Railway.app footprint** from codebase AND documentation in `News` AND News-related mentions in `master_plan`.
- Execute via **Approach 1** (local verification + repo cutover; no live Azure VM modification).

### 5.2 Architect / Builder Calls
- *(Call)* **GHCR image name**: Use `ghcr.io/santosh-redemption/news-api-rust:latest` in `News/deploy/azure/api/docker-compose.yml` (matching `news-api/.github/workflows/publish-api-image.yml`), so the existing `ghcr.io/santosh-redemption/news-api:latest` Python image stays untouched as an emergency rollback artifact.
- *(Call)* **Git tag**: Create annotated tag `legacy/python-api-final` in `News` right before the Python API deletion commit.
- *(Call)* **Historical doc scrubbing strategy**: Rather than deleting historical spec/plan files in `News/docs/superpowers/` and `master_plan/xo9a8/`, rewrite or remove Railway.app-specific references/sections (and any legacy Railway proxy hostnames) in place so non-Railway architecture history remains accurate without Railway.app references. For docs originally framed around Railway limits/deployment (`master_plan/xo9a8/news_storage_optimization_runbook.md`, `news_map_deployment_implementation_plan.md`), reframe them generically around Azure / ParadeDB.
- *(Call)* **Out-of-scope repos**: Leave `aparajeyo-bangla` untouched.

### 5.3 Stage 1: Verification Gate (`news-api` vs Python FastAPI)
1. **Rust tests & lint**: Run `DATABASE_URL=postgres://postgres:postgres@localhost:5433/postgres cargo test` and `cargo clippy --all-targets` in `news-api`. Verify Docker build (`docker build --platform linux/amd64`) if Docker daemon permits.
2. **Side-by-side live parity sweep**: Start Python FastAPI (`uvicorn app.main:app --port 8001`) and Rust release binary (`news_api` on `--port 8002`) against local ParadeDB (`localhost:5433`) with identical `ADMIN_API_KEY`, `CORS_ORIGINS`, `MAP_BASE_URL`, and `NEWS_PORTAL_BASE_URL`. Run `python3 scripts/parity_diff.py --py-url http://127.0.0.1:8001 --rs-url http://127.0.0.1:8002 --admin-key parity-test-secret`.
3. **Edge-case & completeness audit**:
   - Audit `parity_diff.py` and Rust integration tests against the Python API tests being retired (`test_contract_parity.py`, `test_alerts_api.py`, `test_search_api.py`, `test_advanced_feed_filters_api.py`, `test_developing_events_api.py`, `test_developing_events_contract.py`, the 2 HTTP tests in `test_citations_and_trace.py`, and the admin force-retire alert expiration sub-case in `test_news_incident_alerts.py`).
   - Add any missing test assertions to `news-api` tests (e.g., `master_plan/contracts/news_map/mocks/` JSON contract compatibility, opinion exclusion from `/pins` and national banner, verbatim Bangla quote trace, admin force-retire alert expiration) so Rust test coverage is strictly ≥ Python's before deleting Python tests.
4. **Performance & memory comparison**:
   - Measure cold/warm latency (p50, p95 across `/health`, `/api/v1/pins?overlay=news`, `/api/v1/pins?overlay=alerts`, `/api/v1/news/clusters`, `/api/v1/news/facets`, `/api/v1/news/search`, `/api/v1/news/events`) and RSS memory (via `/proc/<pid>/status` `VmRSS`) for both servers.
5. **Gate condition**: Zero parity diffs, zero Rust test failures, zero clippy errors, and Rust meets/beats Python on latency and memory. Any Rust defect must be fixed and committed in `news-api` before Stage 2 begins.

### 5.4 Stage 2: Python API Retirement & Deploy Alignment (`News`)
1. **Tag**: `git tag -a legacy/python-api-final -m "Snapshot before removing Python FastAPI server (replaced by news-api Rust)"` in `News`.
2. **Worker decoupling**:
   - Move `partition_cited_sources` and `_source_field` from `backend/app/api/events.py` into `backend/app/pipeline/developing_events.py` (typed against `Mapping[str, Any]` / duck-typed objects; zero dependency on `app.schemas`), removing `from app.api.events import partition_cited_sources`.
   - Remove API-only config fields (`CORS_ORIGINS`, `cors_origins_list`, `ADMIN_API_KEY`) from `backend/app/config.py` after verifying zero non-API references remain. (Verify `MAP_BASE_URL` and `NEWS_PORTAL_BASE_URL` usage before keeping/removing.)
3. **Test decoupling (preserve all worker/pipeline/DB coverage)**:
   - `backend/tests/conftest.py`: remove `app.main`, `LifespanManager`, and `client` fixture; keep `FakeEmbedder`, `FakeNer`, `fake_embedder`, `fake_ner`, `seeded_db`.
   - `backend/tests/test_onnx_embedder.py`: drop `import app.main;` from `test_lazy_import_guarantee_in_clean_subprocess`, keeping the lazy-import check on `app.pipeline.dedup_cluster` / `BgeM3Embedder`.
   - `backend/tests/test_worker_tui.py`: update `test_app_main_isolation_from_textual_and_ml` to check `app.config` and `app.db.session` isolation from `textual`/`torch` (or drop if redundant with `test_onnx_embedder.py`).
   - `backend/tests/test_citations_and_trace.py`: keep all 12 worker/summarizer/outbox tests; remove only the 2 HTTP `client` tests (`test_trace_endpoint_verbatim_quote_bangla_digits`, `test_map_content_scope_excludes_opinion_from_pins_and_national_banner`) and unused `httpx.AsyncClient` import.
   - `backend/tests/test_news_incident_alerts.py`: remove only sub-case `#4` (`patch_developing_event_admin` force-retire) and its fixture vars (`ev_force_id`, `c_force_id`), keeping all worker/pipeline retirement tests intact.
   - `backend/tests/test_developing_events_pipeline.py`: replace `DevelopingEventSummary.model_validate(ob.payload)` with direct structural assertions on the outbox payload dict (confirming required contract keys and types), removing `from app.schemas.map_contract import DevelopingEventSummary`.
4. **Deletions in `News`**:
   - Delete `backend/app/main.py`
   - Delete `backend/app/api/` (entire directory)
   - Delete `backend/app/schemas/` (entire directory)
   - Delete `backend/Dockerfile.api`
   - Delete `backend/requirements-api.txt`
   - Delete API-only tests: `test_alerts_api.py`, `test_search_api.py`, `test_advanced_feed_filters_api.py`, `test_developing_events_api.py`, `test_contract_parity.py`, `test_developing_events_contract.py`
   - Delete `.github/workflows/publish-api-image.yml`
5. **Dependencies**:
   - Remove `fastapi`, `uvicorn[standard]`, `cachetools` from `[project].dependencies` and `asgi-lifespan` from `[dependency-groups].dev` in `backend/pyproject.toml` (first grep `backend/app/` and `backend/tests/` to confirm none are used by worker/pipeline/tests — keep `httpx` since worker/pollers use it). Refresh `uv.lock` / sync venv and verify `pytest` and `ruff check`.
6. **Deploy config & README**:
   - Update `News/deploy/azure/api/docker-compose.yml`: change `image:` to `ghcr.io/santosh-redemption/news-api-rust:latest` and `healthcheck.test` to `["CMD", "/app/news_api", "--healthcheck"]`.
   - Update `News/README.md`: replace references to `Dockerfile.api`, `requirements-api.txt`, FastAPI server, and legacy Railway files with the standalone Rust `news-api` repository and pure worker/Alembic backend layout.

### 5.5 Stage 3: Full Railway.app Removal (`News` & `master_plan`)
1. **Tracked files deleted in `News`**:
   - `News/backend/railway.toml`
   - `News/.env.railway.example`
2. **Untracked local files cleaned in `News`**:
   - Delete `News/.env.railway`
   - Update line 2 comment in `News/.env.azure` (do NOT alter credentials or commit `.env.azure`)
3. **Tracked config/docs updated in `News`**:
   - `News/.gitignore`: remove `.env.railway` and `!.env.railway.example`
   - `News/.env.azure.example`: rewrite line 5 comment (remove `.env.railway` reference)
   - `News/README.md`: remove Railway lines
   - Scrub all Railway.app mentions across the 8 files in `News/docs/superpowers/`:
     - `plans/2026-12-09-llm-key-profiles.md`
     - `plans/2026-12-12-freellmapi-proxy.md`
     - `plans/2026-12-13-advanced-feed-filter-system.md`
     - `plans/2026-12-13-azure-deployment.md`
     - `plans/2026-12-13-developing-events.md`
     - `specs/2026-12-09-llm-key-profiles-design.md`
     - `specs/2026-12-12-freellmapi-proxy-design.md`
     - `specs/2026-12-13-azure-deployment-design.md`
4. **Tracked docs updated in `master_plan`**:
   - Scrub Railway.app mentions (and update live API/infra wording to reflect Azure + Rust `news-api`) across all 6 files:
     - `contracts/rag_chatbot/news_v2.4_search_proposal.md`
     - `contracts/rag_chatbot/news_v2.4_search_types.ts`
     - `docs/superpowers/plans/2026-12-13-aparajeyo-pitch-video.md`
     - `xo9a8/news_map_deployment_implementation_plan.md`
     - `xo9a8/News_Spec.md`
     - `xo9a8/news_storage_optimization_runbook.md`
5. **Final Railway verification grep**:
   - Run case-insensitive grep for `railway|rlwy` across `News` and `master_plan` (excluding `.git`, `node_modules`, `.venv`, `graphify-out`, `*.jsonl`, and this decommissioning spec) and confirm every remaining match is strictly a Bangladesh Railway domain term (`classifier.py`, `landmarks_seed.json`, `export_bge_m3_onnx.py`, `fetch_adm4_and_osm.py`, `curatedList.md`).

### 5.6 Left to the Builder
- Exact commit breakdown across `news-api`, `News`, and `master_plan`.
- Exact benchmark script design/output format (can be run inline or saved under `news-api/scripts/`).
- Exact prose when rewriting Railway sections in historical specs/plans while preserving non-Railway technical facts.
- Whether to also clean up unused API-only helpers in `News/backend/app/db/repositories.py` (only if safely unused by worker/scripts/tests — verify via grep first, or leave harmless DB repo helpers untouched).
