# FreeLLMAPI Local Proxy (`LLM_PROFILE=proxy`) Implementation Plan

> **For agentic workers:** Follow `superpowers:executing-plans` + `superpowers:test-driven-development` + `superpowers:verification-before-completion`. Execute task-by-task in `/home/bad/Documents/Labs/Hackathon/News` (do NOT touch or commit untracked `outlets_csv/`, `.env`, or `.env.railway`).

**Goal:** Integrate self-hosted FreeLLMAPI (`ghcr.io/tashfeenahmed/freellmapi:latest`) into `News`'s Docker Compose setup on `127.0.0.1:3010` and add a first-class `LLM_PROFILE=proxy` mode with unified `LLM_API_BASE` plumbing, optional per-task model overrides, proxy-safe cooldowns (no Pacific-midnight parking), and heterogeneous-provider structured-output resilience.

**Architecture:** `docker-compose.yml` adds `freellmapi` behind `profiles: ["freellmapi"]` bound to loopback port `3010` (avoiding `portal`'s port `3001`) with persistent `freellmapi-data` SQLite storage. In `backend/app`, `Settings` adds `LLM_PROFILE="proxy"`, `LLM_API_BASE`, optional task-model overrides, and `LLM_INSTRUCTOR_MODE`; `llm_profiles.py` adds the zero-ML `proxy` profile with automatic `openai/` LiteLLM prefix normalization; `llm_utils.py` centralizes `api_base`, `allow_daily_parking`, Instructor client construction, and markdown-fence JSON stripping across all four LLM call sites (`summarizer`, `pair_verifier`, `alert_single`, `alert_batch`).

**Tech Stack:** Python 3.12, Pydantic Settings, LiteLLM, Instructor 1.18 (`Mode.JSON` / `Mode.MD_JSON` / `Mode.TOOLS`), pytest + pytest-asyncio, Ruff, Docker Compose.

**Spec:** `docs/superpowers/specs/2026-12-12-freellmapi-proxy-design.md`

## Global Constraints
- `backend/app/pipeline/llm_profiles.py` and `backend/app/worker_telemetry.py` MUST remain strictly zero-ML (no `torch`, `transformers`, `sentence_transformers`, `onnxruntime`, `gliner` imports).
- Zero database migrations; no schema changes.
- Zero regressions to existing `free` and `paid` profiles, their lanes, or their tests (`test_llm_profiles.py`, `test_llm_resilience.py`, `test_llm_alerts_profile.py`, `test_llm_quota_db.py`, `test_worker_coalescing.py`, `test_worker_tui.py`).
- Plain `docker compose config` / `docker compose up -d` (without `--profile freellmapi`) MUST succeed even when `FREELLMAPI_ENCRYPTION_KEY` is unset.
- Host port defaults to `3010` on `127.0.0.1` (`127.0.0.1:${FREELLMAPI_PORT:-3010}:3001`), never `3001` (used by `portal`).
- Do NOT edit or commit `.env`, `.env.railway`, or `outlets_csv/`.

## Review Focus (5 implied failure modes — each pinned by a test)
1. **Bare model names without `openai/` prefix on `proxy`:** `auto:bangla` / `auto:fast` / `groq/llama-3.3-70b` must normalize to `openai/...`, while already-prefixed `openai/auto:bangla` must not double-prefix (`openai/openai/...`). (Pinned in Task 2)
2. **Blank `LLM_API_BASE` default scoping:** `Settings(LLM_PROFILE="proxy", LLM_API_BASE="").effective_llm_api_base == "http://127.0.0.1:3010/v1"`, while `Settings(LLM_PROFILE="free", LLM_API_BASE="").effective_llm_api_base is None`. (Pinned in Task 1)
3. **No Pacific-midnight parking on `proxy`:** Daily-quota `429` or `404` with `allow_daily_parking=False` applies a 60s cooldown, keeps `is_model_daily_exhausted(model) is False`, and does NOT persist `exhausted_until` to DB. (Pinned in Tasks 3 & 4)
4. **Markdown-fenced JSON in `alert_single`:** Responses wrapped in ```` ```json {...} ``` ```` parse cleanly via `strip_json_markdown_fences` instead of falling back offline. (Pinned in Tasks 3 & 4)
5. **Backward-compatible `instructor.from_litellm` invocation & Compose DB-only compatibility:** `build_instructor_client(..., mode_name=None)` calls `from_litellm(fn)` with 1 positional argument (never breaking `lambda _fn: fake_client` monkeypatches in `test_llm_resilience.py`), and `docker compose config` without `--profile freellmapi` exits 0 without `FREELLMAPI_ENCRYPTION_KEY`. (Pinned in Tasks 3, 4 & 6)

---

### Task 0: Save Approved Design Spec & Implementation Plan

**Files:**
- Create: `/home/bad/Documents/Labs/Hackathon/News/docs/superpowers/specs/2026-12-12-freellmapi-proxy-design.md`
- Create: `/home/bad/Documents/Labs/Hackathon/News/docs/superpowers/plans/2026-12-12-freellmapi-proxy.md`

- [x] **Step 1:** Write the approved design spec to `docs/superpowers/specs/2026-12-12-freellmapi-proxy-design.md`.
- [x] **Step 2:** Write this implementation plan to `docs/superpowers/plans/2026-12-12-freellmapi-proxy.md`.
- [ ] **Step 3:** Commit docs.

---

### Task 1: Settings for `LLM_PROFILE=proxy`, `LLM_API_BASE`, Task Models, and Instructor Mode

**Files:**
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/app/config.py`
- Test: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/test_llm_proxy_profile.py` (Create)

**Interfaces:**
- Produces on `Settings`:
  - `LLM_PROFILE: Literal["free", "paid", "proxy"] = "paid"`
  - `LLM_API_BASE: str = ""`
  - `LLM_SUMMARIZER_MODEL: str = ""`
  - `LLM_ALERT_MODEL: str = ""`
  - `LLM_VERIFIER_MODEL: str = ""`
  - `LLM_INSTRUCTOR_MODE: Literal["auto", "tools", "json", "md_json"] = "auto"` (normalized with strip + lowercase validator)
  - `@property def effective_llm_api_base(self) -> str | None`: returns stripped `LLM_API_BASE` (without trailing `/`) if non-empty; else `"http://127.0.0.1:3010/v1"` when `LLM_PROFILE == "proxy"`; else `None`.
  - `@property def llm_task_models(self) -> dict[str, str]`: returns dict mapping non-empty stripped overrides for keys `"summarizer"` (`LLM_SUMMARIZER_MODEL`), `"alert_batch"` & `"alert_single"` (`LLM_ALERT_MODEL`), and `"pair_verifier"` (`LLM_VERIFIER_MODEL`).

- [ ] **Step 1:** Write failing tests in `backend/tests/test_llm_proxy_profile.py`.
- [ ] **Step 2:** Run `uv run pytest tests/test_llm_proxy_profile.py -v` and verify it fails.
- [ ] **Step 3:** Implement settings fields, validator, and properties in `backend/app/config.py`.
- [ ] **Step 4:** Run `uv run pytest tests/test_llm_proxy_profile.py tests/test_llm_profiles.py -v` and verify it passes.
- [ ] **Step 5:** Commit.

---

### Task 2: `proxy` Profile & Model Normalization in `llm_profiles.py`

**Files:**
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/app/pipeline/llm_profiles.py`
- Test: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/test_llm_proxy_profile.py`

**Interfaces:**
- Produces in `app.pipeline.llm_profiles`:
  - `ProfileName = Literal["free", "paid", "proxy"]`
  - `InstructorModeName = Literal["tools", "json", "md_json"]`
  - `DEFAULT_PROXY_API_BASE = "http://127.0.0.1:3010/v1"`
  - `DEFAULT_PROXY_MODEL = "openai/auto"`
  - `LlmProfile` adds `allow_daily_parking: bool = True`, `default_instructor_mode: InstructorModeName | None = None`.
  - `normalize_proxy_model(model: str) -> str`
  - `get_llm_profile(..., *, task_models: dict[str, str] | None = None) -> LlmProfile`
  - `get_model_spec(model, profile)`

- [ ] **Step 1:** Add failing tests to `backend/tests/test_llm_proxy_profile.py`.
- [ ] **Step 2:** Run `uv run pytest tests/test_llm_proxy_profile.py -v` and verify failure.
- [ ] **Step 3:** Implement `proxy` profile and helpers in `backend/app/pipeline/llm_profiles.py`.
- [ ] **Step 4:** Run `uv run pytest tests/test_llm_proxy_profile.py tests/test_llm_profiles.py -v` and verify pass.
- [ ] **Step 5:** Commit.

---

### Task 3: Proxy-Safe Utilities in `llm_utils.py` (`api_base`, `allow_daily_parking`, Instructor Builder, Fence Stripping)

**Files:**
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/app/pipeline/llm_utils.py`
- Test: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/test_llm_proxy_profile.py`

**Interfaces:**
- `record_model_error(model, exc, *, spec=None, allow_daily_parking=True)`
- `build_llm_request_kwargs(..., api_base=None)`
- `resolve_instructor_mode(configured_mode, profile)`
- `build_instructor_client(instructor_module, acompletion_fn, *, mode_name)`
- `strip_json_markdown_fences(raw_text)`

- [ ] **Step 1:** Add failing tests to `backend/tests/test_llm_proxy_profile.py`.
- [ ] **Step 2:** Run tests to verify failure.
- [ ] **Step 3:** Implement helpers in `backend/app/pipeline/llm_utils.py`.
- [ ] **Step 4:** Run tests to verify pass.
- [ ] **Step 5:** Commit.

---

### Task 4: Wire Proxy Support Across All 4 LLM Call Sites (`summarizer`, `pair_verifier`, `alerts/normalizer`, `alerts/poller`)

**Files:**
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/app/pipeline/summarizer.py`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/app/pipeline/pair_verifier.py`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/app/pipeline/alerts/normalizer.py`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/app/pipeline/alerts/poller.py`
- Test: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/test_llm_proxy_profile.py`

- [ ] **Step 1:** Add failing end-to-end mocked tests in `backend/tests/test_llm_proxy_profile.py`.
- [ ] **Step 2:** Run tests to verify failure.
- [ ] **Step 3:** Implement wiring in `summarizer.py`, `pair_verifier.py`, `alerts/normalizer.py`, and `alerts/poller.py`.
- [ ] **Step 4:** Run full LLM test suite to verify pass.
- [ ] **Step 5:** Commit.

---

### Task 5: Worker CLI `--llm-profile proxy` & Telemetry/TUI Verification

**Files:**
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/app/worker.py`
- Test: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/test_llm_proxy_profile.py`

- [ ] **Step 1:** Add failing tests in `backend/tests/test_llm_proxy_profile.py`.
- [ ] **Step 2:** Run test to verify failure.
- [ ] **Step 3:** Update `backend/app/worker.py`.
- [ ] **Step 4:** Run tests to verify pass.
- [ ] **Step 5:** Commit.

---

### Task 6: Docker Compose Sidecar, Env Templates, and Documentation

**Files:**
- Modify: `/home/bad/Documents/Labs/Hackathon/News/docker-compose.yml`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/.env.example`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/.env.railway.example`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/README.md`

- [ ] **Step 1:** Update `docker-compose.yml` with `freellmapi` service (`profiles: ["freellmapi"]`, port `3010`, volume `freellmapi-data`).
- [ ] **Step 2:** Update `.env.example` and `.env.railway.example`.
- [ ] **Step 3:** Update `README.md`.
- [ ] **Step 4:** Verify Docker Compose config (both DB-only and with `freellmapi` profile).
- [ ] **Step 5:** Commit.
