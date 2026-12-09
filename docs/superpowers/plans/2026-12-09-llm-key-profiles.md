# LLM Key Profiles & Free-Tier Pipeline Optimization Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add `LLM_PROFILE=free|paid` (with one `LLM_API_KEY`) to `News/backend` so the `free` profile optimizes model routing (Gemini Flash-Lite + Gemma 4 31B/26B + reserve Gemini), client-side RPM/TPM pacing with interleaving, midnight-PT daily-429 parking, persistent Pacific-Time per-model RPD tracking, coalesced per-tick summarization, and model-adaptive alert batching.

**Architecture:** A zero-ML profile registry (`app/pipeline/llm_profiles.py`) defines per-profile model specs, task lanes, and pipeline knobs. `app/pipeline/llm_utils.py` becomes the shared quota/pacing/error-classification router backed by a scoped PostgreSQL table (`llm_model_daily_usage`, migration `0009`) with graceful in-memory fallback. All three LLM callers (`summarizer.py`, `alerts/normalizer.py` + `alerts/poller.py`, `pair_verifier.py`) and `worker.py` consume the router and profile knobs without breaking `paid` behavior or existing tests.

**Tech Stack:** Python 3.12, Pydantic Settings, LiteLLM, Instructor, SQLAlchemy 2 (asyncpg), Alembic, Rich/Textual, pytest.

**Spec:** `News/docs/superpowers/specs/2026-12-09-llm-key-profiles-design.md`

## Global Constraints

- Zero heavy ML imports (`torch`, `transformers`, `sentence_transformers`, `onnxruntime`, `gliner`) in `app/pipeline/llm_profiles.py` and `app/pipeline/llm_utils.py`.
- `LLM_PROFILE` defaults to `"paid"` in `Settings` so all existing tests and paid deployments remain 100% backward-compatible.
- Never pass `reasoning_effort` or `thinking` parameters to Gemma 4 (`gemini/gemma-4-31b-it`, `gemini/gemma-4-26b-a4b-it`) via LiteLLM (causes HTTP 400 `Thinking budget is not supported`).
- Never pass `max_tokens=40` to Gemma 4; omit `max_tokens` for Gemma 4 models, and omit `temperature` for Gemini 3+ and Gemini 4+ models.
- Free-tier RPD resets at midnight Pacific Time (`America/Los_Angeles`); `llm_model_daily_usage` PK is `(usage_date_pt, profile, key_fingerprint, model)` using a 12-char SHA-256 hex prefix of `LLM_API_KEY` (never store raw keys).
- All commands below run from `/home/bad/Documents/Labs/Hackathon/News/backend` with `uv run pytest ...`.

## Review Focus

1. **Unrecognized or mixed-case `LLM_PROFILE` in `.env` (`" FREE "`, `"tier1"`):** Whitespace/case normalizes cleanly to `"free"`/`"paid"`; invalid values raise `ValidationError` / `ValueError` fast instead of silently using wrong limits. *(Pinned in Task 1)*
2. **Google `429` retry-delay format variants (`"retryDelay": "66894s"`, `"Please retry in 18h34m54.959s."`, `"Please retry in 12.4s."`, missing delay):** Classifier reliably separates `daily_quota` (`PerDay`/`GenerateRequestsPerDay` or `>= 300s`) from short `rate_limit` (`< 300s`) without crashing on missing/malformed strings. *(Pinned in Task 2)*
3. **Profile or API-key switch on the same DB after free exhaustion:** Hydrating `llm_model_daily_usage` for `paid` or a new `key_fingerprint` must not inherit `calls=500` or `exhausted_until` from the prior exhausted free key. *(Pinned in Task 3)*
4. **Oversized Gemini alert batch spilling down to Gemma 4 (16K TPM):** If an 18-item / 18,000-char Gemini batch fails and falls back to Gemma 4, it must be re-sliced into ≤5-item / ≤3,800-char sub-batches instead of blowing Gemma's 16K TPM cap. *(Pinned in Task 4)*
5. **Chained consolidation merges (`A -> B -> C`) during coalesced per-tick summarization:** End-of-tick `summarize` stage resolves the full transitive survivor chain to `C`, summarizes `C` once, skips deleted `A`/`B`, and emits zero duplicate revisions/outbox rows if LLM falls back offline. *(Pinned in Task 5)*

---

### Task 1: Settings `LLM_PROFILE` & Zero-ML Profile Registry

**Files:**
- Create: `News/backend/app/pipeline/llm_profiles.py`
- Modify: `News/backend/app/config.py:25-50`
- Modify: `News/.env.example`, `News/.env.railway.example`
- Test: `News/backend/tests/test_llm_profiles.py`

**Interfaces:**
- Consumes: `app.config.Settings`
- Produces:
  - `Settings.LLM_PROFILE: Literal["free", "paid"] = "paid"` (validator strips & lowercases input before Literal check)
  - `TaskName = Literal["summarizer", "alert_batch", "alert_single", "pair_verifier"]`
  - `ModelSpec` frozen dataclass (`model`, `rpm`, `tpm`, `rpd`, `timeout_s`, `omit_temperature`, `omit_thinking_params`, `omit_max_tokens`, `alert_max_batch_items`, `alert_max_batch_chars`)
  - `LlmProfile` frozen dataclass (`name`, `enforce_usd_budget`, `coalesce_summaries_per_tick`, `summary_rpd_reserve_floor`, `pair_verifier_gemma_cap_per_tick`, `alert_backfill_cap_per_source`, `models`, `lanes`)
  - `get_llm_profile(profile_name: str, primary_model: str = "gemini/gemini-3.5-flash-lite") -> LlmProfile`
  - `get_model_spec(model: str, profile: LlmProfile | None = None) -> ModelSpec`
  - `compute_key_fingerprint(api_key: str) -> str`

- [ ] **Step 1: Write failing tests in `News/backend/tests/test_llm_profiles.py`**

```python
import pytest
from pydantic import ValidationError

from app.config import Settings
from app.pipeline import llm_profiles


def test_llm_profiles_has_zero_ml_imports() -> None:
    forbidden = {"torch", "transformers", "sentence_transformers", "onnxruntime", "gliner"}
    source = open(llm_profiles.__file__, encoding="utf-8").read()
    for mod in forbidden:
        assert mod not in source


def test_settings_llm_profile_default_normalization_and_validation() -> None:
    assert Settings(_env_file=None).LLM_PROFILE == "paid"
    assert Settings(_env_file=None, LLM_PROFILE=" FREE ").LLM_PROFILE == "free"
    assert Settings(_env_file=None, LLM_PROFILE="Paid").LLM_PROFILE == "paid"
    with pytest.raises(ValidationError):
        Settings(_env_file=None, LLM_PROFILE="tier1")


def test_free_profile_registry_lanes_and_specs() -> None:
    prof = llm_profiles.get_llm_profile("free", primary_model="gemini/gemini-3.5-flash-lite")
    assert prof.name == "free"
    assert prof.enforce_usd_budget is False
    assert prof.coalesce_summaries_per_tick is True
    assert prof.summary_rpd_reserve_floor == 100
    assert prof.pair_verifier_gemma_cap_per_tick == 4
    assert prof.alert_backfill_cap_per_source == 10

    assert prof.lanes["summarizer"][:4] == [
        "gemini/gemini-3.5-flash-lite",
        "gemini/gemini-3.1-flash-lite",
        "gemini/gemma-4-31b-it",
        "gemini/gemma-4-26b-a4b-it",
    ]
    assert set(prof.lanes["summarizer"][4:]) == {
        "gemini/gemini-3.8-flash",
        "gemini/gemini-3.6-flash",
        "gemini/gemini-3-flash-preview",
        "gemini/gemini-4-hydrogen",
        "gemini/gemini-2.5-flash-lite",
    }
    assert prof.lanes["alert_batch"][:4] == [
        "gemini/gemma-4-31b-it",
        "gemini/gemma-4-26b-a4b-it",
        "gemini/gemini-3.5-flash-lite",
        "gemini/gemini-3.1-flash-lite",
    ]
    assert prof.lanes["pair_verifier"] == [
        "gemini/gemini-3.5-flash-lite",
        "gemini/gemini-3.1-flash-lite",
        "gemini/gemma-4-31b-it",
        "gemini/gemma-4-26b-a4b-it",
    ]

    gemma = prof.models["gemini/gemma-4-31b-it"]
    assert (gemma.rpm, gemma.tpm, gemma.rpd) == (30, 16_000, 14_400)
    assert gemma.timeout_s >= 35.0
    assert gemma.omit_thinking_params is True
    assert gemma.omit_max_tokens is True
    assert (gemma.alert_max_batch_items, gemma.alert_max_batch_chars) == (5, 3800)

    flash = prof.models["gemini/gemini-3.5-flash-lite"]
    assert (flash.rpm, flash.tpm, flash.rpd) == (15, 250_000, 500)
    assert flash.omit_temperature is True
    assert (flash.alert_max_batch_items, flash.alert_max_batch_chars) == (18, 18000)


def test_free_profile_honors_custom_free_primary_model() -> None:
    prof = llm_profiles.get_llm_profile("free", primary_model="gemini/gemini-3.1-flash-lite")
    assert prof.lanes["summarizer"][0] == "gemini/gemini-3.1-flash-lite"
    assert prof.lanes["summarizer"][1] == "gemini/gemini-3.5-flash-lite"


def test_paid_profile_preserves_primary_model_and_usd_budget() -> None:
    prof = llm_profiles.get_llm_profile("paid", primary_model="gpt-4o-mini")
    assert prof.name == "paid"
    assert prof.enforce_usd_budget is True
    assert prof.coalesce_summaries_per_tick is False
    assert prof.lanes["summarizer"] == ["gpt-4o-mini"]

    fp1 = llm_profiles.compute_key_fingerprint("secret-key-a")
    fp2 = llm_profiles.compute_key_fingerprint("secret-key-b")
    assert len(fp1) == 12 and fp1 != fp2
    assert llm_profiles.compute_key_fingerprint("") == "none"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_llm_profiles.py -v`
Expected: FAIL with `ImportError` (`llm_profiles` does not exist yet).

- [ ] **Step 3: Implement `LLM_PROFILE` in `News/backend/app/config.py`, `News/backend/app/pipeline/llm_profiles.py`, and `.env*.example`**

- In `app/config.py`: add `LLM_PROFILE: Literal["free", "paid"] = "paid"` with a `@field_validator("LLM_PROFILE", mode="before")` that strips and lowercases string values.
- In `app/pipeline/llm_profiles.py`: define `TaskName`, `ModelSpec`, `LlmProfile`, the 9 verified Free-tier `ModelSpec` entries (exact RPM/TPM/RPD/timeouts/flags from Spec §3 and §5.2), `get_llm_profile`, `get_model_spec` (falling back to sensible defaults for unknown/paid models, omitting temperature on `gemini-3.`/`gemini-3-`/`gemini-4.`/`gemini-4-`), and `compute_key_fingerprint` (first 12 hex chars of `hashlib.sha256(key.strip().encode()).hexdigest()`, or `"none"` when empty).
- In `News/.env.example` and `News/.env.railway.example`: add `LLM_PROFILE=free` with a one-line comment explaining `free` vs `paid`.

- [ ] **Step 4: Run tests to verify pass**

Run: `uv run pytest tests/test_llm_profiles.py tests/test_config_dsn.py -v`
Expected: All PASS.

- [ ] **Step 5: Commit**

```bash
git add News/backend/app/config.py News/backend/app/pipeline/llm_profiles.py News/backend/tests/test_llm_profiles.py News/.env.example News/.env.railway.example
git commit -m "feat(llm): add LLM_PROFILE setting and free/paid profile registry"
```

---

### Task 2: Smart Quota Router, Error Classifier & RPM/TPM Pacer (`llm_utils.py`)

**Files:**
- Modify: `News/backend/app/pipeline/llm_utils.py`
- Test: `News/backend/tests/test_llm_profiles.py`, `News/backend/tests/test_llm_resilience.py`

**Interfaces:**
- Consumes: `TaskName`, `ModelSpec`, `LlmProfile`, `get_llm_profile`, `get_model_spec` from `app.pipeline.llm_profiles`
- Produces (all existing `llm_utils` exports preserved backward-compatibly, plus):
  - `LlmErrorKind = Literal["daily_quota", "rate_limit", "transient", "bad_request", "other"]`
  - `ClassifiedLlmError(kind: LlmErrorKind, retry_after_s: float | None, reason: str)`
  - `classify_llm_error(exc: Exception) -> ClassifiedLlmError`
  - `current_pacific_date(now_utc: datetime | None = None) -> date`
  - `next_pacific_midnight_utc(now_utc: datetime | None = None) -> datetime`
  - `estimate_messages_tokens(messages: Sequence[dict[str, Any]]) -> int`
  - `is_model_daily_exhausted(model: str, *, now_utc: datetime | None = None) -> bool`
  - `get_model_rpd_used(model: str) -> int`
  - `mark_model_daily_exhausted_local(model: str, *, until_utc: datetime) -> None`
  - `select_candidates_for_task(task: TaskName, *, profile: LlmProfile, estimated_tokens: int = 0, pair_verifier_gemma_used: int = 0) -> list[str]`
  - `acquire_model_slot(model: str, *, spec: ModelSpec, estimated_tokens: int = 0, max_wait_s: float = 5.0) -> bool` (async)
  - `record_model_error(model: str, exc: Exception, *, spec: ModelSpec | None = None) -> ClassifiedLlmError` (existing `record_model_failure` stays backward-compatible)
  - `record_model_success(model: str, *, prompt_tokens: int = 0, completion_tokens: int = 0) -> None`
  - `build_llm_request_kwargs(model: str, *, spec: ModelSpec, api_key: str, messages: Sequence[dict[str, Any]], default_timeout: float, temperature: float | None = None, max_tokens: int | None = None, extra: dict[str, Any] | None = None) -> dict[str, Any]`
  - `get_quota_snapshot(profile: LlmProfile) -> dict[str, dict[str, Any]]`
  - `reset_model_cooldowns() -> None` (also clears RPM/TPM windows, RPD counters, daily exhaustion map)

- [ ] **Step 1: Write failing tests in `News/backend/tests/test_llm_profiles.py`**

Add tests covering:
- `test_classify_llm_error_daily_vs_rpm_vs_503_vs_400`:
  - Google 429 JSON containing `"GenerateRequestsPerDayPerProjectPerModel-FreeTier"` and `"retryDelay": "66894s"` → `kind == "daily_quota"`, `retry_after_s == 66894.0`.
  - Prose `"Please retry in 18h34m54.959s."` without JSON `retryDelay` → `kind == "daily_quota"`, `retry_after_s` ≈ `66894.96`.
  - Short RPM 429 `"429 RESOURCE_EXHAUSTED ... Please retry in 12.4s."` (no `PerDay`) → `kind == "rate_limit"`, `retry_after_s == pytest.approx(12.4)`.
  - 429 with missing delay → `kind == "rate_limit"`, `retry_after_s is None`.
  - 503 `"This model is currently experiencing high demand"` / `Timeout` → `kind == "transient"`.
  - 400 `BadRequestError` → `kind == "bad_request"`.
- `test_record_model_error_parks_daily_quota_immediately_until_pt_midnight`:
  - Single `daily_quota` error immediately marks `is_model_in_cooldown(model) is True` and `is_model_daily_exhausted(model) is True` (no 3-failure threshold!).
  - Single `rate_limit` error sets short cooldown (`15 <= remaining <= 60`).
  - Single `503` on Gemma 4 sets immediate 45s cooldown; single `503` on Gemini Flash-Lite waits for 2 consecutive failures before cooling down.
- `test_select_candidates_interleaves_ready_models_and_enforces_reserve_floor`:
  - On `free` profile, filling `3.5-flash-lite`'s 60s RPM window to `14` calls puts `3.1-flash-lite` ahead of `3.5-flash-lite` for `summarizer`.
  - When `3.5-flash-lite` has `400` RPD used (`100` remaining ≤ `summary_rpd_reserve_floor=100`), `alert_batch` and `pair_verifier` skip `3.5-flash-lite`, while `summarizer` still includes it!
  - `pair_verifier` drops Gemma 4 models once `pair_verifier_gemma_used >= 4`.
- `test_acquire_model_slot_respects_tpm_and_spills_when_wait_exceeds_cap`:
  - Filling Gemma 4's 60s TPM window (`>= 14,400` tokens) causes `acquire_model_slot(..., max_wait_s=5.0)` to return `False` immediately without sleeping 60s.
- `test_build_llm_request_kwargs_gemma4_and_gemini3_safety`:
  - For `gemini/gemma-4-31b-it`: omits `max_tokens`, strips `reasoning_effort`/`thinking`, uses `timeout >= 35.0`, preserves `temperature`.
  - For `gemini/gemini-3.5-flash-lite` and `gemini/gemini-4-hydrogen`: omits `temperature`.
  - For `gemini/gemini-2.5-flash-lite`: keeps `temperature` and `max_tokens`.

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_llm_profiles.py -v`
Expected: FAIL with `AttributeError` on new `llm_utils` symbols.

- [ ] **Step 3: Implement router, classifier, pacer, and kwargs builder in `News/backend/app/pipeline/llm_utils.py`**

Implement all symbols in the `Produces` block above:
- Keep `should_omit_temperature` updated to also return `True` for `gemini-4.` / `gemini-4-`.
- Keep all existing functions (`build_candidate_models`, `is_model_in_cooldown`, `record_model_failure`, `get_cooldown_snapshot`, `record_model_success`, `reset_model_cooldowns`) working identically for existing callers.
- Ensure `is_model_in_cooldown(model)` also returns `True` when `is_model_daily_exhausted(model)` is `True`.
- Apply 10% safety margin for RPM (`max(1, int(rpm * 0.9))` or `rpm - 1` when `rpm <= 15`, so `15 -> 14`, `30 -> 27`, `5 -> 4`) and 10% safety margin for TPM (`int(tpm * 0.9)`, so `16_000 -> 14_400`).
- `select_candidates_for_task` partitions eligible candidates into `(ready_now, waiting_short)` so immediately-available models in the same priority tier interleave before waiting.
- Emit `LlmCallEvent(..., status="cooldown", ...)` on parking/cooldown transitions.

- [ ] **Step 4: Run tests to verify pass**

Run: `uv run pytest tests/test_llm_profiles.py tests/test_llm_resilience.py -v`
Expected: All PASS.

- [ ] **Step 5: Commit**

```bash
git add News/backend/app/pipeline/llm_utils.py News/backend/tests/test_llm_profiles.py
git commit -m "feat(llm): add error classifier, RPM/TPM pacer, and quota-aware router"
```

---

### Task 3: Persistent Pacific-Time Model Quota Ledger (Migration `0009` + DB Bridge)

**Files:**
- Create: `News/backend/alembic/versions/0009_llm_model_daily_usage.py`
- Modify: `News/backend/app/db/models.py:617-632`
- Modify: `News/backend/app/db/repositories.py:300-350`
- Modify: `News/backend/app/pipeline/llm_utils.py`
- Test: `News/backend/tests/test_llm_profiles.py`

**Interfaces:**
- Consumes: `compute_key_fingerprint` (`llm_profiles.py`), `current_pacific_date`, `mark_model_daily_exhausted_local` (`llm_utils.py`)
- Produces:
  - ORM model `LlmModelDailyUsage` (`__tablename__ = "llm_model_daily_usage"`, composite PK `(usage_date_pt, profile, key_fingerprint, model)`)
  - Alembic revision `"0009"` (`down_revision = "0008"`)
  - Repository functions:
    - `load_model_daily_usage(session, *, usage_date_pt: date, profile: str, key_fingerprint: str) -> dict[str, tuple[int, datetime | None]]`
    - `record_model_daily_usage(session, *, usage_date_pt: date, profile: str, key_fingerprint: str, model: str, prompt_tokens: int, completion_tokens: int) -> None`
    - `mark_model_daily_exhausted(session, *, usage_date_pt: date, profile: str, key_fingerprint: str, model: str, exhausted_until: datetime) -> None`
  - Safe DB bridge helpers in `llm_utils.py` (never raise if `session is None` or table unmigrated):
    - `hydrate_model_quota_state(session: Any | None, *, profile_name: str, api_key: str) -> None` (async)
    - `persist_model_usage_safe(session: Any | None, *, profile_name: str, api_key: str, model: str, prompt_tokens: int, completion_tokens: int) -> None` (async)
    - `persist_model_exhausted_safe(session: Any | None, *, profile_name: str, api_key: str, model: str, exhausted_until: datetime) -> None` (async)

- [ ] **Step 1: Write failing tests in `News/backend/tests/test_llm_profiles.py`**

Add tests covering:
- `test_llm_model_daily_usage_model_and_pk_scoping`: verifies `LlmModelDailyUsage.__tablename__ == "llm_model_daily_usage"` and primary key columns equal `("usage_date_pt", "profile", "key_fingerprint", "model")`.
- `test_hydrate_quota_state_isolates_free_vs_paid_and_key_swaps`: using a fake async `load_model_daily_usage` keyed by `(usage_date_pt, profile, key_fingerprint)`:
  - Hydrating `("free", "key-free")` loads `3.5-flash-lite` as `calls=500` and `exhausted_until=future_midnight` → `is_model_daily_exhausted("gemini/gemini-3.5-flash-lite") is True`.
  - Switching to `hydrate_model_quota_state(sess, profile_name="paid", api_key="key-paid")` clears the stale scope and leaves `3.5-flash-lite` unparked with `0` calls!
  - Switching `api_key` on `"free"` (`"key-free-2"`) also starts clean.
- `test_db_quota_bridge_gracefully_handles_missing_session_or_table_error`: passing `session=None` or a session that raises `RuntimeError("relation does not exist")` never raises from `hydrate_model_quota_state`, `persist_model_usage_safe`, or `persist_model_exhausted_safe`.

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_llm_profiles.py -k "daily_usage or hydrate or db_quota_bridge" -v`
Expected: FAIL with `ImportError` / `AttributeError`.

- [ ] **Step 3: Implement ORM model, Alembic `0009`, repositories, and safe DB bridge**

- In `app/db/models.py`: add `LlmModelDailyUsage` with `usage_date_pt`, `profile`, `key_fingerprint`, `model` (all `primary_key=True`), `calls`, `prompt_tokens`, `completion_tokens`, `exhausted_until` (`DateTime(timezone=True)`, nullable), `updated_at` (`DateTime(timezone=True)`, `server_default=func.now()`).
- In `alembic/versions/0009_llm_model_daily_usage.py`: create/drop `llm_model_daily_usage` table cleanly (`revision = "0009"`, `down_revision = "0008"`).
- In `app/db/repositories.py`: implement atomic PostgreSQL `INSERT ... ON CONFLICT (usage_date_pt, profile, key_fingerprint, model) DO UPDATE` helpers.
- In `app/pipeline/llm_utils.py`: track `_active_quota_scope: tuple[date, str, str] | None`; when `hydrate_model_quota_state` sees a scope change (different PT date, profile, or `key_fingerprint`), reset per-model RPD/exhaustion state before applying loaded DB rows; wrap all DB calls in `try/except` with `session.begin_nested()` (when supported) so a missing-table SQL error cannot poison the caller's outer transaction!

- [ ] **Step 4: Run tests to verify pass**

Run: `uv run pytest tests/test_llm_profiles.py -v`
Expected: All PASS.

- [ ] **Step 5: Commit**

```bash
git add News/backend/alembic/versions/0009_llm_model_daily_usage.py News/backend/app/db/models.py News/backend/app/db/repositories.py News/backend/app/pipeline/llm_utils.py News/backend/tests/test_llm_profiles.py
git commit -m "feat(llm): add persistent Pacific-Time per-model quota ledger (migration 0009)"
```

---

### Task 4: Wire Profile Router into Summarizer, Alert Translation, and Pair Verifier

**Files:**
- Modify: `News/backend/app/pipeline/summarizer.py:530-835, 955-1065`
- Modify: `News/backend/app/pipeline/alerts/normalizer.py:405-735`
- Modify: `News/backend/app/pipeline/alerts/poller.py:370-495`
- Modify: `News/backend/app/pipeline/pair_verifier.py:835-970`
- Test: `News/backend/tests/test_llm_profiles.py`, `News/backend/tests/test_llm_resilience.py`

**Interfaces:**
- Consumes: `get_llm_profile`, `get_model_spec` (`llm_profiles.py`); `select_candidates_for_task`, `acquire_model_slot`, `build_llm_request_kwargs`, `record_model_error`, `record_model_success`, `persist_model_usage_safe`, `persist_model_exhausted_safe`, `estimate_messages_tokens` (`llm_utils.py`)
- Produces:
  - `synthesize_cluster_summary(..., allow_llm: bool = True)`
  - `apply_cluster_summary_and_emit(..., allow_llm: bool = True, require_llm: bool = False) -> bool`
  - `reset_pair_verifier_tick_counters() -> None` in `app/pipeline/pair_verifier.py`
  - `maybe_translate_alert_batch` dynamically adapts batch slicing per selected model (`5 items / 3800 chars` for Gemma 4; `18 items / 18000 chars` for Gemini on `free`; re-slices if spilling from Gemini down to Gemma 4)

- [ ] **Step 1: Write failing tests in `News/backend/tests/test_llm_profiles.py`**

Add tests covering:
- `test_summarizer_free_profile_parks_daily_429_and_spills_to_gemma4_with_safe_params`:
  - Set `LLM_PROFILE="free"`, `DAILY_LLM_BUDGET_USD=0.01`, fake spend `5.0` (verifies `free` does NOT USD-hard-stop!).
  - Mock `3.5-flash-lite` to raise daily `429` (`GenerateRequestsPerDay`), `3.1-flash-lite` to raise `503`, `gemma-4-31b-it` to succeed.
  - Assert `3.5-flash-lite` is called **only once** (no duplicate inner retry!) and immediately `is_model_daily_exhausted("gemini/gemini-3.5-flash-lite") is True`.
  - Assert `gemma-4-31b-it` receives `timeout >= 35`, no `reasoning_effort`, no `thinking`, no `max_tokens`.
- `test_apply_cluster_summary_require_llm_skips_mutation_on_fallback`:
  - With `allow_llm=True, require_llm=True` and `LLM_API_KEY=""`, `apply_cluster_summary_and_emit` returns `False` and calls neither `session.add` nor outbox insertion.
- `test_alert_batch_free_profile_uses_gemma_compact_batches_and_reslices_on_spill`:
  - On `free`, `maybe_translate_alert_batch` tries `gemma-4-31b-it` first with ≤5 items / ≤3,800 chars per call.
  - When Gemma 4 models are cooled down (503) and spill to `gemini-3.5-flash-lite`, it packs up to 18 items / 18,000 chars in 1 call.
  - If an 18-item Gemini batch fails (e.g. 503) and falls back to an available Gemma 4 model, it re-slices into ≤5-item / ≤3,800-char sub-batches rather than sending 18 items to Gemma 4.
- `test_pair_verifier_free_profile_respects_reserve_floor_and_gemma_tick_cap`:
  - On `free`, when both Flash-Lite models are at `<= 100` RPD remaining, `pair_verifier` skips Flash-Lite and uses Gemma 4 (without `max_tokens=40` and with `timeout >= 35`), and after `4` Gemma calls in a tick falls back to deterministic rules without further LLM calls.
- `test_poller_uses_profile_alert_backfill_cap`:
  - On `free`, default `max_backfill_translations` is `10` (vs `20` on `paid`).

- [ ] **Step 2: Run tests to verify failure**

Run: `uv run pytest tests/test_llm_profiles.py -v`
Expected: FAIL on new caller behaviors.

- [ ] **Step 3: Wire profile router into `summarizer.py`, `alerts/normalizer.py`, `alerts/poller.py`, and `pair_verifier.py`**

- In `summarizer.py`:
  - Add `allow_llm: bool = True` to `synthesize_cluster_summary` (when `False`, immediately returns `synthesize_extractive_fallback`).
  - Add `allow_llm: bool = True, require_llm: bool = False` to `apply_cluster_summary_and_emit`: when `require_llm=True` and `not synth.used_llm`, return `False` immediately before modifying `cluster`, adding `ClusterRevision`, or emitting outbox rows.
  - Update `_call_llm_summarizer`: use `get_llm_profile(settings.LLM_PROFILE, settings.CLOUD_LLM_MODEL)`, gate USD budget check on `profile.enforce_usd_budget`, select via `select_candidates_for_task("summarizer", ...)`, call `acquire_model_slot`, build kwargs with `build_llm_request_kwargs`, remove duplicate inner retry when `classify_llm_error(exc).kind in ("daily_quota", "transient", "rate_limit", "bad_request")`, call `record_model_error` + `persist_model_exhausted_safe` / `record_model_success` + `persist_model_usage_safe`.
- In `alerts/normalizer.py`:
  - Update `maybe_translate_alert_payload` (`alert_single`) and `maybe_translate_alert_batch` (`alert_batch`) to use profile routing, dynamic slicing by active candidate's `(alert_max_batch_items, alert_max_batch_chars)` (when caller didn't pass explicit non-default overrides or when on `free`), and sub-slicing if spilling from a high-TPM Gemini batch down to a compact-TPM Gemma 4 model.
- In `alerts/poller.py`:
  - Change default `max_backfill_translations: int | None = None`; resolve to `get_llm_profile(settings.LLM_PROFILE, settings.CLOUD_LLM_MODEL).alert_backfill_cap_per_source` when `None`.
- In `pair_verifier.py`:
  - Add module-level `_pair_verifier_gemma_calls_this_tick: int = 0` and `reset_pair_verifier_tick_counters() -> None`.
  - Update `HybridPairVerifier.verify` to use `select_candidates_for_task("pair_verifier", ...)`, `acquire_model_slot`, `build_llm_request_kwargs` (with `max_tokens=40` which `build_llm_request_kwargs` automatically omits for Gemma 4!), increment `_pair_verifier_gemma_calls_this_tick` on Gemma 4 attempts, and call `record_model_error` / `record_model_success` + DB persistence helpers.

- [ ] **Step 4: Run tests to verify pass**

Run: `uv run pytest tests/test_llm_profiles.py tests/test_llm_resilience.py tests/test_alert_adapters.py -v`
Expected: All PASS.

- [ ] **Step 5: Commit**

```bash
git add News/backend/app/pipeline/summarizer.py News/backend/app/pipeline/alerts/normalizer.py News/backend/app/pipeline/alerts/poller.py News/backend/app/pipeline/pair_verifier.py News/backend/tests/test_llm_profiles.py
git commit -m "feat(llm): wire profile router, Gemma 4 safety, and adaptive batching into callers"
```

---

### Task 5: Coalesced Per-Tick Summarization & `--llm-profile` CLI Flag (`worker.py`)

**Files:**
- Modify: `News/backend/app/worker.py:670-1445, 1615-2020, 2135-2295`
- Test: `News/backend/tests/test_llm_profiles.py`, `News/backend/tests/test_worker_integration.py`

**Interfaces:**
- Consumes: `get_llm_profile` (`llm_profiles.py`), `hydrate_model_quota_state` (`llm_utils.py`), `reset_pair_verifier_tick_counters` (`pair_verifier.py`), `apply_cluster_summary_and_emit(..., allow_llm, require_llm)` (`summarizer.py`)
- Produces:
  - CLI arg `--llm-profile {free,paid}` in `_parse_args` (overrides `settings.LLM_PROFILE` in `main()`)
  - `_process_single_article(..., allow_llm_summary: bool = True)`
  - `consolidate_recent_clusters(..., allow_llm_summary: bool = True, merged_into: dict[UUID, UUID] | None = None) -> int`
  - `_resolve_surviving_cluster_id(cluster_id: UUID, merged_into: dict[UUID, UUID]) -> UUID` helper
  - Coalesced end-of-tick `StageEvent("summarize", ...)` inside `process_pending_articles` when `profile.coalesce_summaries_per_tick` is `True`

- [ ] **Step 1: Write failing tests in `News/backend/tests/test_llm_profiles.py`**

Add tests covering:
- `test_worker_cli_llm_profile_flag`: `_parse_args(["--once", "--llm-profile", "free"]).llm_profile == "free"`, `_parse_args(["--once"]).llm_profile is None`, invalid value exits with argparse error.
- `test_resolve_surviving_cluster_id_handles_chained_merges_and_cycles`: `A -> B -> C` resolves `A` and `B` to `C`; cyclic mapping terminates safely.
- `test_coalesced_summarization_calls_llm_once_for_multi_article_cluster_and_skips_absorbed`:
  - Unit/mocked test exercising the end-of-tick coalesced summarize helper with 3 dirty cluster entries (`A`, `B`, `C`) where `merged_into = {A: B, B: C}` and `C` has 3 distinct original outlets → calls `apply_cluster_summary_and_emit` **exactly once** on `C` with `allow_llm=True, force_revision=True, require_llm=True` and combined deduplicated `trigger_article_ids`, skipping `A` and `B` and skipping single-outlet standalone clusters!

- [ ] **Step 2: Run tests to verify failure**

Run: `uv run pytest tests/test_llm_profiles.py -k "worker_cli or surviving_cluster or coalesced" -v`
Expected: FAIL with `ImportError` / `AttributeError`.

- [ ] **Step 3: Implement coalesced summarization, hydration, and `--llm-profile` in `News/backend/app/worker.py`**

- Add `--llm-profile` (`choices=("free", "paid")`, `default=None`) to `_parse_args`; in `main()`, if `args.llm_profile` is set, assign `settings.LLM_PROFILE = args.llm_profile`.
- At start of `process_pending_articles` and `poll_due_alert_sources`, call `reset_pair_verifier_tick_counters()` and `await hydrate_model_quota_state(session, profile_name=settings.LLM_PROFILE, api_key=settings.LLM_API_KEY)`.
- Thread `allow_llm_summary: bool = True` into `_process_single_article` (passed as `allow_llm=allow_llm_summary` to its `apply_cluster_summary_and_emit` calls) and `consolidate_recent_clusters` (also populate `merged_into[absorbed_id] = older.id` when `merged_into is not None`).
- Extract a clean helper `_run_coalesced_llm_summaries(session, dirty_clusters, merged_into, gazetteer)` called right after `consolidate_recent_clusters` inside `process_pending_articles` when `profile.coalesce_summaries_per_tick` is `True`:
  - Resolves every dirty cluster ID through `_resolve_surviving_cluster_id`, merges their `trigger_article_ids` and preserves earliest pre-LLM snapshot (`previous_event_time`, `previous_location_precision`, `previous_district_id`, `max_cls_conf`).
  - Emits `StageEvent("summarize", "started" / "progress" / "done")`.
  - For each surviving cluster whose original articles meet `_call_llm_summarizer`'s eligibility gate (`distinct_outlets >= 2` or `(is_update and len(originals) >= 2)`), calls `apply_cluster_summary_and_emit(..., allow_llm=True, force_revision=True, require_llm=True, on_synthesis=...)` inside a nested savepoint and commits.

- [ ] **Step 4: Run tests to verify pass**

Run: `uv run pytest tests/test_llm_profiles.py tests/test_llm_resilience.py -v`
Expected: All PASS.

- [ ] **Step 5: Commit**

```bash
git add News/backend/app/worker.py News/backend/tests/test_llm_profiles.py
git commit -m "feat(worker): add --llm-profile flag, quota hydration, and coalesced per-tick summarization"
```

---

### Task 6: Worker Telemetry, TUI & Final Summary Profile/Quota Visibility

**Files:**
- Modify: `News/backend/app/worker_telemetry.py:130-155, 232-285`
- Modify: `News/backend/app/worker_tui.py:124-145, 250-350, 1420-1470`
- Modify: `News/backend/app/worker.py:2250-2302`
- Test: `News/backend/tests/test_worker_tui.py`

**Interfaces:**
- Consumes: `get_llm_profile` (`llm_profiles.py`), `get_quota_snapshot` (`llm_utils.py`)
- Produces:
  - `SessionSummary.llm_profile: str = "paid"` and `SessionSummary.llm_quota_summary: str = ""`
  - `SummaryCollector(..., llm_profile: str = "paid")`
  - `WorkerTuiApp(..., llm_profile: str = "paid")`
  - `render_final_summary` renders `profile=<name>` on the `LLM` line and optional `Quota` row when `llm_quota_summary` is non-empty
  - `_PIPELINE_STAGES` / `_STAGE_LABELS` includes `("summarize", "Summ", "Summ")` / `"summarize": "LLM Summarization"`

- [ ] **Step 1: Write failing tests in `News/backend/tests/test_worker_tui.py`**

Add tests covering:
- `test_render_final_summary_shows_llm_profile_and_free_quota_line`:
  - Render `SessionSummary(mode="once", started_at=..., llm_profile="free", llm_quota_summary="3.5-flash-lite 12/500 · gemma-4-31b-it 4/14400")` to a `Console(record=True)` and assert output contains `"profile=free"` and `"3.5-flash-lite 12/500"`.
- `test_worker_tui_pipeline_stages_includes_summarize`:
  - Assert `"summarize"` is present in `_STAGE_LABELS` and `_PIPELINE_STAGES`.

- [ ] **Step 2: Run test to verify failure**

Run: `uv run pytest tests/test_worker_tui.py -k "llm_profile or includes_summarize" -v`
Expected: FAIL with `TypeError` / `AssertionError`.

- [ ] **Step 3: Implement telemetry & TUI profile/quota display**

- In `app/worker_telemetry.py`: add `llm_profile: str = "paid"` and `llm_quota_summary: str = ""` to `SessionSummary`; accept optional `llm_profile: str = "paid"` in `SummaryCollector.__init__` and populate `llm_quota_summary` in `build_summary()` (formatted via a compact helper from `get_quota_snapshot` when `llm_profile == "free"`).
- In `app/worker_tui.py`: add `("summarize", "Summ", "Summ")` to `_PIPELINE_STAGES` (between `consolidate` and `prune`) and `"summarize": "LLM Summarization"` to `_STAGE_LABELS`; accept `llm_profile: str = "paid"` in `WorkerTuiApp.__init__`, display `profile=<name>` in the top meta bar and `LLM` row of `render_final_summary`, and render a `Quota` row in `render_final_summary` when `summary.llm_quota_summary` is non-empty.
- In `app/worker.py`: pass `llm_profile=settings.LLM_PROFILE` to both `WorkerTuiApp(...)` and `SummaryCollector(...)`.

- [ ] **Step 4: Run full unit test suite to verify zero regressions**

Run: `uv run pytest tests/test_llm_profiles.py tests/test_llm_resilience.py tests/test_worker_tui.py tests/test_config_dsn.py tests/test_alert_adapters.py -v`
Expected: All PASS.

- [ ] **Step 5: Commit**

```bash
git add News/backend/app/worker_telemetry.py News/backend/app/worker_tui.py News/backend/app/worker.py News/backend/tests/test_worker_tui.py
git commit -m "feat(tui): show active LLM profile, summarize stage, and free-tier quota summary"
```
