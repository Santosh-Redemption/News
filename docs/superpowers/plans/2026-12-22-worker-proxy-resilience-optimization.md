# Worker Proxy Resilience & Summarization Optimization Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Eliminate false worker timeouts, JSON output truncations, attempt-budget burn on provider outages, and multi-pass cluster starvation during FreeLLMAPI / upstream Google 503 storms.

**Architecture:** Tune proxy profile defaults and dynamic token floors (`llm_profiles.py`, `config.py`), add rolling-window transient cooldowns and pure-truncation 502 bisection (`llm_utils.py`), classify provider outages as attempt-preserving deferrals (`summarizer.py`, `worker.py`), stagger concurrent summary launches with a bounded sequential in-pass recovery wave (`worker.py`), and align environment templates plus local `.env.azure` runtime config.

**Tech Stack:** Python 3.12, asyncio, Pydantic Settings, LiteLLM, Instructor v2, SQLAlchemy async, pytest (`uv run pytest`).

**Spec:** Root-cause investigation of `backend/logs/worker.log` (Dec 16–22, 2026) and `docker logs aparajeyo-freellmapi` (Dec 21–22, 2026) in conversation session.

## Global Constraints

- Run all tests from `/home/bad/Documents/Labs/Hackathon/News/backend` via `uv run pytest`.
- Never commit secrets or gitignored `.env` / `.env.azure` files; only commit tracked code, tests, `.env.example`, and `.env.azure.example`.
- Preserve `LLM_PROFILE=free` and `LLM_PROFILE=paid` behavior untouched unless explicitly stated.
- Keep existing warning log substring `"LLM summarization failed across candidate models; falling back offline:"` in `summarizer.py` and `"deferred"` + `"cooldown"` substrings in `worker.py` so telemetry and tests remain compatible.
- Never bisect multi-cluster batches on mixed provider outages (`upstream_error`, `rate_limited`, `timeout`, `503`, `429`).

## Review Focus

- **Mixed vs pure-truncation FreeLLMAPI 502:** A `502` listing both `upstream_error` and `format_ignored` must NOT bisect (no request amplification during 503 storms), while a pure `format_ignored` / `context_too_large` `502` with zero outage tokens MUST bisect — pinned in Task 2.
- **Provider outage vs genuine content/schema failure:** `Timeout`, `BadGatewayError`, and `RateLimitError` must defer via `budget_skip` (preserving `summary_attempts`), whereas `ValidationError`, `BadRequestError`, and unexpected `RuntimeError` must still burn `retry_or_fail` and terminate at `_SUMMARY_MAX_ATTEMPTS = 3` — pinned in Task 3.
- **Stale in-flight wave errors inside rolling transient window:** Concurrent failures whose `request_started_at < cooldown_set_at` while already in cooldown must NOT add timestamps to `_model_transient_window` or re-trigger the 30s rolling cooldown — pinned in Task 2.
- **Shutdown cancellation during wave-2 in-pass retry:** An `asyncio.CancelledError` between wave 1 and wave 2 (or mid-wave 2) must release all held retry clusters via `requeue_cancelled` without leaking `in_progress` claims or burning attempts — pinned in Task 4.
- **Daily-exhausted skip and overflow cap on in-pass retry:** Wave 2 must skip immediately when all summarizer candidates are daily-exhausted, and when >20 clusters defer in wave 1, clusters beyond the 20-cluster cap must be released immediately via `budget_skip` instead of stalling the pass — pinned in Task 4.

---

### Task 1: Proxy Profile Timeouts, Batch Defaults, and Output-Token Floor

**Files:**
- Modify: `backend/app/pipeline/llm_profiles.py:210-226,320-338`
- Modify: `backend/app/config.py:153-166`
- Test: `backend/tests/test_llm_proxy_profile.py:80-120`
- Test: `backend/tests/test_llm_batch_efficiency.py:70-125`
- Test: `backend/tests/test_llm_profiles.py:1158-1175`

**Interfaces:**
- Consumes: `ModelSpec`, `LlmProfile`, `Settings`
- Produces:
  - `_build_proxy_model_spec(model: str, *, timeout_s: float = 95.0) -> ModelSpec` with `summary_max_batch_items=3`, `summary_max_batch_chars=12_000`, `summary_max_output_tokens=16_384`
  - `get_llm_profile("proxy", ...)` with `summary_concurrency=2`, `task_timeout = 15.0 if task == "pair_verifier" else 95.0`
  - `Settings.effective_summary_max_tokens(self, spec: Any, *, batch_size: int = 1) -> int | None` computing `min(int(cap), max(4096, n * 2400, int(self.LLM_SUMMARY_MAX_TOKENS)))` when `LLM_PROFILE == "proxy"` (treating positive `LLM_SUMMARY_MAX_TOKENS` as a floor bounded by `cap`, never shrinking below `max(4096, n * 2400)`)

- [ ] **Step 1: Update and add failing tests for proxy profile defaults and token floor**

Update existing assertions in `backend/tests/test_llm_proxy_profile.py::test_proxy_profile_lanes_specs_and_task_overrides`, `backend/tests/test_llm_batch_efficiency.py::test_settings_effective_summary_knobs_overrides_and_defaults`, and `backend/tests/test_llm_profiles.py::test_proxy_dynamic_max_tokens_ignores_env_override` (rename or expand assertions):

```python
# In test_llm_proxy_profile.py::test_proxy_profile_lanes_specs_and_task_overrides
assert prof.summary_concurrency == 2
assert prof.summary_cooldown_wait_cap_s == 65.0
assert spec.timeout_s == 95.0
assert spec.summary_max_batch_items == 3
assert spec.summary_max_batch_chars == 12_000
assert prof.models["openai/auto:fast"].timeout_s == 15.0
assert fallback_spec.timeout_s == 95.0
assert fallback_spec.summary_max_batch_items == 3

# In test_llm_batch_efficiency.py::test_settings_effective_summary_knobs_overrides_and_defaults
assert default_settings.effective_summary_concurrency(proxy_prof) == 2
assert default_settings.effective_summary_batch_limits(proxy_spec) == (3, 12_000)
assert default_settings.effective_summary_max_tokens(proxy_spec, batch_size=1) == 4096
assert default_settings.effective_summary_max_tokens(proxy_spec, batch_size=3) == 7200
assert default_settings.effective_summary_max_tokens(proxy_spec, batch_size=6) == 14400
# High env floor is honored up to spec cap; low env value cannot shrink dynamic floor
assert proxy_overridden.effective_summary_max_tokens(proxy_spec, batch_size=1) == 8192
assert proxy_overridden.effective_summary_max_tokens(proxy_spec, batch_size=3) == 8192
assert proxy_overridden.effective_summary_max_tokens(proxy_spec, batch_size=6) == 14400

# In test_llm_profiles.py::test_proxy_dynamic_max_tokens_ignores_env_override
# With LLM_SUMMARY_MAX_TOKENS=512 (below floor):
assert proxy_settings.effective_summary_max_tokens(proxy_spec, batch_size=1) == 4096
assert proxy_settings.effective_summary_max_tokens(proxy_spec, batch_size=3) == 7200
assert proxy_settings.effective_summary_max_tokens(proxy_spec, batch_size=4) == 9600
assert proxy_settings.effective_summary_max_tokens(proxy_spec, batch_size=7) == 16384
assert proxy_settings.effective_summary_max_tokens(proxy_spec, batch_size=20) == 16384
# With LLM_SUMMARY_MAX_TOKENS=20000 (above spec cap): capped at 16384
proxy_high = Settings(_env_file=None, LLM_PROFILE="proxy", LLM_SUMMARY_MAX_TOKENS=20000)
assert proxy_high.effective_summary_max_tokens(proxy_spec, batch_size=1) == 16384
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_llm_proxy_profile.py tests/test_llm_batch_efficiency.py tests/test_llm_profiles.py -k "proxy_profile_lanes or effective_summary_knobs or proxy_dynamic_max_tokens" -v`
Expected: FAIL on old defaults (`60.0`, `4`, `6`, `24000`, `2048`, `8400`).

- [ ] **Step 3: Implement proxy defaults in `llm_profiles.py` and token floor in `config.py`**

1. In `backend/app/pipeline/llm_profiles.py`:
   - Change `_build_proxy_model_spec(model: str, *, timeout_s: float = 95.0) -> ModelSpec` to set `summary_max_batch_items=3`, `summary_max_batch_chars=12_000`.
   - In `get_llm_profile("proxy", ...)`, set `task_timeout = 15.0 if task == "pair_verifier" else 95.0` and `summary_concurrency=2`.
2. In `backend/app/config.py`:
   - In `Settings.effective_summary_max_tokens(self, spec: Any, *, batch_size: int = 1) -> int | None`, for `cap is not None`:
     - When `self.LLM_PROFILE == "proxy"`: compute `dynamic_cap = min(int(cap), max(4096, n * 2400))`; if `self.LLM_SUMMARY_MAX_TOKENS > 0`, return `min(int(cap), max(dynamic_cap, int(self.LLM_SUMMARY_MAX_TOKENS)))`, else return `dynamic_cap`.
     - Leave `free`/`paid` branches unchanged.

- [ ] **Step 4: Run targeted tests to verify they pass**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_llm_proxy_profile.py tests/test_llm_batch_efficiency.py tests/test_llm_profiles.py -v`
Expected: PASS (0 failures).

- [ ] **Step 5: Commit**

```bash
git add backend/app/pipeline/llm_profiles.py backend/app/config.py backend/tests/test_llm_proxy_profile.py backend/tests/test_llm_batch_efficiency.py backend/tests/test_llm_profiles.py
git commit -m "fix(llm): raise proxy timeout and token floor and shrink default summary batches"
```

---

### Task 2: Rolling-Window Transient Cooldown & Pure-Truncation 502 Bisection

**Files:**
- Modify: `backend/app/pipeline/llm_utils.py:45-106,310-346,1120-1160,1200-1285`
- Test: `backend/tests/test_llm_resilience.py`

**Interfaces:**
- Consumes: `classify_llm_error`, `_extend_cooldown`, `is_model_in_cooldown`, `record_model_error`, `record_model_success`, `reset_model_cooldowns`, `hydrate_model_quota_state`
- Produces:
  - `_TRANSIENT_WINDOW_SECONDS = 120.0`, `_TRANSIENT_WINDOW_THRESHOLD = 3`, `_TRANSIENT_WINDOW_COOLDOWN_S = 30.0`
  - `_is_pure_size_or_format_gateway_error(exc: Exception) -> bool`
  - Updated `should_bisect_batch_error(classified: ClassifiedLlmError | None, exc: Exception | None) -> bool` returning `True` for `classified.kind == "transient"` only when `_is_pure_size_or_format_gateway_error(exc)` is `True`
  - Rolling transient window in `record_model_error` triggering a 30s cooldown on ≥3 non-stale transient failures within 120s even when interleaved with successes

- [ ] **Step 1: Write failing tests for rolling transient cooldown, stale-wave exclusion, and pure-truncation 502 bisection**

Add to `backend/tests/test_llm_resilience.py`:

```python
def test_rolling_transient_window_triggers_cooldown_despite_interleaved_successes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    llm_utils.reset_model_cooldowns()
    model = "openai/auto:bangla-high-tpm"
    t = [100.0]
    monkeypatch.setattr(llm_utils.time, "monotonic", lambda: t[0])
    err = litellm.BadGatewayError(message="502 upstream", llm_provider="openai", model=model)

    # fail -> ok -> fail -> ok -> fail within 120s must cool down 30s
    llm_utils.record_model_error(model, err, allow_daily_parking=False, request_started_at=99.0)
    assert llm_utils.is_model_in_cooldown(model) is False
    t[0] = 110.0
    llm_utils.record_model_success(model, request_started_at=105.0)
    t[0] = 120.0
    llm_utils.record_model_error(model, err, allow_daily_parking=False, request_started_at=115.0)
    assert llm_utils.is_model_in_cooldown(model) is False
    t[0] = 130.0
    llm_utils.record_model_success(model, request_started_at=125.0)
    t[0] = 140.0
    llm_utils.record_model_error(model, err, allow_daily_parking=False, request_started_at=135.0)
    assert llm_utils.is_model_in_cooldown(model) is True
    snap = llm_utils.get_cooldown_snapshot()
    assert 29.0 <= snap[model] <= 30.5


def test_rolling_transient_window_ignores_stale_wave_and_expires_old_entries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    llm_utils.reset_model_cooldowns()
    model = "openai/auto:bangla-high-tpm"
    t = [100.0]
    monkeypatch.setattr(llm_utils.time, "monotonic", lambda: t[0])
    err = litellm.BadGatewayError(message="502 upstream", llm_provider="openai", model=model)

    # Two consecutive failures trigger 45s cooldown at t=100; stale failures at t=101 must not append
    llm_utils.record_model_error(model, err, allow_daily_parking=False, request_started_at=90.0)
    llm_utils.record_model_error(model, err, allow_daily_parking=False, request_started_at=91.0)
    assert llm_utils.is_model_in_cooldown(model) is True
    t[0] = 101.0
    for _ in range(3):
        llm_utils.record_model_error(model, err, allow_daily_parking=False, request_started_at=90.0)
    # Advance past 120s window: old failures expire; 1 new failure must NOT trigger cooldown
    t[0] = 250.0
    assert llm_utils.is_model_in_cooldown(model) is False
    llm_utils.record_model_error(model, err, allow_daily_parking=False, request_started_at=245.0)
    assert llm_utils.is_model_in_cooldown(model) is False


def test_should_bisect_pure_truncation_or_context_502_but_not_mixed_outage_502() -> None:
    from app.pipeline.llm_utils import should_bisect_batch_error

    pure_fmt = litellm.BadGatewayError(
        message=(
            "All 2 routed attempt(s) failed with upstream provider errors "
            "(format_ignored x2). Last error: truncated JSON (finish_reason=length)"
        ),
        llm_provider="openai",
        model="openai/auto:bangla-high-tpm",
    )
    pure_ctx = litellm.BadGatewayError(
        message=(
            "All 4 routed attempt(s) failed with upstream provider errors "
            "(context_too_large x4)"
        ),
        llm_provider="openai",
        model="openai/auto:bangla-high-tpm",
    )
    mixed = litellm.BadGatewayError(
        message=(
            "All 2 routed attempt(s) failed with upstream provider errors "
            "(upstream_error x1, format_ignored x1)"
        ),
        llm_provider="openai",
        model="openai/auto:bangla-high-tpm",
    )
    assert should_bisect_batch_error(llm_utils.classify_llm_error(pure_fmt), pure_fmt) is True
    assert should_bisect_batch_error(llm_utils.classify_llm_error(pure_ctx), pure_ctx) is True
    assert should_bisect_batch_error(llm_utils.classify_llm_error(mixed), mixed) is False
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_llm_resilience.py -k "rolling_transient_window or pure_truncation_or_context_502" -v`
Expected: FAIL (rolling window not implemented, pure truncation 502 returns False).

- [ ] **Step 3: Implement rolling transient window and `_is_pure_size_or_format_gateway_error` in `backend/app/pipeline/llm_utils.py`**

1. Add module constants `_TRANSIENT_WINDOW_SECONDS = 120.0`, `_TRANSIENT_WINDOW_THRESHOLD = 3`, `_TRANSIENT_WINDOW_COOLDOWN_S = 30.0`, and state dict `_model_transient_window: dict[str, deque[float]] = {}`.
2. Clear `_model_transient_window` in `reset_model_cooldowns()` and in `hydrate_model_quota_state()` when profile/key changes.
3. In `record_model_error(...)` under `classified.kind == "transient"` (after the `if is_stale_wave: return classified` guard):
   - Append `now_mono` to `tw = _model_transient_window.setdefault(model, deque())` and prune entries `<= now_mono - _TRANSIENT_WINDOW_SECONDS`.
   - Keep consecutive-failure cooldown (`failures >= threshold`, `45 * 2**step` capped at 120s).
   - Add `elif len(tw) >= _TRANSIENT_WINDOW_THRESHOLD`: call `_extend_cooldown(model, _TRANSIENT_WINDOW_COOLDOWN_S, now_mono=now_mono)`, log warning `"LLM model %s hit %d transient failures in %.0fs window; cooling down %.0fs"`, and emit `LlmCallEvent(caller="llm_utils", model=model, status="cooldown", detail=...)`.
   - Do NOT clear `_model_transient_window` inside `record_model_success()`.
4. Add `_is_pure_size_or_format_gateway_error(exc: Exception) -> bool`:
   - Lowercase `_extract_error_text(exc)`.
   - Positive tokens: `("format_ignored", "finish_reason=length", "truncated json", "context_too_large", "context window", "context_length")`.
   - Negative (outage/quota) tokens: `("upstream_error", "rate_limited", "daily_quota_exhausted", "timeout", "timed out", "overloaded", "high demand", "503", "429")`.
   - Return `any(pos in low for pos in pos_tokens) and not any(neg in low for neg in neg_tokens)`.
5. In `should_bisect_batch_error(classified, exc)`:
   - Before rejecting `"transient"`, check `if classified.kind == "transient" and exc is not None and _is_pure_size_or_format_gateway_error(exc): return True`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_llm_resilience.py -v`
Expected: PASS (all existing + new tests green, including `test_classify_freellmapi_payloads_and_should_bisect_batch_error`).

- [ ] **Step 5: Commit**

```bash
git add backend/app/pipeline/llm_utils.py backend/tests/test_llm_resilience.py
git commit -m "fix(llm): add rolling transient cooldown window and pure-truncation 502 bisection"
```

---

### Task 3: Preserve Summary Attempt Budget on Provider Transient & Rate-Limit Failures

**Files:**
- Modify: `backend/app/pipeline/summarizer.py:1395-1440`
- Modify: `backend/app/worker.py:3325-3345,3580-3600`
- Test: `backend/tests/test_llm_resilience.py:1480-1565`
- Test: `backend/tests/test_worker_coalescing.py`

**Interfaces:**
- Consumes: `ClassifiedLlmError.kind`, `_record_batch_deferred_ids`, `begin_batch_deferred_tracking`, `_release_summary_outcomes_safe`
- Produces:
  - `synthesize_cluster_batch_llm` records prepared cluster IDs via `_record_batch_deferred_ids(...)` when all candidates fail with `last_classified.kind in ("transient", "rate_limit", "daily_quota", "not_found")` (and does NOT record on `"schema"`, `"bad_request"`, `"other"`, or `None`).

- [ ] **Step 1: Update Case C and add Case D in `test_llm_resilience.py`, plus worker coalescing test in `test_worker_coalescing.py`**

1. In `backend/tests/test_llm_resilience.py::test_summarizer_batch_tracks_deferred_ids_only_on_cooldown_skip` (update docstring & assertions):
   - Case C (`TimeoutError`, plus `BadGatewayError`, `RateLimitError`): `assert deferred_c == {item_c.cluster_id}`.
   - Case D (`PydanticValidationError` / `BadRequestError` / `RuntimeError("unexpected")`): `assert deferred_d == set()`.
2. In `backend/tests/test_worker_coalescing.py`, add `test_coalesced_provider_transient_error_defers_while_schema_error_burns_attempts`:
   - Two clusters in separate batches: Cluster A fails with `litellm.Timeout`, Cluster B fails with `litellm.BadRequestError` (both running through real `synthesize_cluster_batch_llm` with mocked client).
   - Assert Cluster A is released with `"budget_skip"` (`summary_status == "pending_llm"`, `summary_attempts == 2` unchanged).
   - Assert Cluster B is released with `"retry_or_fail"` (`summary_status == "failed"`, `summary_attempts == 3`).

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_llm_resilience.py -k "tracks_deferred_ids" tests/test_worker_coalescing.py -k "provider_transient_error_defers" -v`
Expected: FAIL (`TimeoutError` not recorded in `deferred_c`; Cluster A hits `retry_or_fail`).

- [ ] **Step 3: Record provider-outage deferrals in `summarizer.py` and refine deferral log copy in `worker.py`**

1. In `backend/app/pipeline/summarizer.py`, inside `synthesize_cluster_batch_llm`, right before returning `{}, [], exhausted_models` after `logger.warning("LLM summarization failed across candidate models; falling back offline: %s", ...)`:
   - If `last_classified is not None and last_classified.kind in ("transient", "rate_limit", "daily_quota", "not_found")`:
     call `_record_batch_deferred_ids([item.cluster_id for item, *_ in prepared])`.
2. In `backend/app/worker.py` (concurrent ~line 3328 and sequential ~line 3583):
   - Update info log copy to `"Coalesced LLM summary deferred for %d cluster(s) due to model cooldown/provider error; preserving attempt budget."` (and singular equivalent on sequential path), keeping both `"deferred"` and `"cooldown"` substrings intact.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_llm_resilience.py tests/test_worker_coalescing.py -k "deferred or transient or cooldown" -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add backend/app/pipeline/summarizer.py backend/app/worker.py backend/tests/test_llm_resilience.py backend/tests/test_worker_coalescing.py
git commit -m "fix(summarizer): preserve summary_attempts on transient and rate-limit failures"
```

---

### Task 4: Staggered Concurrent Launches & Bounded Sequential In-Pass Recovery Wave

**Files:**
- Modify: `backend/app/worker.py:155-165,2930-3375`
- Test: `backend/tests/test_worker_coalescing.py`

**Interfaces:**
- Consumes: `slice_summary_batches`, `synthesize_cluster_batch_llm`, `is_model_daily_exhausted`, `_release_summary_outcomes_safe`, `begin_batch_deferred_tracking`, `end_batch_deferred_tracking`
- Produces:
  - Module constants (monkeypatchable in tests):
    - `_SUMMARY_BATCH_STAGGER_S = 0.75`
    - `_SUMMARY_IN_PASS_RETRY_MAX_CLUSTERS = 20`
    - `_SUMMARY_IN_PASS_RETRY_MAX_ITEMS = 2`
    - `_SUMMARY_IN_PASS_RETRY_MAX_CHARS = 8_000`
  - Staggered launch of initial concurrent batch wave (`batch_idx * _SUMMARY_BATCH_STAGGER_S` for `0 < batch_idx < concurrency`)
  - Bounded sequential (`concurrency=1`) in-pass recovery wave for wave-1 deferred clusters (up to 20 clusters, sliced to `max_items=min(2, batch_items)` and `max_chars=min(8_000, batch_chars)`), skipped if all candidates are daily-exhausted, with cancellation-safe claim release

- [ ] **Step 1: Write failing tests for launch stagger, in-pass recovery, cap/daily-exhaustion skip, and wave-2 cancellation**

Add to `backend/tests/test_worker_coalescing.py`:
1. `test_coalesced_concurrent_batches_stagger_initial_wave`: monkeypatch `_SUMMARY_BATCH_STAGGER_S = 0.05`, `concurrency = 2`, record monotonic start timestamps of first 2 batches, assert `starts[1] - starts[0] >= 0.04`.
2. `test_coalesced_in_pass_retry_recovers_provider_deferred_clusters_in_smaller_batches`: wave 1 fails a 3-cluster batch with `TimeoutError` (deferred); wave 2 re-slices into batches of `<= 2` and succeeds sequentially; assert `summarized == 3`, `released_outcomes` has NO `budget_skip` or `retry_or_fail`, and wave 2 batch sizes are `[2, 1]`.
3. `test_coalesced_in_pass_retry_respects_cluster_cap_and_skips_when_daily_exhausted`:
   - Subcase A: monkeypatch `_SUMMARY_IN_PASS_RETRY_MAX_CLUSTERS = 2`, defer 4 clusters in wave 1; assert only 2 enter wave 2 and the 2 overflow clusters are immediately released with `"budget_skip"`.
   - Subcase B: all lane models daily-exhausted (`mark_model_daily_exhausted_local`); assert wave 2 makes 0 LLM calls and all wave-1 deferred clusters are released with `"budget_skip"`.
4. `test_coalesced_in_pass_retry_cancellation_releases_held_clusters`: raise `asyncio.CancelledError` inside wave 2; assert all held retry clusters not yet committed are released via `"requeue_cancelled"`.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_worker_coalescing.py -k "stagger_initial_wave or in_pass_retry" -v`
Expected: FAIL (helpers/constants not defined yet).

- [ ] **Step 3: Implement stagger and bounded wave-2 recovery in `backend/app/worker.py`**

1. Define `_SUMMARY_BATCH_STAGGER_S = 0.75`, `_SUMMARY_IN_PASS_RETRY_MAX_CLUSTERS = 20`, `_SUMMARY_IN_PASS_RETRY_MAX_ITEMS = 2`, `_SUMMARY_IN_PASS_RETRY_MAX_CHARS = 8_000` near `_SUMMARY_MAX_ATTEMPTS`.
2. Extract shared commit/release helper `_apply_batch_results(...)` (or keep wave 1 & wave 2 calling the same helper) so wave 2 does not duplicate 250 lines of DB commit logic.
3. In `_run_one_batch(batch, batch_idx)`:
   - Before `async with sem:`, if `batch_idx > 0 and batch_idx < concurrency and _SUMMARY_BATCH_STAGGER_S > 0`: `await asyncio.sleep(batch_idx * _SUMMARY_BATCH_STAGGER_S)`.
4. During wave 1:
   - Track `retry_candidates: list[ClusterSummaryInput] = []` and `retry_candidate_ids: set[UUID] = set()`.
   - When `batch_deferred_cids` is non-empty AND `not exh_list` AND `len(retry_candidates) < _SUMMARY_IN_PASS_RETRY_MAX_CLUSTERS`:
     - Hold up to remaining cap in `retry_candidates` (do NOT add them to `settled_cids` and do NOT release them with `budget_skip` yet).
     - Release any overflow beyond cap immediately via `budget_skip` and add overflow to `settled_cids`.
5. After wave 1 completes (still inside the same `try ... except asyncio.CancelledError:` block so cancellation releases every unsettled ID in `summary_inputs` including held `retry_candidates`!):
   - Check `any_not_daily_exhausted = any(not is_model_daily_exhausted(m) for m in active_profile.lanes.get("summarizer", []))`.
   - If `retry_candidates` and `any_not_daily_exhausted`:
     - Re-slice with `slice_summary_batches(retry_candidates, max_items=min(_SUMMARY_IN_PASS_RETRY_MAX_ITEMS, batch_items), max_chars=min(_SUMMARY_IN_PASS_RETRY_MAX_CHARS, batch_chars) if batch_chars > 0 else 0)`.
     - Log info `"Retrying %d deferred cluster(s) in %d recovery batch(es) (concurrency=1)"`.
     - Run each recovery batch sequentially (`concurrency=1`), committing successes and releasing remaining deferred/failed clusters (`budget_skip` / `retry_or_fail`), then adding each batch's cluster IDs to `settled_cids`.
   - Else if `retry_candidates`:
     - Release all `retry_candidates` immediately via `budget_skip` and add to `settled_cids`.
6. Ensure existing `test_coalesced_cooldown_deferred_batch_preserves_summary_attempts` stays green (when wave 2 also gets `[]` candidates, `cid_deferred` is still released via `budget_skip` once!).

- [ ] **Step 4: Run coalescing test suite to verify all tests pass**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_worker_coalescing.py -v`
Expected: PASS (all existing + 4 new tests green).

- [ ] **Step 5: Commit**

```bash
git add backend/app/worker.py backend/tests/test_worker_coalescing.py
git commit -m "perf(worker): stagger summary batch launches and add bounded in-pass recovery wave"
```

---

### Task 5: Tune Environment Templates, Local `.env.azure`, and Full-Suite Verification

**Files:**
- Modify: `.env.example`
- Modify: `.env.azure.example`
- Modify (local gitignored runtime file — DO NOT `git add`): `.env.azure`

**Interfaces:**
- Consumes: `Settings` proxy knobs from Task 1 (`LLM_SUMMARY_CONCURRENCY`, `LLM_SUMMARY_BATCH_ITEMS`, `LLM_SUMMARY_BATCH_CHARS`, `LLM_SUMMARY_MAX_TOKENS`, `LLM_ALERT_MODEL`).

- [ ] **Step 1: Update `.env.example` and `.env.azure.example` with tuned proxy defaults**

1. In `.env.example`:
   - Update proxy comment to document `min(16384, max(4096, batch_size * 2400, LLM_SUMMARY_MAX_TOKENS))` floor behavior.
   - Update commented proxy values to:
     - `# LLM_SUMMARIZER_MODEL=openai/auto:bangla-high-tpm`
     - `# LLM_ALERT_MODEL=openai/auto:bangla`
     - `# LLM_SUMMARY_CONCURRENCY=2`
     - `# LLM_SUMMARY_BATCH_ITEMS=3`
     - `# LLM_SUMMARY_BATCH_CHARS=12000`
     - `# LLM_SUMMARY_MAX_TOKENS=8192`
2. In `.env.azure.example`:
   - Add recommended proxy batching/alert-lane lines matching `.env.example` (no secrets).

- [ ] **Step 2: Update local `.env.azure` runtime values (do not stage/commit)**

Update only these keys in `/home/bad/Documents/Labs/Hackathon/News/.env.azure`:
- `LLM_ALERT_MODEL=openai/auto:bangla` (decouples alert translation cooldowns from `openai/auto:bangla-high-tpm`)
- `LLM_SUMMARY_CONCURRENCY=2`
- `LLM_SUMMARY_BATCH_ITEMS=3`
- `LLM_SUMMARY_BATCH_CHARS=12000`
- Keep `LLM_SUMMARY_MAX_TOKENS=8192` (now honored as floor for 1–3 cluster batches).

- [ ] **Step 3: Run full backend test suite and linter**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest && uv run ruff check app tests`
Expected: Full pytest suite PASS (0 failures) and `ruff check` clean.

- [ ] **Step 4: Verify git status (ensure `.env.azure` is NOT staged) and commit templates**

Run: `git -C /home/bad/Documents/Labs/Hackathon/News status -s`
Expected: Only `.env.example` and `.env.azure.example` modified (`.env.azure` ignored).

```bash
git add .env.example .env.azure.example
git commit -m "chore(config): tune proxy summary batch defaults and separate alert lane in env templates"
```

- [ ] **Step 5: Post-deploy live check (manual by operator after restarting worker)**

Restart the running worker (`uv run --env-file ../.env.azure python -m app.worker`), let 2 passes complete, and verify in `backend/logs/worker.log` and `docker logs aparajeyo-freellmapi`:
- `client disconnected` drops near 0
- `truncated JSON (finish_reason=length)` drops near 0
- `Coalesced LLM summary missing` warnings drop sharply and clusters deferred during 503 storms recover in-pass or next pass without burning `summary_attempts`.
