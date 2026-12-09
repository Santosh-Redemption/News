# LLM Key Profiles & Free-Tier Pipeline Optimization — Design Spec

**Date:** 2026-12-09
**Status:** Approved
**Scope:** `News/backend` (`config.py`, `pipeline/llm_utils.py`, `pipeline/llm_profiles.py`, `pipeline/summarizer.py`, `pipeline/pair_verifier.py`, `pipeline/alerts/normalizer.py`, `pipeline/alerts/poller.py`, `worker.py`, `worker_telemetry.py`, `worker_tui.py`, DB migration `0009`)

---

## 1. Intent & Why

Running the news & alerts worker on a **Free-tier Gemini API key** currently triggers cascading rate-limit and demand failures:
- `gemini-3.5-flash-lite` hits its **15 RPM** burst ceiling (`22/15`) and exhausts its **500 RPD** daily quota.
- `llm_utils.py` only cools down a failing model for a flat **120 seconds** after 3 failures, so the worker keeps retrying a daily-exhausted model every 2 minutes instead of parking it until Google's midnight Pacific Time reset.
- All three LLM callers (`summarizer`, `alert_batch`, `pair_verifier`) share one hardcoded 2-model fallback list (`3.5-flash-lite` → `3.1-flash-lite`), leaving ~100 extra Gemini RPD and **28,800 Gemma 4 RPD** completely unused.
- The pipeline wastes calls: multi-outlet clusters can be LLM-summarized 2–4 times during a single tick as articles arrive and consolidate, and alert batch translation uses fixed 6-item batches regardless of model TPM/RPD tradeoffs.

We want **LLM key profiles** (`LLM_PROFILE=free|paid` with one `LLM_API_KEY` in `.env`, plus optional `--llm-profile` CLI override) so running on a free key automatically optimizes routing, rate pacing, batch sizing, cooldowns, and per-tick summarization — while flipping to `paid` cleanly restores paid-tier throughput and USD budget enforcement.

---

## 2. Goals, Non-Goals, and Anti-Goals

### Goals
1. **Single-toggle profile switching:** One `LLM_API_KEY` + `LLM_PROFILE=free|paid` in `.env` (and `--llm-profile` CLI flag on `python -m app.worker`).
2. **Eliminate avoidable RPD waste on `free`:** Coalesce cluster LLM summarization to at most **1 call per surviving dirty cluster per tick** (after consolidation) and adapt alert translation batch sizes to the target model's TPM/RPD profile.
3. **Empirically-grounded task routing on `free`:** Match each pipeline task (`summarizer`, `alert_batch`/`alert_single`, `pair_verifier`) to the right mix of Gemini Flash-Lite, Gemma 4 (`31b-it` / `26b-a4b-it`), and reserve Gemini models.
4. **Zero 429 storms and zero dead-model retry loops:** Client-side RPM/TPM sliding-window pacing + model interleaving, immediate midnight-PT parking on daily quota `429`s, and fast spill on `503` high-demand errors.
5. **Restart-safe Pacific-Time quota memory:** Persist per-model Pacific-day call counts and `exhausted_until` timestamps in PostgreSQL (with graceful in-memory fallback when no DB session/table is available).
6. **Observability:** Show active `LLM_PROFILE` and per-model quota/parked state in the worker summary and TUI.

### Non-Goals
- Multi-key rotation or pooling across multiple free API keys/projects (explicitly out of scope).
- Changing local embedding models (`bge-m3-onnx-int8`) or switching to Gemini Embedding API.
- Adding non-Google providers (OpenAI/Anthropic) to the `free` profile catalog (though `paid` continues to support any LiteLLM `CLOUD_LLM_MODEL` such as `gpt-4o-mini`).

### Anti-Goals
- **Never stall a clustering tick on slow 26s Gemma 4 calls** (synchronous pair verification must remain fast).
- **Never degrade Bangla summary citation quality** to save calls when Gemini quota or verified Gemma 4 31B is available.
- **Never break existing unit/integration tests** that run with `LLM_API_KEY=""` or mock `CLOUD_LLM_MODEL` directly.

---

## 3. Empirical Constraints (Verified via Live Smoke Test)

From Google AI Studio Free-tier limits and our live smoke test against the user's key:

| Model (LiteLLM ID) | RPM | TPM | RPD | Verified Live Behavior |
| :--- | ---: | ---: | ---: | :--- |
| `gemini/gemini-3.5-flash-lite` | 15 | 250K | 500 | Fast (~1–3s), omit `temperature` (Gemini 3+). |
| `gemini/gemini-3.1-flash-lite` | 15 | 250K | 500 | Fast (~1–3s), omit `temperature`, occasional 503 high demand. |
| `gemini/gemma-4-31b-it` | 30 | 16K | 14,400 | **Passed** `_LlmClusterSummary` (28.0s, 901 in / 413 out, `reasoning=0`, exact EN+BN `[Outlet]` citations) & `_LlmPairDecisionOutput` (25.8s). Hits `503` intermittently. |
| `gemini/gemma-4-26b-a4b-it` | 30 | 16K | 14,400 | Registered in LiteLLM at `$0.00`, native schema support; experienced `503` / slow responses during smoke test. |
| `gemini/gemini-3.8-flash` | 5 | 250K | 20 | Reserve Gemini pool (+20 RPD), omit `temperature`. |
| `gemini/gemini-3.6-flash` | 5 | 250K | 20 | Reserve Gemini pool (+20 RPD), omit `temperature`. |
| `gemini/gemini-3-flash-preview` | 5 | 250K | 20 | Reserve Gemini pool (+20 RPD), omit `temperature`. |
| `gemini/gemini-4-hydrogen` | 5 | 250K | 20 | Reserve Gemini pool (+20 RPD), omit `temperature` (Gemini 4+). |
| `gemini/gemini-2.5-flash-lite` | 10 | 250K | 20 | Reserve Gemini pool (+20 RPD), supports `temperature`. |

**Verified API Parameter Gotchas:**
1. **Never pass `reasoning_effort` or `thinking` to Gemma 4 via LiteLLM:** LiteLLM maps these to `thinkingBudget`, which Google rejects with `400 INVALID_ARGUMENT ("Thinking budget is not supported for this model.")`. Omitting both succeeds with `reasoning_tokens=0`.
2. **Per-model timeouts are mandatory:** Gemma 4 takes ~25–30s per response; `summarizer.py`'s hardcoded `timeout=12` and `pair_verifier.py`'s `timeout=8` would falsely time out every Gemma 4 call.
3. **Never pass tiny `max_tokens=40` to Gemma 4:** Omit `max_tokens` (or keep generous headroom) for Gemma 4 calls so structured JSON output is never truncated.
4. **Opposite batching physics:** Gemini Flash-Lite has **250K TPM / 500 RPD** (pack large batches to save RPD), whereas Gemma 4 has **16K TPM / 14,400 RPD** (keep batches compact to stay inside 16K TPM).
5. **Quota timezone:** Google resets Free-tier RPD at **midnight Pacific Time (`America/Los_Angeles`)**, whereas `llm_usage_ledger` is keyed by `Asia/Dhaka`.

---

## 4. Approaches Considered

1. **Static Compromise Profiles (Rejected):** Either disable grey-zone verification on `free`, keep everything on Gemini Flash-Lite and accept daily exhaustion, or blindly push all tasks onto Gemma 4. Rejected because each choice either throws away quality, stalls the worker on 26s Gemma calls, or wastes RPD.
2. **Profile-Driven Adaptive Router + Pipeline Optimizer (Selected):** Combine pipeline-level call reduction (coalesced per-tick summarization + model-aware alert batching) with task-matched model lanes, client-side RPM/TPM pacing with interleaving, error-aware cooldowns/midnight-PT parking, and persistent Pacific-Time per-model RPD tracking. Selected because it eliminates wasted calls first, preserves Bangla summary quality and clustering speed, and taps Gemma 4's 28.8K RPD where its ~26s latency is harmless.

---

## 5. Architecture & Detailed Design

### 5.1 Configuration & CLI (`config.py`, `worker.py`, `.env*.example`)
- Add `LLM_PROFILE: Literal["free", "paid"] = "paid"` to `Settings` in `app/config.py`.
  - *(Builder call)* Defaulting to `"paid"` in `Settings` preserves 100% backward compatibility with existing unit tests and existing paid deployments; `.env.example` and `.env.railway.example` will explicitly document `LLM_PROFILE=free` (or `paid`).
- Add optional CLI flag `--llm-profile {free,paid}` to `python -m app.worker` that overrides `settings.LLM_PROFILE` at startup before any tick runs.
- Keep `LLM_API_KEY`, `CLOUD_LLM_MODEL`, and `DAILY_LLM_BUDGET_USD` unchanged in shape:
  - On **`paid`**: `CLOUD_LLM_MODEL` is the primary model (with existing Gemini fallback when Gemini is configured), `DAILY_LLM_BUDGET_USD` is enforced as a hard stop, and error-aware cooldowns still apply.
  - On **`free`**: `CLOUD_LLM_MODEL` is honored as the preferred first candidate inside the Gemini Flash-Lite tier when it matches a free-tier model; **RPD/RPM/TPM limits replace the USD budget hard-stop** *(builder call: synthetic LiteLLM cost estimates on a `$0` free key should still be recorded in `llm_usage_ledger` for visibility, but should not prematurely block free-tier calls at `$2.00`)*.

### 5.2 Profile & Model Registry (`app/pipeline/llm_profiles.py`)
Zero-ML lightweight module defining immutable dataclasses:
- `ModelSpec`:
  - `model: str`
  - `rpm: int | None` (None = unthrottled on paid)
  - `tpm: int | None`
  - `rpd: int | None`
  - `timeout_s: float`
  - `omit_temperature: bool` (`True` for Gemini 3+ and Gemini 4+)
  - `omit_thinking_params: bool` (`True` for Gemma 4)
  - `omit_max_tokens: bool` (`True` for Gemma 4)
  - `alert_max_batch_items: int` (`5` for Gemma 4; `18` for Gemini 250K-TPM models on `free`; `6` default on `paid`)
  - `alert_max_batch_chars: int` (`3800` for Gemma 4; `18000` for Gemini 250K-TPM models on `free`; `5000` default on `paid`)
- `LlmProfile`:
  - `name: Literal["free", "paid"]`
  - `enforce_usd_budget: bool` (`False` on `free`, `True` on `paid`)
  - `coalesce_summaries_per_tick: bool` (`True` on `free`, `False` on `paid`)
  - `summary_rpd_reserve_floor: int` (`100` per primary Flash-Lite model on `free` — non-summarizer tasks skip Flash-Lite once remaining RPD ≤ 100 so summaries are never starved)
  - `pair_verifier_gemma_cap_per_tick: int` (`4` on `free` — prevents 26s Gemma calls from stalling a clustering pass)
  - `alert_backfill_cap_per_source: int` (`10` on `free`, `20` on `paid`)
  - `models: dict[str, ModelSpec]`
  - `lanes: dict[TaskName, list[str]]` where `TaskName = Literal["summarizer", "alert_batch", "alert_single", "pair_verifier"]`

**Free Profile Task Lanes:**
- **`summarizer`:**
  1. `gemini/gemini-3.5-flash-lite`, `gemini/gemini-3.1-flash-lite` (fast, 1,000 RPD combined; interleaved via RPM pacer)
  2. `gemini/gemma-4-31b-it`, `gemini/gemma-4-26b-a4b-it` (28,800 RPD overflow, 35s timeout)
  3. Reserve Gemini (`gemini-3.8-flash`, `gemini-3.6-flash`, `gemini-3-flash-preview`, `gemini-4-hydrogen`, `gemini-2.5-flash-lite` = +100 RPD)
  4. Offline extractive fallback
- **`alert_batch` & `alert_single`:**
  1. `gemini/gemma-4-31b-it`, `gemini/gemma-4-26b-a4b-it` (compact ~3.8K-char / 5-item batches; saves Gemini RPD)
  2. `gemini/gemini-3.5-flash-lite`, `gemini/gemini-3.1-flash-lite` (instant spill on Gemma 503, **only while remaining RPD > `summary_rpd_reserve_floor`**; switches to large 18-item / 18K-char batches!)
  3. `gemini/gemini-2.5-flash-lite` (+20 RPD)
  4. Offline mirrored text
- **`pair_verifier`:**
  1. `gemini/gemini-3.5-flash-lite`, `gemini/gemini-3.1-flash-lite` (fast ~1–2s, **only while remaining RPD > `summary_rpd_reserve_floor`**)
  2. `gemini/gemma-4-31b-it`, `gemini/gemma-4-26b-a4b-it` (capped at `pair_verifier_gemma_cap_per_tick=4` per tick so slow calls never stall clustering)
  3. Deterministic rule decision

### 5.3 Smart Quota, Rate Pacing & Error-Aware Cooldown Engine (`app/pipeline/llm_utils.py`)
Extend `llm_utils.py` (keeping all existing public functions backward-compatible and zero-ML):
1. **Error Classifier (`classify_llm_error(exc)`):**
   - Extracts HTTP status / LiteLLM exception type, `quotaMetric`/`quotaId` (`PerDay`, `GenerateRequestsPerDay`), and `retryDelay` (seconds, e.g. `"66894s"` or `"18h34m..."`).
   - Categories & actions:
     - **`daily_quota`**: `429` with `PerDay` / `GenerateRequestsPerDay` / `retryDelay >= 300s` → **park model immediately on 1st failure** until `max(now + retryDelay, next_midnight_PT)` and persist `exhausted_until` to DB. Zero wasted retries.
     - **`rate_limit`**: `429` RPM/TPM burst → short cooldown (`retryDelay` clamped to `15–60s`, default `30s`) on 1st failure and immediately spill to next candidate.
     - **`transient`**: `503 UNAVAILABLE` / high demand / `Timeout` → cooldown `45s` on 1st `503` for Gemma 4 (or after 2 consecutive failures for Gemini), escalating up to `120s`, and immediately spill to next candidate. *(Also remove the inner `for attempt in range(2)` blind retry on `daily_quota` / `503` in `summarizer.py` so failed calls spill immediately to the next healthy model instead of burning a duplicate call.)*
     - **`bad_request`**: `400` → skip model for this call without poisoning unrelated models if schema-specific, or short cooldown after repeated 400s.
2. **Sliding-Window RPM/TPM Pacer + Interleaving (`select_ready_candidates` / `acquire_model_slot`):**
   - Tracks 60-second rolling `(timestamp, estimated_tokens)` windows per model in memory.
   - Effective caps apply a 10% safety buffer (e.g., `14` effective RPM on a `15` RPM model; `14,400` effective TPM on a `16,000` TPM Gemma model).
   - When selecting from a task's candidate lane:
     - Filter out models in cooldown, parked for daily quota, over local RPD cap, or blocked by `summary_rpd_reserve_floor` (for non-summarizer tasks).
     - Prefer candidates with an **immediately available RPM & TPM slot** (this naturally interleaves `3.5-flash-lite` ↔ `3.1-flash-lite` for ~28 effective RPM and `gemma-4-31b-it` ↔ `gemma-4-26b-a4b-it` for ~28.8K effective TPM!).
     - If all candidates in the top tier are momentarily RPM/TPM-full and the shortest wait is ≤ `5.0s`, `await asyncio.sleep(wait_s)`; otherwise spill immediately to the next ready tier.
3. **Safe Parameter Builder (`build_llm_request_kwargs`):**
   - Centralizes `timeout`, `temperature` omission (Gemini 3+/4+), `max_tokens` omission (Gemma 4), and guarantees `reasoning_effort`/`thinking` are never passed to Gemma 4.

### 5.4 Persistent Pacific-Time Per-Model RPD Ledger
- **Database table (`llm_model_daily_usage`)** via Alembic migration `0009_llm_model_daily_usage.py`:
  - `usage_date_pt: Date` (PK, computed in `America/Los_Angeles`)
  - `profile: Text` (PK, `"free"` or `"paid"`)
  - `key_fingerprint: Text` (PK, first 12 hex chars of `sha256(LLM_API_KEY.strip())` — never stores the raw key)
  - `model: Text` (PK)
  - `calls: Integer` (default `0`)
  - `prompt_tokens: BigInteger` (default `0`)
  - `completion_tokens: BigInteger` (default `0`)
  - `exhausted_until: DateTime(timezone=True)` (nullable)
  - `updated_at: DateTime(timezone=True)` (default `now()`)
  - *(Builder call)* Scoping the primary key by `(usage_date_pt, profile, key_fingerprint, model)` ensures that flipping `LLM_PROFILE=free` → `paid` (or swapping `LLM_API_KEY` to a different project/key) immediately starts with a clean quota ledger instead of inheriting a prior free key's `exhausted_until` lock, while still preserving restart-safe tracking for both profiles.
- **Sync & resilience:**
  - `hydrate_model_quota_state(session)` loads today's `America/Los_Angeles` rows for the active `(profile, key_fingerprint)` into `llm_utils`'s in-memory state at the start of a worker pass (and lazily if needed).
  - Every successful call atomically upserts `(usage_date_pt, profile, key_fingerprint, model)` counts; every `daily_quota` 429 atomically sets `exhausted_until`.
  - All DB quota reads/writes are wrapped so if `session is None` or the table has not been migrated yet in a unit test environment, the router seamlessly continues using in-memory tracking without raising.

### 5.5 Pipeline Optimizations
1. **Coalesced Per-Tick Cluster Summarization (`worker.py` + `summarizer.py`):**
   - Add `allow_llm: bool = True` and `require_llm: bool = False` parameters to `apply_cluster_summary_and_emit` (and `allow_llm: bool = True` to `synthesize_cluster_summary`). Both default to existing behavior so direct callers and tests are unaffected.
   - When `require_llm=True` and `synthesize_cluster_summary` falls back offline (`synth.used_llm is False`), `apply_cluster_summary_and_emit` returns `False` immediately **without** mutating the cluster, appending a duplicate `ClusterRevision`, or emitting a duplicate `RealtimeOutbox` SSE event *(builder call: prevents duplicate extractive revisions and SSE pushes whenever all models are parked/cooled down or `LLM_API_KEY` is empty)*.
   - In `process_pending_articles` when `active_profile.coalesce_summaries_per_tick` is `True`:
     - During the per-article processing loop and `consolidate_recent_clusters`, pass `allow_llm=False` (clusters still get instant grounded extractive summaries, revisions, and outbox rows, and we track `dirty_summary_clusters: dict[UUID, dict]` capturing trigger article IDs and pre-LLM snapshot metadata; `consolidate_recent_clusters` reports absorbed→survivor cluster mappings via an optional out-parameter so merged clusters roll into their survivor).
     - Immediately after `consolidate_recent_clusters`, run a new **`summarize` stage** over unique surviving dirty clusters matching `_call_llm_summarizer`'s existing eligibility gate (`distinct_original_outlets >= 2`, or `is_update and original_articles >= 2` — single-article in-place edits remain extractive, matching current behavior) and invoke `apply_cluster_summary_and_emit(..., allow_llm=True, force_revision=True, require_llm=True)` **once per cluster** (reusing the same `on_synthesis` metadata/ghost-pin verification callback).
   - Result: A story reported by 5 outlets in one tick uses **1 LLM call** instead of 4–5, and causes **0 duplicate revisions/SSE pushes** if LLM quota is exhausted.
2. **Model-Adaptive Alert Batching (`alerts/normalizer.py` + `alerts/poller.py`):**
   - `alerts/poller.py` uses `active_profile.alert_backfill_cap_per_source` (`10` on `free`, `20` on `paid`).
   - `maybe_translate_alert_batch` dynamically slices pending alerts per batch based on the **currently selected top candidate's** `alert_max_batch_items` / `alert_max_batch_chars`:
     - When Gemma 4 is selected: compact `5 items / 3,800 chars` (fits comfortably inside 16K TPM).
     - If Gemma 4 is in 503 cooldown and the batch spills to Gemini Flash-Lite: large `18 items / 18,000 chars` (maximizes Gemini's 250K TPM to minimize RPD!).
   - If a large Gemini-sized batch fails and would spill down to Gemma 4, slice it to Gemma's char cap rather than sending an oversized 18K-char prompt into Gemma's 16K TPM limit.
3. **Per-Tick Gemma Cap on `pair_verifier` (`pair_verifier.py` + `worker.py`):**
   - Reset a lightweight per-tick counter at the start of each worker pass; on `free`, `pair_verifier` uses fast Gemini Flash-Lite while above the reserve floor, and at most `4` Gemma 4 calls per tick before cleanly falling back to deterministic rules.

### 5.6 Worker Telemetry & TUI Summary (`worker_telemetry.py`, `worker_tui.py`, `worker.py`)
- Add `llm_profile: str` to `WorkerSummary` and display `profile=free` (or `paid`) on the `LLM` line of `Aparajeyo Worker Summary` and in the TUI status header.
- On `free`, include a compact quota snapshot (e.g., models used / parked for daily quota) in the summary panel.

---

## 6. What Is Left to the Builder

- Exact helper function signatures and internal data structures inside `llm_profiles.py` and `llm_utils.py` (provided existing `llm_utils` exports remain backward-compatible for `test_llm_resilience.py`).
- Whether `consolidate_recent_clusters` returns merge survivor mapping via an optional out-parameter (`merged_into: dict[UUID, UUID] | None = None`) so existing callers expecting `int` return value stay unbroken.
- Exact formatting of the compact quota line in `worker_tui.py`.
- Comprehensive unit test coverage in `tests/test_llm_resilience.py` (and a dedicated `tests/test_llm_profiles.py`) covering: profile switching, error classification (daily 429 vs burst 429 vs 503 vs 400), midnight-PT parking, RPM/TPM interleaving, summary reserve floor, Gemma 4 param safety, coalesced per-tick summarization, and dynamic alert batch re-slicing.
