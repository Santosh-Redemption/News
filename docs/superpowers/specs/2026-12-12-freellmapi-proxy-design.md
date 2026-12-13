# FreeLLMAPI Local Proxy (`LLM_PROFILE=proxy`) — Design Spec

**Date:** 2026-12-12
**Status:** Approved
**Scope:** `News/docker-compose.yml`, `.env.example`, `.env.railway.example`, `README.md`, `News/backend` (`app/config.py`, `app/pipeline/llm_profiles.py`, `app/pipeline/llm_utils.py`, `app/pipeline/summarizer.py`, `app/pipeline/pair_verifier.py`, `app/pipeline/alerts/normalizer.py`, `app/pipeline/alerts/poller.py`, `app/worker.py`)

---

## 1. Intent & Why

Running the `News` worker solely against a single Google AI Studio free-tier key causes frequent `503 UNAVAILABLE` and `429` bursts (353 `ServiceUnavailableError` and 88 `RateLimitError` occurrences in `backend/logs/worker.log`), stalling summarization, pair verification, and alert translation.

By running **FreeLLMAPI** (`ghcr.io/tashfeenahmed/freellmapi:latest`) locally alongside ParadeDB and adding a first-class `LLM_PROFILE=proxy` mode, the `News` worker gets automatic multi-provider failover across free-tier providers (Groq, Cerebras, Mistral, OpenRouter, NVIDIA NIM, Google AI Studio, etc.) behind a single OpenAI-compatible `/v1` endpoint.

---

## 2. Goals, Non-Goals, and Anti-Goals

### Goals
1. **Integrated Docker Compose sidecar:** Run `freellmapi` (`ghcr.io/tashfeenahmed/freellmapi:latest`) under `profiles: ["freellmapi"]` bound to `127.0.0.1:${FREELLMAPI_PORT:-3010}:3001` (avoiding `portal`'s port `3001`) with a persistent `freellmapi-data` volume and `/api/ping` healthcheck.
2. **Unified `LLM_API_BASE` & `LLM_PROFILE=proxy`:** Support `LLM_PROFILE=proxy` (with `--llm-profile proxy` CLI flag), default `LLM_API_BASE` fallback (`http://127.0.0.1:3010/v1`), optional per-task model overrides (`LLM_SUMMARIZER_MODEL`, `LLM_ALERT_MODEL`, `LLM_VERIFIER_MODEL`), and `LLM_INSTRUCTOR_MODE` (`auto|tools|json|md_json`).
3. **Proxy-safe routing & cooldowns:** Automatically normalize bare proxy model aliases (e.g. `auto:bangla` → `openai/auto:bangla`), keep per-tick summary coalescing enabled, disable USD budget hard stops, and prevent Pacific-midnight daily parking (`allow_daily_parking=False`) so transient upstream 429/404 responses use a short 60s cooldown instead of locking the proxy alias in PostgreSQL.
4. **Heterogeneous provider structured-output resilience:** Use `instructor.Mode.JSON` by default on `proxy` (preserving single-arg `instructor.from_litellm` behavior on `free` and `paid`) and strip markdown code fences in `alert_single` JSON parsing.

### Non-Goals
- Deploying FreeLLMAPI on Railway (only the local worker calls LLMs).
- Adding database migrations or changing `llm_model_daily_usage` schema.
- Altering existing `free` and `paid` profile behavior or lanes.

### Anti-Goals
- Breaking plain `docker compose up -d` for DB-only workflows when `FREELLMAPI_ENCRYPTION_KEY` is unset.
- Breaking existing `free`/`paid` unit tests or `lambda _fn: fake_client` monkeypatches.
- Routing Bangla summarization through an unfiltered `auto` pool without documenting a multilingual profile.

---

## 3. Approaches Considered

1. **Integrated Docker Compose + `LLM_PROFILE=proxy` (Selected):** Adds `freellmapi` to `docker-compose.yml` under `profiles: ["freellmapi"]` on `127.0.0.1:3010`, plus clean backend `proxy` profile support and `api_base` wiring.
2. **Backend-only external FreeLLMAPI (Rejected):** Splits local infrastructure setup across separate directories/installers.
3. **Hybrid proxy + direct Gemini fallback (Rejected):** Redundant because Google AI Studio keys can be registered directly inside FreeLLMAPI.

---

## 4. Architecture & Detailed Design

- **Configuration (`app/config.py`):** Expand `LLM_PROFILE` to `Literal["free", "paid", "proxy"]`, add `LLM_API_BASE`, `LLM_SUMMARIZER_MODEL`, `LLM_ALERT_MODEL`, `LLM_VERIFIER_MODEL`, `LLM_INSTRUCTOR_MODE`, `LLM_SUMMARY_CONCURRENCY`, `LLM_SUMMARY_BATCH_ITEMS`, `LLM_SUMMARY_BATCH_CHARS`, `LLM_SUMMARY_MAX_TOKENS`, `effective_llm_api_base`, `llm_task_models`, and `effective_summary_*` helpers.
- **Profile Registry (`app/pipeline/llm_profiles.py`, zero-ML):** Add `normalize_proxy_model`, `allow_daily_parking`, `default_instructor_mode`, and the `proxy` profile (`enforce_usd_budget=False`, `coalesce_summaries_per_tick=True`, `allow_daily_parking=False`, `default_instructor_mode="json"`, `timeout_s=60.0`, `alert_max_batch_items=18`, `alert_max_batch_chars=18_000`, `summary_max_batch_items=6`, `summary_max_batch_chars=24_000`, `summary_max_output_tokens=6_144`, `summary_concurrency=4`, `summary_cooldown_wait_cap_s=65.0`, unthrottled RPM/TPM/RPD).
- **Shared Utilities (`app/pipeline/llm_utils.py`):** Centralize `api_base` in `build_llm_request_kwargs`, add `allow_daily_parking` to `record_model_error`, add `select_or_wait_candidates_for_task` (`65s` proxy cooldown recovery wait), add `resolve_instructor_mode` + `build_instructor_client`, and add `strip_json_markdown_fences`.
- **Call Sites (`summarizer.py`, `developing_events.py`, `pair_verifier.py`, `alerts/normalizer.py`, `alerts/poller.py`, `worker.py`):** Wire `task_models`, `effective_llm_api_base`, `build_instructor_client`, `allow_daily_parking`, high-TPM batched/concurrent synthesis, and `--llm-profile proxy`.
- **Compose & Docs (`docker-compose.yml`, `.env*.example`, `README.md`):** Add `freellmapi` service on port `3010` and document setup including Bangla-safe & high-TPM FreeLLMAPI profiles.

---

## 5. High-TPM Throughput Extension (2026-12-13)

To utilize the full TPM/RPM capacity of multi-provider FreeLLMAPI pools instead of serializing 1 cluster/event per HTTP round-trip:

- **Env-Overridable High-TPM Knobs (`app/config.py`):** Added `LLM_SUMMARY_CONCURRENCY`, `LLM_SUMMARY_BATCH_ITEMS`, `LLM_SUMMARY_BATCH_CHARS`, and `LLM_SUMMARY_MAX_TOKENS` (`0` defers to active profile defaults: `4`, `6`, `24000`, `6144` on `proxy`; `1`, `1`, `0`, `None` on `free`/`paid`).
- **Detached-Snapshot Multi-Cluster & Multi-Event Batching (`summarizer.py`, `developing_events.py`, `worker.py`):**
  - `_run_coalesced_llm_summaries` pre-loads `SummarySourceSnapshot` / `ClusterSummaryInput` objects sequentially, slices up to `6` clusters / `24,000` chars per LLM call via `synthesize_cluster_batch_llm` (using compact `"0".."5"` keys, omitting unused `article_id` UUIDs, enforcing strict per-cluster citation/quote validation, bisecting failing batches down to singletons, and retrying omitted items once), runs up to `concurrency=4` batches in parallel under `asyncio.Semaphore`, and commits sequentially via `asyncio.as_completed` (safe against SQLAlchemy `AsyncSession` concurrency and `expire_on_commit`).
  - `sync_developing_events` similarly pre-synthesizes dirty event dossiers (`EventDossierInput`, up to `4` events / `24,000` chars via `synthesize_event_dossier_batch_llm` with per-event outlet isolation and bisect fallback) concurrently before `recompute_event_aggregates`.
- **Cooldown Recovery & Output Floor (`llm_utils.py`, `alerts/normalizer.py`):** `select_or_wait_candidates_for_task` waits out short proxy cooldowns (`<= 65s`) instead of dropping remaining clusters/events/alerts in a tick, and `maybe_translate_alert_batch` passes `max_tokens=4096` on `proxy` (auto-omitted for Gemma 4).
- **Dedicated `bangla-high-tpm` FreeLLMAPI Profile:** Created locked profile `bangla-high-tpm` (`id=4`, `routing_strategy=priority`, `auto_include_new_models=0`) containing 23 high-TPM multilingual models and excluding low-TPM models (`[groq] openai/gpt-oss-120b` at 8K TPM and `[google] gemma-4-31b-it` / `gemma-4-26b-a4b-it` at 16K TPM), wired to `LLM_SUMMARIZER_MODEL` and `LLM_ALERT_MODEL` in `.env` and `.env.railway`.
