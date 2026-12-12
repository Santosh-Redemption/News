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

- **Configuration (`app/config.py`):** Expand `LLM_PROFILE` to `Literal["free", "paid", "proxy"]`, add `LLM_API_BASE`, `LLM_SUMMARIZER_MODEL`, `LLM_ALERT_MODEL`, `LLM_VERIFIER_MODEL`, `LLM_INSTRUCTOR_MODE`, `effective_llm_api_base`, and `llm_task_models`.
- **Profile Registry (`app/pipeline/llm_profiles.py`, zero-ML):** Add `normalize_proxy_model`, `allow_daily_parking`, `default_instructor_mode`, and the `proxy` profile (`enforce_usd_budget=False`, `coalesce_summaries_per_tick=True`, `allow_daily_parking=False`, `default_instructor_mode="json"`, `timeout_s=45.0`, unthrottled RPM/TPM/RPD).
- **Shared Utilities (`app/pipeline/llm_utils.py`):** Centralize `api_base` in `build_llm_request_kwargs`, add `allow_daily_parking` to `record_model_error`, add `resolve_instructor_mode` + `build_instructor_client`, and add `strip_json_markdown_fences`.
- **Call Sites (`summarizer.py`, `pair_verifier.py`, `alerts/normalizer.py`, `alerts/poller.py`, `worker.py`):** Wire `task_models`, `effective_llm_api_base`, `build_instructor_client`, `allow_daily_parking`, and `--llm-profile proxy`.
- **Compose & Docs (`docker-compose.yml`, `.env*.example`, `README.md`):** Add `freellmapi` service on port `3010` and document setup including a Bangla-safe FreeLLMAPI profile.
