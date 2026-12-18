# Pipeline Hardening 02: Resilient LLM Summarization Queue & Citations Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Eliminate permanent extractive summary stranding (`C3` & ephemeral tick state), remove the `5.35x` intermediate extractive `cluster_revisions` bloat, and harden LLM error classification, async pacing, batch keying, citations, and `on_synthesis` invariants.

**Architecture:** Replace ephemeral tick-local `dirty_summary_clusters` with a DB-persisted `summary_status` work-queue state machine (`SELECT ... FOR UPDATE SKIP LOCKED`, Alembic `0013`) so missed/failed summaries auto-retry without emitting intermediate extractive revisions. Guard all shared RPM/TPM/cooldown state behind an `asyncio.Lock` token-bucket + circuit breaker + decorrelated jitter, switch error matching from raw `ModelResponse` substrings to typed exceptions/HTTP codes, switch batch keys from 0-based integers to `c_<hex8>` with `extra="forbid"`, and normalize cross-language `[Outlet]` citations and Bangla quote alignment.

**Tech Stack:** Python 3.12, SQLAlchemy 2.0 (`asyncpg`), Alembic (`0013`), Pydantic v2, `instructor`, `litellm`, `tenacity`, `pytest`, `ruff`.

**Spec:** [news_worker_pipeline_audit.md](file:///home/bad/.gemini/antigravity/brain/febd642c-ee2c-4af2-9f67-de5fbe6100cc/news_worker_pipeline_audit.md) (C3, Stage 6) & [news_pipeline_best_practices.md](file:///home/bad/.gemini/antigravity/brain/febd642c-ee2c-4af2-9f67-de5fbe6100cc/news_pipeline_best_practices.md) (Playbook 6).

## Global Constraints
- Python 3.12; `cd backend && uv run ruff check . && uv run python -m pytest -v` must pass after every task.
- Zero ML/ONNX/Textual imports in `app.main`.
- Zero changes to `/home/bad/Documents/Labs/Hackathon/master_plan/contracts/news_map/*` or Contract v2.6 JSON response shapes.
- Worker RSS `< 3.5 GB`; Azure `vm-db` is `1 GiB RAM`; zero new required runtime packages (use stdlib `asyncio.Lock` + `tenacity` already in `pyproject.toml`); 100% offline `pytest` green.
- Alembic chain: `0012` → `0013` (this plan).

## Review Focus
1. A same-tick 1-outlet 2-article cluster on `free`/`proxy` (matching `4a9152e3`) must complete coalesced LLM synthesis on the first pass instead of being silently dropped by `should_replace_initial` / `effective_update`.
2. Any cluster whose LLM batch fails, times out, hits budget limit, or aborts mid-commit must stay `summary_status='pending_llm'` (capped at `max_attempts=3`) and succeed on the next tick without requiring another article to arrive.
3. Cross-tick joins and consolidations on `free`/`proxy` must never insert intermediate extractive `ClusterRevision` rows; existing LLM text remains visible until end-of-tick LLM synthesis commits one clean revision.
4. A `ValidationError` whose `ModelResponse.id` happens to contain `"429"` or `"503"` must classify as `"schema"` (zero provider rate-limit cooldown), and 6 concurrent asyncio tasks must never race or overwrite newer cooldown timestamps.
5. `summary_bn` containing `[Prothom Alo]` or decomposed Bangla nukta outlet names must normalize to canonical `[প্রথম আলো]` citations instead of stripping the bracket and leaving `"শুরু করেছে ।"` dangling.

---

## File Structure Overview
- Create: `backend/alembic/versions/0013_summary_queue_columns.py`
- Modify: `backend/app/db/models.py` (`NewsCluster.summary_status`, `summary_attempts`, `summary_last_error_at`, `last_revised_max_update_count`)
- Modify: `backend/app/db/repositories.py` (`claim_pending_summary_clusters`, `release_summary_claim`)
- Modify: `backend/app/pipeline/llm_utils.py` (typed error classifier, `asyncio.Lock` token-bucket + monotonic `max()` cooldowns + per-slot token IDs + decorrelated jitter)
- Modify: `backend/app/pipeline/llm_profiles.py`, `backend/app/config.py` (dynamic `summary_max_output_tokens` scaling by batch size)
- Modify: `backend/app/pipeline/summarizer.py` (`c_<hex8>` keys, `extra="forbid"`, non-empty `items`, cross-language & nukta `[Outlet]` normalization, normalized `_select_verbatim_quote` + `_SENTENCE_SPLIT_RE`, no bisect on 429/timeout, `SELECT ... FOR UPDATE` on `revision_no`, persistent `not_found` parks)
- Modify: `backend/app/pipeline/developing_events.py` (`e_<hex8>` event batch keys, `extra="forbid"`)
- Modify: `backend/app/worker.py` (unify same-tick 2-article eligibility, DB-backed summary queue replacing intermediate extractive revisions, hardened `on_synthesis` invariants, decoupled usage ledger commits, missing-summary `failed` telemetry)
- Tests: `backend/tests/{test_worker_coalescing.py,test_llm_profiles.py,test_llm_resilience.py,test_llm_batch_efficiency.py,test_citations_and_trace.py,test_worker_integration.py}`

---

### Task 1: Alembic `0013_summary_queue_columns.py` & `SKIP LOCKED` Claim Repository

**Files:**
- Create: `backend/alembic/versions/0013_summary_queue_columns.py`
- Modify: `backend/app/db/models.py:466-577`
- Modify: `backend/app/db/repositories.py`
- Test: `backend/tests/test_worker_coalescing.py`

**Interfaces:**
- Consumes: `NewsCluster` (`app/db/models.py:466`).
- Produces: `claim_pending_summary_clusters(session: AsyncSession, *, limit: int, max_attempts: int = 3, stale_minutes: int = 10, now_utc: datetime | None = None) -> list[UUID]` and `mark_cluster_summary_pending(session: AsyncSession, cluster_id: UUID, *, reset_attempts: bool = False) -> None`.

- [ ] **Step 1: Write the failing test in `backend/tests/test_worker_coalescing.py`**

```python
@pytest.mark.asyncio
async def test_claim_pending_summary_clusters_uses_skip_locked_and_recovers_stale(db_session):
    from app.db.repositories import claim_pending_summary_clusters

    # Verify pending_llm cluster is claimed ('in_progress', summary_attempts += 1),
    # stale in_progress (>10m) is reclaimed, and summary_attempts >= 3 is skipped.
    claimed_ids = await claim_pending_summary_clusters(db_session, limit=10, max_attempts=3)
    assert isinstance(claimed_ids, list)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd backend && uv run python -m pytest tests/test_worker_coalescing.py -k "claim_pending_summary_clusters" -v`
Expected: FAIL (`ImportError: cannot import name 'claim_pending_summary_clusters'`).

- [ ] **Step 3: Create migration `0013_summary_queue_columns.py` (`down_revision = "0012"`), update `NewsCluster`, and implement repository helpers**
- Add columns to `news_clusters`:
  - `summary_status VARCHAR(20) NOT NULL DEFAULT 'extractive_only'` (`CHECK (summary_status IN ('pending_llm','in_progress','llm_ready','extractive_only','failed'))`)
  - `summary_attempts INTEGER NOT NULL DEFAULT 0`
  - `summary_last_error_at TIMESTAMPTZ NULL`
  - `last_revised_max_update_count INTEGER NOT NULL DEFAULT 0`
  - Partial index: `CREATE INDEX IF NOT EXISTS ix_news_clusters_summary_pending ON news_clusters (updated_at, id) WHERE summary_status IN ('pending_llm', 'in_progress')`.
- Implement `claim_pending_summary_clusters` using `SELECT id FROM news_clusters WHERE (summary_status = 'pending_llm' OR (summary_status = 'in_progress' AND summary_last_error_at < now - 10m)) AND summary_attempts < :max_attempts ORDER BY updated_at ASC, id ASC LIMIT :limit FOR UPDATE SKIP LOCKED`, transitioning claimed rows to `in_progress`, incrementing `summary_attempts`, and setting `summary_last_error_at = now_utc`.

- [ ] **Step 4: Run tests to verify migration & claim query pass**

Run: `cd backend && uv run alembic upgrade head && uv run python -m pytest tests/test_worker_coalescing.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add backend/alembic/versions/0013_summary_queue_columns.py backend/app/db/models.py backend/app/db/repositories.py backend/tests/test_worker_coalescing.py
git commit -m "feat(db): add durable summary_status work queue columns and SKIP LOCKED claim helper (0013)"
```

---

### Task 2: Fix `C3` (`should_replace_initial`) & Eliminate `5.35x` Intermediate Extractive Revision Bloat

**Files:**
- Modify: `backend/app/worker.py:1210,1373,1526-2249,2708,3327,3741,3980`
- Modify: `backend/app/pipeline/summarizer.py:407-647,1004-1009,1267-1270,1672-1803`
- Test: `backend/tests/test_worker_coalescing.py`, `backend/tests/test_citations_and_trace.py`

**Interfaces:**
- Consumes: `claim_pending_summary_clusters` (Task 1), `apply_cluster_summary_and_emit` (`summarizer.py`), `synthesize_cluster_batch_llm` (`summarizer.py`).
- Produces: Unified `allow_single_outlet_multi_article: bool = False` on `ClusterSummaryInput`, deferred-revision mode (`defer_llm_revision: bool`) on `free`/`proxy`, and `SELECT ... FOR UPDATE` revision numbering.

- [ ] **Step 1: Write the failing tests in `backend/tests/test_worker_coalescing.py`**

```python
@pytest.mark.asyncio
async def test_same_tick_single_outlet_two_article_cluster_completes_llm_without_missing_warning():
    # Reproduces live warning on 4a9152e3: 1 outlet, 2 articles in same tick on proxy/free
    # must NOT be dropped by should_replace_initial + effective_update=False.
    ...


@pytest.mark.asyncio
async def test_cross_tick_join_on_proxy_skips_intermediate_extractive_revision():
    # Existing llm_ready cluster receiving a 3rd article across ticks must enqueue summary_status='pending_llm'
    # without inserting an intermediate extractive ClusterRevision or regressing summary_en/bn.
    ...
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd backend && uv run python -m pytest tests/test_worker_coalescing.py -k "two_article_cluster or skips_intermediate_extractive" -v`
Expected: FAIL

- [ ] **Step 3: Fix `C3`, eliminate intermediate extractive revisions, lock `revision_no`, and fix `has_material_fact_diff`**
- **Fix `C3` (`worker.py:1840-1857`, `summarizer.py:1004-1009, 1267-1270`):** Add `is_same_outlet_multi_article: bool` (or compute `eligible_for_llm = len(distinct_outlets) >= 2 or (len(originals) >= 2 and is_update_or_multi)`) cleanly inside `ClusterSummaryInput` and pass it into both `synthesize_cluster_batch_llm` and `_call_llm_summarizer` so `should_replace_initial=True` never drops a 1-outlet 2-article cluster.
- **Stop `5.35x` intermediate extractive revision bloat (`worker.py:1210, 1373, 1526-1541, 2708`):** On `coalesce_summaries_per_tick=True` (`free`/`proxy`), when a join/edit/consolidation touches a multi-article/multi-outlet cluster, update metrics/geo/consensus and set `cluster.summary_status = "pending_llm"` *without* calling `apply_cluster_summary_and_emit(allow_llm=False)` to append an extractive `ClusterRevision`! Only insert `rev 1` extractive initially on brand-new singleton clusters (`summary_status = "extractive_only"`).
- **Persist queue outcomes (`worker.py:1797-2119`):** Drain `claim_pending_summary_clusters` alongside tick `dirty_summary_clusters`, setting `summary_status="llm_ready"` on success and releasing missed/errored/budget-skipped clusters back to `"pending_llm"` (or `"failed"` once `summary_attempts >= 3`). Increment telemetry `failed` when `synth is None` (`1957-1962`).
- **Revision locking & novelty fix (`summarizer.py:604-647, 1745-1803`):** Acquire `SELECT id FROM news_clusters WHERE id = :cid FOR UPDATE` before computing `max(revision_no) + 1`, never mutate rev 1 if `db_max_rev > 1`, and store `last_revised_max_update_count` on `NewsCluster` so `has_material_fact_diff` only fires when `max(art.update_count) > cluster.last_revised_max_update_count` (plus preserve `minhash_sig` check cleanly).

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd backend && uv run python -m pytest tests/test_worker_coalescing.py tests/test_citations_and_trace.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add backend/app/worker.py backend/app/pipeline/summarizer.py backend/tests/test_worker_coalescing.py backend/tests/test_citations_and_trace.py
git commit -m "fix(summarizer): resolve C3 single-outlet drop, eliminate extractive revision bloat, and lock revision_no"
```

---

### Task 3: Typed LLM Error Classifier, `asyncio.Lock` Token-Bucket Pacing & Dynamic Output Tokens

**Files:**
- Modify: `backend/app/pipeline/llm_utils.py:75-929`
- Modify: `backend/app/pipeline/llm_profiles.py:224-226`
- Modify: `backend/app/config.py:153-163`
- Modify: `backend/app/pipeline/summarizer.py:1110-1157,1367-1376`
- Modify: `backend/app/worker.py:1916-1951,2103-2118`
- Test: `backend/tests/test_llm_profiles.py`, `backend/tests/test_llm_resilience.py`

**Interfaces:**
- Consumes: `classify_llm_error`, `acquire_model_slot`, `record_model_error`, `record_model_success`.
- Produces: `acquire_model_slot(...) -> str | None` returning a unique slot token ID passed to `reconcile_model_slot(model: str, slot_id: str, actual_tokens: int | None = None)`.

- [ ] **Step 1: Write the failing tests in `backend/tests/test_llm_profiles.py` and `backend/tests/test_llm_resilience.py`**

```python
def test_classify_llm_error_ignores_429_inside_model_response_id():
    from pydantic import ValidationError
    from app.pipeline.llm_utils import classify_llm_error

    # Simulate InstructorRetryException wrapping ValidationError + ModelResponse(id='chatcmpl-1797460511429-gxr4oo')
    class FakeRespErr(Exception):
        status_code = None
    err = FakeRespErr("ValidationError: ModelResponse(id='chatcmpl-1797460511429-gxr4oo') missing field")
    classified = classify_llm_error(err)
    assert classified.kind != "rate_limit"


@pytest.mark.asyncio
async def test_concurrent_cooldown_updates_are_monotonic_and_locked():
    # Six concurrent tasks must serialize slot reservations via asyncio.Lock,
    # never overwrite a longer cooldown with a shorter timestamp, and add jitter on wakeup.
    ...
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd backend && uv run python -m pytest tests/test_llm_profiles.py tests/test_llm_resilience.py -k "ignores_429_inside or monotonic_and_locked" -v`
Expected: FAIL

- [ ] **Step 3: Implement typed error handling, `asyncio.Lock` token-bucket pacing, and dynamic token budgets**
- **`llm_utils.py`:**
  - Inspect `getattr(exc, "status_code", None)`, `litellm` exception types (`RateLimitError`, `ServiceUnavailableError`, `NotFoundError`, `Timeout`), and `instructor.exceptions.InstructorRetryException` / `pydantic.ValidationError` directly. Do **NOT** match unanchored `"429"`/`"503"`/`"not_found"` substrings against serialized `ModelResponse` bodies/IDs (`_extract_error_text` should strip `ModelResponse(...)` metadata). Put `ValidationError` / `IncompleteOutputException` into `kind="schema"` with **zero** provider-wide 120s cooldown.
  - Guard `_model_consecutive_failures`, `_model_cooldown_until`, `_model_request_window`, and `_model_rpd_calls` under an `asyncio.Lock` (`_STATE_LOCK`), key `_WindowEntry` by unique `slot_id` (fixing FIFO mismatch), update `_model_cooldown_until[m] = max(prev, new_until)`, forbid stale successes (`request_started_at < cooldown_set_at`) from clearing active cooldowns, prevent PT-midnight `hydrate_model_quota_state` from wiping active cooldowns, and add decorrelated jitter (`random.uniform(0.15, 0.85)`) on wakeup in `select_or_wait_candidates_for_task`.
- **`llm_profiles.py` / `config.py` / `summarizer.py` / `worker.py`:**
  - Compute `max_tokens = min(16384, max(2048, len(batch) * 1400))` on `proxy` regardless of env overrides, only bisect batches on `max_tokens`/JSON-schema truncation (NOT on `429`/`503`/`Timeout`, avoiding `2N-1` cascade), persist `not_found` (404) parks alongside `daily_quota` (`1110`, `1367`), and commit LLM usage/exhaustion ledger writes in an isolated short session/savepoint so cluster commit rollbacks never erase spend telemetry (`worker.py:1916-1951`).

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd backend && uv run python -m pytest tests/test_llm_profiles.py tests/test_llm_resilience.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add backend/app/pipeline/llm_utils.py backend/app/pipeline/llm_profiles.py backend/app/config.py backend/app/pipeline/summarizer.py backend/app/worker.py backend/tests/test_llm_profiles.py backend/tests/test_llm_resilience.py
git commit -m "fix(llm): use typed error classification, asyncio.Lock pacing with jitter, and isolated usage commits"
```

---

### Task 4: Safe Batch Keys (`c_<hex8>` / `e_<hex8>`), `extra="forbid"`, Canonical `[Outlet]` Citations & Quote Alignment

**Files:**
- Modify: `backend/app/pipeline/summarizer.py:67-105,214-254,763-911,1170-1249`
- Modify: `backend/app/pipeline/developing_events.py:107-125,585-658,886-906`
- Test: `backend/tests/test_llm_batch_efficiency.py`, `backend/tests/test_citations_and_trace.py`

**Interfaces:**
- Consumes: `normalize_bangla` (`normalize.py:213`), `SummarySourceSnapshot` (`summarizer.py:108`).
- Produces: Canonical `normalize_citation_brackets(...)` mapping EN/BN/nukta-variant outlet names to expected language, and normalized `_select_verbatim_quote(...)`.

- [ ] **Step 1: Write the failing tests in `backend/tests/test_llm_batch_efficiency.py` and `backend/tests/test_citations_and_trace.py`**

```python
def test_batch_schema_rejects_wrong_wrapper_and_uses_hex_keys():
    from pydantic import ValidationError
    from app.pipeline.summarizer import _LlmClusterSummaryBatch

    with pytest.raises(ValidationError):
        _LlmClusterSummaryBatch.model_validate({"summaries": []})  # extra="forbid" + min_length=1


def test_normalize_citation_brackets_maps_english_and_nukta_outlets_in_bangla():
    from app.pipeline.summarizer import SummarySourceSnapshot, normalize_citation_brackets

    sources = [SummarySourceSnapshot(article_id=uuid4(), outlet_id="prothom-alo", outlet_name_en="Prothom Alo", outlet_name_bn="প্রথম আলো", title="t", body="b", published_time=datetime.now(UTC), language="bn", body_quality="full")]
    out = normalize_citation_brackets("আগুন নিয়ন্ত্রণে এসেছে [Prothom Alo]।", sources=sources, target_lang="bn")
    assert "[প্রথম আলো]" in out
    assert "এসেছে ।" not in out
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd backend && uv run python -m pytest tests/test_llm_batch_efficiency.py tests/test_citations_and_trace.py -k "rejects_wrong_wrapper or maps_english_and_nukta" -v`
Expected: FAIL

- [ ] **Step 3: Implement hardened batch schemas, hex keys, citation canonicalization, and fuzzy quote matching**
- Replace `"0".."N-1"` batch keys with `f"c_{item.cluster_id.hex[:8]}"` in `summarizer.py` and `f"e_{item.event_id.hex[:8]}"` in `developing_events.py`, set `model_config = ConfigDict(extra="forbid")` + `items: list[...] = Field(min_length=1)` on both batch models so wrong wrappers raise `ValidationError` and trigger bisect/retry cleanly.
- Build a per-cluster `alias_to_canonical` map (`outlet_id`, `outlet_name_en.lower()`, `normalize_bangla(outlet_name_bn)`) and split multi-outlet brackets on `,`, `;`, and `&` in `normalize_citation_brackets`, mapping valid cross-language outlet tags cleanly to `[outlet_name_bn]` / `[outlet_name_en]` without stripping them into dangling spaces.
- Clarify `supporting_quotes` key rule (`outlet_id`) in the prompt while allowing fallback lookup by `alias_to_canonical` in `_build_synthesis_result_from_parsed` (`865`), normalize Bangla/whitespace/digits when matching `raw_quote` inside `cand.body` (`250, 876`), and add negative lookbehind for `Dr.`/`মো.`/`ড.`/`মি.` in `_SENTENCE_SPLIT_RE` (`67, 241`).

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd backend && uv run python -m pytest tests/test_llm_batch_efficiency.py tests/test_citations_and_trace.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add backend/app/pipeline/summarizer.py backend/app/pipeline/developing_events.py backend/tests/test_llm_batch_efficiency.py backend/tests/test_citations_and_trace.py
git commit -m "fix(summarizer): enforce hex batch keys, extra=forbid, canonical EN/BN citations, and normalized quote alignment"
```

---

### Task 5: Harden `on_synthesis` Low-Confidence Verification Invariants

**Files:**
- Modify: `backend/app/worker.py:264-352,1647-1651`
- Modify: `backend/app/pipeline/summarizer.py:1833-1846`
- Test: `backend/tests/test_worker_integration.py`

**Interfaces:**
- Consumes: `apply_llm_low_confidence_verification`, `apply_cluster_summary_and_emit`.
- Produces: Ghost-pin-safe `cluster_removed` emission on `previous_district_id != cluster.district_id` and guarded geo/category updates.

- [ ] **Step 1: Write the failing test in `backend/tests/test_worker_integration.py`**

```python
@pytest.mark.asyncio
async def test_on_synthesis_district_change_emits_cluster_removed_and_respects_national_guard():
    # Moving district_id A -> B must emit cluster_removed for district:A;
    # >=3-district generalized National clusters and foreign-subject clusters must not re-localize;
    # Exact precision must not downgrade via ambiguous_upazilas; "health" must not overwrite category.
    ...
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd backend && uv run python -m pytest tests/test_worker_integration.py -k "on_synthesis_district_change" -v`
Expected: FAIL

- [ ] **Step 3: Implement `on_synthesis` invariants and `previous_district_id` SSE eviction**
- In `worker.py:264-352`: skip re-geocoding if cluster has `>= 3` distinct `mentioned_district_ids` or foreign-subject provenance; forbid downgrading `location_precision == "Exact"` via `ambiguous_upazilas`; reject `"health"` LLM category overrides; update `mentioned_district_ids` and `is_travel_alert` whenever location/category changes; pass `body_quality` snippet cap and citing article's `published_time` for relative time phrases.
- In `summarizer.py:1833-1846`: emit `cluster_removed` for `previous_district_id` whenever `previous_district_id is not None and previous_district_id != cluster.district_id`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd backend && uv run python -m pytest tests/test_worker_integration.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add backend/app/worker.py backend/app/pipeline/summarizer.py backend/tests/test_worker_integration.py
git commit -m "fix(summarizer): enforce on_synthesis geo/category invariants and emit cluster_removed on district changes"
```
