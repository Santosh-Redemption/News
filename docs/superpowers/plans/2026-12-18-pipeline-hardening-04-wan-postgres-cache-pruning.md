# Pipeline Hardening 04: WAN Postgres Performance, `halfvec` Partitioning, Atomic Cache & Pruning Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Cut Azure WAN processing latency from `~1.52s/article` (`6m26s` for `254` articles) down by an order of magnitude, cut `news_clusters` HNSW RAM/disk by ~50% on the `1 GiB RAM` Azure VM while enabling PostgreSQL HOT updates, fix `idle in transaction` & chunk failure losses, make local `.npz` caching atomic without SQLite WAL overhead, and protect active multi-day clusters and mock pins from 72h/30d pruning corruption.

**Architecture:** Vertically partition `news_cluster_vectors(cluster_id PK, centroid_embedding halfvec(1024), title_centroid_embedding halfvec(1024))` via Alembic `0015` (`down_revision = "0014"`) using `pgvector` `HALFVEC(1024)` + `halfvec_cosine_ops` HNSW indexes, add `updated_at` trigger + prune/FK indexes, split `run_pipeline_once` into short stage-scoped Unit-of-Work sessions with `idle_in_transaction_session_timeout = '60s'` and `UNNEST` / multi-row bulk DB writes, bundle manifest+SHA256 inside a single `fsync`+`os.replace` `.npz` cache with capacity-doubling NumPy buffers, and gate pruning on `COALESCE(cluster.last_article_time, article.published_time)`.

**Tech Stack:** Python 3.12, PostgreSQL 17 (`pgvector 0.8.1`, `HALFVEC`), SQLAlchemy 2.0 (`asyncpg`), Alembic (`0015`), NumPy, Textual, `pytest`, `ruff`.

**Spec:** [news_worker_pipeline_audit.md](file:///home/bad/.gemini/antigravity/brain/febd642c-ee2c-4af2-9f67-de5fbe6100cc/news_worker_pipeline_audit.md) (C5, Stage 3 #5–#6, #10, Stage 8, Stage 9) & [news_pipeline_best_practices.md](file:///home/bad/.gemini/antigravity/brain/febd642c-ee2c-4af2-9f67-de5fbe6100cc/news_pipeline_best_practices.md) (Playbooks 7 & 8).

## Global Constraints
- Python 3.12; `cd backend && uv run ruff check . && uv run python -m pytest -v` must pass after every task.
- Zero ML/ONNX/Textual imports in `app.main`.
- Zero changes to `/home/bad/Documents/Labs/Hackathon/master_plan/contracts/news_map/*` or Contract v2.6 JSON response shapes.
- Worker RSS `< 3.5 GB`; Azure `vm-db` is `1 GiB RAM`; zero new external services; keep single-file atomic `.npz` cache (no SQLite WAL migration); 100% offline `pytest` green.
- Alembic chain: `0014` → `0015` (this plan).

## Review Focus
1. Updating `news_clusters` summaries, counts, or `corroboration_index` must NEVER touch `news_cluster_vectors` HNSW indexes (preserving PostgreSQL HOT updates and keeping HNSW RAM halved via `halfvec(1024)`).
2. Zero DB transactions may remain `idle in transaction` during HTTP feed polling (`ingest.py`), BGE-M3 CPU encoding, or LLM network calls, and transient chunk commit errors must retry (`transient_error`, `max_attempts=3`) instead of permanently failing 20 articles.
3. Single-file `.npz` cache writes must embed the metadata manifest + SHA-256 vector digest, call `os.fsync` before `os.replace`, skip rewriting unchanged ticks, and never trigger `np.stack()` per article on the event loop.
4. `prune_stale_storage` must NOT wipe `body`/`embeddings`/`minhash_sig` on articles belonging to clusters active within `72h` (`COALESCE(cluster.last_article_time, article.published_time) >= now - 72h`), nor wipe `is_seeded_mock=True` cluster vectors at 30d.
5. An unhandled exception on daemon boot or manual `trigger_event`, or a concurrent manual `r` alert trigger, must NEVER crash `run_daemon` or collide on `uq_alerts_source_external`.

---

## File Structure Overview
- Create: `backend/alembic/versions/0015_halfvec_vertical_partition_and_indexes.py`
- Modify: `backend/app/db/models.py` (`NewsClusterVector`, `NewsArticle.pipeline_status` `'transient_error'`/`retry_count`)
- Modify: `backend/app/db/session.py` (worker `pool_size=4, max_overflow=4`, `idle_in_transaction_session_timeout='60s'`)
- Modify: `backend/app/db/repositories.py` (join `NewsClusterVector` on vector reads, `defer` heavy cols in `list_clusters_articles_bulk`, bulk upsert helpers)
- Modify: `backend/app/api/events.py` (`defer` heavy cols on `NewsArticle` query at `182-193`)
- Modify: `backend/app/pipeline/ingest.py` (bulk multi-row `INSERT ... ON CONFLICT DO NOTHING RETURNING` in `poll_due_outlets`)
- Modify: `backend/app/pipeline/dedup_cluster.py` (join `NewsClusterVector`, single-file atomic `.npz` + `fsync` + digest, capacity-doubling NumPy buffers, `<8`-pending sync, bounded `WireDedupIndex` lookback, `np.isfinite` & PyTorch/ONNX guards)
- Modify: `backend/app/pipeline/developing_events.py` (read `NewsClusterVector`, defer blobs)
- Modify: `backend/app/worker.py` (stage-scoped short Unit-of-Work sessions, chunked bulk `UNNEST` / preloaded consensus, bulk `_mark_articles_failed_safe`, activity-aware pruning, boot/trigger `try/except`, `_get_alert_pipeline_lock`)
- Modify: `backend/app/worker_telemetry.py` & `backend/app/worker_tui.py` (bounded `deque` / row caps for 17h+ daemon RSS)
- Tests: `backend/tests/{test_storage_pruning.py,test_db_session_resilience.py,test_worker_perf_optimizations.py,test_worker_efficiency.py,test_worker_tui.py,test_worker_alerts_integration.py}`

---

### Task 1: Alembic `0015_halfvec_vertical_partition_and_indexes.py` (`HALFVEC(1024)` + HOT Updates)

**Files:**
- Create: `backend/alembic/versions/0015_halfvec_vertical_partition_and_indexes.py`
- Modify: `backend/app/db/models.py:466-625`
- Modify: `backend/app/db/session.py:19-40,58-126`
- Modify: `backend/app/db/repositories.py:293-328`
- Modify: `backend/app/api/events.py:182-193`
- Modify: `backend/app/pipeline/dedup_cluster.py:1395-1940`
- Modify: `backend/app/pipeline/developing_events.py:1986-2007`
- Test: `backend/tests/test_storage_pruning.py`, `backend/tests/test_db_session_resilience.py`

**Interfaces:**
- Consumes: `NewsCluster`, `NewsArticle` (`app/db/models.py`), `HALFVEC` (`pgvector.sqlalchemy`).
- Produces: `NewsClusterVector` ORM model (`news_cluster_vectors` table with `halfvec(1024)` HNSW indexes) and `NewsArticle.retry_count` + `'transient_error'` status.

- [ ] **Step 1: Write the failing tests in `backend/tests/test_storage_pruning.py` and `backend/tests/test_db_session_resilience.py`**

```python
def test_news_cluster_vectors_uses_halfvec_and_separate_table():
    from pgvector.sqlalchemy import HALFVEC
    from app.db.models import NewsClusterVector

    assert NewsClusterVector.__tablename__ == "news_cluster_vectors"
    assert isinstance(NewsClusterVector.__table__.c.centroid_embedding.type, HALFVEC)


@pytest.mark.asyncio
async def test_worker_session_sets_idle_in_transaction_timeout(db_session):
    row = (await db_session.execute(text("SHOW idle_in_transaction_session_timeout"))).scalar_one()
    assert row != "0"
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd backend && uv run python -m pytest tests/test_storage_pruning.py tests/test_db_session_resilience.py -k "uses_halfvec or idle_in_transaction_timeout" -v`
Expected: FAIL

- [ ] **Step 3: Create migration `0015`, add `NewsClusterVector`, update readers/writers, and harden `session.py`**
- Migration `0015_halfvec_vertical_partition_and_indexes.py` (`down_revision = "0014"`):
  - Create `news_cluster_vectors(cluster_id UUID PRIMARY KEY REFERENCES news_clusters(id) ON DELETE CASCADE, centroid_embedding halfvec(1024), title_centroid_embedding halfvec(1024), updated_at TIMESTAMPTZ NOT NULL DEFAULT now())`.
  - Backfill from `news_clusters` (`INSERT INTO news_cluster_vectors ... SELECT id, centroid_embedding::halfvec(1024), title_centroid_embedding::halfvec(1024), updated_at FROM news_clusters WHERE centroid_embedding IS NOT NULL OR title_centroid_embedding IS NOT NULL`).
  - Create `ix_cluster_vectors_centroid_hnsw` and `ix_cluster_vectors_title_hnsw` using `halfvec_cosine_ops` (`m = 16, ef_construction = 64`), drop old `float32` HNSW indexes on `news_clusters` (`idx_clusters_centroid_hnsw`, `idx_clusters_title_centroid_hnsw`), and NULL legacy `news_clusters.centroid_embedding` / `title_centroid_embedding` columns (kept nullable for zero-breakage transition, removed from hot updates).
  - Add `updated_at` trigger on `news_clusters` + `news_cluster_vectors`, `ix_news_articles_duplicate_of` (`WHERE duplicate_of_article_id IS NOT NULL`), `ix_realtime_outbox_created_at`, `ix_news_articles_prune_completed` (`(published_time) WHERE pipeline_status = 'completed'`), and extend `ck_news_articles_pipeline_status` to allow `'transient_error'` + `retry_count INTEGER NOT NULL DEFAULT 0`.
- Update vector readers/writers (`dedup_cluster.py`, `developing_events.py`, `worker.py`) to upsert/read `NewsClusterVector` (`halfvec(1024)`), defer heavy `NewsArticle` blobs in `list_clusters_articles_bulk` (`repositories.py:315-320`) and `api/events.py:182-193`, and configure `session.py` (`pool_size=4, max_overflow=4` + `idle_in_transaction_session_timeout = '60s'` on connect).

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd backend && uv run alembic upgrade head && uv run python -m pytest tests/test_storage_pruning.py tests/test_db_session_resilience.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add backend/alembic/versions/0015_halfvec_vertical_partition_and_indexes.py backend/app/db/models.py backend/app/db/session.py backend/app/db/repositories.py backend/app/api/events.py backend/app/pipeline/dedup_cluster.py backend/app/pipeline/developing_events.py backend/tests/test_storage_pruning.py backend/tests/test_db_session_resilience.py
git commit -m "perf(db): vertically partition halfvec(1024) cluster vectors for HOT updates and add prune/FK indexes (0015)"
```

---

### Task 2: Short Unit-of-Work Sessions & `asyncpg` Bulk / `UNNEST` WAN Batching

**Files:**
- Modify: `backend/app/pipeline/ingest.py:1792-1846`
- Modify: `backend/app/db/repositories.py`
- Modify: `backend/app/worker.py:2966-3030,3289-4165`
- Test: `backend/tests/test_worker_perf_optimizations.py`, `backend/tests/test_worker_efficiency.py`

**Interfaces:**
- Consumes: `poll_due_outlets`, `_commit_article_chunk`, `_mark_articles_failed_safe`, `_run_pipeline_once_unlocked`.
- Produces: Stage-scoped short DB transactions + bulk `pg_insert` article ingestion + `transient_error` chunk retry (`max_attempts=3`).

- [ ] **Step 1: Write the failing tests in `backend/tests/test_worker_perf_optimizations.py` and `backend/tests/test_worker_efficiency.py`**

```python
@pytest.mark.asyncio
async def test_poll_due_outlets_batches_article_inserts_in_bulk(monkeypatch):
    # Inserting 25 new articles across outlets must execute <= 2 bulk INSERT statements, not 25 sequential inserts.
    ...


@pytest.mark.asyncio
async def test_commit_article_chunk_marks_transient_error_and_retries_up_to_3_times(db_session):
    # Transient DB error marks chunk 'transient_error' (retry_count += 1); pending_stmt picks it back up (< 3)
    # and only marks 'failed' after retry_count >= 3.
    ...
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd backend && uv run python -m pytest tests/test_worker_perf_optimizations.py tests/test_worker_efficiency.py -k "batches_article_inserts or marks_transient_error" -v`
Expected: FAIL

- [ ] **Step 3: Implement short Unit-of-Work sessions, bulk inserts, and `UNNEST` / preloaded chunk commits**
- `ingest.py:1792-1846`: chunk all `new_articles` and `filtered_tombstones` into batched multi-row `pg_insert(NewsArticle).values(rows).on_conflict_do_nothing(index_elements=['url']).returning(NewsArticle.id, NewsArticle.url)` calls (chunks of `200`, cutting `250` WAN RTs to `2`).
- `worker.py`:
  - Split `_run_pipeline_once_unlocked` (`3289-4165`) into **short-lived `AsyncSessionLocal()` units**: (1) poll & bulk insert → commit & close before HTTP/ML; (2) read pending batch (`defer(raw_html_zstd)`) & sync `ClusterVectorIndex` → close before `BgeM3Embedder` CPU encoding; (3) process 20-article chunks with preloaded cluster/revision snapshots (single flush/commit per chunk + `session.expunge_all()`); (4) coalesced LLM summaries (compute LLM outside session, commit batch via `UNNEST` / chunk); (5) developing events + pruning. Zero sessions held `idle in transaction` across HTTP/ML/LLM!
  - Update `_mark_articles_failed_safe` (`2966-2979`) to execute **one** bulk `UPDATE news_articles SET pipeline_status = CASE WHEN retry_count + 1 >= 3 THEN 'failed' ELSE 'transient_error' END, retry_count = retry_count + 1 WHERE id = ANY(:ids)` and include `'transient_error'` in `pending_stmt` (`3374`).

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd backend && uv run python -m pytest tests/test_worker_perf_optimizations.py tests/test_worker_efficiency.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add backend/app/pipeline/ingest.py backend/app/db/repositories.py backend/app/worker.py backend/tests/test_worker_perf_optimizations.py backend/tests/test_worker_efficiency.py
git commit -m "perf(worker): decouple short DB sessions from HTTP/ML/LLM I/O and bulk-batch WAN writes"
```

---

### Task 3: Single-File Atomic `.npz` Vector Cache, Capacity-Doubling Buffers & Bounded `WireDedupIndex`

**Files:**
- Modify: `backend/app/pipeline/dedup_cluster.py:165-257,386-400,723-1141,2044-2058`
- Modify: `backend/app/worker.py:3392-3449,3659,3934,4137-4162`
- Test: `backend/tests/test_worker_perf_optimizations.py`

**Interfaces:**
- Consumes: `ClusterVectorIndex`, `WireDedupIndex`, `BgeM3Embedder`.
- Produces: Single-file atomic `ClusterVectorIndex.save_cache` (`meta_json` + `sha256` embedded inside `.npz`, `os.fsync` + `os.replace`) and capacity-doubling `_body_mat`/`_title_mat`.

- [ ] **Step 1: Write the failing tests in `backend/tests/test_worker_perf_optimizations.py`**

```python
def test_cluster_vector_index_single_file_atomic_cache_detects_digest_mismatch(tmp_path):
    from app.pipeline.dedup_cluster import ClusterVectorIndex
    # Corrupting vectors or dropping metadata inside .npz must fail SHA-256 verification and trigger clean rebuild.
    ...


def test_cluster_vector_index_does_not_restack_full_matrix_on_every_upsert():
    # Capacity-doubling buffer appends/updates rows in-place without calling np.stack across N entries per upsert.
    ...
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd backend && uv run python -m pytest tests/test_worker_perf_optimizations.py -k "atomic_cache_detects or does_not_restack" -v`
Expected: FAIL

- [ ] **Step 3: Implement single-file atomic `.npz` cache, capacity-doubling matrices, and bounded `WireDedupIndex`**
- `dedup_cluster.py`:
  - Embed `meta_json` (UTF-8 bytes) and `vectors_sha256` inside the **single** `.npz` archive (`cache_path`), call `f.flush(); os.fsync(f.fileno())` before `os.replace(tmp_path, cache_path)`, verify `vectors_sha256` + `shape[0] == len(meta)` on load, and skip `save_cache()` when `index.generation` is unchanged (`worker.py:4154`).
  - Expand `sync_recent()` manifest to include `published_time`, `mentioned_district_ids`, `cluster_languages`, `summary_en`/`summary_bn` hashes (powered by migration `0015`'s `updated_at` trigger) AND run `sync_recent()` on `< 8` pending ticks too when `shared_cluster_index` is alive (`worker.py:3659, 3934`), eliminating 48–96h full-vector WAN downloads on small ticks.
  - Pre-allocate `_body_mat` and `_title_mat` with `2x` capacity doubling (removing duplicate `body_vec`/`title_vec` copies on `_ClusterIndexEntry`), eliminate per-article `np.stack()` inside `_ensure_matrices()`, add `np.isfinite()` guards in `_encode_onnx`, `cosine_similarity`, `update_centroid`, and `_compute_mean_centroid`, and configure `local_files_only=True` fallback + `batch_size=8` + bounded `intra_op_num_threads` on `BgeM3Embedder`.
- `worker.py:3392-3449`: clamp `WireDedupIndex` SQL preload lower bound to `max(earliest_pub, now_utc - timedelta(days=7)) - timedelta(hours=48)` with `minhash_sig != b""`, `defer` unused `body_norm` after building `fourgrams`, and remove dead `staged_lsh_ops`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd backend && uv run python -m pytest tests/test_worker_perf_optimizations.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add backend/app/pipeline/dedup_cluster.py backend/app/worker.py backend/tests/test_worker_perf_optimizations.py
git commit -m "perf(vectors): single-file fsync atomic npz cache, 2x capacity-doubling matrices, and bounded LSH preload"
```

---

### Task 4: Activity-Aware Pruning (`COALESCE(last_article_time, published_time)`) & Mock Protection

**Files:**
- Modify: `backend/app/worker.py:2770-2870`
- Test: `backend/tests/test_storage_pruning.py`

**Interfaces:**
- Consumes: `prune_stale_storage(session: AsyncSession, *, now_utc: datetime | None = None) -> dict[str, int]`.
- Produces: Cluster-activity-aware 72h article pruning and `is_seeded_mock`-safe 30d vector pruning.

- [ ] **Step 1: Write the failing test in `backend/tests/test_storage_pruning.py`**

```python
@pytest.mark.asyncio
async def test_prune_stale_storage_protects_active_multiday_clusters_and_seeded_mocks(db_session):
    from app.worker import prune_stale_storage
    # 1. Article published >72h ago inside a cluster with last_article_time within 12h must keep body & embeddings.
    # 2. Freshly ingested backfill (published >72h, created_at < 24h) must keep body & embeddings.
    # 3. Cluster with is_seeded_mock=True and published_time >30d must keep NewsClusterVector rows.
    ...
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd backend && uv run python -m pytest tests/test_storage_pruning.py -k "protects_active_multiday" -v`
Expected: FAIL

- [ ] **Step 3: Implement activity-aware pruning and mock/event vector protection in `worker.py:2770-2870`**
- Update the 72h `NewsArticle` payload wipe (`2792-2812`) to require BOTH `NewsArticle.created_at < cutoff` (`24h` grace for backfills) AND `NOT EXISTS` / `COALESCE(NewsCluster.last_article_time, NewsCluster.published_time, NewsArticle.published_time) < cutoff`.
- Update the 30d vector prune (`2818-2828`) to prune `NewsClusterVector` rows only where `NewsCluster.is_seeded_mock.is_(False)`, `COALESCE(NewsCluster.last_article_time, NewsCluster.published_time) < cluster_cutoff`, and `NewsCluster.developing_event_id IS NULL` (or attached event `status == 'archived'`).

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd backend && uv run python -m pytest tests/test_storage_pruning.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add backend/app/worker.py backend/tests/test_storage_pruning.py
git commit -m "fix(pruning): protect active multi-day cluster articles, recent backfills, and seeded mock vectors"
```

---

### Task 5: Daemon Crash Guards, Alert Pipeline Lock & Bounded TUI/Telemetry Memory

**Files:**
- Modify: `backend/app/worker.py:2871-2965,4179,4350-4554`
- Modify: `backend/app/worker_telemetry.py:234,306,330-353`
- Modify: `backend/app/worker_tui.py:536,593,634,746-758,1244`
- Test: `backend/tests/test_worker_tui.py`, `backend/tests/test_worker_alerts_integration.py`

**Interfaces:**
- Consumes: `run_daemon`, `run_alert_pipeline_once`, `SummaryCollector`.
- Produces: `_get_alert_pipeline_lock()`, resilient boot/trigger loops, and bounded telemetry/TUI ring buffers.

- [ ] **Step 1: Write the failing tests in `backend/tests/test_worker_alerts_integration.py` and `backend/tests/test_worker_tui.py`**

```python
@pytest.mark.asyncio
async def test_run_daemon_survives_boot_and_trigger_exceptions(monkeypatch):
    # Boot pass raising RuntimeError must be logged and scheduler must still start cleanly.
    ...


def test_summary_collector_caps_failed_outlets_and_warnings():
    from app.worker_telemetry import SummaryCollector
    # Pushing 5,000 failed_outlets & 5,000 warnings must remain bounded (<= 200 failed_outlets, <= 1,000 warnings, <= 4KB tracebacks).
    ...
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd backend && uv run python -m pytest tests/test_worker_alerts_integration.py tests/test_worker_tui.py -k "survives_boot or caps_failed_outlets" -v`
Expected: FAIL

- [ ] **Step 3: Implement boot/trigger exception guards, alert lock & bounded TUI/telemetry buffers**
- `worker.py`: wrap boot initial passes (`4454-4465`) and manual `trigger_event` (`4538-4550`) in `try/except Exception` logging without crashing the daemon; skip `_reschedule_after_finish("news_pipeline_tick")` (`4550`) when `news_lock.locked()` skipped execution; add `_get_alert_pipeline_lock()` inside `run_alert_pipeline_once` (`2871`) so manual `r` cannot collide with scheduled `alert_pipeline_tick` on `uq_alerts_source_external`.
- `worker_telemetry.py` & `worker_tui.py`: bound `failed_outlets` to `200`, `warnings_and_errors` to `deque(maxlen=1000)` with `4096`-char traceback cap, `_live_entries` / `RichLog`s to `2,000` lines, and `ticks-table` to `200` rows.

- [ ] **Step 4: Run full verification suite (lint, tests, and `app.main` ML/TUI isolation)**

Run: `cd backend && uv run ruff check . && uv run python -m pytest -v && uv run python -c "import sys, app.main; assert not [m for m in ('torch','transformers','sentence_transformers','gliner','onnxruntime','onnx','textual') if m in sys.modules]; print('ML-free & TUI-free OK')"`
Expected: PASS (0 lint errors, all pytest green, `ML-free & TUI-free OK`).

- [ ] **Step 5: Commit**

```bash
git add backend/app/worker.py backend/app/worker_telemetry.py backend/app/worker_tui.py backend/tests/test_worker_tui.py backend/tests/test_worker_alerts_integration.py
git commit -m "fix(daemon): guard boot/trigger exceptions, serialize alert passes, and bound TUI/telemetry memory"
```
