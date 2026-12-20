# Worker Shutdown & Restart Resilience Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Ensure `app.worker` (headless `--no-tui`, interactive `--tui`, and `--once`) shuts down cleanly on `SIGINT`/`SIGTERM`/`q` without corrupting or stranding DB/cache state, prevents accidental multi-process races, and resumes seamlessly from persisted state on restart.

**Architecture:** Zero schema migrations. Fix summary-queue claim/release semantics and add startup orphan recovery under a Postgres session-level advisory lock (`AUTOCOMMIT` connection with keepalive); replace fire-and-forget daemon/TUI exits with tracked task cancellation and bounded drain prior to `engine.dispose()`; recover tick-local summary/consolidation metadata from existing DB columns (`article_cls_confidence`, `ClusterRevision`, recent `updated_at`); and drain due `feed_frontier` rows immediately on restart without prematurely re-polling RSS feeds.

**Tech Stack:** Python 3.12, asyncio, SQLAlchemy 2 (asyncpg), APScheduler (`AsyncIOScheduler`), Textual (`WorkerTuiApp`), PostgreSQL 16 (advisory locks, `FOR UPDATE SKIP LOCKED`), pytest + pytest-asyncio.

**Spec:** Stop/restart audit and live 5-scenario simulation (`Sim A`–`Sim E`) performed 2026-12-20 against ephemeral PostgreSQL database `stop_restart_sim` on `News` HEAD `d20ea9e`.

## Global Constraints

- Zero Alembic schema migrations (all required columns already exist at migration `0015`).
- Never modify `/home/bad/Documents/Labs/Hackathon/master_plan/contracts/news_map/*` (hard freeze).
- Preserve `app.main` zero-ML / zero-Textual import isolation (`test_app_main_isolation_from_textual_and_ml`).
- Never hold a DB transaction open across slow network/LLM I/O or daemon idle sleep (`idle_in_transaction_session_timeout = 60s`).
- All 597 existing tests in `News/backend/tests/` must remain green (updating only the single explicit `"retry_or_fail"` cancellation assertion in `test_worker_coalescing.py`).
- All new/modified Python files must pass `.venv/bin/ruff check`.
- One atomic git commit per task.

## Review Focus

1. **DB session severed/cancelled during `except asyncio.CancelledError` summary release** — releasing claims on shutdown must fall back to a fresh short session if the active session is closed/invalidated, never crashing shutdown or leaving rows stuck `in_progress`. (Pinned in Task 1.)
2. **Non-PostgreSQL dialect or mocked `engine` in unit tests** — `WorkerAdvisoryLock` must no-op cleanly when `engine.dialect.name != "postgresql"`, keeping all unit/mock tests green without live DB dependency. (Pinned in Task 2.)
3. **Double `SIGINT` / double `q` during a stuck drain** — first signal triggers graceful cancel + bounded drain (`10s` daemon / `12s` TUI); second signal breaks out immediately so the operator is never trapped. (Pinned in Task 3.)
4. **Cross-tick single-outlet rev 1 vs. same-tick multi-article extractive rev 1 on DB resume** — cross-tick single-outlet rev 1 (`"Initial report captured from ..."`) MUST still append rev 2 (preserving published revision history), whereas same-tick multi-article extractive rev 1 (`"Updated summary incorporating ..."`) replaces rev 1 in place. (Pinned in Task 4.)
5. **Backoff-delayed (`next_retry_at > now`) or exhausted (`attempts >= 3`) `FeedFrontier` rows on non-due outlets** — must NOT trigger drain-only Phase 2 wakes or spam HTML retries before backoff expires. (Pinned in Task 5.)

---

### File Structure Map

| File | Responsibility |
|---|---|
| `backend/app/db/repositories.py` | Fix stale attempt-3 orphan handling in `claim_pending_summary_clusters`; add `release_orphaned_in_progress_summaries` and `list_outlet_ids_with_due_frontier`. |
| `backend/app/db/worker_lock.py` *(new)* | Focused PostgreSQL session-level `WorkerAdvisoryLock` (`AUTOCOMMIT`, keepalive heartbeat, `WorkerLockBusyError`, non-PG no-op). |
| `backend/app/worker.py` | Add `requeue_cancelled` summary release (batch + sequential); wire `WorkerAdvisoryLock` + startup orphan recovery; tracked cancellable boot/manual/scheduled passes with bounded drain before `engine.dispose()`; chunk-boundary `stop_event` break + `.npz` save on cancel; DB metadata recovery (`max_cls_conf`, `trigger_article_ids`, same-tick extractive rev 1, boot consolidation). |
| `backend/app/worker_tui.py` | Clean 2-stage `action_quit_worker`: 1st `q`/`Ctrl+C` awaits bounded graceful drain + cancel cleanup before `self.exit()`; 2nd `q`/`Ctrl+C` force-exits immediately. |
| `backend/app/pipeline/ingest.py` | Drain active non-due outlets that have due queued `feed_frontier` rows directly in Phase 2 without re-polling RSS or advancing `last_polled_at`/`last_etag`. |
| `backend/tests/test_worker_shutdown_restart.py` *(new)* | Dedicated unit + async lifecycle tests for advisory lock, orphan recovery, headless boot/scheduled shutdown drain, double-signal force stop, chunk-boundary stop, and boot consolidation. |
| `backend/tests/test_worker_coalescing.py` | Update cancelled-claim assertion to `requeue_cancelled`; add sequential-cancel, attempt-3 orphan, and DB-resumed metadata recovery tests. |
| `backend/tests/test_worker_tui.py` | Add tests for `action_quit_worker` graceful cleanup await and 2nd-press force exit. |
| `backend/tests/test_ingest_dedup.py` | Add tests for drain-only Phase 2 frontier recovery, inactive outlet skip, and backoff/exhausted non-wake. |

---

### Task 1: Summary Queue Crash & Cancellation Safety (Finding #3)

**Files:**
- Modify: `backend/app/db/repositories.py:745-835`
- Modify: `backend/app/worker.py:2250-2371, 3172-3565`
- Test: `backend/tests/test_worker_coalescing.py`

**Interfaces:**
- Consumes: `NewsCluster.summary_status`, `NewsCluster.summary_attempts`, `NewsCluster.summary_last_error_at`, `AsyncSessionLocal`.
- Produces:
  - `release_orphaned_in_progress_summaries(session: AsyncSession, *, max_attempts: int = 3) -> int` in `app/db/repositories.py`
  - `claim_pending_summary_clusters(session, *, limit, max_attempts=3, stale_minutes=10, now_utc=None) -> list[UUID]` (stale `in_progress` rows with `summary_attempts >= max_attempts` transitioned to `'failed'` instead of orphaned forever)
  - `_mark_summary_outcome_db(..., outcome: Literal["llm_ready", "retry_or_fail", "budget_skip", "extractive_only", "requeue_cancelled"], ...)` and `_release_summary_outcomes_safe(..., outcome: Literal["retry_or_fail", "budget_skip", "extractive_only", "requeue_cancelled"], ...)` in `app/worker.py`

- [ ] **Step 1: Write failing tests in `backend/tests/test_worker_coalescing.py`**

1. Update line 3053 in `test_coalesced_concurrent_cancelled_error_cancels_tasks_and_releases_claims` to assert `released[0][1] == "requeue_cancelled"`.
2. Add `test_mark_summary_outcome_requeue_cancelled_restores_attempts_without_failing`:
   - Seed/mock row with `summary_status="in_progress"`, `summary_attempts=3` (attempt 3 claimed); call `_mark_summary_outcome_db(..., outcome="requeue_cancelled")`.
   - Assert update sets `summary_status="pending_llm"`, `summary_attempts=2`, `summary_last_error_at=None` (does NOT mark `failed`).
3. Add `test_coalesced_sequential_cancelled_error_releases_unsettled_claims`:
   - Run `_run_coalesced_llm_summaries` with `concurrency=1, batch_items=1` over 2 clusters; cancel while cluster 1's LLM call hangs.
   - Assert `_release_summary_outcomes_safe` is called with both cluster IDs and `outcome="requeue_cancelled"`, and `CancelledError` is re-raised.
4. Add `test_release_summary_outcomes_safe_falls_back_to_fresh_session_on_closed_session`:
   - Pass a session whose `begin_nested()` raises `RuntimeError("closed")`; mock `AsyncSessionLocal` to return a working session.
   - Assert fallback session executes the `"requeue_cancelled"` release and commits.
5. Add `test_claim_pending_summary_clusters_fails_stale_attempt_exhausted_and_reclaims_retryable` and `test_release_orphaned_in_progress_summaries_restores_all_in_progress`:
   - Verify stale `in_progress` row with `summary_attempts == 3` (`max_attempts=3`) is transitioned to `summary_status="failed"` (not left stuck `in_progress`) when `claim_pending_summary_clusters` runs after `stale_minutes`.
   - Verify `release_orphaned_in_progress_summaries(session)` resets `in_progress` rows (`attempts=1 -> 0`, `attempts=3 -> 2`) to `summary_status="pending_llm"`, `summary_last_error_at=None`, returning rowcount.

- [ ] **Step 2: Run targeted tests to verify they fail**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && .venv/bin/pytest tests/test_worker_coalescing.py -k "cancelled_error or requeue_cancelled or orphaned_in_progress or stale_attempt_exhausted or fresh_session" -v`
Expected: FAIL (`ImportError` / assertion failure on `"retry_or_fail"`).

- [ ] **Step 3: Implement repository and worker summary-claim fixes**

1. In `backend/app/db/repositories.py`:
   - At the start of `claim_pending_summary_clusters(...)`, execute a bulk `UPDATE news_clusters SET summary_status = 'failed' WHERE summary_status = 'in_progress' AND summary_last_error_at IS NOT NULL AND summary_last_error_at < :stale_cutoff AND summary_attempts >= :max_attempts` so stale attempt-exhausted rows never orphan forever.
   - Add `async def release_orphaned_in_progress_summaries(session: AsyncSession, *, max_attempts: int = 3) -> int`: runs `UPDATE news_clusters SET summary_status = 'pending_llm', summary_attempts = GREATEST(0, LEAST(summary_attempts, :max_attempts) - 1), summary_last_error_at = NULL WHERE summary_status = 'in_progress'`, flushes, and returns `int(res.rowcount or 0)`.
2. In `backend/app/worker.py`:
   - Add `"requeue_cancelled"` to `_mark_summary_outcome_db` and `_release_summary_outcomes_safe`: when `curr_status in ("in_progress", "pending_llm")`, compute `restored_attempts = max(0, curr_attempts - 1) if curr_status == "in_progress" else curr_attempts`, update `summary_status="pending_llm"`, `summary_attempts=restored_attempts`, `summary_last_error_at=None`.
   - In `_release_summary_outcomes_safe`, if writing on the passed `session` fails (e.g. cancelled/closed connection during shutdown), open a fresh `AsyncSessionLocal()` inside a fallback `try` block to persist the release and commit before logging a warning.
   - In `_run_coalesced_llm_summaries` batch `except asyncio.CancelledError:` (`worker.py:3172-3200`): change `outcome="retry_or_fail"` to `outcome="requeue_cancelled"` (drop `attempts_by_cid` so DB `curr_attempts - 1` is restored accurately).
   - Wrap the sequential loop (`worker.py:3223-3555`) with `settled_seq_cids: set[UUID] = set()` and `except asyncio.CancelledError:` that rolls back if `session.in_transaction()`, calls `_release_summary_outcomes_safe(session, unsettled_cids, outcome="requeue_cancelled", now_utc=now_utc)` for all `cid` in `eligible` not in `settled_seq_cids`, logs warning, and re-raises.

- [ ] **Step 4: Run targeted tests and ruff**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && .venv/bin/pytest tests/test_worker_coalescing.py -v && .venv/bin/ruff check app/db/repositories.py app/worker.py tests/test_worker_coalescing.py`
Expected: All tests in `test_worker_coalescing.py` PASS, `ruff` 0 errors on modified lines.

- [ ] **Step 5: Commit**

```bash
cd /home/bad/Documents/Labs/Hackathon/News
git add backend/app/db/repositories.py backend/app/worker.py backend/tests/test_worker_coalescing.py
git commit -m "fix(worker): release cancelled summary claims without retry burn and prevent attempt-3 orphans"
```

---

### Task 2: Cross-Process Postgres Advisory Lock & Startup Orphan Recovery (Finding #4)

**Files:**
- Create: `backend/app/db/worker_lock.py`
- Modify: `backend/app/worker.py:4415-4434, 4630-4708, 5931-6395`
- Create: `backend/tests/test_worker_shutdown_restart.py`

**Interfaces:**
- Consumes: `engine`, `AsyncSessionLocal` from `app/db/session.py`; `release_orphaned_in_progress_summaries` from `app/db/repositories.py` (Task 1).
- Produces:
  - `NEWS_WORKER_LOCK_KEY: int`, `ALERT_WORKER_LOCK_KEY: int` in `app/db/worker_lock.py`
  - `class WorkerLockBusyError(RuntimeError)` in `app/db/worker_lock.py`
  - `class WorkerAdvisoryLock`: `async def acquire() -> bool`, `async def release() -> None`, async context manager (`__aenter__` raises `WorkerLockBusyError` if busy and `raise_on_busy=True`, else returns `acquired: bool`; `__aexit__` stops heartbeat, runs `pg_advisory_unlock`, closes dedicated connection)
  - `run_pipeline_once(..., advisory_lock_held: bool = False)` and `run_alert_pipeline_once(..., advisory_lock_held: bool = False)` in `app/worker.py`

- [ ] **Step 1: Write failing tests in `backend/tests/test_worker_shutdown_restart.py`**

1. `test_advisory_lock_noops_on_non_postgresql_dialect`:
   - Engine with `dialect.name == "sqlite"` → `WorkerAdvisoryLock(engine=fake_engine, scope="news").acquire()` returns `True`, issues zero SQL, `release()` succeeds cleanly.
2. `test_advisory_lock_uses_autocommit_and_blocks_second_holder`:
   - Fake Postgres engine returning connections where `pg_try_advisory_lock(key)` returns `True` on first holder and `False` on second holder while held, and `True` again after `release()`.
   - Assert connection uses `isolation_level="AUTOCOMMIT"`, `pg_advisory_unlock(key)` is called on exit (including when body raises), and second holder with `raise_on_busy=True` raises `WorkerLockBusyError`.
3. `test_run_daemon_recovers_orphaned_in_progress_summaries_after_acquiring_lock`:
   - Mock `WorkerAdvisoryLock` + `release_orphaned_in_progress_summaries` + fast boot pass; verify `release_orphaned_in_progress_summaries` is called once right after lock acquisition and before boot `run_pipeline_once`, and `run_pipeline_once` receives `advisory_lock_held=True`.
4. `test_run_daemon_raises_busy_when_another_worker_holds_lock_and_main_exits_2`:
   - Mock `WorkerAdvisoryLock` busy; assert `run_daemon` raises `WorkerLockBusyError` without running boot pass, and `main(["--no-tui"])` exits cleanly via `SystemExit(2)`.
5. `test_run_pipeline_once_skips_cleanly_when_advisory_lock_busy`:
   - Call `run_pipeline_once(advisory_lock_held=False)` with busy `WorkerAdvisoryLock`; assert zero-stats dict returned without touching DB sessions.

- [ ] **Step 2: Run targeted tests to verify they fail**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && .venv/bin/pytest tests/test_worker_shutdown_restart.py -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'app.db.worker_lock'`).

- [ ] **Step 3: Implement `backend/app/db/worker_lock.py` and wire into `backend/app/worker.py`**

1. Create `backend/app/db/worker_lock.py`:
   - Define signed 64-bit keys: `NEWS_WORKER_LOCK_KEY = 4_706_333_707_381_047_297` (`0x41504152414A0001`), `ALERT_WORKER_LOCK_KEY = 4_706_333_707_381_047_298` (`0x41504152414A0002`).
   - `WorkerAdvisoryLock(scope: Literal["news", "alerts"], *, engine: AsyncEngine | None = None, heartbeat_interval_s: float = 90.0, raise_on_busy: bool = False)`:
     - On `acquire()`: if `getattr(getattr(target_engine, "dialect", None), "name", None) != "postgresql"`, set `self._acquired = True` and return `True`. Otherwise check out `conn = await target_engine.connect()`, apply `await conn.execution_options(isolation_level="AUTOCOMMIT")`, run `SELECT pg_try_advisory_lock(:key)`. If `False`, close `conn` and raise `WorkerLockBusyError` (if `raise_on_busy`) or return `False`. If `True`, start a lightweight background heartbeat task (`SELECT 1` every `heartbeat_interval_s`, suppressing/logging errors without crashing the lock owner) and return `True`.
     - On `release()`: cancel & await heartbeat task; execute `SELECT pg_advisory_unlock(:key)` inside `try/except Exception` and close `conn` in `finally`.
2. In `backend/app/worker.py`:
   - In `run_daemon(...)`: use `AsyncExitStack` to acquire `WorkerAdvisoryLock("news", raise_on_busy=True)` (unless `alerts_only`) and `WorkerAdvisoryLock("alerts", raise_on_busy=True)` (if `run_alerts or alerts_only`) BEFORE loading models / running boot passes. Immediately after acquiring the `"news"` lock, run `async with AsyncSessionLocal() as rec_sess: recovered = await release_orphaned_in_progress_summaries(rec_sess); await rec_sess.commit()` (logging `INFO` if `recovered > 0`). Pass `advisory_lock_held=True` to all `run_pipeline_once` / `run_alert_pipeline_once` calls inside `run_daemon`.
   - In `run_pipeline_once(..., advisory_lock_held: bool = False)` and `run_alert_pipeline_once(..., advisory_lock_held: bool = False)`: when `not advisory_lock_held`, wrap execution in `WorkerAdvisoryLock(scope, raise_on_busy=False)`; if not acquired, log warning and return empty stats. When `"news"` lock is acquired standalone, run `release_orphaned_in_progress_summaries` before `_run_pipeline_once_unlocked`.
   - In `main(...)` (headless branch): catch `WorkerLockBusyError`, log clean error, and `raise SystemExit(2)`.

- [ ] **Step 4: Run tests and ruff**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && .venv/bin/pytest tests/test_worker_shutdown_restart.py tests/test_worker_efficiency.py tests/test_worker_integration.py -v && .venv/bin/ruff check app/db/worker_lock.py app/worker.py tests/test_worker_shutdown_restart.py`
Expected: All PASS, `ruff` 0 errors.

- [ ] **Step 5: Commit**

```bash
cd /home/bad/Documents/Labs/Hackathon/News
git add backend/app/db/worker_lock.py backend/app/worker.py backend/tests/test_worker_shutdown_restart.py
git commit -m "feat(worker): add Postgres advisory lock and startup recovery of orphaned in_progress summaries"
```

---

### Task 3: Graceful Shutdown, Cancellation, and Bounded Drain in Headless Daemon & TUI (Findings #1 & #2)

**Files:**
- Modify: `backend/app/worker.py:4630-4760, 5340-5865, 5931-6249`
- Modify: `backend/app/worker_tui.py:1711-1725`
- Test: `backend/tests/test_worker_shutdown_restart.py`
- Test: `backend/tests/test_worker_tui.py`

**Interfaces:**
- Consumes: `WorkerAdvisoryLock` (Task 2), `requeue_cancelled` summary release (Task 1).
- Produces:
  - `run_daemon(..., stop_event: asyncio.Event | None = None, trigger_event: asyncio.Event | None = None, shutdown_drain_timeout_s: float = 10.0) -> None`
  - `run_pipeline_once(..., stop_event: asyncio.Event | None = None)`
  - `WorkerTuiApp.action_quit_worker()` (1st press: graceful drain up to `12.0s` + cancel/await `3.0s`; 2nd press: immediate cancel + `0.5s` await + `self.exit()`).

- [ ] **Step 1: Write failing tests in `backend/tests/test_worker_shutdown_restart.py` and `backend/tests/test_worker_tui.py`**

1. In `test_worker_shutdown_restart.py`:
   - `test_run_daemon_boot_pass_cancels_promptly_on_stop_event`:
     - Patch `run_pipeline_once` to sleep `5.0s` with a `finally:` recording `cleanup_done=True`. Set `stop_event` after `0.15s`.
     - Assert `run_daemon` exits in `< 1.5s` AND `cleanup_done is True`.
   - `test_run_daemon_scheduled_tick_drains_cleanup_before_engine_dispose`:
     - Run `_async_main` with fast boot pass, scheduled tick sleeping `5.0s` with a `0.25s` `finally:` cleanup recording timestamps, and instrumented `engine.dispose` recording its timestamp. Set `stop_event` while scheduled tick is active.
     - Assert `cleanup_finished_ts <= engine_dispose_ts` (engine NEVER disposed before in-flight tick finishes cancelling/cleaning up!).
   - `test_run_daemon_second_signal_aborts_stuck_drain`:
     - Simulate a tick that ignores first `CancelledError` for `5.0s`; verify 2nd signal triggers `force_stop` and exits in `< 1.0s`.
   - `test_run_pipeline_once_checks_stop_event_between_chunks_and_saves_dirty_cache`:
     - Trigger `stop_event.set()` after chunk 1 commits (`_PROCESS_COMMIT_BATCH_SIZE` monkeypatched to `2` over 4 pending articles); assert chunk 2 does not process, `CancelledError` is raised, and `cluster_index.save_cache(cache_stem)` is still invoked in `finally`.
2. In `test_worker_tui.py`:
   - `test_worker_tui_quit_awaits_graceful_cleanup_before_exit`:
     - Active worker task takes `0.4s` to clean up on `stop_event`; call `action_quit_worker()`.
     - Assert `cleanup_done` is `True` AT THE MOMENT `self.exit` is called (no premature exit).
   - `test_worker_tui_second_quit_press_force_exits`:
     - Active worker hangs for `5.0s` ignoring `stop_event`; invoke `action_quit_worker()` once, wait `0.1s`, invoke `action_quit_worker()` a second time.
     - Assert `self.exit` is called in `< 1.0s`.

- [ ] **Step 2: Run targeted tests to verify they fail**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && .venv/bin/pytest tests/test_worker_shutdown_restart.py tests/test_worker_tui.py -k "boot_pass_cancels or drains_cleanup or second_signal or between_chunks or quit_awaits or second_quit" -v`
Expected: FAIL.

- [ ] **Step 3: Implement graceful shutdown & drain in `worker.py` and `worker_tui.py`**

1. In `backend/app/worker.py`:
   - In `run_daemon(..., shutdown_drain_timeout_s: float = 10.0)`:
     - Maintain `active_tasks: set[asyncio.Task[Any]] = set()` and `force_stop = asyncio.Event()`.
     - Add signal handler helper `_handle_shutdown_signal()` (when `stop_event is None`): on 1st signal, log `"Shutdown requested; cancelling active tasks and draining cleanly..."`, set `active_stop`, and cancel all tasks currently in `active_tasks`; on 2nd signal, log `"Second shutdown signal received; forcing immediate exit."`, set `force_stop`, and re-cancel `active_tasks`.
     - Wrap scheduled APScheduler callbacks in thin async closures `_scheduled_news_tick` / `_scheduled_alert_tick` that add `asyncio.current_task()` to `active_tasks` in `try` and discard in `finally` (skipping immediately if `active_stop.is_set()`).
     - Add helper `_run_cancellable_pass(coro)` for boot passes and manual triggers: launches `task = asyncio.create_task(coro)`, tracks in `active_tasks`, races `task` against `active_stop.wait()`. If `active_stop` fires first, cancels `task` and lets the outer `finally` drain it cleanly.
     - In `run_daemon`'s `finally:` (which runs BEFORE `AsyncExitStack` releases advisory locks and BEFORE `_async_main` calls `await engine.dispose()`):
       1. If `scheduler_started`: call `scheduler.pause()` (prevent any new jobs starting).
       2. Snapshot pending tasks `[t for t in active_tasks if not t.done()]`, cancel each, and await `asyncio.wait(pending, timeout=shutdown_drain_timeout_s)` raced against `force_stop.wait()` so in-flight `except CancelledError` DB releases finish while `engine` and advisory locks are still alive.
       3. Then call `scheduler.shutdown(wait=False)`.
   - In `run_pipeline_once` / `_run_pipeline_once_unlocked`:
     - Accept `stop_event: asyncio.Event | None = None` (passed by `run_daemon`).
     - In Unit 3 chunk loop, check `if stop_event is not None and stop_event.is_set(): raise asyncio.CancelledError` right after each `_commit_article_chunk` completes (and before starting the next chunk).
     - In `_run_pipeline_once_unlocked`, add `except asyncio.CancelledError:` that (before re-raising) best-effort persists `cluster_index.save_cache(cache_stem)` via `asyncio.to_thread` if `cluster_index is not None and not index_invalidated and cache_stem is not None and cluster_index.is_cache_dirty(cache_stem)` (wrapping in `try/except Exception` so cache errors never mask `CancelledError`).
2. In `backend/app/worker_tui.py`:
   - In `action_quit_worker`:
     - If `self._shutting_down` is already `True` (2nd press): cancel `self._worker_task`, await `asyncio.wait_for(self._worker_task.wait(), timeout=0.5)` ignoring exceptions, and call `self.exit(self.build_summary())` immediately.
     - On 1st press: set `self._shutting_down = True`, `self._stop_event.set()`, set `self._current_stage = "Shutting down cleanly… (q again to force)"`, refresh header/bar, then await `asyncio.wait_for(self._worker_task.wait(), timeout=12.0)`. On `TimeoutError`, call `self._worker_task.cancel()` and await `asyncio.wait_for(self._worker_task.wait(), timeout=3.0)` (ignoring `CancelledError`/`TimeoutError`), then call `self.exit(self.build_summary())`.

- [ ] **Step 4: Run targeted tests and ruff**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && .venv/bin/pytest tests/test_worker_shutdown_restart.py tests/test_worker_tui.py -v && .venv/bin/ruff check app/worker.py app/worker_tui.py tests/test_worker_shutdown_restart.py tests/test_worker_tui.py`
Expected: All PASS, `ruff` 0 errors.

- [ ] **Step 5: Commit**

```bash
cd /home/bad/Documents/Labs/Hackathon/News
git add backend/app/worker.py backend/app/worker_tui.py backend/tests/test_worker_shutdown_restart.py backend/tests/test_worker_tui.py
git commit -m "fix(worker): gracefully cancel and drain active ticks before engine disposal in daemon and TUI"
```

---

### Task 4: Durable Recovery of Tick Metadata & Boot Consolidation Across Restarts (Finding #5)

**Files:**
- Modify: `backend/app/worker.py:2185-2250, 2710-2750, 2995-3050, 3260-3290, 3440-3495, 5545-5645`
- Test: `backend/tests/test_worker_coalescing.py`
- Test: `backend/tests/test_worker_shutdown_restart.py`

**Interfaces:**
- Consumes: `NewsArticle.article_cls_confidence`, `ClusterRevision.what_changed_en`, `ClusterRevision.trigger_article_ids`, `consolidate_recent_clusters`.
- Produces:
  - `_is_same_tick_extractive_rev1(existing_revs: Sequence[Any]) -> bool` in `app/worker.py`
  - `_recover_resumed_cls_conf(meta: Mapping[str, Any], originals: Sequence[tuple[Any, Any]]) -> float` in `app/worker.py`
  - `_recover_resumed_trigger_ids(meta: Mapping[str, Any], originals: Sequence[tuple[Any, Any]], existing_revs: Sequence[Any], *, replacing_initial: bool) -> list[UUID]` in `app/worker.py`

- [ ] **Step 1: Write failing tests**

1. In `test_worker_coalescing.py`:
   - `test_db_resumed_pending_llm_recovers_cls_conf_and_blocks_category_override`:
     - Seed/mock a `pending_llm` cluster with 2 original articles having `article_cls_confidence=0.95` and `category="politics"`, resumed with `dirty_clusters={}` while LLM suggests `category="crime"`.
     - Assert `apply_llm_low_confidence_verification` receives `cls_confidence=0.95` and `cluster.category` stays `"politics"`.
   - `test_db_resumed_pending_llm_replaces_same_tick_extractive_rev1_but_appends_after_single_outlet_rev1`:
     - Cluster 1 has rev 1 with `what_changed_en="Updated summary incorporating 2 original reporting outlets."` → resumed with `dirty_clusters={}` replaces rev 1 in place (`is_update=False`, `replace_initial_revision=True`, `current_revision_no == 1`).
     - Cluster 2 has rev 1 with `what_changed_en="Initial report captured from Outlet A."` → resumed with `dirty_clusters={}` preserves rev 1 and appends rev 2 (`is_update=True`, `current_revision_no == 2`).
   - `test_db_resumed_pending_llm_recovers_missing_trigger_article_ids`:
     - Resumed cluster with rev 1 recording `[art1.id]` and cluster now holding `[art1, art2]` passes `trigger_article_ids=[art2.id]` (non-empty) to `apply_cluster_summary_and_emit`.
2. In `test_worker_shutdown_restart.py`:
   - `test_boot_pass_runs_recent_cluster_consolidation_when_touched_empty`:
     - Call `run_pipeline_once(..., daemon_state={})` with 0 pending articles when 2 non-mock news clusters were updated within the last 2 hours.
     - Assert `consolidate_recent_clusters` is invoked with those recent cluster IDs as `anchor_cluster_ids`, and `daemon_state["boot_consolidation_done"]` is set so Tick 2 with 0 pending articles skips consolidation.

- [ ] **Step 2: Run targeted tests to verify they fail**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && .venv/bin/pytest tests/test_worker_coalescing.py tests/test_worker_shutdown_restart.py -k "db_resumed_pending_llm or boot_pass_runs_recent_cluster_consolidation" -v`
Expected: FAIL.

- [ ] **Step 3: Implement metadata recovery helpers and boot consolidation in `backend/app/worker.py`**

1. Add helpers near line 2205:
   - `_is_same_tick_extractive_rev1(existing_revs: Sequence[Any]) -> bool`: `len(existing_revs) == 1 and int(getattr(existing_revs[0], "revision_no", 0) or 0) == 1 and str(getattr(existing_revs[0], "what_changed_en", "") or "").startswith("Updated summary incorporating ")`.
   - `_recover_resumed_cls_conf(meta: Mapping[str, Any], originals: Sequence[tuple[Any, Any]]) -> float`: return `float(meta["max_cls_conf"])` when present and not `None`, else `max((float(art.article_cls_confidence) for art, _ in originals if getattr(art, "article_cls_confidence", None) is not None), default=0.0)`.
   - `_recover_resumed_trigger_ids(meta, originals, existing_revs, *, replacing_initial) -> list[UUID]`: return `list(meta["trigger_article_ids"])` when non-empty; else if `replacing_initial`, return `[art.id for art, _ in originals]`; else return `[art.id for art, _ in originals if art.id not in recorded_ids]` (where `recorded_ids` collects all `UUID`s in `existing_revs[-1].trigger_article_ids`), falling back to `[art.id for art, _ in originals]`.
2. Wire all three helpers into BOTH the batch path (`worker.py:2720-2735, 3000-3025`) and sequential path (`worker.py:3265-3280, 3445-3470`) of `_run_coalesced_llm_summaries`:
   - `should_replace_initial = (bool(meta["initial_extractive_rev"]) if "initial_extractive_rev" in meta else _is_same_tick_extractive_rev1(existing_revs)) and len(existing_revs) == 1 and int(existing_revs[0].revision_no) == 1`.
3. In `_run_pipeline_once_unlocked` (`worker.py:5550-5635`):
   - If `not touched_cluster_ids` and `daemon_state is not None` and `not daemon_state.get("boot_consolidation_done")` and `target_date is None` and `isinstance(session, AsyncSession)`:
     - Query up to `200` recent non-mock `content_type == "news"` cluster IDs with `NewsCluster.updated_at >= datetime.now(UTC) - timedelta(hours=2)` as `consolidation_anchor_ids`.
   - Mark `daemon_state["boot_consolidation_done"] = 1.0` after the consolidation step completes (or when no recent clusters exist).

- [ ] **Step 4: Run targeted tests and ruff**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && .venv/bin/pytest tests/test_worker_coalescing.py tests/test_worker_shutdown_restart.py -v && .venv/bin/ruff check app/worker.py tests/test_worker_coalescing.py tests/test_worker_shutdown_restart.py`
Expected: All PASS (including `test_cross_tick_defer_preserves_rev1_and_appends_rev2`), `ruff` 0 errors.

- [ ] **Step 5: Commit**

```bash
cd /home/bad/Documents/Labs/Hackathon/News
git add backend/app/worker.py backend/tests/test_worker_coalescing.py backend/tests/test_worker_shutdown_restart.py
git commit -m "fix(worker): recover cls confidence, trigger IDs, extractive rev1, and boot consolidation across restarts"
```

---

### Task 5: Immediate Drain of Queued `FeedFrontier` Rows After Phase 2 Interruption (Finding #6)

**Files:**
- Modify: `backend/app/db/repositories.py:1120-1155`
- Modify: `backend/app/pipeline/ingest.py:1595-1905`
- Test: `backend/tests/test_ingest_dedup.py`

**Interfaces:**
- Consumes: `FeedFrontier` model (`status`, `outlet_id`, `next_retry_at`, `attempts`), `dequeue_feed_frontier_batch`, `mark_feed_frontier_fetched`, `mark_feed_frontier_failed_or_retry`.
- Produces:
  - `list_outlet_ids_with_due_frontier(session: AsyncSession, *, now_utc: datetime | None = None, max_attempts: int = 3) -> set[str]` in `app/db/repositories.py`

- [ ] **Step 1: Write failing tests in `backend/tests/test_ingest_dedup.py`**

1. `test_poll_due_outlets_drains_due_frontier_for_non_due_active_outlet_without_refetching_rss`:
   - Active outlet has `last_polled_at = now` (`poll_interval_minutes=30`, NOT due) and `last_etag="etag-keep"`, plus 1 `FeedFrontier` row (`status="queued"`, `next_retry_at=now - 1m`, `attempts=0`).
   - Run `poll_due_outlets(session, force_all=False)` with mocked HTML fetch and a spy on `_collect_outlet_candidates` (RSS fetch).
   - Assert RSS fetch was NOT called, `outlet.last_polled_at` and `outlet.last_etag` were NOT mutated, HTML fetch ran for the queued URL, article was inserted (`len(new_ids) == 1`), and `FeedFrontier.status == "fetched"`.
2. `test_poll_due_outlets_ignores_backoff_exhausted_and_inactive_frontier_rows`:
   - Verify non-due outlet with only `next_retry_at = now + 10m` OR `attempts = 3` OR `outlet.is_active = False` does NOT trigger drain-only Phase 2 (`poll_due_outlets` returns `[]`).

- [ ] **Step 2: Run targeted tests to verify they fail**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && .venv/bin/pytest tests/test_ingest_dedup.py -k "drains_due_frontier or backoff_exhausted_and_inactive" -v`
Expected: FAIL (`poll_due_outlets` returns `[]` before fix).

- [ ] **Step 3: Implement `list_outlet_ids_with_due_frontier` and drain-only Phase 2 path**

1. In `backend/app/db/repositories.py`:
   - Add `async def list_outlet_ids_with_due_frontier(session: AsyncSession, *, now_utc: datetime | None = None, max_attempts: int = 3) -> set[str]`: executes `select(FeedFrontier.outlet_id).distinct().where(FeedFrontier.status == "queued", FeedFrontier.next_retry_at <= ref_now, FeedFrontier.attempts < max_attempts)` and returns `{str(oid) for oid in res.scalars().all()}`.
2. In `backend/app/pipeline/ingest.py`:
   - Import `list_outlet_ids_with_due_frontier`.
   - In `poll_due_outlets`: after loading `all_outlets` and before committing the read transaction, if `target_date is None`, call `frontier_due_ids = await list_outlet_ids_with_due_frontier(session, now_utc=now_utc)` (else `set()`).
   - Partition active outlets into `due_outlets` (poll-interval due or `force_all`) and `drain_only_outlets = [o for o in all_outlets if o.id not in due_ids and o.id in frontier_due_ids]`.
   - Only return early `"0 due outlets"` when BOTH `due_outlets` and `drain_only_outlets` are empty.
   - Run Phase 1 RSS/sitemap fetch + Phase 1b `enqueue_feed_frontier_candidates` + `Outlet.last_polled_at`/`last_etag` updates ONLY on `due_outlets`.
   - For Phase 2 (`dequeue_feed_frontier_batch` + `_fetch_frontier_outlet`), append synthetic succeeded `_OutletFeedFetch(outlet=o, succeeded=True, new_etag=o.last_etag, new_last_modified=o.last_modified, candidates=[])` entries for `drain_only_outlets` into `phase2_targets` (NOT into Phase 1b `feed_results`, so `last_polled_at` / `last_etag` stay untouched!).

- [ ] **Step 4: Run targeted tests and ruff**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && .venv/bin/pytest tests/test_ingest_dedup.py -v && .venv/bin/ruff check app/db/repositories.py app/pipeline/ingest.py tests/test_ingest_dedup.py`
Expected: All PASS, `ruff` 0 errors.

- [ ] **Step 5: Commit**

```bash
cd /home/bad/Documents/Labs/Hackathon/News
git add backend/app/db/repositories.py backend/app/pipeline/ingest.py backend/tests/test_ingest_dedup.py
git commit -m "fix(ingest): drain queued feed_frontier rows immediately on restart without re-polling RSS"
```

---

### Final Verification Gate (After Task 5)

- [ ] Run full test suite:
  `cd /home/bad/Documents/Labs/Hackathon/News/backend && .venv/bin/pytest -q`
  Expected: All tests pass (zero failures, zero errors).
- [ ] Run `ruff` across all modified files + `app.main` ML/TUI isolation test:
  `cd /home/bad/Documents/Labs/Hackathon/News/backend && .venv/bin/ruff check app/db/repositories.py app/db/worker_lock.py app/worker.py app/worker_tui.py app/pipeline/ingest.py && .venv/bin/pytest tests/test_worker_tui.py::test_app_main_isolation_from_textual_and_ml -v`
  Expected: 0 lint errors, isolation test PASS.
- [ ] Re-run live stop/restart verification against ephemeral `stop_restart_sim` DB (drop in `finally:`) confirming all 5 scenarios (`Sim A`–`Sim E`) now pass cleanly:
  - `Sim A`: `SIGINT` cancels boot pass in `< 1.5s`.
  - `Sim B`: scheduled tick cleanup finishes before `engine.dispose()`.
  - `Sim C`: TUI `action_quit_worker` completes cleanup before `self.exit()`.
  - `Sim D`: batch/seq cancel restores attempts (`requeue_cancelled`), startup recovery clears `in_progress` immediately, stale attempt-3 transitions to `failed`.
  - `Sim E`: `FeedFrontier` drains immediately on `force_all=False`; DB-resumed cluster preserves `cls_conf=0.95` and handles rev 1 accurately.
