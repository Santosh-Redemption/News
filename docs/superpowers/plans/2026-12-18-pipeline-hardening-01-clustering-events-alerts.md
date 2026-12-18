# Pipeline Hardening 01: Clustering, Developing Events & Alerts Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Eliminate false cluster merges (`pair_verifier.py`), snippet-over-full wire-dup collapses (`dedup_cluster.py`), Developing Events "mega-blobs" (`developing_events.py`), and non-expiring/false-alarm official alerts (`alerts/`).

**Architecture:** Harden deterministic anchor matching and fallbacks in `pair_verifier.py`, replace symmetric snippet containment with directional `datasketch.MinHashLSHEnsemble` + canonical full-text promotion, add per-language sub-centroids and cycle-free lineage checks in clustering/consolidation, constrain Developing Events Step A2 with `primary_category` agreement + frozen-medoid diameter bounds + headline-only TF-IDF/frequency entity salience + time decay, and enforce OASIS CAP v1.2 `status == "Actual"` / `<references>` `Cancel` + hazard-tiered fallback TTLs + transactional retirement on `news-incident-alerts`.

**Tech Stack:** Python 3.12, `datasketch` (`MinHashLSHEnsemble`), NumPy, SQLAlchemy 2.0 (`asyncpg`), Pydantic, `pytest`, `ruff`.

**Spec:** [news_worker_pipeline_audit.md](file:///home/bad/.gemini/antigravity/brain/febd642c-ee2c-4af2-9f67-de5fbe6100cc/news_worker_pipeline_audit.md) (C1, C2, C4, Stage 2, Stage 3, Stage 7) & [news_pipeline_best_practices.md](file:///home/bad/.gemini/antigravity/brain/febd642c-ee2c-4af2-9f67-de5fbe6100cc/news_pipeline_best_practices.md) (Playbooks 1, 2, 4).

## Global Constraints
- Python 3.12; `cd backend && uv run ruff check . && uv run python -m pytest -v` must pass after every task.
- Zero ML/ONNX/Textual imports in `app.main` (`import sys, app.main; assert not [m for m in ('torch','transformers','sentence_transformers','gliner','onnxruntime','onnx','textual') if m in sys.modules]`).
- Zero changes to `/home/bad/Documents/Labs/Hackathon/master_plan/contracts/news_map/*` or Contract v2.6 JSON response shapes (`snake_case`, HDX COD-AB v03 P-codes, `Asia/Dhaka` BST timestamps).
- Worker RSS `< 3.5 GB`; Azure `vm-db` is `1 GiB RAM`; zero new required external services or paid API keys; 100% offline `pytest` green.
- No Alembic schema changes in Plan 01 (stays at `0012`); Plans 02–04 carry `0013` → `0015`.

## Review Focus
1. An incoming `full`-text article matching an earlier `snippet` article via `MinHashLSHEnsemble` must promote the full article to canonical original (`is_wire_duplicate=False`) and demote the snippet (`is_wire_duplicate=True`), never the reverse.
2. When `pre_dedup` maps `A2 -> A1` and `A1` fails, rolls back, or is post-embedding filtered (`A1.cluster_id is None`), `A2` must fall back to normal clustering instead of completing as `is_wire_duplicate=True, cluster_id=None`.
3. A 2-article `crisis` candidate or Step A2 Developing Event attach sharing only generic news nouns (`arrested`/`court`/`সড়ক`/`গ্রেপ্তার`) or `[Outlet]` summary tags must never merge across unrelated events or skip category/medoid diameter checks.
4. A CAP v1.2 feed containing `status="Exercise"`, `status="Test"`, or `msgType="Cancel"` must never surface as an active hazard, and RSS/JSON/HTML alert adapters omitting `<expires>` must receive deterministic hazard-tiered `expires_at` values.
5. Archiving, force-retiring, or merging a `DevelopingEvent` or `NewsCluster` must immediately deactivate its corresponding `event:<uuid>` or `cluster:<id>` alert in `alerts` and emit `alert_expired`.

---

## File Structure Overview
- Modify: `backend/app/pipeline/pair_verifier.py` (stopwords, South Asian lakh numbers, conservative fallback, Llama-3.3 retry, savepoint-wrapped usage, UTC diff)
- Modify: `backend/app/pipeline/llm_profiles.py` (verifier timeout cap)
- Modify: `backend/app/pipeline/dedup_cluster.py` (`MinHashLSHEnsemble` directional containment, shingling hygiene, cross-lingual sub-centroids, deterministic sets, referral-gated upazila relaxation)
- Modify: `backend/app/pipeline/ingest.py` (`compute_minhash_bytes` clean title + smooth shingling)
- Modify: `backend/app/pipeline/developing_events.py` (Step A2 category/medoid/diameter/time-decay/salience-anchors, `crisis` corroboration floor, Step B parent lock guard, Step C ordering, `LLM_API_KEY` empty guard, `materially_changed` completeness)
- Modify: `backend/app/pipeline/alerts/{cap_xml.py,rss_alert.py,json_api.py,html_bulletin.py,normalizer.py,poller.py,news_extractor.py}` & `backend/seed/alert_sources.json`
- Modify: `backend/app/db/repositories.py` (`_ALERT_CHANGE_FIELDS`, `expire_stale_alerts`, alert retirement helper)
- Modify: `backend/app/worker.py` (pre_dedup orphan guard, canonical snippet promotion, cycle-free ancestor walk, `_reconcile_merged_cluster_events`, alert retirement hooks)
- Modify: `backend/app/api/admin_events.py` (retire `event:<id>` alert on force-retire)
- Tests: `backend/tests/{test_clustering_updates.py,test_ingest_dedup.py,test_developing_events_pipeline.py,test_alert_adapters.py,test_llm_alerts_profile.py,test_news_incident_alerts.py}`

---

### Task 1: Harden `pair_verifier.py` Entity/Number Anchors & Remove Optimistic Merge Fallback

**Files:**
- Modify: `backend/app/pipeline/pair_verifier.py:76,366-646,675,755-1085`
- Modify: `backend/app/pipeline/llm_profiles.py:218`
- Test: `backend/tests/test_clustering_updates.py`

**Interfaces:**
- Consumes: `PairContext`, `RuleBasedPairVerifier`, `HybridLlmPairVerifier` (`app/pipeline/pair_verifier.py`).
- Produces: Hardened `extract_significant_numbers(text: str) -> set[str]`, `extract_entity_tokens(title: str, body: str = "") -> set[str]`, `RuleBasedPairVerifier.verify(ctx: PairContext) -> tuple[str, bool]`, `HybridLlmPairVerifier.verify(session: AsyncSession, ctx: PairContext) -> tuple[str, bool]`.

- [ ] **Step 1: Write the failing tests in `backend/tests/test_clustering_updates.py`**

```python
def test_pair_verifier_rejects_generic_nouns_and_small_counts():
    from app.pipeline.pair_verifier import (
        PairContext,
        RuleBasedPairVerifier,
        extract_entity_tokens,
        extract_significant_numbers,
    )

    tokens = extract_entity_tokens("সড়ক দুর্ঘটনায় আদালতে মামলা ও গ্রেপ্তার", "")
    assert not (tokens & {"সড়ক", "দুর্ঘটনা", "আদালত", "মামলা", "গ্রেপ্তার"})
    assert "100000" in extract_significant_numbers("Compensation of Tk 1,00,000 announced")
    assert "2" not in extract_significant_numbers("2 killed in 24 hours")

    verifier = RuleBasedPairVerifier()
    ctx = PairContext(
        title_a="Two injured in Dhaka road accident, case filed in court",
        title_b="Two hurt in Dhaka road crash, arrested sent to court",
        body_a="",
        body_b="",
        lang_a="en",
        lang_b="en",
        same_district=True,
        geo_compatible=True,
        semantic_score=0.75,
        time_gap_hours=4.0,
    )
    decision, is_ambiguous = verifier.verify(ctx)
    assert decision == "different" or is_ambiguous is True


@pytest.mark.asyncio
async def test_hybrid_pair_verifier_conservative_fallback_on_llm_error(monkeypatch):
    from app.pipeline.pair_verifier import HybridLlmPairVerifier, PairContext

    verifier = HybridLlmPairVerifier()
    ctx = PairContext(
        title_a="Protests erupt at Shahbagh over quota",
        title_b="Teachers rally at Shahbagh for pay scale",
        body_a="",
        body_b="",
        lang_a="en",
        lang_b="en",
        same_district=True,
        geo_compatible=True,
        semantic_score=0.77,
        time_gap_hours=3.0,
    )
    monkeypatch.setattr(verifier, "_call_llm", AsyncMock(side_effect=RuntimeError("boom")))
    decision, _ = await verifier.verify(None, ctx)
    assert decision == "different"
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd backend && uv run python -m pytest tests/test_clustering_updates.py -k "pair_verifier_rejects_generic or conservative_fallback" -v`
Expected: FAIL (generic nouns/small counts returned; `HybridLlmPairVerifier` falls back to `"same_event"`).

- [ ] **Step 3: Implement `pair_verifier.py` and proxy verifier timeout fixes**
- In `extract_entity_tokens` (`pair_verifier.py:616-646`): expand `_EN_ENTITY_STOPWORDS` and `_BN_ENTITY_STOPWORDS` with high-frequency news/legal/incident nouns (`road`, `crash`, `truck`, `bus`, `court`, `case`, `police`, `arrested`, `hospital`, `student`, `worker`, `victory`, `day`, `rally`, `সড়ক`, `দুর্ঘটনা`, `আদালত`, `মামলা`, `গ্রেপ্তার`, `আটক`, `পুলিশ`, `হাসপাতাল`, `আগুন`, `নিহত`, `আহত`, `দাবি`); also narrow `has_reaction_framing` (`78-111`) so `চাঁদা দাবি`, `মুক্তিপণ দাবি`, `gas demand`, `power demand` do not trigger protest vetoes.
- In `extract_significant_numbers` (`551-577`): normalize South Asian grouped integers (`r"\b\d{1,3}(?:,\d{2})+(?:,\d{3})\b"`) into canonical digits (`"1,00,000"` -> `"100000"`), mask English `\b\d+\s*(?:hours?|hrs?|days?|minutes?)\b`, and drop standalone counts `< 10` (`int(val) < 10`) unless paired with rare numeric anchors (`year`, `crore`, `lakh`, `million`, `billion`, `%`, `tk`).
- In `RuleBasedPairVerifier.verify` (`755-847`) and `HybridLlmPairVerifier.verify` (`849-1093`):
  - Never emit `("same_event", False)` without at least `>= 2` non-stopword named/rare anchors AND `semantic_score >= 0.78`; when `HybridLlmPairVerifier` fails/times out/hits Gemma tick cap (do not pre-increment `_pair_verifier_gemma_calls_this_tick` before network dispatch succeeds), map ambiguous `"same_event"` fallback conservatively to `"different"` when `semantic_score < 0.785`.
  - Tighten `_LlmPairDecisionOutput` (`538`) prompt + `@field_validator("decision", mode="before")` (`max_retries=1` on validation error only) and bump proxy `pair_verifier` `max_tokens` to `120` (leaving Gemma `omit_max_tokens=True`) while capping `proxy` `pair_verifier` `timeout_s = 15.0` (`llm_profiles.py:218`).
  - Wrap `get_today_llm_spend_usd` and `record_llm_usage` (`925-930, 1069-1078`) inside `async with session.begin_nested():` and normalize `pub_a`/`pub_b` to UTC in `detect_stage_shift` (`675`) and `RuleBasedPairVerifier` (`766`).

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd backend && uv run python -m pytest tests/test_clustering_updates.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add backend/app/pipeline/pair_verifier.py backend/app/pipeline/llm_profiles.py backend/tests/test_clustering_updates.py
git commit -m "fix(clustering): harden pair_verifier anchors, conservative fallback, and savepoints"
```

---

### Task 2: Directional `MinHashLSHEnsemble` Containment & Canonical Full-Text Promotion

**Files:**
- Modify: `backend/app/pipeline/dedup_cluster.py:283-647`
- Modify: `backend/app/pipeline/ingest.py:299-331,1180`
- Modify: `backend/app/worker.py:841-888,3003-3015,3406-3535,3750-3751`
- Test: `backend/tests/test_ingest_dedup.py`

**Interfaces:**
- Consumes: `compute_minhash_bytes` (`ingest.py:299`), `WireDedupIndex` (`dedup_cluster.py:350`), `_process_single_article` (`worker.py:773`).
- Produces: `WireDedupMatch(original_article_id: UUID, cluster_id: UUID | None, promote_incoming_over_snippet: bool)` returned by `WireDedupIndex.query_detailed(...)` / `check_wire_duplicate(...)`.

- [ ] **Step 1: Write the failing tests in `backend/tests/test_ingest_dedup.py`**

```python
@pytest.mark.asyncio
async def test_full_article_never_marked_wire_dup_of_earlier_snippet():
    from app.pipeline.dedup_cluster import WireDedupIndex, _snippet_vs_full_containment_score

    # Incoming full-text (a) vs earlier snippet (b) must not collapse incoming into snippet
    score = _snippet_vs_full_containment_score(
        title_clean_a="Dhaka Metro Rail resumes service after technical fault",
        body_words_a="dhaka metro rail resumes service after technical fault at farmgate station authorities confirmed repairs finished at noon".split(),
        body_quality_a="full",
        title_clean_b="Dhaka Metro Rail resumes service after technical fault",
        body_words_b="dhaka metro rail resumes service after technical fault".split(),
        body_quality_b="snippet",
    )
    assert score == 0.0  # directional: full is never treated as a copy of snippet


def test_compute_minhash_bytes_uses_clean_title_and_smooth_shingles():
    from app.pipeline.ingest import compute_minhash_bytes

    sig_11 = compute_minhash_bytes("metro rail resumes service", "one two three four five six seven")
    sig_12 = compute_minhash_bytes("metro rail resumes service", "one two three four five six seven eight")
    assert len(sig_11) > 0 and len(sig_12) > 0
    # Smooth 3-word shingle transition (no 0.0 Jaccard cliff at 12 words)
    from app.pipeline.ingest import minhash_from_bytes
    assert minhash_from_bytes(sig_11).jaccard(minhash_from_bytes(sig_12)) > 0.5
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd backend && uv run python -m pytest tests/test_ingest_dedup.py -k "never_marked_wire_dup or smooth_shingles" -v`
Expected: FAIL (`_snippet_vs_full_containment_score` returns `>= 0.85` symmetrically; 11 vs 12 word Jaccard is `0.0`).

- [ ] **Step 3: Implement `MinHashLSHEnsemble` directional containment, canonical promotion & pre_dedup orphan guard**
- In `dedup_cluster.py`:
  - Index entries in `WireDedupIndex` with `datasketch.MinHashLSHEnsemble(threshold=0.85, num_perm=128, num_part=32)` alongside standard `MinHashLSH` (rebuilt cleanly on `add_article` / batch `index()` when querying).
  - Restrict `_snippet_vs_full_containment_score` directionally: return `0.0` if `body_quality_a == "full"` and `body_quality_b == "snippet"`. Add a `promote_incoming_over_snippet` signal when an incoming `"full"` article matches an earlier `"snippet"` original at containment `>= 0.85` and clean title Jaccard `>= 0.80`: in `worker.py` (`841-888`), promote the incoming full article as the original (keeping it un-duped so it embeds/geocodes/summarizes with full body) and demote the earlier snippet (`is_wire_duplicate=True, duplicate_of_article_id=incoming.id`) on cluster consensus.
  - Enforce `+48h` upper time bound (`abs((entry_ts - art_ts).total_seconds()) <= 48 * 3600`), filter `completed_stmt` (`worker.py:3417`) by `NewsArticle.content_type == "news"` & `minhash_sig != b""`, add in-place edited articles to `lsh_index`, and only add `A` to `lsh_index` in `pre_dedup` after verifying `content_type == "news"` (`worker.py:3513-3535`).
  - In `worker.py:845-888`, if `precomputed_dup_of_id` resolves to `orig is None` or `orig.cluster_id is None` (e.g., `A1` was filtered/failed/rolled back), clear `precomputed_dup_of_id` and fall through to normal embedding + clustering instead of committing `B` with `is_wire_duplicate=True, cluster_id=None`.
- In `ingest.py:299-316` & `1180`: pass `title_clean_norm` into `compute_minhash_bytes`, strip punctuation and lowercase ASCII before shingling, and use consistent word 3-grams (`>= 4` words) with character 5-gram fallback only for `< 4` words.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd backend && uv run python -m pytest tests/test_ingest_dedup.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add backend/app/pipeline/dedup_cluster.py backend/app/pipeline/ingest.py backend/app/worker.py backend/tests/test_ingest_dedup.py
git commit -m "fix(dedup): use directional LSH Ensemble containment, canonical full promotion, and pre_dedup orphan guard"
```

---

### Task 3: Cross-Lingual Sub-Centroids, Deterministic Consolidation & Cycle-Free Lineage

**Files:**
- Modify: `backend/app/pipeline/dedup_cluster.py:260-280,1341-1392,1485-1663,1937-2004`
- Modify: `backend/app/worker.py:546-559,915-945,2257-2320,2455-2604`
- Test: `backend/tests/test_clustering_updates.py`

**Interfaces:**
- Consumes: `ClusterVectorIndex`, `find_matching_cluster_detailed`, `evaluate_cluster_consolidation_pair`, `_ensure_parent_link_causal`, `_reconcile_merged_cluster_events`.
- Produces: `_ClusterIndexEntry.centroid_bn` & `centroid_en` per-language sub-centroids in `ClusterVectorIndex`, language-aware cluster scoring on mixed `["bn", "en"]` clusters, and cycle-free / FK-safe consolidation.

- [ ] **Step 1: Write the failing tests in `backend/tests/test_clustering_updates.py`**

```python
@pytest.mark.asyncio
async def test_mixed_language_cluster_maintains_bn_en_subcentroids_for_second_en_article():
    from app.pipeline.dedup_cluster import ClusterVectorIndex, _ClusterIndexEntry

    # Given a cluster with 4 bn articles + 1 en article, ClusterVectorIndex tracks separate
    # centroid_bn and centroid_en sub-centroids so an incoming 2nd en article matches centroid_en
    # at the monolingual threshold (0.80) without dilution from the 80% Bangla average.
    idx = ClusterVectorIndex()
    ...
    entry = idx._entries[cluster_id]
    assert entry.centroid_bn is not None and entry.centroid_en is not None


@pytest.mark.asyncio
async def test_ensure_parent_link_causal_rejects_equal_timestamp_cycle(db_session):
    from app.worker import _ensure_parent_link_causal
    # Given A <- B <- C with equal published_time, setting A.parent_cluster_id = B must return False (cycle)
    ...
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd backend && uv run python -m pytest tests/test_clustering_updates.py -k "maintains_bn_en_subcentroids or equal_timestamp_cycle" -v`
Expected: FAIL (`_ClusterIndexEntry` lacks `centroid_bn`/`centroid_en`; `_ensure_parent_link_causal` returns `True` on 2-hop cycle).

- [ ] **Step 3: Implement true `centroid_bn`/`centroid_en` sub-centroids, FK/cycle guards, and event-merge fixes**
- Maintain true per-language sub-centroids (`centroid_bn: np.ndarray | None`, `centroid_en: np.ndarray | None`, plus language article counts) inside `_ClusterIndexEntry` (`dedup_cluster.py`), updated on article join, edit, and consolidation (computed from cluster articles on `sync_recent()`). When scoring an incoming `lang_a` article against a mixed `["bn", "en"]` cluster, score against the matching sub-centroid (`centroid_en` / `centroid_bn`) at the monolingual `0.80` threshold AND against the opposite-language sub-centroid / pooled centroid at the cross-lingual `0.74` threshold, taking `max(same_lang_adj, cross_lang_adj)` so the 2nd English article is never penalized against an 80% Bangla average. Replace `next(iter(langs_newer), "")` (`1972`) with `sorted(langs_newer)[0]`.
- In `dedup_cluster.py:1357-1390`: check `is_multi_district` symmetrically (`cluster.mentioned_district_ids`), require `has_referral_cue(title, body)` before relaxing `upazila_conflict` at `adj_score >= 0.88`, verify `parent_cluster_id` exists in DB before returning (`1659, 1937`), evict stale `best_auto` and inspect 2nd-best candidate (`1583-1599`), and remove `cluster_index.remove(existing.id)` gap when an in-place edit turns non-news (`worker.py:915-945`).
- In `worker.py`:
  - Update `_ensure_parent_link_causal` (`546-559`) to walk up to 16 ancestors in DB/session and reject any cycle or `parent.id == cluster.id`, using strict `<` when same-event or non-merge lineage could cycle.
  - Fix `_reconcile_merged_cluster_events` (`2272`) so `_repoint_cluster_refs` runs even when `older_ev_id == newer_ev_id` before `session.delete(newer)` (`2604`), and unlink/reconcile `event_membership_locked` clusters before archiving an absorbed event (`2296-2318`).
  - Run `consolidate_recent_clusters` (`2455-2506`) in up to 3 fixpoint passes (recomputing candidate pairs after merges) and drop the redundant 3rd `list_cluster_articles` call (`2548`, `2708`).

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd backend && uv run python -m pytest tests/test_clustering_updates.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add backend/app/pipeline/dedup_cluster.py backend/app/worker.py backend/tests/test_clustering_updates.py
git commit -m "fix(clustering): add bn/en sub-centroids, cycle walk, and merge ref repointing"
```

---

### Task 4: Developing Events Step A2 Anti-Mega-Blob Rewrite & Tier-1 Crisis Floor

**Files:**
- Modify: `backend/app/pipeline/developing_events.py:89-90,308-336,1441-1653,1704-1984,2008-2297,2493-2698`
- Modify: `backend/app/worker.py:4032`
- Test: `backend/tests/test_developing_events_pipeline.py`

**Interfaces:**
- Consumes: `sync_developing_events`, `_match_unattached_clusters_to_events_sync`, `classify_event_cluster_eligibility`, `recompute_event_aggregates`.
- Produces: Category-gated, frozen-medoid-bounded Step A2 attachment (`_MEDOID_MIN_COSINE = 0.70`, `_DECAY_TAU_DAYS = 14.0` with 2-day grace), headline-only frequency-ranked `entity_anchors`, and `corroboration_index >= 50.0` Tier-1 `crisis` floor.

- [ ] **Step 1: Write the failing tests in `backend/tests/test_developing_events_pipeline.py`**

```python
def test_step_a2_blocks_cross_category_mega_blob_and_ranks_anchors_by_salience():
    from app.pipeline.developing_events import (
        _cap_bilingual_entity_anchors_salience,
        _cluster_matches_active_event,
    )

    # Generic tokens & [Outlet] brackets in summaries must not bridge unrelated categories
    # Alphabetically late rare entities ("yunus", "knf", "rohingya") must survive 64-cap over generic "arrested"
    ranked = _cap_bilingual_entity_anchors_salience(
        {"arrested": 1, "accused": 1, "yunus": 5, "knf": 4, "rohingya": 3},
        limit=3,
    )
    assert set(ranked) == {"yunus", "knf", "rohingya"}


def test_multi_cluster_crisis_requires_corroboration_floor():
    from app.pipeline.developing_events import classify_event_cluster_eligibility

    # Two single-outlet (corr=25) police arrest clusters must not promote to 'crisis'
    ...
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd backend && uv run python -m pytest tests/test_developing_events_pipeline.py -k "mega_blob or crisis_requires_corroboration" -v`
Expected: FAIL

- [ ] **Step 3: Implement Developing Events Step A2, Tier-1 `crisis` floor & lifecycle fixes**
- In `developing_events.py`:
  - **Step A2 anti-chaining:** Require `cluster.primary_category == event.primary_category` (`1848-1849`) for both `crisis` and `trending`; compare candidate against BOTH `event.centroid_embedding` AND `root_cluster` frozen medoid (`min_medoid_cos >= 0.70`) with exponential time decay `cos_adj = cos * math.exp(-max(0.0, age_days - 2.0) / 14.0)`; require `>= 2` shared entity anchors (unless `cos >= 0.84`) and run borderline attaches (`0.72 <= cos < 0.82`) through `RuleBasedPairVerifier` / `pair_verifier`.
  - **Clean entity anchors & districts:** Extract `entity_anchors` exclusively from clean cluster/article titles (`headline_en/bn` without `[Outlet]` summary tags!) via `_extract_bilingual_entity_tokens`, rank by corpus frequency/salience before `[:64]` truncation (`_cap_bilingual_entity_anchors_salience`), and populate `event.affected_district_ids` from cluster `district_id`s (not every passing `mentioned_district_ids`!) with majority-vote `primary_district_id` tie-breaking.
  - **Step A2 → B ordering & locks:** Re-run lineage propagation after Step A2 attaches a parent before running Step B, and skip children whose external `parent_cluster_id` belongs to a retired/archived/locked event (`_connected_unattached_components` at `1926-1937`).
  - **Tier-1 `crisis` floor:** Require `corroboration_index >= 50.0` (or `>= 2` distinct original outlets) before `unrest`/`law_enforcement`/`transport` promotes to `crisis` (`308-336`, `1585-1601`).
  - **Dossier & lifecycle integrity:** Check `bool(settings.LLM_API_KEY.strip())` before forcing `allow_llm=True` (`worker.py:4032`), add single-item bisect + `e_<uuid8>` batch keys in `synthesize_event_dossier_batch_llm`, run Step C `> 14d -> archived` transitions *before* dirty LLM synthesis (`2493-2530`), preserve manual `monitoring` overrides (`1651-1652`), clear emptied event columns (`1496-1511`), and include source/corroboration/district/spotlight/category changes in `materially_changed` (`1736-1742`).

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd backend && uv run python -m pytest tests/test_developing_events_pipeline.py tests/test_developing_events_worker.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add backend/app/pipeline/developing_events.py backend/app/worker.py backend/tests/test_developing_events_pipeline.py
git commit -m "fix(events): prevent Step A2 mega-blobs via category/medoid/salience gates and add crisis corroboration floor"
```

---

### Task 5: OASIS CAP v1.2 Lifecycle, Hazard-Tiered Alert TTLs & Poller Fixes

**Files:**
- Modify: `backend/app/pipeline/alerts/cap_xml.py:116-193,322`
- Modify: `backend/app/pipeline/alerts/rss_alert.py:135`
- Modify: `backend/app/pipeline/alerts/json_api.py:131-135,201-296,350,401,455,493-508`
- Modify: `backend/app/pipeline/alerts/html_bulletin.py:464-465,558-606`
- Modify: `backend/app/pipeline/alerts/normalizer.py:395-413,510-533,948-1042`
- Modify: `backend/app/pipeline/alerts/poller.py:204,340-364,534-588`
- Modify: `backend/app/db/repositories.py:75-93,236-254`
- Modify: `backend/seed/alert_sources.json`
- Test: `backend/tests/test_alert_adapters.py`, `backend/tests/test_llm_alerts_profile.py`

**Interfaces:**
- Consumes: `parse_cap_xml`, `parse_rss_alert_entries`, `JsonApiAdapter`, `HtmlBulletinAdapter`, `maybe_translate_alert_batch`, `upsert_alert`, `expire_stale_alerts`.
- Produces: CAP `CancelledReference` propagation and non-null `expires_at` across all adapters.

- [ ] **Step 1: Write the failing tests in `backend/tests/test_alert_adapters.py` and `backend/tests/test_llm_alerts_profile.py`**

```python
def test_cap_xml_drops_exercise_test_and_handles_cancel():
    from app.pipeline.alerts.cap_xml import parse_cap_xml

    # status="Exercise" and status="Test" must return 0 active alerts;
    # msgType="Cancel" with <references> must emit cancellation targets, not a live hazard alert.
    ...


def test_rss_and_json_adapters_enforce_fallback_ttl_when_expires_missing():
    # usgs-bd-quakes, dmp-traffic-alerts, rumor-scanner, dismislab, fact-watch, cirt-cyber-alerts
    # must never emit expires_at=None when source config/fallback TTL applies.
    ...
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd backend && uv run python -m pytest tests/test_alert_adapters.py -k "exercise_test or fallback_ttl" -v`
Expected: FAIL

- [ ] **Step 3: Implement CAP v1.2 state machine, hazard-tiered TTLs & adapter/poller fixes**
- `cap_xml.py`: accept ONLY `status == "Actual"` (`116-117`); handle `msgType == "Cancel"` + `<references>` (`sender,identifier,sent`) by retiring matching alerts instead of inserting active rows; fallback `expires_at = issued_at + timedelta(hours=24)` if `<expires>` omitted; add timeout & 1 retry to `_fetch_cap_doc` (`322`).
- `seed/alert_sources.json` + adapters (`rss_alert.py:135`, `json_api.py:131,294`, `html_bulletin.py:592`): assign hazard-tiered default TTLs (`usgs-bd-quakes`: 24h, `dmp-traffic-alerts`: 12h, `cirt-cyber-alerts`: 14d, `rumor-scanner`/`dismislab`/`fact-watch`: 14d) and add a `14d` fallback sweep in `expire_stale_alerts` (`repositories.py:244`) for any legacy `expires_at IS NULL` rows.
- `repositories.py:75-93`: include `geom` and `issued_at` in `_ALERT_CHANGE_FIELDS`.
- `html_bulletin.py`: filter `max_age_days` *before* slicing `max_items` (`464`), skip already-expired rows instead of re-inserting `expires_at = now - 1s` (`593`), and hash canonical `link` (not mutable `detail_title`, `600`).
- `json_api.py`: isolate `_fetch_usf_bmd` requests per hazard param with timeout/retry and sort globally by severity before `[:max_items]` (`493-508`), validate `BD`-prefixed pcodes (`401`), and strip full Lexical AST from `rumor-scanner` `raw_payload` (`350`, keep compact snippet + metadata).
- `normalizer.py` & `poller.py`: fix spill loop to preserve `sub_pending` across retries and fail closed on 0-item responses (`1002-1042`), require majority Bangla chars (or `default_source_language`) in `_detect_translation_direction` (`403`), reuse `instruction_en/bn` from DB (`565`), wrap `record_llm_usage` (`948`) in `begin_nested()`, hold back `last_etag`/`last_modified` when translation failed (`360`), and remove duplicate `hydrate_model_quota_state` (`poller.py:204` vs `worker.py:2889`).

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd backend && uv run python -m pytest tests/test_alert_adapters.py tests/test_llm_alerts_profile.py tests/test_alerts_api.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add backend/app/pipeline/alerts/ backend/app/db/repositories.py backend/seed/alert_sources.json backend/tests/test_alert_adapters.py backend/tests/test_llm_alerts_profile.py
git commit -m "fix(alerts): enforce CAP v1.2 status/cancel rules, hazard-tiered TTLs, and translation/poller resilience"
```

---

### Task 6: `news_extractor.py` Precision & Transactional Alert Retirement

**Files:**
- Modify: `backend/app/pipeline/alerts/news_extractor.py:20-83,164-196,321-368,417-505`
- Modify: `backend/app/worker.py:720-760,2315,2604`
- Modify: `backend/app/pipeline/developing_events.py:1648`
- Modify: `backend/app/api/admin_events.py:398-400`
- Test: `backend/tests/test_news_incident_alerts.py`

**Interfaces:**
- Consumes: `classify_news_incident_alert`, `extract_news_incident_alerts`, `_reconcile_merged_cluster_events`.
- Produces: `retire_incident_alerts_for_refs(session: AsyncSession, external_ids: Sequence[str], *, now_utc: datetime) -> int`.

- [ ] **Step 1: Write the failing tests in `backend/tests/test_news_incident_alerts.py`**

```python
@pytest.mark.asyncio
async def test_news_extractor_ignores_non_hazard_police_items_and_retires_archived_events(db_session):
    from app.pipeline.alerts.news_extractor import classify_news_incident_alert, retire_incident_alerts_for_refs

    # Individual affair arrest warrant / welfare grant / lost mobile / flag rally must return None
    assert classify_news_incident_alert(
        title="Arrest warrant issued against DMP officer over extramarital affair",
        summary="",
        category="crime",
        corroboration_index=75.0,
    ) is None
    assert classify_news_incident_alert(
        title="700-ft Victory Day flag rally held in Bogura",
        summary="",
        category="civic",
        corroboration_index=75.0,
    ) is None
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd backend && uv run python -m pytest tests/test_news_incident_alerts.py -k "non_hazard_police_items" -v`
Expected: FAIL

- [ ] **Step 3: Implement hazard precision & transactional alert retirement**
- Tighten `_LAW_FORCE_RE` and `unrest` patterns (`news_extractor.py:50-83, 174-196`) to require active public-safety disruptions (curfews, mass clashes, road/rail blockades, raids/shootouts, mass evacuations), explicitly rejecting individual warrants, welfare grants, lost/recovered mobile handsets, ceremonial rallies, and isolated traffic crashes without blockade/strike.
- Expand `_FOREIGN_PLACE_RE` (`20-26`) with Bangla foreign place tokens and apply it unconditionally before promoting incident alerts.
- Add `retire_incident_alerts_for_refs(session, external_ids, now_utc=...)` (`is_active=False`, `expires_at=now_utc`, emit `alert_expired` outbox event) and invoke it immediately when:
  - a cluster is deleted/merged (`worker.py:748`, `2604` -> `cluster:<id>`),
  - a `DevelopingEvent` transitions to `archived`/`resolved` (`developing_events.py:1648`), is absorbed (`worker.py:2315`), or is force-retired (`admin_events.py:398-400` -> `event:<id>`), and inside `extract_news_incident_alerts` (`419`) for any inactive/retired event.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd backend && uv run python -m pytest tests/test_news_incident_alerts.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add backend/app/pipeline/alerts/news_extractor.py backend/app/worker.py backend/app/pipeline/developing_events.py backend/app/api/admin_events.py backend/tests/test_news_incident_alerts.py
git commit -m "fix(alerts): narrow news_extractor public-safety triggers and retire alerts on merge/archive"
```
