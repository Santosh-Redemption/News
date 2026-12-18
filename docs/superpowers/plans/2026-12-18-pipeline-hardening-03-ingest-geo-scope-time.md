# Pipeline Hardening 03: Ingestion, Scope Filter, Geocoder & Event Time Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Fix feed polling losses and 72h tombstone re-fetch loops, stop Bangla `র‍্যাব` ZWJ corruption and Prothom Alo navbar leakage, fix `scope_filter`/`classifier` false drops and foreign leaks, drop the redundant ~1.3 GB GLiNER fallback while fixing CLIFF-CLAVIN publisher bias and shared landmark aliases, and eliminate `+18h` event-time future leaks and midnight `day_slice` ghost pins.

**Architecture:** Add a compact `seen_urls` hash table, a Miniflux-style `feed_frontier` URL discovery queue, and persisted per-article classification columns (`article_category`, `article_subcategory`, `article_cls_confidence`) via Alembic `0014` (`down_revision = "0013"`). Separate feed discovery (`feed_frontier`) from bounded HTML fetching (`max_articles_per_outlet`) so `ETag`/`304` never loses burst overflow (`11..N`), preserve `U+200D` ZWJ inside Bangla conjuncts, enable Trafilatura `favor_precision=True` + link-density nav guard, keep `pyahocorasick` HDX COD-AB with full candidate-set landmark scoring and tie-breaker-only `outlet_district_id` (no Mordecai3/Elasticsearch), and enforce a hard-news `+15m` future guard + modal consensus + full `22:00–23:59 BST` `cluster_removed` emission.

**Tech Stack:** Python 3.12, SQLAlchemy 2.0 (`asyncpg`), Alembic (`0014`), `trafilatura`, `pyahocorasick`, `dateparser`, `pytest`, `ruff`.

**Spec:** [news_worker_pipeline_audit.md](file:///home/bad/.gemini/antigravity/brain/febd642c-ee2c-4af2-9f67-de5fbe6100cc/news_worker_pipeline_audit.md) (Stages 1, 4, 5, Stage 8 #1) & [news_pipeline_best_practices.md](file:///home/bad/.gemini/antigravity/brain/febd642c-ee2c-4af2-9f67-de5fbe6100cc/news_pipeline_best_practices.md) (Playbooks 3 & 5).

## Global Constraints
- Python 3.12; `cd backend && uv run ruff check . && uv run python -m pytest -v` must pass after every task.
- Zero ML/ONNX/Textual imports in `app.main`.
- Zero changes to `/home/bad/Documents/Labs/Hackathon/master_plan/contracts/news_map/*` or Contract v2.6 JSON response shapes.
- Worker RSS `< 3.5 GB`; Azure `vm-db` is `1 GiB RAM`; zero new required runtime dependencies; 100% offline `pytest` green.
- Alembic chain: `0013` → `0014` (this plan) → `0015`.

## Review Focus
1. An outlet returning `15` unseen items (`> max_articles_per_outlet=10`) must durably enqueue all `15` into `feed_frontier`, safely advance `ETag`/`Last-Modified` after Phase 1 commit, fetch `1..10` on Tick 1, and drain `11..15` on Tick 2 even on `304 Not Modified`, while `filtered` URLs in `seen_urls` suppress re-fetching for `90d`.
2. Bangla `র‍্যাব` and `র‍্যালি` must keep `U+200D` ZWJ intact after `normalize_bangla` and `strip_article_boilerplate`, while Prothom Alo fallback nav chrome (`Login\nসর্বশেষ\nবাংলাদেশ...`) is rejected before storing `body`.
3. Domestic casualty/disaster/AQI stories (`5 workers burned in Dhaka factory`, `ডেঙ্গুতে মৃত্যু`, `ঢাকার বাতাস বিপজ্জনক`) must stay `in_scope=True`, while US-Iran, Hormuz, Darjeeling, IPL, `আজকের কার্টুন`, and `Caption 1/2` are rejected.
4. A national macro story or foreign story carried by a Bogura `scope='local'` outlet with zero Bangladesh district hits must resolve to `National` (never Bogura `BD5010`), and `'united hospital'` in Dhaka text must resolve to Dhaka `BD3026` rather than Jashore `BD4041`.
5. A same-day weekday rally published at `09:00 BST` (`"বুধবার রাত ৮টায় সমাবেশ"`) must NOT become a `confidence="high"` incident `+11h` in the future, and shifting a `22:30 BST` cluster to `18:00 BST` on the same date must emit `cluster_removed` for `D+1` (`day_slice` lookback).

---

## File Structure Overview
- Create: `backend/alembic/versions/0014_seen_urls_frontier_and_article_cls_cols.py`
- Modify: `backend/app/db/models.py` (`SeenUrl`, `FeedFrontier`, `NewsArticle.article_category/subcategory/cls_confidence`)
- Modify: `backend/app/db/repositories.py` (`list_landmarks` candidate order, `seen_urls` & `feed_frontier` bulk queue helpers)
- Modify: `backend/app/pipeline/ingest.py` (`feed_frontier` discovery-vs-fetch split, safe ETag after queue commit, `minhash != b""` edit check, out-of-scope edit `filtered` fix, `_DomainRateLimiter` sleep outside semaphore, `<sitemapindex>` multi-page + `+15m` date clamp, `favor_precision=True` + nav-density guard)
- Modify: `backend/app/pipeline/normalize.py` (ZWJ `U+200D` conjunct preservation, `Caption \d+`/cartoon/trivia/division junk, `: সময়`/bullet lead fixes)
- Modify: `backend/app/pipeline/scope_filter.py` (`latestnews`, pre-exemption subcategory order, BD casualty/epidemic exemptions, `travel` BD-nexus, body nexus & `_FOREIGN_SUBJECT_TITLE_RE` cleanup)
- Modify: `backend/app/pipeline/classifier.py` (shield `travel`/`rss_section`/`_SPORTS_TITLE_RE` from ridge overwrite, `আ.লীগ`/`by-election` token parity, English plurals, Bangla `-কে`/`-দের`/`-টি`/`-গুলো`, `জরুরি` heuristic)
- Modify: `backend/app/pipeline/geocoder.py` (disable redundant GLiNER fallback, `_CAMPUS_EVENT_CUE_RE` Bangla boundaries, tie-breaker-only `outlet_district_id`, candidate-set shared landmarks & hospital upazila check, all Sadar matches, missing Bangla suffixes)
- Modify: `backend/app/pipeline/event_time.py` (`+15m` hard-news no-future guard, `bullet_indices[0] <= 2` masking, `"গতকাল রাত ১২টা"`, afternoon bare clocks, MDY/Bangla headers, Falgun leap check, modal consensus)
- Modify: `backend/app/pipeline/summarizer.py` & `backend/app/worker.py` (`22:00–23:59 BST` `cluster_removed`, `_mark_article_filtered` recompute, persisted article cls consensus, cross-upazila `locality_name`, weighted `>=3` district generalization)
- Tests: `backend/tests/{test_ingest_dedup.py,test_scope_filter.py,test_classifier.py,test_geocoder.py,test_event_time.py,test_citations_and_trace.py,test_storage_pruning.py}`

---

### Task 1: Alembic `0014_seen_urls_frontier_and_article_cls_cols.py`, `feed_frontier` URL Queue & Sitemap/Poller Fixes

**Files:**
- Create: `backend/alembic/versions/0014_seen_urls_frontier_and_article_cls_cols.py`
- Modify: `backend/app/db/models.py:579-670`
- Modify: `backend/app/db/repositories.py`
- Modify: `backend/app/pipeline/ingest.py:273-296,504-585,666-668,814-911,1254-1271,1372-1432,1780-1908`
- Modify: `backend/app/worker.py:661-772,816-832,2830-2835`
- Test: `backend/tests/test_ingest_dedup.py`, `backend/tests/test_storage_pruning.py`

**Interfaces:**
- Consumes: `poll_due_outlets` (`ingest.py`), `_mark_article_filtered` (`worker.py:661`), `prune_stale_storage` (`worker.py:2770`).
- Produces: `SeenUrl` (`seen_urls`), `FeedFrontier` (`feed_frontier`), `NewsArticle.article_category`, `article_subcategory`, `article_cls_confidence`, `enqueue_feed_frontier_candidates(...)`, and `dequeue_feed_frontier_batch(...)`.

- [ ] **Step 1: Write the failing tests in `backend/tests/test_ingest_dedup.py` and `backend/tests/test_storage_pruning.py`**

```python
@pytest.mark.asyncio
async def test_feed_frontier_drains_burst_overflow_and_retries_failed_fetch_across_304(db_session):
    # Tick 1: 200 OK returns 15 unseen items (max_articles_per_outlet=10). All 15 enqueue in feed_frontier,
    # ETag advances after frontier commit, items 1..10 fetch (1 HTML timeout schedules backoff retry).
    # Tick 2: Feed returns 304 Not Modified; items 11..15 (+ due retry) drain from feed_frontier cleanly.
    ...


@pytest.mark.asyncio
async def test_inplace_edit_with_empty_minhash_sig_does_not_crash_poll(db_session):
    from app.pipeline.ingest import _is_material_inplace_edit
    # Stored empty minhash_sig=b"" must fall back to title/length comparison instead of raising ValueError.
    assert _is_material_inplace_edit(...) in (True, False)
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd backend && uv run python -m pytest tests/test_ingest_dedup.py -k "feed_frontier_drains_burst or empty_minhash_sig" -v`
Expected: FAIL

- [ ] **Step 3: Create migration `0014_seen_urls_frontier_and_article_cls_cols.py` (`down_revision = "0013"`) and implement `feed_frontier` + ingestion safety**
- Migration `0014`:
  - Create `seen_urls(url_hash BYTEA PRIMARY KEY, outlet_id VARCHAR(64) NOT NULL REFERENCES outlets(id) ON DELETE CASCADE, status VARCHAR(16) NOT NULL, seen_at TIMESTAMPTZ NOT NULL DEFAULT now())` + `ix_seen_urls_seen_at` (`~40B`/row, retained `90d`).
  - Create `feed_frontier(url_hash BYTEA PRIMARY KEY, outlet_id VARCHAR(64) NOT NULL REFERENCES outlets(id) ON DELETE CASCADE, url TEXT NOT NULL, title TEXT NULL, published_hint TIMESTAMPTZ NULL, lastmod_hint TIMESTAMPTZ NULL, rss_categories TEXT[] NOT NULL DEFAULT '{}', status VARCHAR(16) NOT NULL DEFAULT 'queued' CHECK (status IN ('queued','fetched','failed')), attempts INTEGER NOT NULL DEFAULT 0, discovered_at TIMESTAMPTZ NOT NULL DEFAULT now(), next_retry_at TIMESTAMPTZ NOT NULL DEFAULT now())` + `ix_feed_frontier_queued` (`(outlet_id, next_retry_at, discovered_at) WHERE status = 'queued'`).
  - Add `article_category VARCHAR(32) NULL`, `article_subcategory VARCHAR(32) NULL`, `article_cls_confidence DOUBLE PRECISION NULL` to `news_articles`.
- `ingest.py` & `repositories.py`:
  - **Discovery-vs-Fetch Split (`feed_frontier`):** Phase 1 bulk-enqueues **all** unseen Gate-1-passing candidates (`1..N`, no truncation at `10`) into `feed_frontier` via `INSERT ... ON CONFLICT DO NOTHING`; `outlet.last_etag`/`last_modified` advances ONLY after Phase 1 durably commits `feed_frontier` (never on Phase 1 feed failure), enabling fast `304 Not Modified` on subsequent ticks without dropping overflow (`11..N`). Phase 2 drains up to `max_articles_per_outlet` rows per outlet (`status = 'queued' AND next_retry_at <= now() AND attempts < 3`), marking successes `'fetched'` + upserting into `seen_urls`, and rescheduling failed HTML fetches with exponential backoff (`next_retry_at = now + 10m * 2**attempts`, marking `'failed'` at `attempts >= 3`).
  - Record Gate-2 `filtered` URLs into `seen_urls` (SHA-256 of canonical URL) and check `seen_urls` alongside `news_articles` in `_fetch_existing_urls`; prune `seen_urls` and completed/failed `feed_frontier` rows (`90d`/`14d`) while keeping `filtered` tombstone deletions safe from re-fetch loops.
  - Do not update `last_polled_at` to a full 45–60m cycle on Phase 1 feed failures (use short 10m retry backoff).
  - Add `minhash_sig != b""` check in `_find_editable_existing_candidates` (`1266`) + empty-bytes guard inside `_is_material_inplace_edit` (`1019`, `1875`).
  - When an edited article becomes out-of-scope (`1888-1907`), immediately set `pipeline_status='filtered'` (never `'ingested'` with `body=""`), and in `_mark_article_filtered` (`worker.py:680-752`), recompute cluster consensus/corroboration/summary when `remaining_cnt > 0` (promoting any wire duplicate if needed).
  - Release `_DomainRateLimiter` semaphore before `asyncio.sleep()` (`274-290`), cap per-outlet wall timeout (`45s`), parse sub-sitemaps beyond the 1st until `max_candidates` fills (`845-860`), rank `<lastmod>` above `kind_score` (`504`), reverse undated oldest-first sitemaps (`872`), and clamp future timestamps to `now_utc + timedelta(minutes=15)` (`666, 890`).

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd backend && uv run alembic upgrade head && uv run python -m pytest tests/test_ingest_dedup.py tests/test_storage_pruning.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add backend/alembic/versions/0014_seen_urls_frontier_and_article_cls_cols.py backend/app/db/models.py backend/app/db/repositories.py backend/app/pipeline/ingest.py backend/app/worker.py backend/tests/test_ingest_dedup.py backend/tests/test_storage_pruning.py
git commit -m "fix(ingest): add feed_frontier URL queue and seen_urls tombstones (0014), safe ETag, and sitemap fixes"
```

---

### Task 2: Bangla ZWJ Preservation, Trafilatura `favor_precision=True` & Boilerplate/Junk Fixes

**Files:**
- Modify: `backend/app/pipeline/normalize.py:12,61,82,218,230,266-311,370-442`
- Modify: `backend/app/pipeline/ingest.py:414-478,917-995,1101-1110`
- Test: `backend/tests/test_ingest_dedup.py`

**Interfaces:**
- Consumes: `normalize_bangla`, `clean_headline_for_matching`, `strip_article_boilerplate`, `is_junk_section_page`, `_extract_html_sync`.
- Produces: ZWJ-safe `normalize_bangla(text: str) -> str` preserving `"র‍্যাব"` and navbar-free `_extract_html_sync`.

- [ ] **Step 1: Write the failing tests in `backend/tests/test_ingest_dedup.py`**

```python
def test_normalize_bangla_preserves_zwj_in_rayaphala():
    from app.pipeline.normalize import normalize_bangla, strip_article_boilerplate

    assert normalize_bangla("র‍্যাব ও র‍্যালি") == "র‍্যাব ও র‍্যালি"
    assert "র‍্যাব" in strip_article_boilerplate("র‍্যাব অভিযানে আটক ২।")


def test_prothom_alo_navbar_boilerplate_rejected():
    from app.pipeline.normalize import is_junk_section_page, strip_article_boilerplate

    nav = "Login\nসর্বশেষ\nবাংলাদেশ\nরাজনীতি\nবিশ্ব\nখেলা\nবাণিজ্য\nমতামত"
    cleaned = strip_article_boilerplate(nav)
    assert len(cleaned.strip()) < 40 or is_junk_section_page("স্বাগতম", nav)
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd backend && uv run python -m pytest tests/test_ingest_dedup.py -k "preserves_zwj or navbar_boilerplate" -v`
Expected: FAIL

- [ ] **Step 3: Implement ZWJ preservation, Trafilatura `favor_precision=True`, and junk/headline fixes**
- `normalize.py`:
  - Remove `U+200D` from `_ZW_RE` (`12`) and strip `U+200D` *only* outside valid Bangla conjunct `র + ্ + \u200d + য` contexts (preserving `"র‍্যাব"`, `"র‍্যালি"`, `"র‍্যাংকিং"`).
  - Add Boilerpipe-style nav-chrome / short-line-ratio filter in `strip_article_boilerplate` (`370`) stripping stacked menu lines (`Login`, `সর্বশেষ`, `বাংলাদেশ`, `রাজনীতি`, `বিশ্ব`, `খেলা` blocks) and fix the `●` bullet chop (`386`) so bulleted takeaways boxes do not wipe legitimate opening prose unless preceded by nav headers.
  - Extend `is_junk_section_page` (`61, 82, 426-442`) to reject `Caption \d+`, `আজকের কার্টুন`, `এই দিনে`, numeric-only titles (`^\s*[0-9০-৯]+\s*$`), and bare division/district archive page titles (`"বরিশাল - ..."`).
  - Tighten `_is_masthead_or_media_suffix` (`230, 266-311`) so `:` + single generic Bangla/English word (`: সময়`, `: Sun`, `: Star`) is not stripped unless matched against the known outlet's masthead.
- `ingest.py`:
  - Call `trafilatura.extract(..., favor_precision=True)` (`414-468`) and reject `< 100`-char newspaper4k fallbacks that fail link/line-density boilerplate checks; fix `_clean_rss_snippet` (`992-993`) so valid short lead snippets aren't dropped by substring collision.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd backend && uv run python -m pytest tests/test_ingest_dedup.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add backend/app/pipeline/normalize.py backend/app/pipeline/ingest.py backend/tests/test_ingest_dedup.py
git commit -m "fix(normalize): preserve Bangla ZWJ for ra-yaphala, enable trafilatura precision mode, and drop nav/junk leaks"
```

---

### Task 3: `scope_filter.py` & `classifier.py` Precision/Recall Fixes & Persisted Consensus

**Files:**
- Modify: `backend/app/pipeline/scope_filter.py:104,198-217,319,401-423,642,809-982`
- Modify: `backend/app/pipeline/classifier.py:42-59,564,875,1352-1365,1654-1680,2075-2132`
- Modify: `backend/app/worker.py:590-638,1113-1133,1297-1302,2608-2642`
- Test: `backend/tests/test_scope_filter.py`, `backend/tests/test_classifier.py`

**Interfaces:**
- Consumes: `check_candidate_scope`, `check_article_scope`, `classify_article`, `fuse_lexical_and_embedding`, `NewsArticle.article_category/subcategory/cls_confidence` (Task 1).
- Produces: Accurate Bangladesh hard-news scope gate + persisted per-article classification consumed by `_recompute_cluster_consensus`.

- [ ] **Step 1: Write the failing tests in `backend/tests/test_scope_filter.py` and `backend/tests/test_classifier.py`**

```python
def test_scope_filter_keeps_bd_casualties_aqi_dengue_and_drops_foreign_without_taka_loophole():
    from app.pipeline.scope_filter import check_article_scope

    assert check_article_scope("5 workers burned in furnace explosion at Dhaka rod factory", "Five workers suffered burns in Shyampur...", url="https://example.com/bangladesh/1").in_scope is True
    assert check_article_scope("ডেঙ্গু ও হাম উপসর্গে আরও ৬ মৃত্যু", "ঢাকায় হাসপাতালে ভর্তি রোগী...", url="https://example.com/health/2").in_scope is True
    assert check_article_scope("ঢাকার বাতাস বিপজ্জনক, দূষিত শহরের তালিকায় দ্বিতীয়", "আজ ঢাকার এয়ার কোয়ালিটি ইনডেক্স...", url="https://example.com/bangladesh/3").in_scope is True
    assert check_article_scope("US-Iran secret talks stall over sanctions", "Losses estimated at 500 crore taka equivalent.", url="https://example.com/world/4").in_scope is False
    assert check_article_scope("Strait of Hormuz oil tankers hit by strike", "Global crude rose...", url="https://example.com/5").in_scope is False


def test_classifier_token_parity_plurals_and_ridge_shield():
    from app.pipeline.classifier import classify_article, fuse_lexical_and_embedding

    assert classify_article("By-election protests erupt after five-year plan", "").category != "other"
    lex = classify_article("Dhaka to Cox's Bazar flight delayed", "", url="https://example.com/travel/1")
    fused = fuse_lexical_and_embedding(lex, {"health": 0.90, "transport": 0.05}, min_emb_conf=0.38)
    assert fused.subcategory == "travel" and fused.category != "health"
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd backend && uv run python -m pytest tests/test_scope_filter.py tests/test_classifier.py -k "bd_casualties or ridge_shield" -v`
Expected: FAIL

- [ ] **Step 3: Implement scope-filter, classifier, ridge-fusion & persisted consensus fixes**
- `scope_filter.py`:
  - Remove `"latestnews"` from `_BLOCKED_URL_SECTIONS` (`104`); move `_is_dropped_subcategory_exempt` check *before* URL/RSS subcategory rejection (`841-842, 951-952`); exempt BD casualties, factory explosions, epidemics (dengue/Nipah/measles), hospital crises, and hazardous AQI from `category == "health"` drops (`959-960`); require `_has_bangladesh_nexus` on `travel` (`809, 910`); tighten `_has_bangladesh_nexus` by removing ambiguous currency/generic legal words (`"টাকা"`, `"taka"`, `"হাইকোর্ট"`, `"সুপ্রিম কোর্ট"`) from body-only triggers (`217, 319, 642`), and expand `_FOREIGN_SUBJECT_TITLE_RE` (`401-423`) with major foreign geopolitics (`ভারত`/`india`, `চীন`/`china`, `পাকিস্তান`/`pakistan`, `মিয়ানমার`/`myanmar`, `আমেরিকা`/`us`/`iran`, `ব্রিটেন`/`uk`, `দার্জিলিং`/`darjeeling`, `হরমুজ`/`hormuz`, `ipl`).
- `classifier.py`:
  - Shield `travel`, `rss_section`, and `_SPORTS_TITLE_RE` in `fuse_lexical_and_embedding` (`2085`) and require `lex.confidence < 0.70` before ridge overrides (`2111`); harmonize `_build_keyword_index` (`875`) with `_TOKEN_STREAM_RE` (`আ.লীগ`, `by-election`, `five-year plan`), add English plural/inflection stemming (`1352-1365`) and missing Bangla suffixes (`-কে`, `-দের`, `-টি`, `-টির`, `-গুলো` at `42-59`), and narrow `_EDITORIAL_HEURISTIC_TITLE_RE` (`1654`) so trailing `জরুরি` news breaks stay `news`.
- `worker.py`:
  - Store `(cls_res.category, cls_res.subcategory, cls_res.confidence)` onto `NewsArticle.article_category/subcategory/cls_confidence` during processing and read those persisted columns in `_recompute_cluster_consensus` (`590-638`), eliminating both `include_embeddings=True` WAN downloads (`1297`) and `>72h` empty-body consensus degradation! Fix `is_travel_alert` (`592`) to use majority/current originals rather than a one-way ratchet.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd backend && uv run python -m pytest tests/test_scope_filter.py tests/test_classifier.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add backend/app/pipeline/scope_filter.py backend/app/pipeline/classifier.py backend/app/worker.py backend/tests/test_scope_filter.py backend/tests/test_classifier.py
git commit -m "fix(scope-cls): fix BD hard-news false drops, foreign/currency leaks, ridge shield, and persisted article consensus"
```

---

### Task 4: Drop Redundant GLiNER Fallback, CLIFF-CLAVIN `outlet_district_id` Tie-Breaker & Candidate-Set Landmark Scoring

**Files:**
- Modify: `backend/app/pipeline/geocoder.py:60-71,612-637,810-817,917-986,1346-1351,1766-1800,1905-1907,2009-2096,2204-2216`
- Modify: `backend/app/db/repositories.py:59-64`
- Modify: `backend/app/worker.py:224-261,354-392,510-544,640-658,1025-1051,3248-3251`
- Test: `backend/tests/test_geocoder.py`

**Interfaces:**
- Consumes: `GeoGazetteer.geocode`, `LazyTransformerLocationNer`, `_should_generalize_cluster_to_national`, `_upgrade_cluster_location`.
- Produces: Lightweight AC-only geocoding (`ner=NullLocationNer()` by default in worker), candidate-set landmark scoring, and tie-breaker-only `outlet_district_id`.

- [ ] **Step 1: Write the failing tests in `backend/tests/test_geocoder.py`**

```python
def test_geocoder_campus_word_boundary_and_outlet_prior_tiebreaker_only(gazetteer):
    # "হলে" must NOT disable _AFFILIATION_STOP_PHRASES on "ঢাকা শিক্ষা বোর্ড"
    res1 = gazetteer.geocode("নির্বাচন হলে ঢাকা শিক্ষা বোর্ড ও ঢাকা ওয়াসার নীতিমালা বদলাবে", "")
    assert res1.location_precision == "National"

    # Local Bogura outlet running a macro story with ZERO place mentions must stay National
    res2 = gazetteer.geocode("স্বর্ণের দাম বেড়েছে, নতুন নীতিমালা প্রকাশ", "বাংলাদেশ ব্যাংকের বিজ্ঞপ্তিতে বলা হয়েছে...", outlet_district_id="BD5010")
    assert res2.location_precision == "National" and res2.district_id is None

    # Shared landmark alias 'united hospital' with Dhaka context resolves to BD3026, not Jashore BD4041
    res3 = gazetteer.geocode("Fire breaks out at United Hospital in Dhaka", "")
    assert res3.location_precision == "Exact" and res3.district_id == "BD3026"
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd backend && uv run python -m pytest tests/test_geocoder.py -k "campus_word_boundary or outlet_prior_tiebreaker" -v`
Expected: FAIL

- [ ] **Step 3: Implement CLIFF-CLAVIN tie-breaker, candidate-set landmarks, Bangla boundaries/suffixes & remove GLiNER overhead**
- `geocoder.py`:
  - Default `worker.py:3248-3251` to `NullLocationNer()` (and gate `LazyTransformerLocationNer` behind an opt-in config flag + failure sentinel, never feeding NER spans back into `self._scan_zone()` without full-text foreign context), reclaiming `~1.3 GB` RSS and stopping false foreign-capital Dhaka pins.
  - Add Bangla word boundary assertions `(?<![\u0980-\u09FF])হল(?![\u0980-\u09FF])` to `_CAMPUS_EVENT_CUE_RE` (`619`) so `"হলে"`/`"হলো"`/`"টহল"`/`"মহল"` never disable `_AFFILIATION_STOP_PHRASES`.
  - Change Step 5 (`2204-2216`) so `outlet_district_id` is ONLY used as a **disambiguation tie-breaker** when competing text candidates tie (e.g., `Sadar` or shared landmark aliases)—never inventing a `District-wide` pin when zero Bangladesh places appear in text.
  - Store `list[int]` (all landmark indices) per alias in `_build_automaton` (`1350`) instead of `lm_indices[0]`, pick `best_lm` *per winning district* (`2054-2096`) excluding thanas inside `best_lm.upazila_id`, include upazila-inferred districts in hospital referral suppression (`2016-2025`), record all matching Sadar `upazila` names (`1905-1907`), and add missing Bangla suffixes (`-তেই`, `-েই`, `-েও`, `-ই`, `-ও`, `-স্থ`, `-বাসী`, `-বাসীর`, `-এতে` at `60-71`).
- `worker.py`:
  - Preserve district mention weights in `_should_generalize_cluster_to_national` (`224-236, 640-658`), align `_upgrade_cluster_location` (`359`) with `_upgrade_cluster_location_from_snapshot` (`518`), and require `upazila_id` match before copying `locality_name_en/bn` (`374-392, 529-543`, clearing stale locality on `Upazila -> Exact` when landmark has `None`).

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd backend && uv run python -m pytest tests/test_geocoder.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add backend/app/pipeline/geocoder.py backend/app/db/repositories.py backend/app/worker.py backend/tests/test_geocoder.py
git commit -m "fix(geocoder): use tie-breaker-only local prior, candidate-set landmarks, Bangla boundaries, and drop GLiNER fallback"
```

---

### Task 5: Hard-News `event_time` No-Future Guard, Modal Consensus & BST Midnight `cluster_removed` SSE

**Files:**
- Modify: `backend/app/pipeline/event_time.py:480-481,861-882,1030-1039,1183-1195,1712-1750,1859-1876,1955-1982,2138-2175`
- Modify: `backend/app/pipeline/summarizer.py:192-211,1805-1846`
- Modify: `backend/app/worker.py:731-746,2531-2601`
- Test: `backend/tests/test_event_time.py`, `backend/tests/test_citations_and_trace.py`

**Interfaces:**
- Consumes: `extract_event_time_detailed`, `resolve_cluster_event_time`, `compute_affected_dates`.
- Produces: Strictly past-bounded hard-news `event_time` (`<= published_time + 15m`), modal consensus, and `[D-1, D]` `cluster_removed` SSE symmetry.

- [ ] **Step 1: Write the failing tests in `backend/tests/test_event_time.py` and `backend/tests/test_citations_and_trace.py`**

```python
def test_event_time_blocks_same_day_future_weekday_and_fixes_midnight_and_pm_clocks():
    from app.pipeline.event_time import extract_event_time_detailed

    pub = datetime(2026, 12, 16, 9, 0, tzinfo=ZoneInfo("Asia/Dhaka"))  # Wednesday 09:00 BST
    res = extract_event_time_detailed("বুধবার রাত ৮টায় সমাবেশ", "", pub)
    assert res.event_time <= pub + timedelta(minutes=15)

    res_mid = extract_event_time_detailed("গতকাল রাত ১২টায় আগুন লাগে", "", pub)
    assert res_mid.event_time.astimezone(ZoneInfo("Asia/Dhaka")).date() == date(2026, 12, 16)


def test_cluster_removed_emits_for_next_day_lookback_on_late_bst_shift():
    from app.pipeline.summarizer import compute_affected_dates
    # Shifting 22:30 BST (affects D, D+1) -> 18:00 BST (affects D) must include D+1 in removed dates.
    ...
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd backend && uv run python -m pytest tests/test_event_time.py tests/test_citations_and_trace.py -k "future_weekday or next_day_lookback" -v`
Expected: FAIL

- [ ] **Step 3: Implement event-time guards, modal consensus & midnight `cluster_removed` symmetry**
- `event_time.py`:
  - Enforce hard-news `is_future = candidate_dt > published_bst + timedelta(minutes=15)` even for unmodified same-day weekdays (`1740-1745`), rolling back or dropping future scheduled announcements (`confidence="fallback"`).
  - Restrict `●` bullet masking (`1030-1039`) strictly to `bullet_indices[0] <= 2` matching `normalize.py:392`; advance `"গতকাল রাত ১২টা"` (`973, 1713-1722`) to `D 00:00`; resolve unanchored `"দেড়টা"`/`"৩টা"` (`1865-1866, 1972`) using afternoon context (`13:30`/`15:00`) when `published_bst.hour >= 13`; tighten MDY/Bangla publish-header regexes (`861-882`); dynamically compute Falgun leap-year days (`29` vs `30` at `480-481`) and parse Bangla month + Gregorian year (`1190`); pick the largest agreeing modal timestamp cluster in `resolve_cluster_event_time` (`2165-2172`) with `full`-body priority over earliest outlier.
- `summarizer.py` & `worker.py`:
  - Compute `old_dates = set(compute_affected_dates(prev_event_time))` vs `new_dates = set(compute_affected_dates(cluster.event_time))` (`summarizer.py:1828`) and emit `cluster_removed` for every date in `old_dates - new_dates` (and for all dates in `compute_affected_dates(cluster.event_time)` on deletion/merge/generalization at `worker.py:744, 2599` and `summarizer.py:1844`), gating `cluster_removed` on `emit_outbox`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd backend && uv run python -m pytest tests/test_event_time.py tests/test_citations_and_trace.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add backend/app/pipeline/event_time.py backend/app/pipeline/summarizer.py backend/app/worker.py backend/tests/test_event_time.py backend/tests/test_citations_and_trace.py
git commit -m "fix(event-time): enforce hard-news future guard, modal consensus, and 22:00 BST cluster_removed symmetry"
```
