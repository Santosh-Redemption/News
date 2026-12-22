<div align="center">

# Aparajeyo News Intelligence Engine & Portal

**Bilingual (`Bangla / English`) Bangladesh news intelligence backend, cross-lingual event-clustering pipeline, Contract v2.5 Map, Search & Developing Events API, and `Next.js 16` editorial portal.**

![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?style=flat-square&logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-Contract_v2.5-009688?style=flat-square&logo=fastapi&logoColor=white)
![Next.js 16](https://img.shields.io/badge/Next.js-16-000000?style=flat-square&logo=nextdotjs&logoColor=white)
![ParadeDB PG 17](https://img.shields.io/badge/ParadeDB-PG_17-336791?style=flat-square&logo=postgresql&logoColor=white)
![Tests 656 across 41 modules](https://img.shields.io/badge/tests-656_across_41_modules-2EA44F?style=flat-square)
![Languages Bangla | English](https://img.shields.io/badge/languages-Bangla_%C2%B7_English-0A7E8C?style=flat-square)

<p>
  <a href="#features">Features</a> ·
  <a href="#architecture">Architecture</a> ·
  <a href="#quickstart">Quickstart</a> ·
  <a href="#intelligence-pipeline">Pipeline</a> ·
  <a href="#api-reference">API Reference</a> ·
  <a href="#news--official-alert-sources">Sources</a> ·
  <a href="#testing--evaluation">Testing</a> ·
  <a href="#data-attribution">Attribution</a>
</p>

</div>

---

## Features

- **Two-Phase Multi-Format Ingestion, Frontier Queue & Same-URL Edit Detection:** Polls **90 active** out of **135 curated Bangladeshi outlets** (**54** National / **29** active + **81** Local / **61** active across **37** districts; active feeds: **41** direct RSS/Atom, **21** XML sitemaps with `<lastmod>`, **28** Google News RSS; **13** with per-outlet `section_map` regexes) with concurrency-capped outbound feed polling (`20` concurrent fetches + 1 transient `httpx.TransportError` retry), deterministic per-outlet phase staggering in daemon mode (`stagger_polls=True` via `_align_polled_timestamp`, spreading `45m`/`60m` outlets evenly across ticks without altering DB `poll_interval_minutes`), conditional GETs (`ETag` / `If-Modified-Since`), a durable `feed_frontier` two-phase discovery-vs-fetch URL queue (draining burst overflow `11..N` across ticks with exponential backoff even under `ETag`/`304`, plus immediate drain-only Phase 2 recovery of due queued rows on restart without re-polling RSS or advancing `last_polled_at`/`last_etag`), `seen_urls` 90-day SHA-256 URL tombstones, batched candidate URL dedup (`IN` chunks of `500`), tightened two-gate topical scope filtering ([`scope_filter.py`](./backend/app/pipeline/scope_filter.py): keeps core Bangladesh hard news, **Bangladesh-only `sports`** (`sports:non_bd` rejected), Bangladesh-nexus `travel`, and Bangladesh-nexus international with domestic crime/court, BD defense/border UAV, BD casualty/dengue/AQI exemptions, unambiguous BD leader/bilateral nexus markers, collision-guarded `geo_codes.json` upazila lookup, a foreign-title-guarded political/civic exemption for post-embedding `category:health` drops, and `latestnews` unblock; drops 9 off-mission buckets — foreign-only news/sports, gambling spam, job circulars [w/ govt-policy & recruitment-controversy exemptions], non-news sister domains + `/fun/`, Bollywood/showbiz, health clickbait + tech tips + calendar timetables, unconditional `_ALWAYS_JUNK_TITLE_RE` junk stubs, and commercial PR fluff [w/ official Victory Day & university launch exemptions] — plus `opinion`/`editorial`/`feature`/`analysis`/`health`/`technology` via Gate 1 pre-fetch slot filtering and Gate 2 lightweight `pipeline_status='filtered'` URL tombstones), `Trafilatura` (`favor_precision=True`, Prothom Alo nav-chrome filter) + `Newspaper4k` extraction with HTML publish-date fallback, masthead/CMS-ID headline cleaning (`clean_headline_for_matching`), publisher-free snippet fallback (`_clean_rss_snippet`), Bangla `U+200D` ZWJ preservation for ra-yaphala (`র‍্যাব`/`র‍্যালি`), expanded boilerplate/e-paper/archive filtering, bounded same-URL in-place edit re-checking (`<= 2`/outlet/poll), and `zstd` raw HTML archival.
- **Outlet-Aware Pre-Embedding Wire Dedup & Content Routing:** Normalizes Bangla Unicode (`NFC` first, precomposed nukta map second, preserving ra-yaphala ZWJ `র‍্যাব`/`র‍্যালি`, digits untouched) and collapses syndicated wire copies (`±48h` symmetric bound) using directional `MinHashLSHEnsemble` (`threshold=0.85, num_perm=128, num_part=32`) with canonical full-text promotion over earlier snippets, `title_clean_norm` smooth 3-word shingles, and `pre_dedup` orphan fallback (cross-outlet `Jaccard >= 0.75` or directional snippet containment `>= 0.85`; same-outlet duplicate `>= 0.90` so developing updates pass through) before dense embedding, while keeping non-news pieces (`opinion` / `editorial` / `feature` / `analysis`) out of dense clustering and Map pins.
- **Dual-Vector Cross-Lingual Clustering, 3-Way Grey-Zone Verifier, Threading & Consolidation:** Encodes `title_embedding` + `dense_embedding` via `BAAI/bge-m3` (`max_seq_length=512`, lazy `onnxruntime` QInt8 inference at `batch_size=8` with `ORT_ENABLE_ALL` and PyTorch fallback; single encode reused on matching snippets), vertically partitions cluster centroids into `news_cluster_vectors` (`HALFVEC(1024)` + `halfvec_cosine_ops` HNSW, keeping HOT updates on `news_clusters`), tracks per-language `centroid_bn`/`centroid_en` sub-centroids, and accelerates matching, `30d` follow-up lookup, and `48h` consolidation via an in-memory exact NumPy `ClusterVectorIndex` (`sync_recent()` with single-file atomic `.npz` cache embedding `meta_json` + `vectors_sha256` with `os.fsync` + `os.replace`, `generation` dirty-skip, `2x` capacity-doubling matrices under `~/.cache/news-pipeline/cluster_vector_index`, incremental sync even on `< 8` pending ticks when the index is alive, and in-memory reuse across `run_daemon()` ticks; short stage-scoped Unit-of-Work sessions with `pool_size=4, max_overflow=4` and `idle_in_transaction_session_timeout='60s'`, bulk `pg_insert` in `200`-row chunks, `'transient_error'` chunk retries with `max_attempts=3`, top-`20` search across `[-72h, +12h]` with `min(body_dist, title_dist) <= 0.32`), applies snippet/language-aware scoring (`0.80` monolingual / `0.74` `bn↔en` auto-merge), numeric/entity anchor boosts, reaction/protest veto (`followup`), referral-aware `upazila_id`/`district_id` conflict guards (`cos_title >= 0.83`), and hardened `pair_verifier` (`RuleBasedPairVerifier` with stopwords, South Asian lakh numbers, conservative `<0.785` fallback + `HybridLlmPairVerifier` with `15s` proxy timeout, `PROXY_PAIR_VERIFIER_MAX_TOKENS = 512`, and deduplicated failure warning). Links strictly chronological `30d` cross-district follow-ups via a 16-hop cycle-free `parent_cluster_id` lineage walk, and runs a vector-prefiltered 3-pass fixpoint `48h` `consolidate_recent_clusters` pass recording `cluster_merges`.
- **Aho-Corasick Bangladesh Geocoder, Tie-Breaker Local-Outlet Logic & BST Event Time:** Uses a C-accelerated `pyahocorasick` single-pass automaton (with pure-Python fallback) defaulting to AC-only `NullLocationNer()` in the worker (saving ~1.3 GB RSS; optional GLiNER/mBERT NER fallback opt-in via `GEOCODER_NER_FALLBACK_ENABLED=true`) to resolve coverage across `Exact` → `Upazila` (`locality_name_en/bn`) → `District-wide` → `National` against **HDX COD-AB v03** P-codes (**8** divisions, **64** districts, **507** upazilas/city corporations, **80** metro thanas, **4,540** ADM4 unions) plus **4,189** landmarks (**60** curated + **4,129** OSM `ODbL-1.0`) with candidate-set shared landmark scoring. `outlet_district_id` for `scope='local'` outlets acts as a **tie-breaker only** (disambiguating homonyms like `সদর উপজেলা`, `বন্দর`, thanas, unions, and tied landmarks) — zero-place macro or foreign stories stay `National` rather than inheriting the outlet's district. Pairs locations with scored `Asia/Dhaka` (`UTC+06:00`) event-time extraction (hard-news `+15m` no-future guard, modal consensus, verbatim evidence spans) and `22:00–23:59 BST` `cluster_removed` symmetry.
- **Official Public-Safety Alerts Overlay & 5-Adapter Poller:** Polls **18 curated official & news-derived alert sources** (**10** active: `bmd-cap`, `bmd-usf-weather`, `usgs-bd-quakes`, `bamis-ag-alerts`, `cirt-cyber-alerts`, `dmp-traffic-alerts`, `rumor-scanner`, `dismislab`, `fact-watch`, `news-incident-alerts`; **8** inactive templates) serialized under `_get_alert_pipeline_lock()`, concurrently across HTTP sources (`asyncio.gather` sharing pooled `httpx.AsyncClient`s per `verify_ssl`) with bulk existing-`Alert` preloading, shared `GeoGazetteer` reuse across alert and news passes, `cap_xml` (OASIS CAP v1.2 with `status == "Actual"` + `msgType == "Cancel"` `<references>` retirement), `json_api` (`usf_bmd` district warnings, `usgs_geojson` quakes, Payload CMS JSON API with Lexical text extraction & `url_template` support for `rumor-scanner`, & generic JSON), `rss_alert`, `html_bulletin` (with embedded PDF text extraction via `pypdf`/`pdftotext` + `ttl_days`/`max_age_days`/`require_date` 14-day bulletin cutoff for BAMIS), and `news_derived` ([`news_extractor.py`](./backend/app/pipeline/alerts/news_extractor.py) with narrowed public-safety triggers promoting verified `unrest`, `law_enforcement`, and `transport` clusters from `news_clusters`, plus transactional `retire_incident_alerts_for_refs` on cluster merge/delete and event archive/retire), renders deterministic Bangla headlines/summaries for `bmd-usf-weather` & `usgs-bd-quakes` (`raw_payload["template_meta"]` + `GeoGazetteer` `District.name_bn` at zero LLM cost), runs model-adaptive batch LLM translation for free-text alerts (`maybe_translate_alert_batch`: `<= 5` items / `<= 3,800` chars on Gemma 4 vs. `<= 18` items / `<= 18,000` chars on free-tier Gemini with automatic sub-batch spill re-slicing; `<= 6` / `<= 5,000` on `paid`, grouped by direction, partial-success ID mapping) outside DB savepoints, normalizes the 12-category Contract v2.3 `AlertCategory` enum + severity/urgency/certainty (`is_high_priority`), geocodes multi-district & 7-district Haor-region impacts (`primary_district_id` populated from `affected_district_ids[0]`), applies hazard-tiered fallback TTLs (`12h`/`24h`/`14d`) plus a 14-day legacy `expires_at IS NULL` sweep, filters disabled sources out of `/api/v1/alerts` and `overlay=alerts`, and emits `alert_upserted`/`alert_expired` SSE events to `alerts:high` and `alerts:all` channels.
- **O(T) Classifier, Ridge Fusion, Corroboration Index & Profile-Aware Synthesis:** Combines an O(T) Bangla stem/phrase matcher, per-outlet `section_map` + URL/RSS rules, and a calibrated pure-NumPy `bge-m3` ridge head (`seed/category_classifier_bge_m3.npz`) with equal-weight `0–100` Corroboration Index scoring (plus cross-scope and bilingual breadth bonuses) and `LLM_PROFILE=free|paid|proxy` `Instructor` + `LiteLLM` synthesis ([`llm_profiles.py`](./backend/app/pipeline/llm_profiles.py) 8-model free-tier catalog & task-matched lanes for `summarizer`, `alert_batch`/`alert_single`, and `pair_verifier`; [`llm_utils.py`](./backend/app/pipeline/llm_utils.py) `asyncio.Lock` token-bucket RPM/TPM pacing with unique `slot_id`, monotonic cooldowns, jitter, and tier interleaving, typed error classification ignoring `ModelResponse` IDs, midnight-PT daily-429 parking persisted in `llm_model_daily_usage`, `100`-RPD summary reserve floor, Gemma 4 safe parameters & `4`/tick verifier cap, durable DB `summary_status` + `SKIP LOCKED` queue from migration `0013` (with `requeue_cancelled` release on shutdown without retry burn, fresh-session fallback, stale attempt-3 transition to `failed`, startup orphan recovery via `release_orphaned_in_progress_summaries`, and DB metadata recovery for `article_cls_confidence`, `trigger_article_ids`, and same-tick extractive rev 1), `c_<hex8>`/`e_<hex8>` batch keys with `extra="forbid"` and `min_length=1`, dynamic proxy `max_tokens = min(16384, max(4096, batch_size * 2400, LLM_SUMMARY_MAX_TOKENS))` (positive env override honored as a floor capped at `16384`), `num_retries=0`, Instructor v2/v1 error unwrapping, rolling-window transient cooldown (`3` failures in `120s` → `30s`) with stale-wave guard, cycle-guarded pure-truncation/context-size `502` bisection (blocking mixed outage bisection), provider-outage `budget_skip` deferral preserving `summary_attempts`, `0.75s` semaphore-held launch stagger, bounded sequential Wave-2 recovery (`<= 20` clusters, `2/8,000`, early-abort circuit breaker), zero intermediate extractive revisions on `free`/`proxy`, canonical EN/BN/nukta `[Outlet]` citations, hardened `on_synthesis` invariants, novelty-gated same-outlet & in-place `ClusterRevision` triggers, and offline extractive fallback).
- **Multi-Day High-Profile & Sensitive Developing Events ([`developing_events.py`](./backend/app/pipeline/developing_events.py), [`events.py`](./backend/app/api/events.py), [`admin_events.py`](./backend/app/api/admin_events.py)):** Tracks concurrent multi-day storylines (`developing_events`) across a Hybrid Two-Tier scope (`crisis` vs. `trending`, with Tier-1 `crisis` corroboration floor `>= 50.0` or `>= 2` distinct original outlets), pre-gates ineligible singletons in pure Python (`_component_can_possibly_promote`), defers heavy cluster columns (`geom`), pre-filters Step A2 by `primary_category` agreement + geo/subcategory/entity tokens (`_filter_step_a2_candidates_sync`) before lazy-fetching vectors from `news_cluster_vectors` only for qualifying/dirty clusters, uses a frozen `root_cluster` medoid (`>= 0.70`), 14-day exponential decay (2-day grace), headline-only salience-ranked `entity_anchors` (no `[Outlet]` tags), and a `RuleBasedPairVerifier` borderline gate (accepting `followup`), deduplicates the open-event query, avoids redundant WAN writes via zero-dirty ORM guards (`>= 0.50` `spotlight_score` write delta + single end-of-loop flush), runs vectorized Step A2 centroid matching off the event loop (`asyncio.to_thread`), bulk-preloads component `(NewsArticle, Outlet)` rows and districts in `sync_developing_events` (with a `lifecycle_only=True` 60-minute idle sweep in daemon mode), attaches follow-ups via `parent_cluster_id` lineage or event-centroid/entity-anchor matching, synthesizes bilingual *"Situation So Far"* summaries with deterministic extractive fallback, maintains sticky `developing` → `monitoring` (`48h`) → `archived` (`14d`) lifecycles and `spotlight_score` ranking, unifies follow-up `news-incident-alerts` into event-scoped `event:<uuid>` alerts, emits `developing_event_upserted` / `developing_event_retired` SSE events on `news:breaking` & `events:developing`, and supports `ADMIN_API_KEY`-protected operator overrides. Worker runs pass `commit_before_llm=True` so Step A attachments commit and release the DB transaction before concurrent LLM dossier synthesis (preventing `idle_in_transaction_session_timeout='60s'` rollbacks) while deferring new `DevelopingEvent` inserts until synthesis completes.
- **Contract v2.6 API & Bilingual Portal:** Serves an ML/ONNX-free `FastAPI` HTTP + SSE backend (`ETag`/`304`, `GET /api/v1/news/search` + `/api/v1/news/clusters` sharing a pre-filtered 3-way SQL RRF engine across ParadeDB BM25 + `pg_trgm` + gazetteer/outlet matches with `q_alt` bilingual expansion, `mentioned_district_ids` corridor matching, `min_corroboration` + `local_only`, and `X-Query-Time`, `GET /api/v1/news/events` & `/api/v1/news/events/{id}`, `/api/v1/admin/news/events*`, append-only `cluster_revisions`, transparent `cluster_merges` `B → A` redirects on `/pins/news/{id}` and `/news/clusters/{id}/trace`, plus `/api/v1/pins?overlay=alerts` and `/api/v1/alerts`) alongside the `Next.js 16` editorial broadsheet portal (`/bn`, `/en`, `/events`, `/events/[id]`, `/alerts`, `DevelopingEventSpotlightBand`, Local-Only `BLINDSPOT` cards, Interactive Claim Evidence Drawer, and `Asia/Dhaka` News/Alerts/Event Map deep links).

---

## Architecture

```mermaid
flowchart LR
  Feeds["135 Curated BD Outlets\n(90 Active: 2 Intl · 27 National · 61 Local\nRSS · Sitemap · GNews RSS)"] --> Worker["Python Worker\n(app.worker / APScheduler)"]
  AlertFeeds["18 Official Alert Sources\n(10 Active · 8 Inactive Templates\nCAP · JSON · RSS · HTML+PDF · News-Derived)"] --> Worker
  Worker -->|"MinHash · bge-m3 · Geocoder\nAlert Normalizer · Gemini / Extractive"| DB[("ParadeDB PG 17\nPostGIS · pgvector · pg_search · pg_trgm\nlocalhost:5433")]
  DB -->|"LISTEN news_events\nCache Eviction + Outbox"| API["FastAPI HTTP & SSE Server\n(app.main — Zero ML Imports)\nlocalhost:8000"]
  API -->|"JSON + SSE"| Portal["Next.js 16 Portal\n(/bn · /en · /alerts · /cluster/:id)\nlocalhost:3001"]
  API -->|"Map Contract API + Alerts + SSE"| Map["Product B: Interactive Map\n(MAP_BASE_URL)"]
  Portal -->|"View on Map (Asia/Dhaka Deep Link)"| Map
```

| Layer | Technology | Notes |
| :--- | :--- | :--- |
| **Database** | `paradedb/paradedb:0.21.5-pg17` | PostgreSQL 17 with `postgis`, `vector`, `pg_trgm`, `pg_search` on port `5433:5432` |
| **API Server** | Python 3.12, `FastAPI`, `uvicorn`, `SQLAlchemy 2.0 (asyncpg)`, `GeoAlchemy2`, `cachetools` | Zero `torch` / `transformers` / `onnxruntime` / `onnx` imports in `app.main` (`< 1s` boot, 7 `TTLCache` stores + `LISTEN/NOTIFY`, `ETag`/`304`, `Cache-Control` with `stale-while-revalidate`) |
| **Worker & NLP** | `APScheduler`, `httpx`, `feedparser`, `trafilatura`, `newspaper4k`, `zstandard`, `datasketch`, `BAAI/bge-m3` (ONNX-INT8 / CPU `torch`), `dateparser`, `textual`, `rich` | Blocking extraction/inference run inside `asyncio.to_thread()`; interactive Textual TUI (`Summ` pipeline stage, `profile=<name>` meta bar, LLM summary row & conditional `Quota` row) + rotating `logs/worker.log` with automatic non-TTY fallback (zero `textual`/ML imports in `app.main`) |
| **Cloud LLM** | `instructor`, `litellm` | `LLM_PROFILE=free\|paid` (`--llm-profile`) routing across a 8-model free-tier catalog (Gemini 3.5/3.1 Flash-Lite, Gemma 4 31B/26B with safe params, 4 reserve Gemini models) & task-matched lanes; sliding-window RPM/TPM pacing with tier interleaving, midnight-PT daily-429 parking in `llm_model_daily_usage` (`America/Los_Angeles`), `100`-RPD summary reserve floor, `4`/tick Gemma 4 verifier cap, model-adaptive alert batching, coalesced end-of-tick summarization, `paid` USD cap in `llm_usage_ledger`, and deterministic offline fallback |
| **Portal Web** | `Next.js 16`, `React 19`, `TypeScript`, `Tailwind CSS v4`, `lucide-react` | `force-dynamic` bilingual App Router on port `3001` |

<details>
<summary>View full repository layout</summary>

```text
News/
├── .github/workflows/publish-api-image.yml   # Builds & pushes lean GHCR API image (ghcr.io/santosh-redemption/news-api)
├── docker-compose.yml                      # Local paradedb/paradedb:0.21.5-pg17 (5433:5432)
├── deploy/
│   └── azure/
│       ├── bootstrap-vm.sh                 # Swap + Docker setup for vm-db / vm-api
│       ├── db/                             # ARM64 ParadeDB PG17 + TLS Compose stack (vm-db)
│       └── api/                            # x64 FastAPI + Caddy HTTPS Compose stack (vm-api)
├── .env.example                            # Local environment template
├── .env.azure.example                      # Local ML worker -> Azure ParadeDB (vm-db) template
├── .env.railway.example                    # Legacy Railway TCP Proxy worker template
├── backend/
│   ├── .python-version                     # 3.12
│   ├── pyproject.toml                      # uv project (CPU-only PyTorch index, ruff, pytest)
│   ├── requirements-api.txt                # Lean API-only + Alembic deps (zero ML packages)
│   ├── Dockerfile.api                      # python:3.12-slim lean FastAPI + SSE container (--workers 1)
│   ├── railway.toml                        # Legacy Railway Dockerfile + /health config
│   ├── alembic.ini
│   ├── alembic/versions/
│   │   ├── 0001_initial_schema.py          # Initial 10 tables, PostGIS/pgvector/BM25/trgm indexes
│   │   ├── 0002_pipeline_v21_columns.py    # v2.1 columns, CHECKs, and content_type index
│   │   ├── 0003_adm4_unions_table.py       # ADM4 unions table with GiST centroid & FK indexes
│   │   ├── 0004_clustering_v22_dual_vectors.py # Dual-vector columns, HNSW title index, cluster_merges
│   │   ├── 0005_drop_article_dense_hnsw.py     # Drops unused HNSW index on news_articles.dense_embedding
│   │   ├── 0006_outlet_scope_and_alerts.py     # outlets.scope/district/division, alert_sources, alerts, outbox alert types
│   │   ├── 0007_article_filtered_status.py     # Adds 'filtered' tombstone status to news_articles.pipeline_status
│   │   ├── 0008_alert_categories_and_news_alerts.py # Adds unrest/law_enforcement alert categories and news_derived adapter
│   │   ├── 0009_llm_model_daily_usage.py       # Pacific-Time per-model daily quota & exhaustion ledger (llm_model_daily_usage)
│   │   ├── 0010_developing_events.py           # developing_events table, news_clusters.developing_event_id & event_membership_locked, outbox event types
│   │   ├── 0010_developing_events.py           # developing_events table, news_clusters.developing_event_id & event_membership_locked, outbox event types
│   │   ├── 0011_corroboration_index_v26.py     # Drops outlets.tier, expands outlets.scope ('international'|'national'|'local'), renames corroboration_index & coverage_breakdown, adds ix_news_clusters_local_only
│   │   ├── 0012_advanced_feed_filters.py       # Feed filter indexes for Contract v2.6 advanced query params
│   │   ├── 0013_summary_queue_columns.py       # news_clusters summary queue columns, ck_news_clusters_summary_status & ix_news_clusters_summary_pending
│   │   ├── 0014_seen_urls_frontier_and_article_cls_cols.py # seen_urls, feed_frontier (+ ix_feed_frontier_queued), news_articles classification columns
│   │   └── 0015_halfvec_vertical_partition_and_indexes.py  # news_cluster_vectors HALFVEC(1024) + HNSW indexes, drops legacy float32 HNSW, updated_at triggers, retry_count & 'transient_error' status
│   ├── seed/
│   │   ├── geo_codes.json                  # Vendored HDX COD-AB v03 fallback lookup
│   │   ├── outlets.json                    # 135 curated BD outlets (90 active: 2 International, 27 National, 61 Local across 37 districts) + 13 section_maps
│   │   ├── alert_sources.json              # 18 official & news-derived alert sources (10 active, 8 inactive across 5 adapter types)
│   │   ├── landmarks_seed.json             # 4,189 landmarks (60 curated + 4,129 filtered OSM ODbL-1.0)
│   │   ├── thanas_seed.json                # 80 metro thanas/localities across 7 City Corporations
│   │   ├── unions_seed.json                # 4,540 ADM4 unions mapped to geo_codes.json
│   │   ├── category_classifier_bge_m3.npz  # Trained pure-NumPy 1024-d ridge head over bge-m3
│   │   └── gold_clustering_pairs.jsonl     # 205 stratified real pairs for clustering & threading eval
│   ├── app/
│   │   ├── config.py                       # Pydantic Settings (LLM_PROFILE, ADMIN_API_KEY, EVENT_MONITORING_AFTER_HOURS/ARCHIVE_AFTER_DAYS, ASYNC_DATABASE_URL/PG_DSN)
│   │   ├── main.py                         # FastAPI app, CORS (expose ETag, X-Query-Time), 400/404 handlers, LISTEN hub (7 TTLCache stores incl. clusters & cluster_trace eviction)
│   │   ├── worker.py                       # CLI (--once / --date / --alerts-only / --skip-alerts / --llm-profile / --tui / --no-tui / --hold / --log-file / --verbose / daemon w/ guarded boot/triggers, 2-stage SIGINT/SIGTERM cancel + bounded drain before engine.dispose(), chunk-boundary stop + .npz flush, startup orphan recovery, 1-time boot consolidation, serialized alert passes & per-loop lock), short stage-scoped UoW sessions, feed_frontier/seen_urls, durable summary queue & activity-aware pruning
│   │   ├── worker_telemetry.py             # Zero-ML telemetry event bus, bounded ring buffers (failed_outlets<=200, warnings_and_errors<=1000, tracebacks<=4096), free-tier quota formatter, log noise filter & rotating logs/worker.log
│   │   ├── worker_tui.py                   # Interactive Textual TUI (4 tabs, bounded RichLog<=2000 & ticks-table<=200, pipeline stepper incl. Summ, profile=<name> meta bar, / filter, 2-stage q/Ctrl+C graceful drain & force exit) & Rich summary (LLM + conditional Quota row)
│   │   ├── api/
│   │   │   ├── pins.py                     # GET /api/v1/pins (overlay=news | overlay=alerts), GET /api/v1/pins/news/{id} (+ merge redirect)
│   │   │   ├── alerts.py                   # GET /api/v1/alerts, GET /api/v1/alerts/{alert_id}, alerts overlay builder
│   │   │   ├── clusters.py                 # GET /api/v1/news/clusters (TTLCache + Cache-Control, content_type filter, pre-filtered RRF), /{id}/trace (TTLCache + cluster_merges redirect & developing_event)
│   │   │   ├── events.py                   # GET /api/v1/news/events & /{event_id} (Contract v2.5 multi-day Developing Events + ETag)
│   │   │   ├── admin_events.py             # POST/PATCH /api/v1/admin/news/events* (fail-closed ADMIN_API_KEY overrides)
│   │   │   ├── search_engine.py            # Shared pre-filtered 3-way SQL RRF engine (ParadeDB BM25 + pg_trgm + Gazetteer/Outlet)
│   │   │   ├── search.py                   # GET /api/v1/news/search (Contract v2.4 multi-day bounded search, q_alt, X-Query-Time, TTLCache)
│   │   │   └── stream.py                   # GET /api/v1/events/stream (SSE: news:breaking, events:developing, district:*, alerts:high, alerts:all)
│   │   ├── db/
│   │   │   ├── models.py                   # 19 SQLAlchemy/GeoAlchemy2/pgvector models (incl. NewsClusterVector, SeenUrl, FeedFrontier, DevelopingEvent, AlertSource, Alert, UnionArea, ClusterMerge, LlmModelDailyUsage)
│   │   │   ├── repositories.py             # Outbox, usage & Pacific-Time quota ledgers, merge redirects, summary queue (+ orphan recovery), seen_urls/feed_frontier (+ due outlet lookup), developing_events, alert & union/cluster query helpers
│   │   │   ├── session.py                  # Async engine (pool_size=4, max_overflow=4, idle_in_transaction_session_timeout='60s', pool_pre_ping=True, pool_recycle=180, LIFO, connect/command timeouts, TCP keepalive 60s/10s/3 & TCP_USER_TIMEOUT=30s) & session factory
│   │   │   └── worker_lock.py              # PostgreSQL AUTOCOMMIT session-level WorkerAdvisoryLock (news/alerts) w/ keepalive heartbeat, invalidate() on close, non-PG no-op & exit code 2 when busy
│   │   ├── schemas/
│   │   │   ├── map_contract.py             # 1:1 Pydantic schemas matching Map contract v2.6 types.ts
│   │   │   ├── alerts_api.py               # AlertOverlayFeatureCollection, AlertDetail, AlertListResponse
│   │   │   └── portal_api.py               # ClusterTraceResponse & portal query schemas
│   │   ├── pipeline/
│   │   │   ├── alerts/                     # 5 adapters (cap_xml, json_api, rss_alert, html_bulletin + PDF extraction, news_derived), deterministic BMD/USGS Bangla templates, model-adaptive batch translation & poller
│   │   │   ├── normalize.py                # NFC-then-nukta normalizer, masthead/CMS-ID title cleaner, boilerplate & junk-page filters
│   │   │   ├── ingest.py                   # 2-phase batched RSS/Sitemap/GNews poller, concurrency cap (20) & transport retry, HTML date fallback, publisher-free snippets, same-URL edit re-checks, zstd
│   │   │   ├── llm_profiles.py             # Zero-ML LLM_PROFILE registry (8-model free catalog, Gemma 4/Gemini 3+ safe ModelSpec flags, task lanes)
│   │   │   ├── llm_utils.py                # Quota-aware router, error classifier, midnight-PT daily-429 parking, sliding-window RPM/TPM pacer & DB ledger sync
│   │   │   ├── dedup_cluster.py            # Outlet-aware WireDedupIndex (48h MinHashLSH), dual-vector 72h clustering, causal 30d threading
│   │   │   ├── pair_verifier.py            # Pluggable 3-way grey-zone verifier (RuleBasedPairVerifier + profile-aware HybridLlmPairVerifier w/ Gemma 4 tick cap)
│   │   │   ├── geocoder.py                 # Single-pass AC, local-first NER loading, stop-phrases, weighted zones/cues, 80 thanas, 4,540 unions, 4,189 landmarks, outlet_district_id prior
│   │   │   ├── event_time.py               # Taka/count/outlet/header/forecast guards, candidate scoring, Bangla/Gregorian dates, evidence span, snippet cap, consensus
│   │   │   ├── classifier.py               # O(T) stem matcher, per-outlet section_map + URL/RSS mapping, content_type, subcategory, ridge classifier + fusion, cluster vote
│   │   │   ├── scope_filter.py             # Tightened two-gate scope filter (keeps BD hard news, BD-only sports, BD travel; drops 9 off-mission buckets + non-BD sports/intl)
│   │   │   ├── corroboration.py            # Equal-weight, breadth-aware Corroboration Index (0-100)
│   │   │   ├── developing_events.py        # Multi-day event attachment, Two-Tier promotion, sticky spotlight scoring & Situation So Far synthesis
│   │   │   └── summarizer.py               # Profile-routed multi-source & update-aware LLM + on_synthesis hook + require_llm guard + offline fallback + revisions + v2.1 outbox
│   │   └── scripts/
│   │       ├── seed_all.py                 # Idempotent seeder (geo_codes, 4,540 unions, 135 outlets + 3 legacy mocks, 18 alert sources, 4,189 landmarks, 7 mocks)
│   │       ├── probe_curated_sources.py    # Parses curatedList.md, probes live RSS/sitemap/GNews feeds, generates seed/outlets.json
│   │       ├── fetch_adm4_and_osm.py       # Fetch COD-AB ADM4 unions & filtered OSM Overpass landmarks
│   │       ├── export_bge_m3_onnx.py       # Export BAAI/bge-m3 to QInt8 ONNX + --benchmark cosine/throughput check
│   │       ├── train_category_classifier.py # 5-fold CV trainer for category_classifier_bge_m3.npz
│   │       ├── eval_pipeline.py            # Gold Evaluation Harness (--export, --eval, --eval-clustering, --smoke, --use-embeddings)
│   │   │   ├── recluster_backfill.py       # Idempotent live DB cleaner, dual-vector backfill & consolidation CLI (--dry-run / --apply)
│   │   │   ├── backfill_corroboration.py   # Idempotent v2.6 coverage_breakdown & corroboration_index backfill CLI
│   │   │   └── cleanup_out_of_scope.py     # Out-of-scope DB purge/tombstone CLI (--dry-run / --apply / --show-samples) w/ developing-events sync
│   └── tests/                              # conftest.py + 41 test modules (656 tests)
└── portal/
    ├── package.json
    ├── tests/mapLink.test.mjs              # Deep-link builder unit tests (news + alerts + developing events)
    └── src/
        ├── types/{contract.ts,trace.ts}
        ├── lib/{api.ts,geo.ts,i18n.ts,mapLink.ts}
        ├── app/
        │   ├── page.tsx                    # Redirects / -> /bn
        │   ├── alerts/page.tsx             # Redirects /alerts -> /bn/alerts
        │   ├── events/page.tsx             # Redirects /events -> /bn/events
        │   ├── events/[id]/page.tsx        # Redirects /events/:id -> /bn/events/:id
        │   ├── cluster/[id]/page.tsx       # Redirects /cluster/:id -> /bn/cluster/:id
        │   └── [locale]/
        │       ├── page.tsx                # Strict factual-news briefing (8 non-health categories; OpinionAnalysisBand & Content Type drawer removed), DevelopingEventSpotlightBand, blindspots, filters, search
        │       ├── events/page.tsx         # All tracked & recent Developing Events ledger
        │       ├── events/[id]/page.tsx    # Multi-day Event Dossier + DevelopingEventTimeline
        │       ├── alerts/page.tsx         # Official Public-Safety Alerts board + View Alerts on Map
        │       └── cluster/[id]/page.tsx     # Story detail + Interactive Event Traceback + parent-event banner + View on Map
        └── components/                     # PortalShell, LeftSidebar, DevelopingEventSpotlightBand, DevelopingEventTimeline,
                                            # StoryRow, CoverageScopeBar, CorroborationBadge, TracebackWorkspace, ClaimEvidenceDrawer, etc.
```

</details>

---

## Quickstart

### Prerequisites

- **Docker & Docker Compose**
- **[`uv`](https://docs.astral.sh/uv/)** (manages Python `3.12` via [`backend/.python-version`](./backend/.python-version))
- **Node.js `>= 22`** and **`pnpm`**

### 1. Configure Environment

From the `news/` project root:

```bash
cp .env.example .env
```

| Variable | Default | Description |
| :--- | :--- | :--- |
| `DATABASE_URL` | `postgresql+asyncpg://postgres:postgres@localhost:5433/postgres` | Async SQLAlchemy DSN (`PG_DSN` is auto-derived without `+asyncpg`) |
| `CONTRACT_DIR` | `../master_plan/contracts/news_map` | Path to shared Map contract `geo_codes.json`, `types.ts`, and `mocks/*.json` (relative to repo parent) |
| `EMBEDDER_BACKEND` | `auto` | Embedding runtime (`auto` uses `onnx_int8` if exported, else `pytorch`) |
| `EMBEDDER_ONNX_DIR` | `~/.cache/news-pipeline/bge-m3-onnx-int8` | Directory for quantized `model_int8.onnx` and tokenizer files |
| `VECTOR_INDEX_CACHE_ENABLED` | `true` | Enable DSN-scoped local disk caching + incremental manifest sync for `ClusterVectorIndex` |
| `VECTOR_INDEX_CACHE_DIR` | `~/.cache/news-pipeline/cluster_vector_index` | Directory for single-file atomic `clusters_<hash>.npz` vector index cache files (embedded `meta_json` + `vectors_sha256`) |
| `GEOCODER_NER_FALLBACK_ENABLED` | `false` | Optional opt-in to enable lazy GLiNER/mBERT NER fallback when AC matching finds no place; defaults to AC-only `NullLocationNer()` (~1.3 GB RSS saved) |
| `GREY_ZONE_VERIFIER` | `hybrid` | Grey-zone pair verifier mode (`hybrid` rules + optional LiteLLM tie-breaker, or `rules`) |
| `GREY_ZONE_LLM_ENABLED` | `true` | Allow `HybridLlmPairVerifier` to invoke `CLOUD_LLM_MODEL` when `LLM_API_KEY` is set |
| `LLM_PROFILE` | `paid` (`free` in `.env*.example`) | LLM key profile: `free` (8-model Gemini/Gemma 4 routing, RPM/TPM pacing, midnight-PT parking, coalesced summarization), `paid` (primary `CLOUD_LLM_MODEL` with USD hard cap), or `proxy` (local FreeLLMAPI `/v1` router with multi-provider failover, coalesced summarization, `95s` timeout, rolling transient cooldowns, and bounded in-pass recovery); overridable via `--llm-profile {free,paid,proxy}` |
| `CLOUD_LLM_MODEL` | `gemini/gemini-3.5-flash-lite` | Primary LiteLLM model ID (or proxy alias like `openai/auto:bangla` on `proxy`; bare names auto-prefix with `openai/` on `proxy`) |
| `LLM_API_KEY` | *(empty)* | Optional API key (or unified `freellmapi-...` bearer token on `proxy`); if empty, rate-limited, daily-parked, or over budget, worker falls back offline |
| `LLM_API_BASE` | *(empty; `http://127.0.0.1:3010/v1` on `proxy`)* | OpenAI-compatible proxy base URL passed to LiteLLM/Instructor across all LLM callers |
| `LLM_SUMMARIZER_MODEL` / `LLM_ALERT_MODEL` / `LLM_VERIFIER_MODEL` | *(empty)* | Optional per-task model overrides (fall back to `CLOUD_LLM_MODEL` when unset) |
| `LLM_INSTRUCTOR_MODE` | `auto` | Structured-output mode override (`auto`, `tools`, `json`, `md_json`); `auto` defaults to `json` on `proxy` |
| `LLM_SUMMARY_CONCURRENCY` / `LLM_SUMMARY_BATCH_ITEMS` / `LLM_SUMMARY_BATCH_CHARS` / `LLM_SUMMARY_MAX_TOKENS` | `0` *(profile defaults: `2` / `3` / `12000` on `proxy`)* | Optional overrides for concurrent summary workers, multi-cluster/event batch item & char caps, and output-token floor (`0` defers to active `LLM_PROFILE`; on `proxy`, `max_tokens` scales as `min(16384, max(4096, batch_size * 2400))` and positive `LLM_SUMMARY_MAX_TOKENS` is honored as a floor capped at `16384` — low values never shrink below the dynamic floor; on `free`/`paid`, it overrides the output cap directly) |
| `FREELLMAPI_PORT` / `FREELLMAPI_ENCRYPTION_KEY` | `3010` / *(unset)* | Host loopback port (`127.0.0.1:3010`, avoiding Portal's `3001`) and AES-256-GCM master key (`openssl rand -hex 32`) when starting `docker compose --profile freellmapi up -d` |
| `DAILY_LLM_BUDGET_USD` | `2.0` | Daily spend cap tracked in `llm_usage_ledger` by `Asia/Dhaka` date (enforced as a hard stop on `paid`; recorded for visibility only on `free`/`proxy`) |
| `MAP_BASE_URL` | `http://localhost:3000` | Base URL for `"View on Map"` deep links |
| `NEWS_PORTAL_BASE_URL` | `https://news.aparajeyo.com` | Base URL emitted in `NewsPinDetail.portal_url` |
| `CORS_ORIGINS` | `http://localhost:3000,http://localhost:3001` | Comma-separated allowed CORS origins |
| `ADMIN_API_KEY` | *(empty)* | Optional Bearer secret gating `POST/PATCH /api/v1/admin/news/events*` (endpoints fail closed with `503 ADMIN_DISABLED` when blank) |
| `EVENT_MONITORING_AFTER_HOURS` / `EVENT_ARCHIVE_AFTER_DAYS` | `48` / `14` | Hours of quiet before a `developing` event transitions to `monitoring`, and days before `monitoring` archives |
| `NEXT_PUBLIC_NEWS_API_URL` | `http://localhost:8000` | Backend API base URL consumed by `news/portal` |

### 2. Start Database, Migrate & Seed

Run from the `news/` project root:

```bash
# Start ParadeDB PostgreSQL 17 on host port 5433
docker compose up -d db --wait

# Install backend dependencies (Python 3.12 + CPU-only PyTorch), migrate, and seed
cd backend
uv sync --python 3.12
uv run alembic upgrade head
uv run python -m app.scripts.seed_all
```

#### Optional: FreeLLMAPI Local Proxy Setup (Multi-Provider Free-Tier Failover)

To avoid single-provider Google AI Studio `503` / `429` stalls, you can run [FreeLLMAPI](https://github.com/tashfeenahmed/freellmapi) locally alongside ParadeDB on loopback port `3010` (avoiding `portal`'s `3001`):

1. Generate an encryption key and add it to `.env`:
   ```bash
   echo "FREELLMAPI_ENCRYPTION_KEY=$(openssl rand -hex 32)" >> .env
   ```
2. Start the FreeLLMAPI sidecar container:
   ```bash
   docker compose --profile freellmapi up -d
   ```
3. Open **`http://127.0.0.1:3010`**, register free API keys across multiple providers (e.g. Google AI Studio — multiple keys supported for automatic rotation, Groq, Cerebras with custom `qwen-3.8-27b` / `gpt-oss-120b` entries, AI Singapore SEA-LION, Requesty, Cloudflare Workers AI, Cohere, and keyless OVH), create **locked custom profiles** (`routing_strategy=priority`, `auto_include_new_models=false`) so vision-only, guard/safety, code/FIM, tiny `<8B`, deprecated `404`, and non-JSON models are excluded, and copy the generated unified bearer token (`freellmapi-...`):
   - **`bangla`** (general multilingual fallback): curated multilingual JSON models prioritized across Google (`gemini-3.5/3.1-flash-lite`, `gemini-3.5/3.6-flash`, `gemma-4-31b/26b-it`), Groq (`qwen/qwen3.8-27b`, `openai/gpt-oss-120b`), Cerebras (`qwen-3.8-27b`, `gpt-oss-120b`), SEA-LION (`Qwen-SEA-LION-v4-32B-IT`, `Nemotron-SEA-LION-v4.8-120B-A12B`, `Gemma-SEA-LION-v4-27B-IT`), Requesty (`gemma-4-31b-it`, `nemotron-3-ultra-550b`), Cloudflare (`qwen3.8-27b`, `gpt-oss-120b`, `llama-3.3-70b-fp8-fast`), Cohere (`command-a`, `command-a-plus`, `command-r-plus`), and OVH (`Qwen3.5-397B`, `Qwen3.6-27B`).
   - **`bangla-high-tpm`** *(recommended for high-TPM batched summarization)*: dedicated high-TPM / large-output multilingual pool excluding 16K-TPM Gemma 4 and low-TPM Groq free tiers — e.g. Google (`gemini-3.5/3.1-flash-lite`, `gemini-3.5/3.6-flash`), Cerebras (`qwen-3.8-27b`, `gpt-oss-120b`), SEA-LION (`Qwen-SEA-LION-v4-32B-IT`, `Nemotron-SEA-LION-v4.8-120B-A12B`), Cloudflare (`qwen3.8-27b`, `gpt-oss-120b`, `llama-3.3-70b-fp8-fast`), Cohere (`command-a`, `command-a-plus`), OVH (`Qwen3.5-397B`, `Qwen3.6-27B`), and Requesty high-TPM models (`nemotron-3-ultra-550b`). On `LLM_PROFILE=proxy`, the worker packs up to `3` clusters / `12K` chars per request with `concurrency=2`, `95s` timeout, `0.75s` staggered launches, bounded Wave-2 recovery, and pure-truncation `502` bisect fallback. Recommend routing `LLM_ALERT_MODEL` to **`bangla`** so summarizer cooldowns do not stall alert translation.
   - **`fast-json`** (low-latency bilingual pair verification): curated sub-second JSON models prioritized across Groq (`gpt-oss-20b`, `qwen3.8-27b`, `gpt-oss-120b`), Cerebras (`gpt-oss-120b`, `qwen-3.8-27b`), Cloudflare (`llama-3.3-70b-fp8-fast`, `gpt-oss-20b`, `qwen3.8-27b`, `gpt-oss-120b`), Cohere (`command-a`), Google (`gemini-3.5/3.1-flash-lite`), and SEA-LION (`Qwen-SEA-LION-v4-32B-IT`, `Nemotron-SEA-LION-v4.8-120B-A12B`).
4. Configure `.env` (or `.env.azure`) for proxy routing:
   ```env
   LLM_PROFILE=proxy
   LLM_API_BASE=http://127.0.0.1:3010/v1
   LLM_API_KEY=freellmapi-your-token
   CLOUD_LLM_MODEL=openai/auto:bangla
   LLM_SUMMARIZER_MODEL=openai/auto:bangla-high-tpm
   LLM_ALERT_MODEL=openai/auto:bangla
   LLM_VERIFIER_MODEL=openai/auto:fast-json
   LLM_INSTRUCTOR_MODE=auto
   LLM_SUMMARY_CONCURRENCY=2
   LLM_SUMMARY_BATCH_ITEMS=3
   LLM_SUMMARY_BATCH_CHARS=12000
   LLM_SUMMARY_MAX_TOKENS=8192
   ```

`alembic upgrade head` applies `0001_initial_schema` → `0002_pipeline_v21_columns` → `0003_adm4_unions_table` → `0004_clustering_v22_dual_vectors` → `0005_drop_article_dense_hnsw` → `0006_outlet_scope_and_alerts` → `0007_article_filtered_status` → `0008_alert_categories_and_news_alerts` → `0009_llm_model_daily_usage` → `0010_developing_events` → `0011_corroboration_index_v26` → `0012_advanced_feed_filters` → `0013_summary_queue_columns` → `0014_seen_urls_frontier_and_article_cls_cols` → `0015_halfvec_vertical_partition_and_indexes` (adds `news_cluster_vectors` `HALFVEC(1024)` + HNSW indexes, `seen_urls`, `feed_frontier`, summary queue columns, `updated_at` triggers, and `'transient_error'` status). `seed_all` is idempotent (`ON CONFLICT DO UPDATE`) and loads **8** divisions, **64** districts, **507** upazilas/city corporations, **4,540** ADM4 unions (`seed/unions_seed.json`), **4,189** landmarks (`seed/landmarks_seed.json`: 60 curated + 4,129 OSM `ODbL-1.0`), **135** curated outlets (`seed/outlets.json`: **90** active, **45** inactive, plus inactive legacy contract-mock outlets `somoy-news`, `risingbd`, `sylhetview24`), **18** official & news-derived alert sources (`seed/alert_sources.json`: **10** active, **8** inactive templates), and **7** contract mock clusters, while runtime geocoding also loads **80** metro thanas (`seed/thanas_seed.json`).

### 3. Launch the Services

Run each service from the `news/` project root in its own terminal:

```bash
# Terminal 1 — FastAPI HTTP & SSE Server (port 8000, zero ML/ONNX imports)
cd backend && uv run uvicorn app.main:app --host 0.0.0.0 --port 8000

# Terminal 2 — Ingestion & Intelligence Worker (daemon defaults: 30m news / 10m alerts post-completion cooldown; TUI on TTY; logs/worker.log)
cd backend && uv run python -m app.worker
# Examples:
# uv run python -m app.worker --interval-minutes 30 --alert-interval-minutes 10
# uv run python -m app.worker --once           # Interactive TUI -> auto-exits with Rich summary card
# uv run python -m app.worker --once --llm-profile free  # Override LLM_PROFILE (free|paid|proxy) for this run
# uv run python -m app.worker --once --hold    # Keep TUI open after pass until 'q'
# uv run python -m app.worker --once --no-tui  # Clean console logs (noisy libs suppressed) + Rich summary card
# uv run python -m app.worker --once --alerts-only
# uv run python -m app.worker --once --skip-alerts --date 2026-12-04 --max-articles 100

# Terminal 3 — Standalone Next.js 16 Portal (port 3001)
cd portal && pnpm install && pnpm build && pnpm start --port 3001
# Or for development: cd portal && pnpm dev --port 3001
```

Open **`http://localhost:3001/en`** (or **`http://localhost:3001/bn`**) for the editorial portal, and **`http://localhost:8000/docs`** for the OpenAPI explorer.

---

## Production Deployment (Azure + Cloudflare CDN + Vercel + Local Worker)

The live deployment uses a hybrid topology so heavy ML inference (`BAAI/bge-m3`; optional GLiNER/mBERT NER opt-in via `GEOCODER_NER_FALLBACK_ENABLED`) runs on local hardware while serving stays fast and lightweight behind Cloudflare CDN and Azure `eastasia`:

| Component | Host | Details |
| :--- | :--- | :--- |
| **Cloudflare CDN & DNS** | Cloudflare Free (`aparajeyobangla.live`) | Authoritative DNS (`kellen.ns.cloudflare.com`, `piper.ns.cloudflare.com`) with `api.aparajeyobangla.live` proxied (**Full Strict** TLS, HTTP/3, Brotli). Cache Rules cache `GET /api/v1/{news,pins,alerts}*` respecting origin `Cache-Control` (with stale-while-revalidate) while bypassing `/api/v1/events/stream`, `/api/v1/admin*`, and `/health`; a post-cache Response Header Transform Rule sets per-request CORS headers for allowed origins. `aparajeyobangla.live`, `www`, `news`, and `_vercel` TXT stay DNS-only for Vercel TLS. |
| **ParadeDB PG 17** | Azure VM `vm-db` (`Standard_B2pts_v2` ARM64, 1 GiB RAM + 2 GiB swap, 64 GiB P6 SSD) | [`deploy/azure/db/docker-compose.yml`](./deploy/azure/db/docker-compose.yml) — `paradedb/paradedb:0.21.5-pg17` with persistent `pgdata` volume, TLS (`ssl=on`, `hostssl ... scram-sha-256`) over private VNet (`10.10.1.4:5432`) and external TCP `5432` for local worker writes |
| **FastAPI + SSE API** | Azure VM `vm-api` (`Standard_B2ats_v2` x64, 1 GiB RAM + 2 GiB swap, 64 GiB P6 SSD) | `https://api.aparajeyobangla.live` — [`deploy/azure/api/docker-compose.yml`](./deploy/azure/api/docker-compose.yml) running [`backend/Dockerfile.api`](./backend/Dockerfile.api) (`ghcr.io/santosh-redemption/news-api:latest`, `--workers 1`, `PORT=8000`, 7 `TTLCache` stores evicted via Postgres `LISTEN`) behind `caddy:2-alpine` (`zstd`/`gzip` compression excluding SSE, `flush_interval -1`, Cloudflare `trusted_proxies` with `CF-Connecting-IP`) |
| **News Portal** | Vercel (`aparajeyo-news-portal`) | `https://news.aparajeyobangla.live` — `portal/` root directory wired via `NEXT_PUBLIC_NEWS_API_URL=https://api.aparajeyobangla.live` and `NEXT_PUBLIC_MAP_BASE_URL=https://aparajeyobangla.live` (`portal/src/lib/api.ts` uses `next: { revalidate: 30 }` on server reads, `300s` on `filter-options`, and browser HTTP caching on client fetches) |
| **Interactive Map** | Vercel (`aparajeyo-bangla`) | `https://aparajeyobangla.live` — Contract v2.6 live News & Official Alerts overlays, SSE streams, and bidirectional deep links |

To run the local ingestion/ML worker directly against Azure ParadeDB (create `.env.azure` from [`.env.azure.example`](./.env.azure.example); `.env.azure` is gitignored):

```bash
cd backend
set -a && source ../.env.azure && set +a
uv run python -m app.worker
```

---

## Intelligence Pipeline

1. **Two-Phase Ingestion, Frontier Queue, Scope Gate & Same-URL Edit Detection ([`ingest.py`](./backend/app/pipeline/ingest.py), [`scope_filter.py`](./backend/app/pipeline/scope_filter.py), [`normalize.py`](./backend/app/pipeline/normalize.py)):** Collects RSS, XML Sitemap (`<lastmod>`), and Google News RSS candidates under a global outbound concurrency cap (`20` concurrent fetches, single `0.5s` retry on transient `httpx.TransportError`, non-empty exception-class error logging), tracks discovered overflow URLs (`11..N`) in the durable `feed_frontier` queue (draining them with exponential backoff across ticks even on `ETag`/`304`), records 90-day SHA-256 URL tombstones in `seen_urls`, deduplicates unseen URLs in batched `IN` queries (`batch_size=500`), and runs tightened two-gate topical scope filtering (`check_candidate_scope` pre-fetch before `max_articles_per_outlet` slicing, and `check_article_scope` post-extract storing opaque out-of-scope URLs as lightweight `pipeline_status='filtered'` tombstones with empty body/no HTML/no cluster): keeps Bangladesh hard news, Bangladesh-only `sports` (`sports:non_bd` dropped), and Bangladesh-nexus `travel`/international stories (with exemptions for government employment policy, recruitment controversies, official Victory Day observances, university academic launches, domestic crime/court stories, Bangladesh defense/border UAV news, and BD casualty/dengue/AQI items, plus `latestnews` unblock), while dropping foreign-only news/sports, gambling spam, job circulars, blocked non-news sister domains + `/fun/`, Bollywood/showbiz, health clickbait + tech tips + calendar timetables, unconditional `_ALWAYS_JUNK_TITLE_RE` junk stubs, commercial PR fluff, hyphenated Bangla e-papers, and `opinion`/`editorial`/`feature`/`analysis`/`health`/`technology`. Runs bounded same-URL in-place edit re-checks (`<= 2`/outlet/poll) on non-filtered articles when `<lastmod>` advances `>= +10m` (`<= 48h`) or the cleaned headline changes (`<= 24h`, re-queuing material edits with `update_count += 1`). Extracts article text + fallback HTML publish dates (`Trafilatura` with `favor_precision=True` and Prothom Alo nav-chrome filter, plus `Newspaper4k`), preserves Bangla `U+200D` ZWJ for ra-yaphala (`র‍্যাব`/`র‍্যালি`), strips mastheads/CMS IDs (`clean_headline_for_matching`), strips publisher-name residue from snippets (`_clean_rss_snippet`), filters junk/e-paper/archive shells, and persists `title_clean_norm`, `body_quality` (`full`/`snippet`), and `rss_categories`.
2. **Outlet-Aware Pre-Embedding Wire Dedup & Routing ([`dedup_cluster.py`](./backend/app/pipeline/dedup_cluster.py), [`classifier.py`](./backend/app/pipeline/classifier.py), [`worker.py`](./backend/app/worker.py)):** Pre-loads prior-48h completed originals (`±48h` symmetric bound) into directional `MinHashLSHEnsemble` (`threshold=0.85, num_perm=128, num_part=32`) with `title_clean_norm` smooth 3-word shingles, canonical full-text promotion over earlier snippets, and `pre_dedup` orphan fallback, and runs `classify_article` (O(T) Bangla stem matcher + per-outlet `section_map` + URL/RSS rules + `content_type` + display-only `subcategory`) before `BAAI/bge-m3` encoding. Cross-outlet copies match at `Jaccard >= 0.75` (or directional snippet containment `>= 0.85`), while same-outlet duplicates require `Jaccard >= 0.90` so developing updates pass through as originals. Wire duplicates attach directly (`is_wire_duplicate = TRUE`) without inflating Corroboration Index; non-news (`opinion`/`editorial`/`feature`/`analysis`) skip dense encoding and stay standalone `National` Portal clusters.
3. **Dual-Vector Cross-Lingual Clustering, 3-Way Verifier, B5 Consensus & Consolidation ([`dedup_cluster.py`](./backend/app/pipeline/dedup_cluster.py), [`pair_verifier.py`](./backend/app/pipeline/pair_verifier.py), [`geocoder.py`](./backend/app/pipeline/geocoder.py), [`event_time.py`](./backend/app/pipeline/event_time.py)):** Encodes `title_embedding` + `dense_embedding` for `content_type = 'news'` originals via `BAAI/bge-m3` (`max_seq_length=512`, `EMBEDDER_BACKEND="auto"` ONNX-INT8 at `batch_size=8` with `ORT_ENABLE_ALL` or PyTorch fallback; single encode reused on matching snippets) and defaults geocoding to AC-only `NullLocationNer()` (`GEOCODER_NER_FALLBACK_ENABLED=true` opts into local-first GLiNER/mBERT NER fallback). Persists cluster centroids vertically in `news_cluster_vectors` (`HALFVEC(1024)` + `halfvec_cosine_ops` HNSW, preserving HOT updates on `news_clusters`) with per-language `centroid_bn`/`centroid_en` sub-centroids, and incrementally syncs recent clusters into an exact NumPy `ClusterVectorIndex` via `sync_recent()` (including `< 8` pending ticks when the index is alive; single-file atomic `.npz` cache embedding `meta_json` + `vectors_sha256` with `os.fsync` + `os.replace`, `generation` dirty-skip, `2x` capacity-doubling matrices, and in-memory reuse across `run_daemon()` ticks) to serve `find_matching_cluster_detailed` (`[-72h, +12h]`, `min(body_dist, title_dist) <= 0.32`, top `20`), 16-hop cycle-free `find_parent_cluster` (`30d`), and 3-pass fixpoint `consolidate_recent_clusters` (`48h` pair prefilter) in memory using short stage-scoped Unit-of-Work sessions (`pool_size=4, max_overflow=4`, `idle_in_transaction_session_timeout='60s'`), bulk `pg_insert` (`200`/chunk), `'transient_error'` chunk retries (`max_attempts=3`), in-memory detached `Outlet` snapshots (`_snapshot_detached_outlet`), and safe rollback invalidation. Applies snippet/language-aware scoring (`0.80` monolingual / `0.74` `bn↔en` auto-merge; grey zone `0.74–0.80` mono / `0.68–0.74` cross-lingual routed to hardened `pair_verifier` with stopwords, South Asian lakh numbers, conservative `<0.785` fallback, and `15s` proxy timeout), numeric/entity anchor boosts, reaction/protest framing (`followup`), and `upazila_id`/`district_id` conflict guards (`cos_title >= 0.83`). On join or in-place update, updates both centroids, `cluster_languages`, `mentioned_district_ids`, `last_article_time`, and B5 consensus (with hard-news `+15m` no-future `event_time` guard, modal consensus, and `22:00–23:59 BST` `cluster_removed` symmetry); end-of-tick `consolidate_recent_clusters` merges converged splits, records `cluster_merges`, and emits Contract v2.1 `cluster_removed` first.
4. **Corroboration Index Formula ([`corroboration.py`](./backend/app/pipeline/corroboration.py)):** Computed deterministically (`0–100`) over distinct original `outlet_id`s (`is_wire_duplicate = FALSE`) in the cluster ($N = n_{\text{intl}} + n_{\text{nat}} + n_{\text{loc}}$ across `international`, `national`, and `local` scopes, with equal weight for every newsroom and no local-press cap):

$$S = \min\left(98.0,\ \text{round}\left(100 \cdot \left(1 - e^{-0.36 N}\right) + B_{\text{scope}} + B_{\text{lang}},\ 1\right)\right)$$

   When $N \ge 2$, $B_{\text{scope}} = 6.0$ for 2 scopes present ($9.0$ for all 3) and $B_{\text{lang}} = 4.0$ when both `bn` and `en` original articles exist; if $N = 0$, $S = 0.0$.

5. **LLM Key Profiles, High-TPM Batching, Coalesced Summarization & Low-Confidence Verification ([`llm_profiles.py`](./backend/app/pipeline/llm_profiles.py), [`llm_utils.py`](./backend/app/pipeline/llm_utils.py), [`summarizer.py`](./backend/app/pipeline/summarizer.py), [`developing_events.py`](./backend/app/pipeline/developing_events.py), [`pair_verifier.py`](./backend/app/pipeline/pair_verifier.py), [`worker.py`](./backend/app/worker.py)):** Controlled by `LLM_PROFILE=free|paid|proxy` (default `paid` in `Settings` for backward compatibility; `free` recommended in `.env*.example` for Free-tier Gemini keys; overridable via `--llm-profile {free,paid,proxy}`). On **`free`**, `llm_profiles.py` defines an **8-model catalog** — primary Flash-Lite (`gemini-3.5-flash-lite`, `gemini-3.1-flash-lite` at 15 RPM / 250K TPM / 500 RPD, `15s` timeout), Gemma 4 (`gemma-4-31b-it`, `gemma-4-26b-a4b-it` at 30 RPM / 16K TPM / 14,400 RPD with `35s` timeout and safe parameter omission of `thinking`/`reasoning_effort`/`max_tokens`), and 4 reserve Gemini models (`gemini-3.8-flash`, `gemini-3.6-flash`, `gemini-3-flash-preview`, `gemini-4-hydrogen`, +80 RPD) — wired into task-matched lanes (`summarizer`: Flash-Lite → Gemma 4 → 4 reserve Gemini; `alert_batch`/`alert_single`: Gemma 4 → Flash-Lite; `pair_verifier`: Flash-Lite → Gemma 4 capped at `4`/tick so ~26s Gemma calls never stall clustering). `llm_utils.py` enforces `asyncio.Lock` token-bucket RPM/TPM pacing with unique `slot_id`, monotonic cooldowns, jitter, and tier interleaving, uses typed error classification (ignoring `ModelResponse` IDs) to immediately park daily-quota `429` and unavailable `404` models until midnight Pacific Time (`America/Los_Angeles`) persisted in `llm_model_daily_usage` keyed by `(usage_date_pt, profile, key_fingerprint, model)`, and reserves `100` RPD per primary Flash-Lite model exclusively for `summarizer`. On **`proxy`**, calls route through FreeLLMAPI (`http://127.0.0.1:3010/v1`, `openai/` alias normalization, `Mode.JSON` default, `95s` timeout / `15s` verifier timeout, `num_retries=0`, Instructor v2/v1 error unwrapping, stale-wave guard, rolling transient cooldown [`3` failures in `120s` → `30s`], `allow_daily_parking=False` with `select_or_wait_candidates_for_task` waiting up to `65s` for transient cooldown recovery instead of abandoning the tick, and dynamic output tokens scaled as `min(16384, max(4096, batch_size * 2400, LLM_SUMMARY_MAX_TOKENS))` where positive `LLM_SUMMARY_MAX_TOKENS` acts as a floor capped at `16384`). Summarization drains a durable DB-backed `summary_status` + `SKIP LOCKED` queue (`0013_summary_queue_columns.py`), bulk-prefetches target clusters, articles (`list_clusters_articles_bulk(..., include_embeddings=False)`), revisions (`list_clusters_revisions_bulk`), and localized coordinates, builds detached `SummarySourceSnapshot` / `ClusterSummaryInput` objects, packs up to `3` clusters / `12,000` chars per LLM call on `proxy` via `synthesize_cluster_batch_llm` (using `c_<hex8>` keys with `extra="forbid"` and `min_length=1`, bare JSON list coercion via `_LlmClusterSummaryBatch._coerce_bare_list`, canonical EN/BN/nukta `[Outlet]` citation normalization, strict per-cluster quote isolation, automatic cycle-guarded bisect-and-retry on schema/context or pure-truncation `502` failures while blocking mixed outage bisection, provider-outage `budget_skip` deferral preserving `summary_attempts`, and one missing-item recovery pass with warning logs on missing `res_map` clusters), runs up to `concurrency=2` batches on `proxy` in parallel under `asyncio.Semaphore` with `0.75s` semaphore-held launch stagger and a bounded sequential Wave-2 recovery pass (`<= 20` clusters, `2/8,000`, daily-exhaustion skip, cancellation safety, and early-abort circuit breaker; overridable via `LLM_SUMMARY_CONCURRENCY`, `LLM_SUMMARY_BATCH_ITEMS`, `LLM_SUMMARY_BATCH_CHARS`, and `LLM_SUMMARY_MAX_TOKENS`), and commits once per completed batch (querying live `max(revision_no)` on coalesced summary commits to avoid `uq_cluster_revisions_cluster_rev` collisions and clearing bulk caches safely on rollback); `sync_developing_events` similarly pre-gates ineligible singletons in pure Python (`_component_can_possibly_promote`), defers heavy cluster columns and pre-filters Step A2 by `primary_category` agreement plus geo/subcategory/entity gates before lazy vector fetch from `news_cluster_vectors`, enforces a Tier-1 `crisis` corroboration floor (`>= 50.0` or `>= 2` distinct original outlets), frozen `root_cluster` medoid (`>= 0.70`), 14-day exponential decay (2-day grace), headline-only salience-ranked `entity_anchors` (no `[Outlet]` tags), and `RuleBasedPairVerifier` borderline gating (accepting `followup`), avoids redundant per-tick `UPDATE` flushes via zero-dirty ORM guards (`>= 0.50` `spotlight_score` write delta), vectorizes Step A2 centroid matching off the event loop (`asyncio.to_thread`), bulk-loads component articles, existing-event members, and districts, and pre-synthesizes dirty event dossiers in concurrent batches (`4` events / `24,000` chars via `synthesize_event_dossier_batch_llm` with `e_<hex8>` keys and bare JSON list coercion). To avoid overlapping tick execution, crashes, and idle WAN churn, `run_daemon()` guards boot and trigger exceptions, serializes alert passes with `_get_alert_pipeline_lock()`, bounds TUI/telemetry ring buffers (`failed_outlets<=200`, `warnings_and_errors<=1000`, tracebacks `<=4096`, `RichLog<=2000`, `ticks-table<=200`), caches `GeoGazetteer` once at startup, registers `APScheduler` jobs only after initial passes finish, reschedules post-completion cooldowns via `modify_job` (`--interval-minutes 30` for news, `--alert-interval-minutes 10` for alerts), skips `sync_developing_events` and activity-aware `prune_stale_storage` (`COALESCE(last_article_time, published_time)`, 24h backfill grace, `is_seeded_mock` and active-event vector protection, 90d `seen_urls` retention, 14d `feed_frontier` retention) / `prune_archived_event_vectors` on idle ticks until `60m` elapses (`lifecycle_only=True` sweep + hourly prune), uses `misfire_grace_time=60`, and guards `run_pipeline_once` with a per-loop lock; on `free` and `proxy`, the worker emits zero intermediate extractive revisions during article processing and `consolidate_recent_clusters` (`allow_llm=False`), rolls merged dirty clusters into their survivors, and runs the coalesced end-of-tick **`summarize`** stage (`Summ` in the TUI stepper) invoking `apply_cluster_summary_and_emit(..., allow_llm=True, force_revision=True, require_llm=True)` once per eligible cluster (`>= 2` distinct outlets, or `is_update=True` with `>= 2` originals gated by `has_material_fact_diff`), where `require_llm=True` prevents duplicate extractive revisions and SSE pushes when all models fall back offline. On **`paid`**, `CLOUD_LLM_MODEL` runs directly with `DAILY_LLM_BUDGET_USD` enforced in `llm_usage_ledger` (`Asia/Dhaka` date). Via hardened `on_synthesis` invariants, optional verbatim `event_time_phrase`, `location_phrase`, and validated `suggested_category`/`suggested_subcategory` are re-parsed deterministically only when rule confidence is low before emitting SSE outbox events; the worker TUI and Rich exit summary display `profile=<name>` in the meta bar and `LLM` row plus a conditional `Quota` row summarizing free-tier RPD usage and parked models.
6. **Official Alerts Polling, Deterministic Bangla Templates, Model-Adaptive Translation & Expiry ([`app/pipeline/alerts/`](./backend/app/pipeline/alerts/poller.py), [`worker.py`](./backend/app/worker.py)):** `alert_pipeline_tick` is serialized via `_get_alert_pipeline_lock()` and runs alongside news ticks (or standalone via `--alerts-only`; omitted with `--skip-alerts`), reusing a shared `GeoGazetteer` loaded once in `run_pipeline_once` (falling back cleanly to JSON when `districts` is empty) across 5 pluggable adapters (`cap_xml`, `json_api`, `rss_alert`, `html_bulletin`, and `news_derived`) with concurrent HTTP fetching via `asyncio.gather` (sharing pooled `httpx.AsyncClient`s per `verify_ssl`), conditional GET (`ETag` / `If-Modified-Since`), and Pacific-Time quota hydration (`hydrate_model_quota_state`). `cap_xml.py` handles OASIS CAP v1.2 `status == "Actual"` and `msgType == "Cancel"` `<references>` retirement; `html_bulletin.py` supports embedded PDF text extraction (`pypdf` / `pdftotext` fallback), bulletin URL `/YYYY/MM/DD/` date parsing, and configurable `ttl_days` / `max_age_days` / `require_date` bulletin cutoffs (14-day fresh window for BAMIS); `json_api.py` attaches `raw_payload["template_meta"]` for `usf_bmd` and `usgs_geojson` alerts and parses Payload CMS JSON feeds (with Lexical text extraction and `url_template` support) for `rumor-scanner`; `news_extractor.py` applies narrowed public-safety triggers promoting verified Bangladesh `unrest`, `law_enforcement`, and `transport` clusters from `news_clusters` into `alerts` and performs transactional `retire_incident_alerts_for_refs` on cluster merge/delete and event archive/retire. `normalizer.py` normalizes the 12-category v2.3 taxonomy + severity/urgency/certainty, computes `is_high_priority` (`severe`/`extreme` or Tier-1 `immediate`/`expected` non-`minor`), geocodes affected districts (using `adapter_config.default_district_id` as soft prior and collapsing `Upazila` to `District-wide`), renders deterministic Bangla headlines and summaries for templated `usf_bmd`/`usgs_quake` alerts via `GeoGazetteer` `District.name_bn` at zero LLM cost, and translates remaining free-text alerts via `maybe_translate_alert_batch` using model-adaptive batching (`5` items / `3,800` chars on Gemma 4 vs. `18` items / `18,000` chars on free-tier Gemini with automatic sub-batch re-slicing when an oversized Gemini batch spills down to Gemma 4; `18` items / `18,000` chars with `max_tokens=4096` and `65s` cooldown recovery wait on `proxy`; `6` items / `5,000` chars on `paid`; split by `en→bn` / `bn→en`, index-keyed partial-success mapping, profile-driven backfill cap of `10`/source on `free`, `15`/source on `proxy`, and `20`/source on `paid`) when `LLM_API_KEY` & quota/budget allow. `poller.py` executes normalization, bulk existing-`Alert` lookup (`upsert_alert(..., existing=...)` with in-batch `external_id` tracking), and batch translation outside `session.begin_nested()`, preserves existing translations without overwriting newly bilingual deterministic payloads, upserts `alerts`, enforces hazard-tiered fallback TTLs (`12h`/`24h`/`14d`) plus a 14-day legacy `expires_at IS NULL` sweep, expires stale alerts (`expires_at <= now`), and emits `alert_upserted` / `alert_expired` into `realtime_outbox`. For local-scope news outlets (`outlets.scope='local'`), `outlet_district_id` is passed into `GeoGazetteer.geocode` strictly as a **tie-breaker** for homonymous place names — zero-place macro or foreign stories stay `National` rather than inheriting the outlet's district.

---

## API Reference

All endpoints speak Contract v2.6 `snake_case` JSON with `Asia/Dhaka` (`+06:00`) timestamps, SHA-256 `ETag` (`If-None-Match` → `304`, `Access-Control-Expose-Headers: ETag, X-Query-Time`), `Cache-Control` headers (`public, max-age=30, stale-while-revalidate=60` on `/pins`, `/alerts`, `/news/clusters`, and `/trace`; `max-age=30` on `/facets` and `/events`; `max-age=60` on `/search`; `max-age=300` on `/filter-options`; `no-cache` on SSE), and HTTP `400` `ApiErrorResponse` validation envelopes (`INVALID_DATE`, `INVALID_ID`, `INVALID_PARAMETER` with structured `details`). Map and search endpoints (`/api/v1/pins`, `/api/v1/news/search`, `/api/v1/news/clusters?precision=National` by default, and SSE upserts) strictly scope to `content_type = 'news'`.

| Method & Path | Purpose |
| :--- | :--- |
| `GET /api/v1/pins?overlay=news&date=YYYY-MM-DD&mode=day_slice` | GeoJSON `FeatureCollection` for Map time-bar scrubber (`content_type = 'news'`, `2h` BST lookback buffer, excludes `National`, optional `district_id` and `travel_alerts_only`) |
| `GET /api/v1/pins?overlay=alerts&mode=day_slice` | GeoJSON `FeatureCollection` (`AlertOverlayFeatureCollection`) of localized active official alerts (`pin_type = 'alert'`, `high_priority_only` default `true`, optional `district_id`, `category`, `severity`; excludes `National` alerts without coordinates) |
| `GET /api/v1/pins/news/{id}` | Full `NewsPinDetail` for Map pin drawer (original sources ordered chronologically `published_time ASC, id ASC` with `outlet_scope`; v2.1+ nullable `locality_name_en`, `locality_name_bn`, `subcategory`, `event_time_evidence`; resolves `cluster_merges` `B → A` redirects transparently) |
| `GET /api/v1/alerts` | Paginated list (`AlertListResponse`) of active official alerts including `National` alerts with `coordinates: null` (`high_priority_only` default `false`, `district_id`, `category`, `severity`, `limit` `1..200` default `50`) |
| `GET /api/v1/alerts/{alert_id}` | Full `AlertDetail` payload (`404 ALERT_NOT_FOUND` if missing, `400 INVALID_ID` on malformed UUID, `ETag`/`304`) |
| `GET /api/v1/news/clusters` | Paginated feed & Map National banner (`precision`, `date`, `division_id`, `district_id`, `upazila_id`, `category`, `content_type`, `min_corroboration`, `local_only`, `travel_alerts_only`, `q` pre-filtered BM25+trigram+gazetteer RRF search, `limit`, `cursor`) |
| `GET /api/v1/news/search` | Bounded multi-day (max 30 BST days) relevance-ranked search for RAG Chatbot (`q`, optional `q_alt`, `division_id`, `district_id` + `include_mentioned_districts`, `upazila_id`, `category`, `from`/`to`, `precision`, `min_corroboration`, `travel_alerts_only`, `include_claims`, `sort`, `limit` `1..10`; returns `NewsSearchResponse` with `retrieval_mode`, `cluster_languages`, original `sources[]`, `X-Query-Time`, `ETag`/`304`) |
| `GET /api/v1/news/clusters/{id}/trace` | Full `ClusterTraceResponse`: `fact_attributions_detailed` with `verbatim_quote` evidence, `revisions` (`1..N`), `all_articles` (including wire duplicates), `parent_cluster`, `followup_clusters`, and optional `developing_event` summary (resolves `cluster_merges` `B → A` redirects transparently) |
| `GET /api/v1/news/events` | Contract v2.5 Developing Events overview (`spotlight_event`, `other_active_events`, and optional `recent_events` via `?include_recent=true`, `ETag`/`304`) |
| `GET /api/v1/news/events/{event_id}` | Full `DevelopingEventDetail` with aggregated `fact_attributions` and chronological `developments[]` (`step_no`, `day_number`, `bst_date`, `cluster: NewsPinDetail`, `ETag`/`304`, `404 EVENT_NOT_FOUND`) |
| `POST / PATCH /api/v1/admin/news/events*` | `ADMIN_API_KEY`-gated operator overrides (`503 ADMIN_DISABLED` when unconfigured; manual create, spotlight pin, retire, attach/detach clusters, title/summary overrides) |
| `GET /api/v1/events/stream?channels=news:breaking` | Real-time SSE stream (`: connected`, `25s` `: heartbeat`, `Last-Event-ID` replay from `realtime_outbox`; supports `news:breaking`, `events:developing`, `district:{PCODE}`, `alerts:high`, `alerts:all`; emits `cluster_upserted`, `national_cluster_upserted`, `cluster_removed`, `developing_event_upserted`, `developing_event_retired`, `alert_upserted`, `alert_expired`) |

**Cross-Product Deep Links (formatted strictly in `Asia/Dhaka`):**
- **Localized Cluster → Map:** `{MAP_BASE_URL}/?overlay=news&date={YYYY-MM-DD}&time={HH:mm}&district={district_id}&pin={id}`
- **National Cluster → Map:** `{MAP_BASE_URL}/?overlay=news&date={YYYY-MM-DD}&time={HH:mm}`
- **Developing Event → Map:** `{MAP_BASE_URL}/?overlay=news&event={event_id}` *(optional `&date={YYYY-MM-DD}`)*
- **Alerts → Map:** `{MAP_BASE_URL}/?overlay=alerts&district={district_id}` *(omit `district` for National alerts)*
- **Map → Portal:** `{NEWS_PORTAL_BASE_URL}/cluster/{UUID}` (`/cluster/:id` → `/bn/cluster/:id`), `{NEWS_PORTAL_BASE_URL}/events/{UUID}` (`/events/:id` → `/bn/events/:id`), and `{NEWS_PORTAL_BASE_URL}/alerts` (`/alerts` → `/bn/alerts`)

---

## News & Official Alert Sources

### Curated News Outlets (`backend/seed/outlets.json`)

Generated from [`curatedList.md`](./curatedList.md) via [`probe_curated_sources.py`](./backend/app/scripts/probe_curated_sources.py) and stored in [`backend/seed/outlets.json`](./backend/seed/outlets.json): **135 curated outlets** (**90 active** after trimming: **4** `international` (`2` active: `bbc-bangla`, `dw-bengali`; `bss-news`, `unb` inactive) + **50** `national` (`27` active) + **81** `local` (`61` active) covering **37** districts; active feeds: **41** `rss`, **21** `sitemap`, **28** `gnews_rss`; **13** with per-outlet `section_map` regexes; **45** inactive in `outlets.json`). To keep the 7 seeded Contract v2.6 mock clusters valid without polling legacy/superseded feeds, `seed_all.py` preserves **3** legacy mock outlet IDs (`somoy-news`, `risingbd` as `national`, `sylhetview24` as `local`) with `is_active = false`.

<details>
<summary>View factual Outlet Scope breakdown (135 curated, 90 active)</summary>

- **International & Wire (`4` total / `2` active):** BBC Bangla (`bn`, RSS), DW Bengali (`bn`, RSS); BSS News (`en`, RSS, inactive), UNB (`en`, GNews RSS, inactive).
- **National (`50` total / `27` active):** Prothom Alo, The Daily Star, TBS, bdnews24.com, bdnews24 Bangla, Dhaka Tribune, Jugantor, Daily Ittefaq, Samakal, Kaler Kantho, The Financial Express, Bonik Barta, Bangla Tribune, Daily Sun, Dhaka Post, Desh Rupantor, Naya Diganta, Daily Amar Desh, Daily Inqilab, Dainik Amader Shomoy, Daily Janakantha, Daily Observer, Share Biz, Protidiner Bangladesh, Bangladesh Post, Daily Bhorer Kagoj, Daily Manobkantha, ManabZamin, The Bangladesh Today, plus inactive national dailies/portals.
- **Local / District (`81` total / `61` active across `37` districts):** Regional dailies and local portals (e.g., Dainik Azadi & Daily Purbokone in Chattogram, Sylhet Mirror & SylhetView24 in Sylhet, Daily Gramer Kagoj in Jashore, Daily Karatoa in Bogura, etc.) tagged with `scope = "local"`, `district_id`, and `division_id` for the geocoder's soft tie-breaker disambiguation on homonymous place names.

</details>

### Official Alert Sources (`backend/seed/alert_sources.json`)

Configured in [`backend/seed/alert_sources.json`](./backend/seed/alert_sources.json) across **18 official & news-derived public-safety sources** (**10 active** polling live endpoints / clusters + **8 inactive** trimmed/template entries):

| Adapter Type | Active | Inactive | Sources |
| :--- | :---: | :---: | :--- |
| `cap_xml` | 1 | 0 | Active: `bmd-cap` (BMD WMO/OASIS CAP v1.2 RSS-linked XML) |
| `json_api` | 3 | 0 | Active: `bmd-usf-weather` (`usf_bmd` district Rainfall/Heatwave/Coldwave/Wind API), `usgs-bd-quakes` (`usgs_geojson` M≥3.5), `rumor-scanner` (Payload CMS JSON API w/ Lexical text extraction & `url_template`) |
| `rss_alert` | 3 | 1 | Active: `dmp-traffic-alerts`, `dismislab`, `fact-watch`; Inactive: `gdacs-bd` (WAF-blocked) |
| `html_bulletin` | 2 | 7 | Active: `bamis-ag-alerts` (7-district Haor region mapping, embedded PDF text extraction via `pypdf`/`pdftotext`, 14-day TTL/age cutoff), `cirt-cyber-alerts`; Inactive: `bmd-weather-warning`, `ddm-rapid` (SPA), `ffwc-flood` (SPA), `iedcr-health`, `doe-aqi`, `pgcb-grid`, `biwta-waterways` (upstream TLS/502) |
| `news_derived` | 1 | 0 | Active: `news-incident-alerts` (promotes verified Bangladesh `unrest`, `law_enforcement`, and `transport` clusters from `news_clusters`) |

### Trimming News & Alert Sources

`seed_all.py` upserts rows from `seed/outlets.json` and `seed/alert_sources.json`, **automatically sets `is_active = false`** on any existing database row omitted from those JSON files (preserving foreign-key history on `news_articles` and `alerts`), and deactivates any existing `alerts` belonging to disabled/removed `alert_sources` (`list_active_alerts` also filters `AlertSource.is_active = True`). To trim or toggle sources:

1. Edit [`backend/seed/outlets.json`](./backend/seed/outlets.json) or [`backend/seed/alert_sources.json`](./backend/seed/alert_sources.json) — either remove an entry or set `"is_active": false` on it.
2. Re-run the idempotent seeder (and optionally re-probe feeds from `curatedList.md` first):
   ```bash
   cd backend
   # Optional: regenerate seed/outlets.json from ../curatedList.md
   uv run python -m app.scripts.probe_curated_sources --write
   # Sync edits to PostgreSQL (deactivates omitted rows cleanly)
   uv run python -m app.scripts.seed_all
   ```

---

## Testing & Evaluation

Run all commands relative to the `news/` project root:

```bash
# Backend lint & full test suite (656 tests across 41 modules)
cd backend
uv run ruff check .
uv run python -m pytest -v

# Optional CPU ONNX-INT8 export + calibrated ridge classifier training
uv run python -m app.scripts.export_bge_m3_onnx --benchmark
uv run python -m app.scripts.train_category_classifier

# Gold Evaluation Harness & Live DB Recluster Backfill
uv run python -m app.scripts.eval_pipeline --smoke
uv run python -m app.scripts.eval_pipeline --export gold_sample.jsonl --limit 300
uv run python -m app.scripts.eval_pipeline --eval gold_batch2_1000.jsonl --split test --use-embeddings
uv run python -m app.scripts.eval_pipeline --eval-clustering seed/gold_clustering_pairs.jsonl --use-embeddings
uv run python -m app.scripts.recluster_backfill --dry-run

# Verify app.main loads zero ML, ONNX, or TUI libraries
uv run python -c "import sys, app.main; assert not [m for m in ('torch','transformers','sentence_transformers','gliner','onnxruntime','onnx','textual') if m in sys.modules]; print('ML-free & TUI-free OK')"

# Portal deep-link tests, typecheck & offline production build
cd ../portal
node --test tests/mapLink.test.mjs && pnpm exec tsc --noEmit && pnpm build
```

<details>
<summary>Test suite breakdown (656 backend tests across 41 modules)</summary>

| Test Suite | Tests | Coverage |
| :--- | :---: | :--- |
| [`tests/test_contract_parity.py`](./backend/tests/test_contract_parity.py) | 11 | `app.main` ML/ONNX isolation, 100% parity against Map contract mocks, hybrid `?q=` search, `/trace`, `ETag`/`304`, CORS `ETag`, `400`/`404` envelopes, and SSE replay |
| [`tests/test_search_api.py`](./backend/tests/test_search_api.py) | 6 | Contract v2.4 `mocks/news_search.json` schema parity, `GET /api/v1/news/search` bilingual/`q_alt`/`pg_trgm`/gazetteer RRF, `mentioned_district_ids` corridor filtering, `include_claims`/`sort`, date defaults, `ETag`/`304` + `X-Query-Time` + outbox `search_cache` eviction, and structured `400` validation |
| [`tests/test_advanced_feed_filters_api.py`](./backend/tests/test_advanced_feed_filters_api.py) | 11 | Advanced feed filters (`date`, `precision`, `content_type`, `min_corroboration`, `local_only`, `travel_alerts_only`, cursor pagination) |
| [`tests/test_corroboration.py`](./backend/tests/test_corroboration.py) | 6 | Equal-weight Corroboration Index formula, cross-scope/bilingual bonuses, no local-press cap, clamping, and wire-duplicate immunity |
| [`tests/test_geocoder.py`](./backend/tests/test_geocoder.py) | 36 | Single-pass C `pyahocorasick` (and pure-Python fallback) matcher + parity, nukta normalization, `NullLocationNer()` default / opt-in NER loading, institutional stop-phrases, positional/admin-cue weighting, candidate-set shared landmark scoring, 80 metro thanas, 4,540 ADM4 unions, 4,189 landmarks, hospital/foreign-title guards, `ambiguous_upazilas`, and tie-breaker-only `outlet_district_id` disambiguation |
| [`tests/test_event_time.py`](./backend/tests/test_event_time.py) | 29 | Taka/count, outlet-masthead, header & forecast guards, hard-news `+15m` no-future guard, candidate scoring, Bangla/English weekdays, Gregorian & Bangla calendar dates, fractional/after-midnight hours, verbatim `evidence`, snippet cap, and modal cluster consensus |
| [`tests/test_classifier.py`](./backend/tests/test_classifier.py) | 73 | O(T) Bangla stem/phrase matcher, import-time nukta/ZWJ normalization, URL/RSS + per-outlet `section_map`, `content_type`, `subcategory`, travel & entertainment edge cases, numpy `EmbeddingCategoryClassifier` (`.npz` + fusion), and cluster vote |
| [`tests/test_outlets_feeds.py`](./backend/tests/test_outlets_feeds.py) | 23 | Validates `seed/outlets.json` entries (135 curated outlets, scope/district/division), per-outlet `section_map` compilation, `probe_curated_sources.py` parsing, and `outlet_id` routing with `/world/` keyword fallback |
| [`tests/test_ingest_dedup.py`](./backend/tests/test_ingest_dedup.py) | 50 | Feed concurrency semaphore, `httpx.TransportError` retry & exception-class logging, `feed_frontier` overflow queue, backoff & immediate drain-only Phase 2 recovery (ignoring backoff/exhausted/inactive rows), scaled Phase 1/2 poll & HTML batch timeouts, empty-HTML extraction guards, `seen_urls` tombstones, Trafilatura `favor_precision=True` & Prothom Alo filter, HTML publish-date fallback, `body_quality` & `rss_categories`, batched URL lookup (`IN`), directional `MinHashLSHEnsemble` (`pre_dedup` fallback + full-text promotion), and `find_matching_cluster` |
| [`tests/test_onnx_embedder.py`](./backend/tests/test_onnx_embedder.py) | 7 | `EMBEDDER_BACKEND` resolution (`auto`/`onnx_int8`/`pytorch`), `batch_size=8` encoding, `ORT_ENABLE_ALL` graph optimization, missing-dir PyTorch fallback, lazy imports, and live ONNX-INT8 vs PyTorch cosine parity |
| [`tests/test_eval_pipeline.py`](./backend/tests/test_eval_pipeline.py) | 3 | `--targeted` + `--holdout` + `--exclude` sampling, `_infer_body_quality`, and `--split` CLI filtering |
| [`tests/test_citations_and_trace.py`](./backend/tests/test_citations_and_trace.py) | 14 | Canonical EN/BN/nukta `[Outlet]` citation normalization, monolingual-safe offline fallback, untouched Bangla digits in `verbatim_quote`, `22:00–23:59` BST dual-date eviction & `cluster_removed` symmetry, append-only `cluster_revisions`, LLM suggestion validation, and Map `content_type='news'` filtering |
| [`tests/test_worker_integration.py`](./backend/tests/test_worker_integration.py) | 6 | Dual-vector full-body (2-encode) & snippet (1-encode) encoding with pre-embedding skip for wire duplicates & opinion, locality persistence, B5 cluster consensus & date-shift SSE emission, `on_synthesis` LLM low-confidence verification, and completed-only LSH pre-loading |
| [`tests/test_worker_coalescing.py`](./backend/tests/test_worker_coalescing.py) | 44 | Worker CLI `--llm-profile` forwarding, per-loop `run_pipeline_once` lock & live `max(revision_no)` guard, durable `summary_status` + `SKIP LOCKED` queue, `requeue_cancelled` batch/sequential release & fresh-session fallback, stale attempt-3 `failed` transition, `release_orphaned_in_progress_summaries`, DB-resumed `article_cls_confidence`/`trigger_article_ids`/extractive-rev-1 recovery, transitive merge chain cycle handling, coalesced summarization eligibility & single-outlet skip, zero intermediate extractive revisions, provider-outage `budget_skip` deferral, semaphore-held launch stagger, bounded Wave-2 recovery (cap, daily-exhaustion skip, cancellation safety, early-abort circuit breaker), and tick quota reset wiring |
| [`tests/test_worker_perf_optimizations.py`](./backend/tests/test_worker_perf_optimizations.py) | 23 | `ClusterVectorIndex` SQL parity, single-file fsync atomic `.npz` cache (`meta_json` + `vectors_sha256` + `generation` dirty-skip + `2x` doubling), incremental manifest `sync_recent()` & `NaN`/null-title handling, `news_cluster_vectors` `HALFVEC(1024)` & `centroid_bn`/`centroid_en`, bulk `pg_insert` & `'transient_error'` retries, developing events singleton pre-gate & cross-cluster sort, bulk repositories & `upsert_alert(..., existing=...)`, WKT/`WKBElement` outbox coords, concurrent alert HTTP fetch & bulk preload, and rollback cache safety |
| [`tests/test_worker_efficiency.py`](./backend/tests/test_worker_efficiency.py) | 11 | CLI post-completion cooldown defaults (`30m`/`10m`), bare JSON list coercion on batch summary/event models, deterministic outlet phase staggering, zero-dirty `recompute_event_aggregates()` (`>= 0.50` score delta), Step A2 geo/entity pre-filter, `lifecycle_only=True` transitions, post-completion `modify_job` rescheduling + cached `GeoGazetteer`, and 60m idle event/prune gating |
| [`tests/test_clustering_updates.py`](./backend/tests/test_clustering_updates.py) | 26 | Masthead/CMS-ID headline cleaning, expanded junk-page filter, publisher-free snippets, snippet-vs-full & `bn↔en` clustering, reaction/protest veto → 16-hop cycle-free `parent_cluster_id`, chronological cross-district threading, same-outlet updates & `ClusterRevision`, same-URL `<lastmod>`/headline in-place edits, 3-pass fixpoint `48h` consolidation (`cluster_removed` + `cluster_merges` redirects), hardened `RuleBasedPairVerifier` (stopwords/lakh numbers/`<0.785` fallback), proxy `max_tokens=512` + single failure warning, and `--eval-clustering` B-Cubed metrics |
| [`tests/test_config_dsn.py`](./backend/tests/test_config_dsn.py) | 5 | `DATABASE_URL` / `PG_DSN` normalization and `CONTRACT_DIR` fallback resolution |
| [`tests/test_db_session_resilience.py`](./backend/tests/test_db_session_resilience.py) | 7 | Engine pool hardening (`pool_size=4, max_overflow=4`, `idle_in_transaction_session_timeout='60s'`, `pool_recycle=180`, `pool_use_lifo=True`, `pool_pre_ping=True`), live `asyncpg` TCP keepalive (`60s/10s/3`) & `TCP_USER_TIMEOUT=30s`, connect-listener edge cases, rollback-safe `_snapshot_detached_outlet`, and short stage-scoped UoW sessions |
| [`tests/test_storage_pruning.py`](./backend/tests/test_storage_pruning.py) | 6 | Migrations `0005`/`0015` vector index & partitioning parity, activity-aware `prune_stale_storage` (`COALESCE(last_article_time, published_time)`, 24h backfill grace, `is_seeded_mock` & active-event vector protection), and `seen_urls` (`90d`) / `feed_frontier` (`14d`) pruning |
| [`tests/test_alerts_schema.py`](./backend/tests/test_alerts_schema.py) | 2 | Migrations `0006`/`0008` outlet scope/location columns, `alert_sources`, `alerts`, `unrest`/`law_enforcement`, `news_derived`, and `realtime_outbox` event-type checks |
| [`tests/test_alert_sources_seed.py`](./backend/tests/test_alert_sources_seed.py) | 2 | Validates `seed/alert_sources.json` (18 sources) and `seed_alert_sources` deactivation of omitted sources & their alerts |
| [`tests/test_alert_adapters.py`](./backend/tests/test_alert_adapters.py) | 18 | `cap_xml` (incl. OASIS CAP v1.2 `Actual`/`Cancel` `<references>` retirement), `json_api` (`usgs_geojson`, `usf_bmd` `template_meta`, & Payload CMS Lexical `url_template`), `rss_alert`, and `html_bulletin` adapters + hazard-tiered TTLs (`12h`/`24h`/`14d`), 14d legacy `expires_at IS NULL` sweep, transient retry, and poller idempotency |
| [`tests/test_worker_alerts_integration.py`](./backend/tests/test_worker_alerts_integration.py) | 13 | `--alerts-only` / `--skip-alerts` worker flags, `_get_alert_pipeline_lock()` serialization, alert DB tx release before I/O, guarded daemon boot/triggers, isolated `alert_pipeline_tick` job w/ `misfire_grace_time=60`, and `outlet_district_id` worker integration |
| [`tests/test_alerts_api.py`](./backend/tests/test_alerts_api.py) | 6 | `GET /api/v1/pins?overlay=alerts`, `GET /api/v1/alerts`, `GET /api/v1/alerts/{id}`, disabled-source filtering, and SSE `alerts:high` / `alerts:all` channel isolation |
| [`tests/test_scope_filter.py`](./backend/tests/test_scope_filter.py) | 40 | Tightened two-gate ingestion scope filter (Gate 1 URL/RSS + Gate 2 post-extract BD hard news / BD-only `sports` / BD-nexus `travel` & `international` + crime/court, BD defense, casualty/dengue/AQI exemptions, unambiguous BD leader/bilateral markers, collision-guarded `geo_codes.json` upazilas, political guard for post-embedding `category:health`, 18-case adversarial foreign-leak suite, `latestnews` unblock vs. 9 off-mission buckets + `cleanup_out_of_scope` dry-run/apply) |
| [`tests/test_news_incident_alerts.py`](./backend/tests/test_news_incident_alerts.py) | 9 | Narrowed news-derived incident alert extraction (`unrest`, `law_enforcement`, `transport`), event-scoped `event:<uuid>` continuity, deterministic `expires_at`, transactional `retire_incident_alerts_for_refs`, and `weather_disaster` exclusion |
| [`tests/test_bamis_pdf_bulletin.py`](./backend/tests/test_bamis_pdf_bulletin.py) | 2 | BAMIS embedded PDF text extraction, `/YYYY/MM/DD/` URL date parsing, and 14-day `max_age_days`/`ttl_days`/`require_date` expiry enforcement |
| [`tests/test_llm_resilience.py`](./backend/tests/test_llm_resilience.py) | 26 | Per-model monotonic cooldown & jitter, rolling 120s/3-failure 30s transient window & stale-wave guard, Instructor v2/v1 error unwrapping, cycle-guarded pure-truncation/context-size `502` bisection (blocking mixed outage bisection), provider-outage deferral tracking, Gemini 3.5→3.1 Lite fallback, `_LlmPairDecisionOutput` single-item list coercion, Gemini 3 temperature omission, deterministic `usf_bmd`/`usgs_quake` Bangla rendering, `maybe_translate_alert_batch` chunking/partial-success mapping, and `poller.py` mirrored-row upgrade outside savepoints |
| [`tests/test_llm_alerts_profile.py`](./backend/tests/test_llm_alerts_profile.py) | 11 | Gemma 4 vs. Flash-Lite alert batch slicing, automatic spill re-slicing, backfill caps, and `maybe_translate_alert_batch` fallback routing |
| [`tests/test_worker_tui.py`](./backend/tests/test_worker_tui.py) | 25 | Telemetry pub/sub, bounded ring buffers (`failed_outlets<=200`, `warnings_and_errors<=1000`, `RichLog<=2000`, `ticks-table<=200`), zero-ML free-tier quota formatting, third-party noise filtering & traceback capture, `get_cooldown_snapshot`, CLI flags, DB credential masking, rotating file logs, headless Textual TUI (`Summ`, `profile=<name>`, `--hold`, `--once` auto-exit, 2-stage `q`/`Ctrl+C` graceful drain & force exit, Rich `LLM` & conditional `Quota` rows), and `app.main` `textual`/ML isolation |
| [`tests/test_worker_shutdown_restart.py`](./backend/tests/test_worker_shutdown_restart.py) | 14 | `WorkerAdvisoryLock` (`AUTOCOMMIT`, non-PG no-op, busy exit code `2`, standalone skip, keepalive heartbeat reconnect), startup orphan recovery, 2-stage `SIGINT`/`SIGTERM` boot & scheduled drain before `engine.dispose()`, 2nd-signal force abort, chunk-boundary stop + `.npz` cache flush, and 1-time boot consolidation for recent clusters |
| [`tests/test_llm_profiles.py`](./backend/tests/test_llm_profiles.py) | 22 | Zero-ML `llm_profiles.py` registry, `LLM_PROFILE` settings validation, 8-model `free`/`paid` lanes, typed error classification (ignoring `ModelResponse` IDs), midnight-PT parking, `asyncio.Lock` token-bucket RPM/TPM pacing (`slot_id`) with interleaving, `100`-RPD summary reserve floor, Gemma 4 safe params, `require_llm=True` fallback guard, and `pair_verifier` Gemma 4 per-tick cap (`4`) |
| [`tests/test_llm_quota_db.py`](./backend/tests/test_llm_quota_db.py) | 4 | `LlmModelDailyUsage` ORM metadata & composite PK, Alembic migration `0009` revision chain/DDL, and quota repository SQL binding & isolation across `(usage_date_pt, profile, key_fingerprint, model)` |
| [`tests/test_llm_proxy_profile.py`](./backend/tests/test_llm_proxy_profile.py) | 14 | Proxy profile (`LLM_PROFILE=proxy`), `openai/` alias normalization, task overrides, `num_retries=0`, proxy defaults (`95s` timeout, `15s` verifier timeout, `18/18,000` alert caps, `3/12,000` summary caps, `concurrency=2`, `65s` cooldown wait), `allow_daily_parking=False`, `Mode.JSON` + 1-arg `from_litellm` compatibility, and fenced JSON parsing |
| [`tests/test_llm_batch_efficiency.py`](./backend/tests/test_llm_batch_efficiency.py) | 12 | `LLM_SUMMARY_*` settings overrides & dynamic proxy `max_tokens` floor (`min(16384, max(4096, n*2400, LLM_SUMMARY_MAX_TOKENS))`), `slice_summary_batches`, `c_<hex8>`/`e_<hex8>` keys (`extra="forbid"`, `min_length=1`), multi-cluster batching with strict per-cluster citation isolation, bisect-on-failure + missing-item recovery, `select_or_wait_candidates_for_task` cooldown wait, concurrent coalesced worker summarization (`asyncio.Semaphore`), and multi-event dossier batching + bisect fallback |
| [`tests/test_developing_events_contract.py`](./backend/tests/test_developing_events_contract.py) | 1 | Contract v2.5 `developing_events_list.json` & `developing_event_detail.json` parity, `geo_codes.json` P-codes, epoch consistency, and `ClusterTraceResponse.developing_event` |
| [`tests/test_developing_events_db.py`](./backend/tests/test_developing_events_db.py) | 5 | Migration `0010_developing_events`, `DevelopingEvent` ORM constraints, `ON DELETE SET NULL` FK behavior, repository queries, and `ADMIN_API_KEY` / lifecycle settings |
| [`tests/test_developing_events_pipeline.py`](./backend/tests/test_developing_events_pipeline.py) | 24 | `spotlight_score` crisis-over-trending ranking, Tier-1 `crisis` corroboration floor (`>= 50.0` or `>= 2` outlets), Step A2 `primary_category` agreement, frozen `root_cluster` medoid (`>= 0.70`), 14d exponential decay (2d grace), headline-only `entity_anchors`, `RuleBasedPairVerifier` borderline gate, lineage + off-loop vectorized attachment, `commit_before_llm=True` transaction release before dossier synthesis, `48h`/`14d` lifecycle transitions, operator locks, and LLM + extractive fallback synthesis |
| [`tests/test_developing_events_worker.py`](./backend/tests/test_developing_events_worker.py) | 3 | `consolidate_recent_clusters()` `developing_event_id` preservation and `prune_archived_event_vectors()` 30-day archived cleanup |
| [`tests/test_developing_events_api.py`](./backend/tests/test_developing_events_api.py) | 6 | `GET /api/v1/news/events`, `/api/v1/news/events/{id}` (`ETag`/`304`, `400`/`404`), `ClusterTraceResponse.developing_event`, `ADMIN_API_KEY` fail-closed overrides, and SSE `events:developing` isolation |

</details>

---

## Data Attribution

- **Administrative Boundaries & P-Codes:** Derived from **HDX Bangladesh COD-AB v03** (8 divisions, 64 districts, 507 upazilas/city corporations, 80 metro thanas, and 4,540 ADM4 unions).
- **Gazetteer Landmarks:** Combines **60** curated landmarks with **4,129** infrastructure features sourced from **OpenStreetMap** contributors under **`ODbL-1.0`**.
- **Dense Embeddings:** Powered by **`BAAI/bge-m3`** (optional CPU QInt8 ONNX export + pure-NumPy calibrated ridge head).
