# Aparajeyo News Intelligence Engine & Portal

A bilingual (**Bangla / English**) Bangladesh news intelligence backend and Ground-News-inspired standalone editorial portal. It polls **31 verified Bangladeshi news outlets**, collapses syndicated wire copies pre-LLM, groups cross-lingual coverage into geotagged event clusters, scores source credibility deterministically, tracks claim-level verbatim provenance across append-only revisions, and serves both a **Map Integration HTTP/SSE API** and a **Next.js 16 News Portal**.

---

## Core Capabilities

- **Polite Two-Phase Multi-Format Ingestion (`31` Outlets):** Polls **11** direct RSS/Atom feeds (`rss`), **9** XML sitemaps (`sitemap`), and **11** Google News publisher feeds (`gnews_rss`) with per-domain concurrency & rate-limit slot reservation, `ETag` / `If-Modified-Since` conditional GETs, batched candidate URL dedup (`IN` chunks of 500), `Trafilatura` + `Newspaper4k` extraction with HTML publish-date fallback in worker threads, boilerplate/section-page filtering, `body_quality` (`full`/`snippet`) + `rss_categories` capture, and `zstd`-compressed raw HTML archival.
- **Pre-Embedding Wire Deduplication (`48h` `MinHashLSH`) & Content-Type Routing:** Normalizes Bangla Unicode (`NFC` first, precomposed nukta map second, digits untouched) and indexes prior-48h completed originals in `WireDedupIndex` (`MinHashLSH`, 128-perm, `Jaccard >= 0.75`) **before** `bge-m3` encoding. Wire copies (`is_wire_duplicate = true`) attach with zero embedding/LLM calls, and non-news items (`opinion`/`editorial`/`feature`/`analysis`) skip dense encoding and stay Portal-only.
- **Cross-Lingual Clustering & Multi-Day Threading (`BAAI/bge-m3` ONNX-INT8/PyTorch + `pgvector`):** Encodes original `content_type = 'news'` articles (`title_norm + body_norm[:1200]`) into 1024-dim L2-normalized embeddings (lazy `onnxruntime` QInt8 inference when `EMBEDDER_ONNX_DIR/model_int8.onnx` is present, with PyTorch `SentenceTransformer` fallback), clusters Bangla and English coverage across a `[-72h, +12h]` window against `coalesce(last_article_time, published_time)` (`.limit(10)`, `cosine distance <= 0.18`, `similarity >= 0.82`) with an adjacent-upazila/district conflict guard, and links `30d` follow-up threads (`parent_cluster_id`, `cosine distance <= 0.22`).
- **Single-Pass Aho-Corasick Geocoder & Scored BST Event Time:** Resolves locations strictly against canonical **HDX COD-AB v03** P-codes (`8` divisions, `64` districts, `507` upazilas/city corporations, **80** metro thanas in `seed/thanas_seed.json`, **4,540** ADM4 unions in `seed/unions_seed.json`, and **4,189** landmarks — 60 curated + 4,129 filtered OSM `ODbL-1.0` — in `seed/landmarks_seed.json`) across four precision levels (`Exact` → `Upazila` + `locality_name_en/bn` → `District-wide` → `National`) with institutional stop-phrase scrubbing, positional/admin-cue weighting, competing landmark scoring, `ambiguous_upazilas` tracking, hospital/foreign-title guards, and lazy transformer NER fallback. Extracts incident times in `Asia/Dhaka` (`UTC+06:00`) with Taka/outlet/header/forecast guards, candidate scoring, Bangla/Gregorian/Bangla-calendar dates, verbatim `event_time_evidence`, snippet confidence capping, and cluster consensus.
- **O(T) Bilingual Classifier, Ridge Fusion, Deterministic Trust Score & LLM Verification:** Classifies closed 9-value `category`, display-only `subcategory`, `content_type`, and `is_travel_alert` via an O(T) Bangla stem/phrase matcher, per-outlet `section_map` regexes + URL/RSS section rules, calibrated pure-NumPy `bge-m3` ridge head (`seed/category_classifier_bge_m3.npz`), and tier-/confidence-weighted cluster voting. Scores clusters `0–100` from distinct original outlets by tier. Calls Cloud LLM (`Instructor` + `LiteLLM`) on multi-source clusters (`>= 2` outlets) within a daily USD budget ledger—supporting `on_synthesis` low-confidence re-parsing of verbatim `event_time_phrase`/`location_phrase` and validated `suggested_category`—with automatic citation-verified extractive fallback offline.
- **Contract v2.1 Map API, Event Traceback & Gold Eval Harness:** Serves Map endpoints strictly scoped to `content_type = 'news'` with v2.1 fields (`locality_name_en/bn`, `subcategory`, `event_time_evidence`) and widened `cluster_removed` SSE events (including BST date shifts), records append-only `cluster_revisions` with untouched `verbatim_quote` provenance, runs ML-free hybrid search (`ParadeDB pg_search` BM25 + `pg_trgm` + gazetteer RRF `k=60`), and ships a Gold Evaluation Harness (`app/scripts/eval_pipeline.py`) benchmarked on 1,300 labeled real articles (`gold_sample.jsonl` + `gold_batch2_1000.jsonl`).
- **Ground-News-Style Bilingual Portal (`Next.js 16`):** Dark editorial interface (`bn` / `en`) featuring a 3-column Daily Briefing, Lead Hero, `BLINDSPOT` cards, Category Spotlights, 64-district `Daily Local News` picker, 3-tier spectrum bars, Interactive Claim Evidence Drawer, Revision Timeline, Wire-Duplicate Audit, and `Asia/Dhaka` `"View on Map"` deep links.

---

## Architecture Overview

```mermaid
flowchart LR
  Feeds["31 BD News Outlets\n(RSS · Sitemap · Google News RSS)"] --> Worker["Python Worker\n(app.worker / APScheduler)"]
  Worker -->|"MinHash · bge-m3 · Geocoder\nTrust Score · Gemini / Extractive"| DB[("ParadeDB PG 17\nPostGIS · pgvector · pg_search · pg_trgm\nlocalhost:5433")]
  DB -->|"LISTEN news_events\nCache Eviction + Outbox"| API["FastAPI HTTP & SSE Server\n(app.main — Zero ML Imports)\nlocalhost:8000"]
  API -->|"JSON + SSE"| Portal["Next.js 16 Portal\n(/bn · /en · /cluster/:id)\nlocalhost:3001"]
  API -->|"Map Contract API + SSE"| Map["Product B: Interactive Map\n(MAP_BASE_URL)"]
  Portal -->|"View on Map (Asia/Dhaka Deep Link)"| Map
```

---

## Tech Stack

| Layer | Technology | Notes |
| :--- | :--- | :--- |
| **Database** | `paradedb/paradedb:0.21.5-pg17` | PostgreSQL 17 with `postgis`, `vector`, `pg_trgm`, `pg_search` on port `5433:5432` |
| **API Server** | Python 3.12, `FastAPI`, `uvicorn`, `SQLAlchemy 2.0 (asyncpg)`, `GeoAlchemy2`, `cachetools` | Zero `torch` / `transformers` / `onnxruntime` / `onnx` imports in `app.main` (`< 1s` boot, `TTLCache` + `LISTEN/NOTIFY`) |
| **Worker & NLP** | `APScheduler`, `httpx`, `feedparser`, `trafilatura`, `newspaper4k`, `zstandard`, `datasketch`, `BAAI/bge-m3` (ONNX-INT8 / CPU `torch`), `dateparser` | Runs blocking extraction/inference via `asyncio.to_thread()` |
| **Cloud LLM** | `instructor`, `litellm` | Multi-source clusters (`>= 2` outlets), daily USD cap in `llm_usage_ledger`, deterministic offline fallback |
| **Portal Web** | `Next.js 16`, `React 19`, `TypeScript`, `Tailwind CSS v4`, `lucide-react` | `force-dynamic` bilingual App Router on port `3001` |

---

## Project Structure

```text
news/
├── docker-compose.yml                  # paradedb/paradedb:0.21.5-pg17 (5433:5432)
├── .env.example                        # Environment template
├── backend/
│   ├── .python-version                 # 3.12
│   ├── pyproject.toml                  # uv project (CPU-only PyTorch index, ruff, pytest)
│   ├── alembic.ini
│   ├── alembic/versions/
│   │   ├── 0001_initial_schema.py      # Initial 10 tables, PostGIS/pgvector/BM25/trgm indexes
│   │   ├── 0002_pipeline_v21_columns.py # v2.1 columns, CHECKs, and content_type index
│   │   └── 0003_adm4_unions_table.py   # ADM4 unions table with GiST centroid & FK indexes
│   ├── seed/
│   │   ├── outlets.json                # 31 verified BD outlets (11 RSS, 9 Sitemap, 11 GNews) + 15 section_maps
│   │   ├── landmarks_seed.json         # 4,189 landmarks (60 curated + 4,129 filtered OSM ODbL-1.0)
│   │   ├── thanas_seed.json            # 80 metro thanas/localities across 7 City Corporations
│   │   ├── unions_seed.json            # 4,540 ADM4 unions mapped to geo_codes.json
│   │   └── category_classifier_bge_m3.npz # Trained pure-NumPy 1024-d ridge head over bge-m3
│   ├── app/
│   │   ├── config.py                   # Pydantic Settings (DATABASE_URL, PG_DSN, EMBEDDER_BACKEND, EMBEDDER_ONNX_DIR, LLM & URLs)
│   │   ├── main.py                     # FastAPI app, CORS (expose ETag), 400/404 handlers, LISTEN hub
│   │   ├── worker.py                   # CLI (--once / --date / daemon), pre-embed LSH+classify, ridge fusion, B5 consensus, lazy NER, LLM verification
│   │   ├── api/
│   │   │   ├── pins.py                 # GET /api/v1/pins (content_type='news'), GET /api/v1/pins/news/{id}
│   │   │   ├── clusters.py             # GET /api/v1/news/clusters (content_type filter, RRF), /{id}/trace
│   │   │   └── stream.py               # GET /api/v1/events/stream (SSE, v2.1 cluster_removed)
│   │   ├── db/
│   │   │   ├── models.py               # 11 SQLAlchemy/GeoAlchemy2/pgvector models (incl. UnionArea)
│   │   │   ├── repositories.py         # Outbox, usage ledger, union & cluster query helpers
│   │   │   └── session.py              # Async engine & session factory
│   │   ├── schemas/
│   │   │   ├── map_contract.py         # 1:1 Pydantic schemas matching Map contract v2.1 types.ts
│   │   │   └── portal_api.py           # ClusterTraceResponse & portal query schemas
│   │   ├── pipeline/
│   │   │   ├── normalize.py            # NFC-then-nukta Bangla normalizer + boilerplate/section-page filters
│   │   │   ├── ingest.py               # 2-phase batched RSS/Sitemap/GNews poller, HTML date fallback, body_quality, rss_categories, zstd
│   │   │   ├── dedup_cluster.py        # WireDedupIndex (48h MinHashLSH), lazy ONNX-INT8/PyTorch bge-m3 72h clustering, 30d threading
│   │   │   ├── geocoder.py             # Single-pass Aho-Corasick, stop-phrases, weighted zones/cues, 80 thanas, 4,540 unions, 4,189 landmarks, ambiguous_upazilas
│   │   │   ├── event_time.py           # Taka/outlet/header/forecast guards, candidate scoring, Bangla/Gregorian dates, evidence span, snippet cap, consensus
│   │   │   ├── classifier.py           # O(T) stem matcher, per-outlet section_map + URL/RSS mapping, content_type, subcategory, ridge classifier + fusion, cluster vote
│   │   │   ├── trust_score.py          # Deterministic tier-weighted Trust Score (0-100)
│   │   │   └── summarizer.py           # Multi-source LLM + on_synthesis hook + offline fallback + revisions + v2.1 outbox
│   │   └── scripts/
│   │       ├── seed_all.py             # Idempotent seeder (geo_codes, 4,540 unions, 31 outlets, 4,189 landmarks, 7 mocks)
│   │       ├── fetch_adm4_and_osm.py   # Fetch COD-AB ADM4 unions & filtered OSM Overpass landmarks
│   │       ├── export_bge_m3_onnx.py   # Export BAAI/bge-m3 to QInt8 ONNX + --benchmark cosine/throughput check
│   │       ├── train_category_classifier.py # 5-fold CV trainer for category_classifier_bge_m3.npz
│   │       └── eval_pipeline.py        # Gold Evaluation Harness (--export, --targeted, --holdout, --exclude, --eval, --split, --use-embeddings, --smoke)
│   └── tests/                          # conftest.py + 11 test suites (181 tests)
└── portal/
    ├── package.json
    └── src/
        ├── types/{contract.ts,trace.ts}
        ├── lib/{api.ts,geo.ts,i18n.ts,mapLink.ts}
        ├── app/
        │   ├── page.tsx                # Redirects / -> /bn
        │   ├── cluster/[id]/page.tsx   # Redirects /cluster/:id -> /bn/cluster/:id
        │   └── [locale]/
        │       ├── page.tsx            # Dark editorial briefing, blindspots, spotlights, filters, search
        │       └── cluster/[id]/page.tsx # Story detail + Interactive Event Traceback + View on Map
        └── components/                 # PortalShell, LeftSidebar, StoryRow, SourceTierBar,
                                        # LocalNewsWidget, TracebackWorkspace, ClaimEvidenceDrawer, etc.
```

---

## Quickstart

### Prerequisites
- Docker & Docker Compose
- [`uv`](https://docs.astral.sh/uv/) (Python 3.12 is managed via `.python-version`)
- Node.js `>= 22` and `pnpm`

### 1. Configure Environment

```bash
cd /home/bad/Documents/Labs/Hackathon/news
cp .env.example .env
```

| Variable | Default | Description |
| :--- | :--- | :--- |
| `DATABASE_URL` | `postgresql+asyncpg://postgres:postgres@localhost:5433/postgres` | Async SQLAlchemy DSN (`PG_DSN` is auto-derived without `+asyncpg`) |
| `EMBEDDER_BACKEND` | `auto` | Embedding runtime (`auto` uses `onnx_int8` if exported, else `pytorch`) |
| `EMBEDDER_ONNX_DIR` | `~/.cache/news-pipeline/bge-m3-onnx-int8` | Local directory for quantized `model_int8.onnx` and tokenizer files |
| `CLOUD_LLM_MODEL` | `gemini/gemini-3.5-flash-lite` | LiteLLM model ID used for multi-source (`>= 2` outlets) cluster summaries |
| `LLM_API_KEY` | *(empty)* | Optional API key; if empty, rate-limited, or over budget, worker falls back offline |
| `DAILY_LLM_BUDGET_USD` | `2.0` | Daily spend cap tracked in `llm_usage_ledger` by `Asia/Dhaka` date |
| `MAP_BASE_URL` | `http://localhost:3000` | Base URL for `"View on Map"` deep links |
| `NEWS_PORTAL_BASE_URL` | `https://news.aparajeyo.com` | Base URL emitted in `NewsPinDetail.portal_url` |
| `CORS_ORIGINS` | `http://localhost:3000,http://localhost:3001` | Comma-separated allowed CORS origins |

*(The frontend reads `NEXT_PUBLIC_NEWS_API_URL`, defaulting to `http://localhost:8000`.)*

### 2. Start Database, Run Migrations & Seed

```bash
# 1. Start ParadeDB PostgreSQL 17 on host port 5433
docker compose -f /home/bad/Documents/Labs/Hackathon/news/docker-compose.yml up -d db --wait

# 2. Install backend dependencies (Python 3.12 + CPU-only PyTorch), migrate, and seed
cd /home/bad/Documents/Labs/Hackathon/news/backend
uv sync --python 3.12
uv run alembic upgrade head
uv run python -m app.scripts.seed_all
```

`alembic upgrade head` applies migrations `0001_initial_schema` → `0002_pipeline_v21_columns` → `0003_adm4_unions_table`. `seed_all` is idempotent (`ON CONFLICT DO UPDATE`) and populates:
- **8** divisions, **64** districts, **507** upazilas / city corporations (from `master_plan/contracts/news_map/geo_codes.json`), and **4,540** ADM4 unions (`seed/unions_seed.json`)
- **4,189** landmarks (`seed/landmarks_seed.json`: 60 curated + 4,129 OSM `ODbL-1.0`), **31** Bangladeshi news outlets (`seed/outlets.json`), and **7** contract mock clusters (`is_seeded_mock = TRUE`)
- *(Plus **80** metro thanas/localities loaded at runtime from `seed/thanas_seed.json`.)*

### 3. Run the 3 Processes

```bash
# Terminal 1 — FastAPI HTTP & SSE Server (port 8000, zero ML weights loaded)
cd /home/bad/Documents/Labs/Hackathon/news/backend
uv run uvicorn app.main:app --host 0.0.0.0 --port 8000

# Terminal 2 — Ingestion & Intelligence Worker
cd /home/bad/Documents/Labs/Hackathon/news/backend
uv run python -m app.worker                 # Continuous APScheduler daemon (ticks every 5m)
# Useful one-off flags:
# uv run python -m app.worker --once
# uv run python -m app.worker --once --date 2026-12-04 --max-articles 100

# Terminal 3 — Standalone Next.js 16 Portal (port 3001)
cd /home/bad/Documents/Labs/Hackathon/news/portal
pnpm install
pnpm build && pnpm start --port 3001        # or `pnpm dev --port 3001` for development
```

Open **`http://localhost:3001/en`** (or **`http://localhost:3001/bn`**).

---

## Intelligence Pipeline & Trust Score (v2.1)

1. **Two-Phase Ingestion (`ingest.py`):** Collects RSS/Sitemap/Google News candidates, deduplicates candidate URLs in batched `IN` queries (`batch_size=500`), extracts HTML + fallback publish dates (`Trafilatura`/`Newspaper4k`), and records `body_quality` (`full`/`snippet`) and `rss_categories`.
2. **Pre-Embedding Wire Dedup (`48h` `MinHashLSH`) & Classification (`dedup_cluster.py`, `classifier.py`, `worker.py`):** Pre-loads prior-48h completed originals into `WireDedupIndex` (`MinHashLSH`, 128-perm, `Jaccard >= 0.75`) and runs `classify_article` (O(T) Bangla stem matcher + URL/RSS section rules + `content_type` + display-only `subcategory`) **before** `BAAI/bge-m3` encoding. Wire duplicates attach directly (incrementing `syndicated_duplicate_count` without inflating Trust Score), and non-news (`opinion`/`editorial`/`feature`/`analysis`) skip dense encoding and stay standalone `National` Portal clusters.
3. **Cross-Lingual Clustering (`72h`) & B5 Consensus (`dedup_cluster.py`, `geocoder.py`, `event_time.py`, `worker.py`):** `BAAI/bge-m3` (`max_seq_length=512`) matches compatible clusters (`.limit(10)`) within `[published_time - 72h, published_time + 12h]` against `coalesce(last_article_time, published_time)` at `cosine distance <= 0.18` (`similarity >= 0.82`), rejecting merges across conflicting `upazila_id`s or `district_id`s (unless `>= 3` districts are mentioned). New clusters check the prior 30 days (`<= 0.22`) to link `parent_cluster_id`. On join, the worker updates `last_article_time` and recomputes cluster `event_time`/`evidence` (`resolve_cluster_event_time`), `category`/`subcategory`/`content_type` (`resolve_cluster_classification`), and `locality_name_en`/`bn`.
4. **Deterministic Trust Score (`0–100`):** Computed strictly over distinct original `outlet_id`s (`is_wire_duplicate = FALSE`) in the cluster:
   $$W = 3.5 n_1 + 1.8 n_2 + 0.4 n_3, \qquad S = \min\left(98.0,\ \text{round}\left(100 \cdot \left(1 - e^{-0.24 W}\right),\ 1\right)\right)$$
   If $n_1 = 0$ and $n_2 = 0$ (Tier 3 only), the score is clamped to $\le 45.0$.
5. **Multi-Source Summarization & Low-Confidence Verification (`summarizer.py`, `worker.py`):** Clusters with `>= 2` distinct original outlets invoke `CLOUD_LLM_MODEL` (`Instructor` + `LiteLLM`) for bilingual `[Outlet]`-cited summaries and claim quotes, with a 60s transient-error cooldown and automatic offline extractive fallback. Via `on_synthesis`, optional verbatim `event_time_phrase`, `location_phrase`, and validated `suggested_category`/`suggested_subcategory` are re-parsed deterministically only when rule confidence is low (`fallback`/`medium` time, `National`/ambiguous upazila, or classifier confidence `< 0.5`) before outbox emission.

---

## HTTP & SSE API Reference (Contract v2.1)

All JSON payloads use `snake_case` and `Asia/Dhaka` (`+06:00`) timestamps. JSON `GET` routes emit SHA-256 `ETag` headers (`If-None-Match` → `304`) with `Access-Control-Expose-Headers: ETag`. Invalid dates (`INVALID_DATE`) and invalid UUIDs (`INVALID_ID`) return HTTP `400` (`ApiErrorResponse`). Map endpoints (`GET /api/v1/pins`, `GET /api/v1/news/clusters?precision=National` by default, and SSE upserts) emit only `content_type = 'news'` clusters.

| Method & Path | Purpose |
| :--- | :--- |
| `GET /api/v1/pins?overlay=news&date=YYYY-MM-DD&mode=day_slice` | GeoJSON `FeatureCollection` for Map time-bar scrubber (`content_type = 'news'`, `2h` BST lookback buffer, excludes `National`, optional `district_id` and `travel_alerts_only`) |
| `GET /api/v1/pins/news/{id}` | Full `NewsPinDetail` for Map pin drawer (original sources ordered `tier ASC, published_time ASC`; v2.1 nullable `locality_name_en`, `locality_name_bn`, `subcategory`, `event_time_evidence`) |
| `GET /api/v1/news/clusters` | Paginated feed & Map National banner (`precision`, `date`, `division_id`, `district_id`, `upazila_id`, `category`, `content_type`, `min_trust_score`, `travel_alerts_only`, `q` hybrid BM25+trigram RRF search, `limit`, `cursor`) |
| `GET /api/v1/news/clusters/{id}/trace` | Full `ClusterTraceResponse`: `fact_attributions_detailed` with `verbatim_quote` evidence, `revisions` (`1..N`), `all_articles` (including wire duplicates), `parent_cluster`, and `followup_clusters` |
| `GET /api/v1/events/stream?channels=news:breaking` | Real-time SSE stream (`: connected`, `25s` `: heartbeat`, `Last-Event-ID` replay from `realtime_outbox`, optional `district:{PCODE}` filtering; v2.1 `cluster_removed` covers merges, retractions, localized→`National`, BST `event_time` date shifts, and non-news transitions) |

**Cross-Product Deep Links (formatted strictly in `Asia/Dhaka`):**
- **Localized Cluster → Map:** `{MAP_BASE_URL}/?overlay=news&date={YYYY-MM-DD}&time={HH:mm}&district={district_id}&pin={id}`
- **National Cluster → Map:** `{MAP_BASE_URL}/?overlay=news&date={YYYY-MM-DD}&time={HH:mm}`
- **Map → Portal:** `{NEWS_PORTAL_BASE_URL}/cluster/{UUID}` (automatically redirects `/cluster/:id` → `/bn/cluster/:id`)

---

## Configured News Sources (`31` Outlets)

Defined in [`backend/seed/outlets.json`](./backend/seed/outlets.json) (**11** direct `rss`, **9** direct `sitemap`, **11** `gnews_rss`; **15** with per-outlet `section_map` regexes):

- **Tier 1 (`15`):** Prothom Alo (`bn`, RSS), The Daily Star (`en`, Sitemap), TBS (`en`, RSS), bdnews24.com (`en`, Sitemap), bdnews24 Bangla (`bn`, Sitemap), Dhaka Tribune (`en`, Sitemap), Jugantor (`bn`, GNews RSS), Daily Ittefaq (`bn`, RSS), Samakal (`bn`, RSS), Kaler Kantho (`bn`, GNews RSS), The Financial Express (`en`, GNews RSS), BBC Bangla (`bn`, RSS), BSS News (`en`, RSS), UNB (`en`, GNews RSS), Bonik Barta (`bn`, GNews RSS).
- **Tier 2 (`13`):** New Age (`en`, Sitemap), Somoy News (`bn`, GNews RSS), Jago News 24 (`bn`, RSS), SylhetView24 (`bn`, GNews RSS), Bangla Tribune (`bn`, RSS), Bangladesh Pratidin (`bn`, GNews RSS), Daily Sun (`en`, GNews RSS), Jamuna TV (`bn`, Sitemap), Channel i Online (`bn`, RSS), Ekattor TV (`bn`, Sitemap), Dhaka Post (`bn`, RSS), Desh Rupantor (`bn`, RSS), Naya Diganta (`bn`, GNews RSS).
- **Tier 3 (`3`):** RisingBD (`bn`, Sitemap), Kalbela (`bn`, GNews RSS), ManabZamin (`bn`, Sitemap).

---

## Testing, Verification & Gold Evaluation Harness

```bash
# Backend lint & full test suite (181 tests across 11 modules)
cd /home/bad/Documents/Labs/Hackathon/news/backend
uv run ruff check .
uv run pytest -v

# Optional CPU ONNX export + ridge head training (dev split only)
uv run python -m app.scripts.export_bge_m3_onnx --benchmark
uv run python -m app.scripts.train_category_classifier

# Gold Evaluation Harness (smoke check, targeted/holdout export, and labeled benchmark)
uv run python -m app.scripts.eval_pipeline --smoke
uv run python -m app.scripts.eval_pipeline --export gold_sample.jsonl --limit 300
uv run python -m app.scripts.eval_pipeline --eval gold_batch2_1000.jsonl --split test --use-embeddings

# Verify app.main loads zero ML or ONNX libraries
uv run python -c "import sys, app.main; assert not [m for m in ('torch','transformers','sentence_transformers','gliner','onnxruntime','onnx') if m in sys.modules]; print('ML-free OK')"

# Portal typecheck & offline production build
cd /home/bad/Documents/Labs/Hackathon/news/portal
pnpm exec tsc --noEmit && pnpm build
```

| Test Suite | Tests | Coverage |
| :--- | :---: | :--- |
| `tests/test_contract_parity.py` | 10 | `app.main` ML/ONNX isolation, 100% parity against Map contract mocks, hybrid `?q=` search, `/trace`, `ETag`/`304`, CORS `ETag`, `400`/`404` envelopes, and SSE replay |
| `tests/test_trust_score.py` | 4 | Tier weighting formula, Tier-3 `45.0` cap, monotonicity, and wire-duplicate immunity |
| `tests/test_geocoder.py` | 18 | Single-pass Aho-Corasick matcher, nukta normalization, institutional stop-phrases, positional/admin-cue weighting, competing landmarks, 80 metro thanas, 4,540 ADM4 unions, 4,189 landmarks, hospital/foreign-title guards, and `ambiguous_upazilas` |
| `tests/test_event_time.py` | 24 | Taka/count, outlet-masthead, header & forecast guards, candidate scoring, Bangla/English weekdays, Gregorian & Bangla calendar dates, fractional/after-midnight hours, verbatim `evidence`, snippet cap, and cluster consensus |
| `tests/test_classifier.py` | 69 | O(T) Bangla stem/phrase matcher, import-time nukta/ZWJ normalization, URL/RSS + per-outlet `section_map`, `content_type`, `subcategory`, travel alerts, numpy `EmbeddingCategoryClassifier` (`.npz` + fusion), and cluster vote |
| `tests/test_outlets_feeds.py` | 22 | Validates `seed/outlets.json` entries, per-outlet `section_map` compilation, and `outlet_id` routing with `/world/` keyword fallback |
| `tests/test_ingest_dedup.py` | 12 | HTML publish-date fallback, `body_quality` & `rss_categories`, batched URL lookup (`IN`), `WireDedupIndex` (`MinHashLSH`), and `find_matching_cluster` (`.limit(10)` & `last_article_time`) |
| `tests/test_onnx_embedder.py` | 6 | `EMBEDDER_BACKEND` resolution (`auto`/`onnx_int8`/`pytorch`), missing-dir PyTorch fallback, lazy imports, and live ONNX-INT8 vs PyTorch cosine parity |
| `tests/test_eval_pipeline.py` | 3 | `--targeted` + `--holdout` + `--exclude` sampling, `_infer_body_quality`, and `--split` CLI filtering |
| `tests/test_citations_and_trace.py` | 8 | Citation bracket normalization, monolingual-safe offline fallback, untouched Bangla digits in `verbatim_quote`, `22:00` BST dual-date eviction, append-only `cluster_revisions`, v2.1 BST date-shift `cluster_removed`, LLM suggestion validation, and Map `content_type='news'` filtering |
| `tests/test_worker_integration.py` | 5 | Pre-embedding skip for wire duplicates & opinion, locality persistence, B5 cluster consensus & date-shift SSE emission, `on_synthesis` LLM low-confidence verification, and completed-only LSH pre-loading |
