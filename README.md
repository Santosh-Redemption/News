# Aparajeyo News Intelligence Engine & Portal

A bilingual (**Bangla / English**) Bangladesh news intelligence backend and Ground-News-inspired standalone editorial portal. It polls **31 verified Bangladeshi news outlets**, collapses syndicated wire copies pre-LLM, groups cross-lingual coverage into geotagged event clusters, scores source credibility deterministically, tracks claim-level verbatim provenance across append-only revisions, and serves both a **Map Integration HTTP/SSE API** and a **Next.js 16 News Portal**.

---

## Core Capabilities

- **Polite Multi-Format Ingestion (`31` Outlets):** Supports direct RSS/Atom (`rss`), XML `<sitemapindex>` / `<urlset>` (`sitemap`), and Google News publisher RSS (`gnews_rss`) with per-domain concurrency & rate-limit slot reservation, `ETag` / `If-Modified-Since` conditional GETs, `Trafilatura` + `Newspaper4k` extraction in worker threads, and `zstd`-compressed raw HTML archival.
- **Wire Deduplication (`48h` MinHash):** Normalizes Bangla Unicode (`NFC` first, precomposed nukta map second, digits untouched) and compares 128-permutation `MinHash(seed=1)` signatures across the prior 48 hours (`Jaccard >= 0.75`) to collapse copy-paste wire syndications (`is_wire_duplicate = true`) with zero LLM calls.
- **Cross-Lingual Clustering & Multi-Day Threading (`BAAI/bge-m3` + `pgvector`):** Encodes `title_norm + body_norm[:1200]` into 1024-dim L2-normalized embeddings, clusters Bangla and English coverage across a `[-72h, +12h]` window (`cosine distance <= 0.18`, `similarity >= 0.82`) with an adjacent-upazila/district conflict guard, and links `30d` follow-up threads (`parent_cluster_id`, `cosine distance <= 0.22`).
- **Hierarchical Bangladesh Geocoder & BST Event Time:** Resolves locations strictly against canonical **HDX COD-AB v03** P-codes (`8` divisions, `64` districts, `507` upazilas/city corporations, plus seeded landmarks) across four precision levels (`Exact` → `Upazila` → `District-wide` → `National`) with Bangla inflection stripping, English exonym mapping, and dateline false-positive guards. Extracts incident times in `Asia/Dhaka` (`UTC+06:00`) including Bangla digits, fractional hours (`সাড়ে`, `সোয়া`, `পৌনে`, `দেড়টা`, `আড়াইটা`), period anchors, and nighttime rollback.
- **Deterministic Trust Score & Multi-Source LLM Summaries:** Scores every cluster `0–100` from distinct original outlets by tier. Calls Cloud LLM (`Instructor` + `LiteLLM` on `gemini/gemini-3.5-flash-lite` with `gemini/gemini-3.1-flash-lite` fallback and 60s transient cooldown) on multi-source clusters (`>= 2` distinct outlets) within a daily USD budget ledger, falling back cleanly to citation-verified extractive summaries offline or when unconfigured.
- **Interactive Event Traceback & Hybrid Search:** Records append-only `cluster_revisions`, preserves untouched `verbatim_quote` evidence per claim, pushes real-time updates via `realtime_outbox` + PostgreSQL `LISTEN/NOTIFY` SSE, and runs fast ML-free hybrid search (`ParadeDB pg_search` BM25 + `pg_trgm` + gazetteer/outlet matching via RRF `k=60`).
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
| **API Server** | Python 3.12, `FastAPI`, `uvicorn`, `SQLAlchemy 2.0 (asyncpg)`, `GeoAlchemy2`, `cachetools` | Zero `torch` / `transformers` imports in `app.main` (`< 1s` boot, `TTLCache` + `LISTEN/NOTIFY`) |
| **Worker & NLP** | `APScheduler`, `httpx`, `feedparser`, `trafilatura`, `newspaper4k`, `zstandard`, `datasketch`, `BAAI/bge-m3` (CPU `torch`), `dateparser` | Runs blocking extraction/inference via `asyncio.to_thread()` |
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
│   ├── alembic/versions/0001_initial_schema.py
│   ├── seed/
│   │   ├── outlets.json                # 31 verified BD outlets (Tier 1/2/3)
│   │   └── landmarks_seed.json         # Seeded BD bridges, highways, stations, ghats
│   ├── app/
│   │   ├── config.py                   # Pydantic Settings (DATABASE_URL, PG_DSN, LLM & URLs)
│   │   ├── main.py                     # FastAPI app, CORS (expose ETag), 400/404 handlers, LISTEN hub
│   │   ├── worker.py                   # CLI (--once / --date / daemon) + batch encoder + pipeline runner
│   │   ├── api/
│   │   │   ├── pins.py                 # GET /api/v1/pins, GET /api/v1/pins/news/{id}
│   │   │   ├── clusters.py             # GET /api/v1/news/clusters, GET /api/v1/news/clusters/{id}/trace
│   │   │   └── stream.py               # GET /api/v1/events/stream (SSE)
│   │   ├── db/
│   │   │   ├── models.py               # 10 SQLAlchemy/GeoAlchemy2/pgvector models
│   │   │   ├── repositories.py         # Outbox, usage ledger, and query helpers
│   │   │   └── session.py              # Async engine & session factory
│   │   ├── schemas/
│   │   │   ├── map_contract.py         # 1:1 Pydantic schemas matching Map contract types.ts
│   │   │   └── portal_api.py           # ClusterTraceResponse & portal query schemas
│   │   ├── pipeline/
│   │   │   ├── normalize.py            # NFC-then-nukta Bangla normalizer (preserves digits)
│   │   │   ├── ingest.py               # Tiered RSS/Sitemap/GNews poller + zstd + MinHash
│   │   │   ├── dedup_cluster.py        # 48h wire dedup, 72h bge-m3 clustering, 30d threading
│   │   │   ├── geocoder.py             # Suffix stripping, exonyms, dateline guard, Exact->National
│   │   │   ├── event_time.py           # Bangla digits, fractional hours, BST rollback parser
│   │   │   ├── classifier.py           # 9-category bilingual classifier + is_travel_alert
│   │   │   ├── trust_score.py          # Deterministic tier-weighted Trust Score (0-100)
│   │   │   └── summarizer.py           # Multi-source LLM + offline fallback + revisions + outbox
│   │   └── scripts/
│   │       └── seed_all.py             # Idempotent seeder (geo_codes, outlets, landmarks, 7 mocks)
│   └── tests/                          # conftest.py + 5 test suites (29 tests)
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

`seed_all` is idempotent (`ON CONFLICT DO UPDATE`) and populates:
- **8** divisions, **64** districts, **507** upazilas / city corporations (from `master_plan/contracts/news_map/geo_codes.json`)
- **14** landmarks, **31** Bangladeshi news outlets, and **7** contract mock clusters (`is_seeded_mock = TRUE`)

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

## Intelligence Pipeline & Trust Score

1. **Wire Deduplication (`48h`):** Compares 128-perm `MinHash(seed=1)` signatures on normalized 4-word shingles (5-char n-grams if `< 12` words). Articles with `Jaccard >= 0.75` attach to the original cluster with `is_wire_duplicate = TRUE`, incrementing `syndicated_duplicate_count` without inflating Trust Score.
2. **Cross-Lingual Clustering (`72h`):** `BAAI/bge-m3` (`max_seq_length=512`) matches compatible clusters within `[published_time - 72h, published_time + 12h]` at `cosine distance <= 0.18` (`similarity >= 0.82`), rejecting merges across conflicting `upazila_id`s or `district_id`s (unless `>= 3` districts are mentioned). New clusters check the prior 30 days (`<= 0.22`) to link `parent_cluster_id`.
3. **Deterministic Trust Score (`0–100`):** Computed strictly over distinct original `outlet_id`s (`is_wire_duplicate = FALSE`) in the cluster:
   $$W = 3.5 n_1 + 1.8 n_2 + 0.4 n_3, \qquad S = \min\left(98.0,\ \text{round}\left(100 \cdot \left(1 - e^{-0.24 W}\right),\ 1\right)\right)$$
   If $n_1 = 0$ and $n_2 = 0$ (Tier 3 only), the score is clamped to $\le 45.0$.
4. **Multi-Source Summarization:** Clusters with `>= 2` distinct original outlets invoke `CLOUD_LLM_MODEL` (`Instructor` + `LiteLLM`) for bilingual `[Outlet]`-cited summaries and claim quotes, with a 60s transient-error cooldown and automatic offline extractive fallback.

---

## HTTP & SSE API Reference

All JSON payloads use `snake_case` and `Asia/Dhaka` (`+06:00`) timestamps. JSON `GET` routes emit SHA-256 `ETag` headers (`If-None-Match` → `304`) with `Access-Control-Expose-Headers: ETag`. Invalid dates (`INVALID_DATE`) and invalid UUIDs (`INVALID_ID`) return HTTP `400` (`ApiErrorResponse`).

| Method & Path | Purpose |
| :--- | :--- |
| `GET /api/v1/pins?overlay=news&date=YYYY-MM-DD&mode=day_slice` | GeoJSON `FeatureCollection` for Map time-bar scrubber (`2h` BST lookback buffer, excludes `National`, optional `district_id` and `travel_alerts_only`) |
| `GET /api/v1/pins/news/{id}` | Full `NewsPinDetail` for Map pin drawer (original sources ordered `tier ASC, published_time ASC`) |
| `GET /api/v1/news/clusters` | Paginated feed & Map National banner (`precision`, `date`, `division_id`, `district_id`, `upazila_id`, `category`, `min_trust_score`, `travel_alerts_only`, `q` hybrid BM25+trigram RRF search, `limit`, `cursor`) |
| `GET /api/v1/news/clusters/{id}/trace` | Full `ClusterTraceResponse`: `fact_attributions_detailed` with `verbatim_quote` evidence, `revisions` (`1..N`), `all_articles` (including wire duplicates), `parent_cluster`, and `followup_clusters` |
| `GET /api/v1/events/stream?channels=news:breaking` | Real-time SSE stream (`: connected`, `25s` `: heartbeat`, `Last-Event-ID` replay from `realtime_outbox`, optional `district:{PCODE}` channel filtering) |

**Cross-Product Deep Links (formatted strictly in `Asia/Dhaka`):**
- **Localized Cluster → Map:** `{MAP_BASE_URL}/?overlay=news&date={YYYY-MM-DD}&time={HH:mm}&district={district_id}&pin={id}`
- **National Cluster → Map:** `{MAP_BASE_URL}/?overlay=news&date={YYYY-MM-DD}&time={HH:mm}`
- **Map → Portal:** `{NEWS_PORTAL_BASE_URL}/cluster/{UUID}` (automatically redirects `/cluster/:id` → `/bn/cluster/:id`)

---

## Configured News Sources (`31` Outlets)

Defined in [`backend/seed/outlets.json`](./backend/seed/outlets.json):

- **Tier 1 (`15`):** Prothom Alo (`bn`, RSS), The Daily Star (`en`, GNews RSS), TBS (`en`, RSS), bdnews24.com (`en`, Sitemap), bdnews24 Bangla (`bn`, Sitemap), Dhaka Tribune (`en`, Sitemap), Jugantor (`bn`, GNews RSS), Daily Ittefaq (`bn`, GNews RSS), Samakal (`bn`, GNews RSS), Kaler Kantho (`bn`, GNews RSS), The Financial Express (`en`, GNews RSS), BBC Bangla (`bn`, RSS), BSS News (`en`, GNews RSS), UNB (`en`, GNews RSS), Bonik Barta (`bn`, GNews RSS).
- **Tier 2 (`13`):** New Age (`en`, Sitemap), Somoy News (`bn`, GNews RSS), Jago News 24 (`bn`, RSS), SylhetView24 (`bn`, GNews RSS), Bangla Tribune (`bn`, GNews RSS), Bangladesh Pratidin (`bn`, GNews RSS), Daily Sun (`en`, GNews RSS), Jamuna TV (`bn`, GNews RSS), Channel i Online (`bn`, GNews RSS), Ekattor TV (`bn`, GNews RSS), Dhaka Post (`bn`, GNews RSS), Desh Rupantor (`bn`, GNews RSS), Naya Diganta (`bn`, GNews RSS).
- **Tier 3 (`3`):** RisingBD (`bn`, GNews RSS), Kalbela (`bn`, GNews RSS), ManabZamin (`bn`, GNews RSS).

---

## Testing & Verification

```bash
# Backend lint & full test suite (29 tests across 5 modules)
cd /home/bad/Documents/Labs/Hackathon/news/backend
uv run ruff check .
uv run pytest -v

# Verify app.main loads zero ML libraries
uv run python -c "import sys, app.main; assert not [m for m in ('torch','transformers','sentence_transformers','gliner') if m in sys.modules]; print('ML-free OK')"

# Portal typecheck & offline production build
cd /home/bad/Documents/Labs/Hackathon/news/portal
pnpm exec tsc --noEmit && pnpm build
```

| Test Suite | Coverage |
| :--- | :--- |
| `tests/test_contract_parity.py` | `app.main` ML isolation, 100% parity against Map contract mocks, hybrid `?q=` search, `/trace`, `ETag`/`304`, CORS `ETag`, `400`/`404` envelopes, and SSE replay |
| `tests/test_trust_score.py` | Tier weighting formula, Tier-3 `45.0` cap, monotonicity, and wire-duplicate immunity |
| `tests/test_geocoder.py` | Precomposed/decomposed Bangla nukta normalization, inflection stripping, exonyms, duplicate upazila disambiguation, and dateline-only `National` resolution |
| `tests/test_event_time.py` | Bangla digits, fractional modifiers, 12h period anchors, future-time rollback, and `fallback` confidence |
| `tests/test_citations_and_trace.py` | Citation bracket normalization, monolingual-safe offline fallback, untouched Bangla digits in `verbatim_quote`, `22:00` BST dual-date eviction, and append-only `cluster_revisions` + ghost-pin `cluster_removed` |
