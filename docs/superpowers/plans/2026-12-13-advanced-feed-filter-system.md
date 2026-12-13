# Advanced News Portal Filter System Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Upgrade the main Aparajeyo News Portal feed (`News/backend` + `News/portal`) with a multi-facet, URL-driven, bilingual advanced filter system featuring date ranges, multi-select categories/precisions/content types, searchable Division→District→Upazila & Outlet pickers, mentioned-district inclusion, language & coverage-scope filters, explicit server-side sorting, live facet counts, and full bug fixes — while leaving Official Alerts and Developing Events untouched.

**Architecture:** Extract a shared query parser and SQL filter builder (`News/backend/app/api/filter_query.py`) consumed identically by `GET /api/v1/news/clusters`, `SearchPreFilter` (`search_engine.py`), and a new cached `GET /api/v1/news/facets` endpoint, plus a cached `GET /api/v1/news/filter-options` endpoint for outlets and per-district upazilas. On the Next.js portal, centralize all URL parsing, serialization, conflict detection, date presets, and active-chip generation in a pure, unit-tested `src/lib/filterUrl.ts` module powering a two-tier progressive-disclosure `FeedFilterBar`, `SearchableCombobox`, `ActiveFilterChips`, and homepage filter entry point.

**Tech Stack:** Python 3.12, FastAPI, SQLAlchemy 2 Async, Alembic, PostgreSQL 17 / ParadeDB / pg_trgm, Pydantic v2, cachetools, pytest + pytest-asyncio, Ruff; Next.js 16 (App Router), React 19, TypeScript 5, Tailwind CSS 4, lucide-react, Node built-in test runner (`node --test`).

**Spec:** Direct codebase analysis of `/home/bad/Documents/Labs/Hackathon/News` (Scope: Main News Feed only; Official Alerts `/alerts` and Developing Events `/events` explicitly excluded).

---

## Global Constraints

- **Scope boundary:** Do NOT modify Alerts (`app/api/alerts.py`, `src/components/AlertsLedgerClient.tsx`, `src/app/**/alerts/**`) or Developing Events (`app/api/events.py`, `app/api/admin_events.py`, `src/app/**/events/**`). Do NOT modify `/home/bad/Documents/Labs/Hackathon/aparajeyo-bangla` or `/home/bad/Documents/Labs/Hackathon/master_plan`.
- **Map Contract v2.6 backwards compatibility:** Existing `GET /api/v1/news/clusters` callers (including the Map National Banner `precision=National` with no date params, and `date=YYYY-MM-DD`, `local_only=true`, `q=...`) MUST keep identical response schema (`NewsClusterListResponse`), status codes, and default sort/date semantics unless new additive params (`from`, `to`, `all_dates`, `sort`, CSV lists, etc.) are supplied.
- **Zero-ML isolation in API/DB:** `app.main`, `app/api/*`, `app/schemas/*`, and `app/db/*` MUST never import `torch`, `transformers`, `sentence_transformers`, or `gliner`.
- **No new npm or Python dependencies:** Build comboboxes, popovers, and date presets with native React 19 + Tailwind CSS 4 + `lucide-react` (zero new packages in `package.json` or `pyproject.toml`).
- **`News/DESIGN.md` compliance:** Flat archival broadsheet (`#fcfbf8` surface on `#f5f2eb` canvas, `#d6cfc0` hairline rules, forest-ink `#0e2b23` active states, `scope-intl`/`scope-national`/`scope-local` tints only for coverage-scope indicators, vermilion `#b93224` strictly for Travel Alerts, zero box shadows on static plates, `tabular-nums` for counts, full `bn`/`en` parity).
- **Repo hygiene:** Never edit or commit `.env`, `.env.railway`, `.superpowers/`, or `outlets_csv/`.

## Review Focus

1. **Map National Banner compatibility vs Portal National archive:** `GET /api/v1/news/clusters?precision=National` (no date/range/all_dates) must still default to today BST + `content_type="news"`, while `precision=National&all_dates=true` or `from`/`to` returns National clusters across dates. *(Pinned in Task 2)*
2. **Contradictory `precision=National` + geographic P-code:** Backend must return `200` with `total_count=0, items=[]` (never 500), and Portal `hasNationalGeoConflict()` must detect strictly-`["National"]` + geo and surface an inline resolution control. *(Pinned in Tasks 2 & 4)*
3. **Keyset cursor stability across all 5 sort modes (`newest`, `oldest`, `corroboration`, `sources`, `relevance`):** Pagination must never duplicate or skip rows on equal sort keys (`id` tiebreaker) and must return `400 INVALID_CURSOR` if a cursor from another sort mode is passed. *(Pinned in Task 2)*
4. **Disjunctive facet counts & outbox cache eviction:** Filtering by `category=transport` in `GET /api/v1/news/facets` must still return non-zero counts for sibling categories under the same geo/date filters, and a cluster outbox event must clear `app.state.facets_cache`. *(Pinned in Task 3)*
5. **External URL sync & zero-orphaned active filters in Portal:** Sidebar navigation, chip removal, and locale switching (`BN ↔ EN`) must resync `FeedFilterBar` state, preserve orthogonal params (`content_type`, `upazila_id`, `outlet_id`, `from`, `to`), and render a removable chip for every active filter. *(Pinned in Tasks 4 & 5)*

---

## File Structure Map

### Backend (`News/backend/`)
- Create: `alembic/versions/0012_advanced_feed_filters.py` — GIN indexes on `news_clusters.mentioned_district_ids` and `news_clusters.cluster_languages`; B-tree indexes on `news_articles(outlet_id, cluster_id)` and `news_clusters(corroboration_index DESC, event_time DESC, id DESC)`.
- Modify: `app/schemas/portal_api.py` — Add strict Pydantic v2 types for filter enums, `FacetBucket`, `NewsFacetsResponse`, `FilterOptionOutlet`, `FilterOptionUpazila`, `NewsFilterOptionsResponse`, and expanded `ClusterSearchFilters`.
- Create: `app/api/filter_query.py` — Pure query parser, date-window resolver, SQLAlchemy condition builder (with `skip_dimension` for disjunctive facets), and `SearchPreFilter` converter.
- Modify: `app/api/search_engine.py` — Extend `SearchPreFilter` and `_build_cluster_where()` with `content_types`, `min_sources`, `coverage_scope`, `developing_only`, `language`, `outlet_ids`, and `include_mentioned_districts` support for `division_id`.
- Modify: `app/api/clusters.py` — Wire `filter_query.py` into `GET /api/v1/news/clusters` and add 5-mode keyset pagination (`newest`, `oldest`, `corroboration`, `sources`, `relevance`).
- Create: `app/api/filters_meta.py` — Cached `GET /api/v1/news/facets` and `GET /api/v1/news/filter-options` endpoints with ETag/`304`.
- Modify: `app/main.py` — Register `filters_meta_router`, initialize `app.state.facets_cache`, and evict `facets_cache` on cluster outbox notifications.
- Create Tests: `tests/test_advanced_feed_filters_api.py` — End-to-end API, pagination, facet, cache eviction, validation, and Zero-ML tests.

### Portal (`News/portal/`)
- Modify: `src/types/trace.ts` — Mirror filter enums, facet/options response types, and expanded `ClusterSearchFilters`.
- Create: `src/lib/filterUrl.ts` — Pure URL parser/serializer, BST date preset resolver, conflict detector, active-chip generator, and editorial presets.
- Create Test: `tests/filterUrl.test.mjs` — Node unit tests covering every function and edge case in `filterUrl.ts`.
- Modify: `src/lib/api.ts` — Serialize all new `ClusterSearchFilters` fields; add `fetchNewsFacets()` and `fetchFilterOptions()`.
- Modify: `src/lib/i18n.ts` — Add bilingual (`bn`/`en`) dictionary entries and label maps for all new filter dimensions, sort modes, and presets.
- Create: `src/components/filters/SearchableCombobox.tsx` — Accessible bilingual combobox (single & multi-select) with keyboard navigation and zero external deps.
- Create: `src/components/filters/ActiveFilterChips.tsx` — Complete active-filter chip rail, conflict alert bar, and result count display.
- Modify: `src/components/FeedFilterBar.tsx` — Two-tier progressive-disclosure filter bar with URL-synced state, live facet counts, lazy Upazila/Outlet loading, and `useTransition`.
- Modify: `src/components/HomepageFilterToggle.tsx` — Wire compact homepage advanced-filter drawer entry point with editorial quick-lens links.
- Modify: `src/components/LeftSidebar.tsx` — Update National link to `/${locale}?precision=National&all_dates=true` and detect active filter states cleanly.
- Modify: `src/app/[locale]/page.tsx` — Adopt `parseFeedFilterParams()`, server-side `exclude_national` for `view=local`, parallel `fetchNewsFacets()`, `ActiveFilterChips`, and homepage `HomepageFilterToggle`.

---

### Task 1: Database Filter Indexes Migration & Portal Filter Pydantic Schemas

**Files:**
- Create: `News/backend/alembic/versions/0012_advanced_feed_filters.py`
- Modify: `News/backend/app/schemas/portal_api.py`
- Test: `News/backend/tests/test_advanced_feed_filters_api.py`

**Interfaces:**
- Produces (in `app/schemas/portal_api.py`, all `ConfigDict(extra="forbid")`):
  - `FilterLanguage = Literal["bn", "en", "bilingual"]`
  - `CoverageScopeFilter = Literal["international", "national", "local", "local_only"]`
  - `ClusterSortMode = Literal["newest", "oldest", "corroboration", "sources", "relevance"]`
  - `FacetBucket(value: str, count: int)`
  - `NewsFacetsResponse(total_count: int, categories: list[FacetBucket], divisions: list[FacetBucket], precisions: list[FacetBucket], content_types: list[FacetBucket], languages: list[FacetBucket], coverage_scopes: list[FacetBucket])`
  - `FilterOptionOutlet(id: str, name_en: str, name_bn: str, scope: OutletScope, language: LanguageCode, district_id: str | None = None)`
  - `FilterOptionUpazila(id: str, district_id: str, division_id: str, type: Literal["upazila", "city_corporation"], name_en: str, name_bn: str)`
  - `NewsFilterOptionsResponse(outlets: list[FilterOptionOutlet], upazilas: list[FilterOptionUpazila])`

- [ ] **Step 1: Write failing schema & index test in `News/backend/tests/test_advanced_feed_filters_api.py`**

```python
import pytest
from pydantic import ValidationError
from sqlalchemy import text

from app.db.session import AsyncSessionLocal
from app.schemas.portal_api import (
    FacetBucket,
    FilterOptionOutlet,
    FilterOptionUpazila,
    NewsFacetsResponse,
    NewsFilterOptionsResponse,
)


def test_filter_metadata_schemas_enforce_strict_fields() -> None:
    facets = NewsFacetsResponse(
        total_count=4,
        categories=[FacetBucket(value="transport", count=3)],
        divisions=[FacetBucket(value="BD30", count=4)],
        precisions=[FacetBucket(value="Exact", count=2)],
        content_types=[FacetBucket(value="news", count=4)],
        languages=[FacetBucket(value="bilingual", count=2)],
        coverage_scopes=[FacetBucket(value="local_only", count=1)],
    )
    assert facets.total_count == 4
    with pytest.raises(ValidationError):
        FacetBucket(value="transport", count=1, unexpected="x")  # type: ignore[call-arg]

    options = NewsFilterOptionsResponse(
        outlets=[
            FilterOptionOutlet(
                id="prothom-alo",
                name_en="Prothom Alo",
                name_bn="প্রথম আলো",
                scope="national",
                language="bn",
                district_id=None,
            )
        ],
        upazilas=[
            FilterOptionUpazila(
                id="BD30930047",
                district_id="BD3093",
                division_id="BD30",
                type="upazila",
                name_en="Kalihati",
                name_bn="কালিহাতী",
            )
        ],
    )
    assert options.outlets[0].scope == "national"
    assert options.upazilas[0].type == "upazila"


async def test_advanced_filter_indexes_exist(seeded_db: None) -> None:
    expected = {
        "ix_news_clusters_mentioned_districts_gin",
        "ix_news_clusters_languages_gin",
        "ix_news_articles_outlet_cluster",
        "ix_news_clusters_corr_event_id",
    }
    async with AsyncSessionLocal() as session:
        rows = (
            await session.execute(
                text("SELECT indexname FROM pg_indexes WHERE schemaname = 'public'")
            )
        ).scalars().all()
    assert expected.issubset(set(rows))
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_advanced_feed_filters_api.py -v`
Expected: FAIL (`ImportError: cannot import name 'FacetBucket' from 'app.schemas.portal_api'`).

- [ ] **Step 3: Add strict Pydantic models to `News/backend/app/schemas/portal_api.py`**

Add `FilterLanguage`, `CoverageScopeFilter`, `ClusterSortMode`, `FacetBucket`, `NewsFacetsResponse`, `FilterOptionOutlet`, `FilterOptionUpazila`, and `NewsFilterOptionsResponse` (all with `model_config = ConfigDict(extra="forbid")`), and expand `ClusterSearchFilters` with optional `date_from`, `date_to`, `all_dates`, `include_mentioned_districts`, `exclude_national`, `min_sources`, `coverage_scope`, `developing_only`, `language`, `outlet_id`, and `sort`.

- [ ] **Step 4: Create Alembic migration `News/backend/alembic/versions/0012_advanced_feed_filters.py`**

Set `revision = "0012"`, `down_revision = "0011"`. In `upgrade()`, create four indexes with `IF NOT EXISTS` via `op.execute(...)`:
1. `ix_news_clusters_mentioned_districts_gin` — `GIN` on `news_clusters (mentioned_district_ids)`
2. `ix_news_clusters_languages_gin` — `GIN` on `news_clusters (cluster_languages)`
3. `ix_news_articles_outlet_cluster` — `B-tree` on `news_articles (outlet_id, cluster_id) WHERE is_wire_duplicate = false`
4. `ix_news_clusters_corr_event_id` — `B-tree` on `news_clusters (corroboration_index DESC, event_time DESC, id DESC)`
Drop all four in `downgrade()`.

- [ ] **Step 5: Apply migration and run tests**

Run:
```bash
cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run alembic upgrade head && uv run pytest tests/test_advanced_feed_filters_api.py -v && uv run ruff check app/schemas/portal_api.py alembic/versions/0012_advanced_feed_filters.py tests/test_advanced_feed_filters_api.py
```
Expected: Alembic upgrades to `0012`, both tests PASS, Ruff passes with 0 errors.

- [ ] **Step 6: Commit**

```bash
cd /home/bad/Documents/Labs/Hackathon/News && git add backend/alembic/versions/0012_advanced_feed_filters.py backend/app/schemas/portal_api.py backend/tests/test_advanced_feed_filters_api.py && git commit -m "feat(news-api): add filter indexes migration and portal facet schemas"
```

---

### Task 2: Shared Filter Query Parser, `SearchPreFilter` Parity & Upgraded `GET /api/v1/news/clusters`

**Files:**
- Create: `News/backend/app/api/filter_query.py`
- Modify: `News/backend/app/api/search_engine.py:23-101`
- Modify: `News/backend/app/api/clusters.py:53-386`
- Test: `News/backend/tests/test_advanced_feed_filters_api.py`

**Interfaces:**
- Consumes: `FilterLanguage`, `CoverageScopeFilter`, `ClusterSortMode` from `app.schemas.portal_api`; `SearchPreFilter`, `compute_rrf_scores` from `app.api.search_engine`.
- Produces (in `app/api/filter_query.py`):
  - `@dataclass(frozen=True, slots=True) class ParsedClusterFilters`:
    `precisions: tuple[str, ...]`, `categories: tuple[str, ...]`, `content_types: tuple[str, ...]`, `date: date | None`, `date_from: date | None`, `date_to: date | None`, `all_dates: bool`, `division_id: str | None`, `district_id: str | None`, `upazila_id: str | None`, `include_mentioned_districts: bool`, `exclude_national: bool`, `min_corroboration: Decimal | None`, `min_sources: int | None`, `coverage_scope: CoverageScopeFilter | None`, `local_only: bool`, `travel_alerts_only: bool`, `developing_only: bool`, `language: FilterLanguage | None`, `outlet_ids: tuple[str, ...]`, `q: str | None`, `sort: ClusterSortMode | None`.
  - `parse_cluster_filters(...) -> ParsedClusterFilters`
  - `resolve_date_bounds(parsed: ParsedClusterFilters, *, today: date) -> tuple[datetime | None, datetime | None, str]`
  - `build_sqlalchemy_conditions(parsed: ParsedClusterFilters, *, start_dt: datetime | None, end_dt: datetime | None, skip_dimension: str | None = None) -> list[Any]` (valid `skip_dimension` values: `None`, `"category"`, `"division"`, `"precision"`, `"content_type"`, `"language"`, `"coverage_scope"`).
  - `to_search_pre_filter(parsed: ParsedClusterFilters, *, start_dt: datetime | None, end_dt: datetime | None) -> SearchPreFilter`
- Produces (on `GET /api/v1/news/clusters`):
  - Additive query params: `from` (alias `from_date`), `to` (alias `to_date`), `all_dates: bool = False`, `include_mentioned_districts: bool = False`, `exclude_national: bool = False`, `min_sources: int | None = Query(default=None, ge=1, le=100)`, `coverage_scope: str | None = None`, `developing_only: bool = False`, `language: str | None = None`, `outlet_id: str | None = None` (CSV, max 20), `sort: str | None = None`.
  - Multi-value CSV support on existing `category`, `precision`, `content_type`.

- [ ] **Step 1: Append failing API tests to `News/backend/tests/test_advanced_feed_filters_api.py`**

Add async tests (using fixture `client: httpx.AsyncClient` and creating/cleaning up temporary `NewsCluster` + `NewsArticle` fixtures in `AsyncSessionLocal` so tests are deterministic and leave the DB clean):
1. `test_clusters_multi_select_date_range_and_all_dates`:
   - `category=transport,weather_disaster` returns clusters in either category and rejects invalid CSV token (`category=transport,bogus` → `400 INVALID_PARAMETER`).
   - `from=2026-11-20&to=2026-11-26` returns clusters within inclusive BST range; inverted range (`from=2026-11-27&to=2026-11-26`) returns `400 INVALID_PARAMETER`; bad date format returns `400 INVALID_DATE`.
   - Map National Banner backwards compatibility: `GET /api/v1/news/clusters?precision=National` (no date/from/to/all_dates) still filters to `today_bst()` and `content_type="news"`; `precision=National&all_dates=true` returns National clusters from older dates too.
2. `test_clusters_intelligence_facets_and_mentioned_districts`:
   - `include_mentioned_districts=true&district_id=BD6091` matches a cluster whose `district_id` is `BD3026` but `mentioned_district_ids=["BD6091"]`, while `include_mentioned_districts=false` excludes it.
   - `exclude_national=true` excludes `location_precision="National"` server-side with accurate `total_count`.
   - `language=bilingual` matches clusters where `cluster_languages` contains both `"bn"` and `"en"`; `language=bn` / `language=en` match clusters containing that code.
   - `coverage_scope=international`, `coverage_scope=local_only`, `min_sources=2`, `outlet_id=prothom-alo`, `developing_only=true` each filter accurately (both without `q` and combined with `q`).
   - Contradictory `precision=National&district_id=BD3026` returns `200` with `total_count == 0` and `items == []`.
3. `test_clusters_sort_modes_and_keyset_pagination`:
   - For each of `sort=newest`, `sort=oldest`, `sort=corroboration`, `sort=sources` (and `sort=relevance` with `q`): paginate with `limit=2` until `next_cursor is None`; assert all IDs across pages are strictly unique, union matches `limit=50`, and ordering matches the sort invariant.
   - Passing a cursor generated for `sort=newest` to `sort=corroboration` returns `400 INVALID_CURSOR`.

- [ ] **Step 2: Run new tests to verify they fail**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_advanced_feed_filters_api.py -v`
Expected: FAIL on the 3 new tests (400 on CSV category / unknown params ignored / wrong sort).

- [ ] **Step 3: Implement `News/backend/app/api/filter_query.py` and extend `News/backend/app/api/search_engine.py`**

Key implementation rules:
- **Date bounds (`resolve_date_bounds`)**:
  - If `date` is set AND (`date_from` or `date_to` is set), raise `400 INVALID_PARAMETER` (`"Cannot combine 'date' with 'from'/'to'."`).
  - If `date_from` and `date_to` are both set and `date_from > date_to`, raise `400 INVALID_PARAMETER`.
  - Legacy Map Banner compatibility: if `precisions == ("National",)` and `date is None` and `date_from is None` and `date_to is None` and `not all_dates`, default `start_dt`/`end_dt` to `today` BST (`00:00:00` to `+1 day`).
  - When `precisions == ("National",)` and `not content_types` and `not all_dates` and `date_from is None` and `date_to is None`, preserve `content_type == "news"` (Contract v2.1 §2).
- **SQL predicates (`build_sqlalchemy_conditions` and `_build_cluster_where`)**:
  - `language == "bilingual"` → `NewsCluster.cluster_languages.contains(["bn", "en"])` (SQL: `nc.cluster_languages @> ARRAY['bn','en']::text[]`).
  - `language in ("bn", "en")` → `NewsCluster.cluster_languages.contains([language])` (SQL: `:f_lang = ANY(nc.cluster_languages)`).
  - `coverage_scope == "international"` → `(coverage_breakdown->>'international_count')::int > 0`.
  - `coverage_scope == "national"` → `(coverage_breakdown->>'national_count')::int > 0`.
  - `coverage_scope == "local"` → `(coverage_breakdown->>'local_count')::int > 0`.
  - `coverage_scope == "local_only"` (or `local_only=True`) → `local_count > 0 AND national_count = 0 AND international_count = 0`.
  - `min_sources` → `COALESCE((coverage_breakdown->>'unique_original_count')::int, 0) >= min_sources`.
  - `outlet_ids` → `EXISTS (SELECT 1 FROM news_articles na WHERE na.cluster_id = news_clusters.id AND na.is_wire_duplicate IS FALSE AND na.outlet_id = ANY(:outlet_ids))`.
  - `developing_only` → `NewsCluster.developing_event_id.is_not(None)`.
  - `include_mentioned_districts=True`:
    - With `district_id`: `or_(NewsCluster.district_id == district_id, NewsCluster.mentioned_district_ids.contains([district_id]))`.
    - With `division_id`: `or_(District.division_id == division_id, exists(select(1).select_from(District).where(District.division_id == division_id, NewsCluster.mentioned_district_ids.contains(func.array([District.id])))))` (in raw SQL for `search_engine.py`: `nc.district_id IN (SELECT id FROM districts WHERE division_id = :f_division_id) OR EXISTS (SELECT 1 FROM districts d_m WHERE d_m.division_id = :f_division_id AND d_m.id = ANY(nc.mentioned_district_ids))`).
- Keep `SearchPreFilter.content_type: str | None = "news"` intact so `app/api/search.py` remains untouched; add `content_types: tuple[str, ...] = ()` and apply `content_types` when non-empty (falling back to `content_type` when `content_types` is empty).

- [ ] **Step 4: Wire `filter_query.py` and 5-mode keyset pagination into `News/backend/app/api/clusters.py`**

Sort-mode resolution in `list_news_clusters`:
- When `q` is set:
  - Default sort is `"relevance"` (RRF score DESC, `id` ASC; cursor mode `"rrf"`).
  - If user passes `sort` in `("newest", "oldest", "corroboration", "sources")`, sort the RRF-matched rows by that key (with `id` tiebreaker) and encode cursor mode `f"rrf_{sort}"`.
- When `q` is omitted:
  - Preserve legacy default when `sort is None`: `"corroboration"` if `effective_local_only`, `"oldest"` if `precisions == ("National",) and parsed.date is not None`, else `"newest"`.
  - Keyset cursors for all 4 SQL sort modes:
    - `"newest"`: `(event_time DESC, id DESC)` — cursor mode `"desc"`
    - `"oldest"`: `(event_time ASC, id ASC)` — cursor mode `"asc"`
    - `"corroboration"`: `(corroboration_index DESC, event_time DESC, id DESC)` — cursor mode `"local_corr"`
    - `"sources"`: `(unique_original_count DESC, corroboration_index DESC, event_time DESC, id DESC)` — cursor mode `"sources"`

- [ ] **Step 5: Run backend filter tests + existing search/contract tests**

Run:
```bash
cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_advanced_feed_filters_api.py tests/test_search_api.py tests/test_contract_parity.py tests/test_citations_and_trace.py -v && uv run ruff check app/api/filter_query.py app/api/search_engine.py app/api/clusters.py tests/test_advanced_feed_filters_api.py
```
Expected: All tests PASS, Ruff passes with 0 errors.

- [ ] **Step 6: Commit**

```bash
cd /home/bad/Documents/Labs/Hackathon/News && git add backend/app/api/filter_query.py backend/app/api/search_engine.py backend/app/api/clusters.py backend/tests/test_advanced_feed_filters_api.py && git commit -m "feat(news-api): add multi-facet filter query engine and 5-mode cluster sorting"
```

---

### Task 3: Cached Facets (`GET /api/v1/news/facets`) & Filter Options (`GET /api/v1/news/filter-options`) Endpoints

**Files:**
- Create: `News/backend/app/api/filters_meta.py`
- Modify: `News/backend/app/main.py:18-26,120-162,235-241`
- Test: `News/backend/tests/test_advanced_feed_filters_api.py`

**Interfaces:**
- Consumes: `parse_cluster_filters`, `resolve_date_bounds`, `build_sqlalchemy_conditions`, `to_search_pre_filter` from `app.api.filter_query`; `NewsFacetsResponse`, `FacetBucket`, `NewsFilterOptionsResponse`, `FilterOptionOutlet`, `FilterOptionUpazila` from `app.schemas.portal_api`.
- Produces:
  - `GET /api/v1/news/facets` — accepts the same filter query params as `GET /api/v1/news/clusters` (excluding `limit`, `cursor`, `sort`), returns `NewsFacetsResponse` with `Cache-Control: public, max-age=30` and strong ETag/`304`.
  - `GET /api/v1/news/filter-options?district_id=<ADM2>&include_upazilas=<bool>` — returns `NewsFilterOptionsResponse` (`outlets` always included unless `include_outlets=false`; `upazilas` included when `district_id` is passed or `include_upazilas=true`), with `Cache-Control: public, max-age=300` and ETag/`304`.
  - `app.state.facets_cache: TTLCache` evicted on cluster outbox events in `app/main.py`.

- [ ] **Step 1: Append failing tests for facets, filter-options, cache eviction, and Zero-ML isolation to `News/backend/tests/test_advanced_feed_filters_api.py`**

Add tests:
1. `test_news_facets_disjunctive_counts_and_etag`:
   - `GET /api/v1/news/facets?category=transport&all_dates=true` returns `200` matching `NewsFacetsResponse`, `ETag` present, second request with `If-None-Match` returns `304`.
   - `categories` list includes sibling categories (e.g., non-`transport` categories with `count > 0`) because `category` is evaluated disjunctively (`skip_dimension="category"`), while `total_count` reflects the full active filter set (including `category=transport`).
   - Also verifies `GET /api/v1/news/facets?q=jamuna&all_dates=true` returns counts scoped to RRF matches.
2. `test_news_facets_cache_evicted_on_cluster_outbox_event`:
   - Warm `app.state.facets_cache` via a request, assert `len(app.state.facets_cache) >= 1`, insert a `cluster_upserted` row via `insert_outbox_event`, wait briefly for LISTEN loop, assert `len(app.state.facets_cache) == 0`.
3. `test_news_filter_options_outlets_and_upazilas`:
   - `GET /api/v1/news/filter-options` returns active outlets sorted `international` → `national` → `local` and `upazilas == []` by default.
   - `GET /api/v1/news/filter-options?district_id=BD3093` returns Tangail's upazilas (including `BD30930047` Kalihati) and `ETag` / `304` support.
   - Unknown `district_id` returns `400 INVALID_PARAMETER`.
4. `test_app_main_remains_zero_ml_after_filter_routes`:
   - Verify none of `torch`, `transformers`, `sentence_transformers`, `gliner` are imported in a clean Python subprocess importing `app.main`.

- [ ] **Step 2: Run new tests to verify they fail**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_advanced_feed_filters_api.py -k "facets or filter_options or zero_ml" -v`
Expected: FAIL (`404` on `/api/v1/news/facets` and `/api/v1/news/filter-options`).

- [ ] **Step 3: Implement `News/backend/app/api/filters_meta.py`**

Key implementation details:
- Router prefix `/api/v1/news`, tag `"filters"`.
- In `get_news_facets`:
  - Parse via `parse_cluster_filters(...)` and `resolve_date_bounds(...)`.
  - Check `app.state.facets_cache` keyed on all normalized filter fields (plus `today.isoformat()`).
  - If `parsed.q` is set, compute `rrf_ids = list((await compute_rrf_scores(...)).keys())` (for the base query without facet skip — when `q` is set, facet buckets count over `NewsCluster.id.in_(rrf_ids)` plus remaining conditions; if `rrf_ids` is empty return zeroed `NewsFacetsResponse`).
  - Run 6 compact SQL aggregation queries (joining `District` where needed) using `build_sqlalchemy_conditions(..., skip_dimension=dim)` for `categories` (`GROUP BY category`), `divisions` (`GROUP BY districts.division_id` where non-null), `precisions` (`GROUP BY location_precision`), `content_types` (`GROUP BY content_type`), `languages` (single conditional `SUM` query for `bn`, `en`, and `bilingual` where `cluster_languages @> ARRAY['bn','en']`), and `coverage_scopes` (single conditional `SUM` query for `international`, `national`, `local`, `local_only`), plus exact `total_count` using `skip_dimension=None`.
  - Cache `(body_bytes, etag)` in `app.state.facets_cache` and return `etag_response_from_bytes(..., extra_headers={"Cache-Control": "public, max-age=30"})`.
- In `get_news_filter_options`:
  - Params: `district_id: str | None = None`, `include_outlets: bool = True`, `include_upazilas: bool = False`.
  - If `district_id` is provided, verify it exists in `districts` (else `400 INVALID_PARAMETER`) and implicitly load upazilas for that district ordered by `name_en`.
  - Load active outlets ordered by `CASE scope WHEN 'international' THEN 1 WHEN 'national' THEN 2 ELSE 3 END, name_en ASC`.
  - Return `NewsFilterOptionsResponse` via `build_etag_json_response` with `Cache-Control: public, max-age=300`.

- [ ] **Step 4: Register router and `facets_cache` in `News/backend/app/main.py`**

- Import `router as filters_meta_router` from `app.api.filters_meta`.
- Initialize `app.state.facets_cache = TTLCache(maxsize=256, ttl=30)` in `lifespan()`.
- Clear `facets_cache` alongside `search_cache` inside `_outbox_listener_loop()` for non-alert, non-event cluster outbox events.
- Call `app.include_router(filters_meta_router)`.

- [ ] **Step 5: Run tests and Ruff**

Run:
```bash
cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_advanced_feed_filters_api.py -v && uv run ruff check app/api/filters_meta.py app/main.py tests/test_advanced_feed_filters_api.py
```
Expected: All tests PASS, Ruff passes with 0 errors.

- [ ] **Step 6: Commit**

```bash
cd /home/bad/Documents/Labs/Hackathon/News && git add backend/app/api/filters_meta.py backend/app/main.py backend/tests/test_advanced_feed_filters_api.py && git commit -m "feat(news-api): add cached facets and filter-options endpoints"
```

---

### Task 4: Portal Filter Types, Pure URL State Codec, API Helpers & Bilingual Dictionary

**Files:**
- Modify: `News/portal/src/types/trace.ts:90-106`
- Create: `News/portal/src/lib/filterUrl.ts`
- Modify: `News/portal/src/lib/api.ts:1-115`
- Modify: `News/portal/src/lib/i18n.ts`
- Test: `News/portal/tests/filterUrl.test.mjs`

**Interfaces:**
- Produces (in `src/types/trace.ts`):
  - `FilterLanguage = "bn" | "en" | "bilingual"`
  - `CoverageScopeFilter = "international" | "national" | "local" | "local_only"`
  - `ClusterSortMode = "newest" | "oldest" | "corroboration" | "sources" | "relevance"`
  - `DatePreset = "all" | "today" | "24h" | "7d" | "30d" | "custom"`
  - `FacetBucket`, `NewsFacetsResponse`, `FilterOptionOutlet`, `FilterOptionUpazila`, `NewsFilterOptionsResponse`
  - Expanded `ClusterSearchFilters`: adds `precisions?: LocationPrecision[]`, `categories?: NewsCategory[]`, `content_types?: ContentType[]`, `from?: string`, `to?: string`, `all_dates?: boolean`, `include_mentioned_districts?: boolean`, `exclude_national?: boolean`, `min_sources?: number`, `coverage_scope?: CoverageScopeFilter`, `developing_only?: boolean`, `language?: FilterLanguage`, `outlet_ids?: string[]`, `sort?: ClusterSortMode` (keeping legacy single fields optional for smooth migration).
- Produces (in `src/lib/filterUrl.ts`):
  - `ParsedFeedUrlState` (normalized canonical filter state + `activeView?: "blindspot" | "local"` + `cursor?: string`)
  - `ActiveFilterChip`: `{ id: string; label: string; tone: "default" | "geo" | "hazard" | "intl" | "national" | "local"; removeHref: string }`
  - `FeedFilterPreset`: `{ id: string; labelKey: keyof Dictionary; state: Partial<ParsedFeedUrlState> }`
  - `parseFeedFilterParams(raw: Record<string, string | string[] | undefined>): ParsedFeedUrlState`
  - `serializeFeedFilterParams(state: ParsedFeedUrlState, opts?: { includeCursor?: boolean }): URLSearchParams`
  - `buildFeedHref(locale: LanguageCode, state: ParsedFeedUrlState, opts?: { includeCursor?: boolean }): string`
  - `hasAnyActiveFilter(state: ParsedFeedUrlState): boolean`
  - `countAdvancedFilters(state: ParsedFeedUrlState): number`
  - `detectDatePreset(state: ParsedFeedUrlState, todayBst: string): DatePreset`
  - `resolveDatePresetBounds(preset: Exclude<DatePreset, "custom">, todayBst: string): Pick<ParsedFeedUrlState, "date" | "from" | "to" | "all_dates">`
  - `hasNationalGeoConflict(state: ParsedFeedUrlState): boolean`
  - `buildActiveFilterChips(locale: LanguageCode, state: ParsedFeedUrlState, lookups?: { outletsById?: ReadonlyMap<string, FilterOptionOutlet>; upazilasById?: ReadonlyMap<string, FilterOptionUpazila> }): ActiveFilterChip[]`
  - `toClusterApiFilters(state: ParsedFeedUrlState, opts?: { limit?: number }): ClusterSearchFilters`
  - `FEED_FILTER_PRESETS: readonly FeedFilterPreset[]`
- Produces (in `src/lib/api.ts`):
  - Updated `buildClustersQueryString(filters)`
  - `fetchNewsFacets(filters?: ClusterSearchFilters): Promise<ApiResult<NewsFacetsResponse>>`
  - `fetchFilterOptions(opts?: { districtId?: string; includeOutlets?: boolean; includeUpazilas?: boolean }): Promise<ApiResult<NewsFilterOptionsResponse>>`

- [ ] **Step 1: Write failing unit tests in `News/portal/tests/filterUrl.test.mjs`**

```javascript
import assert from "node:assert/strict";
import test from "node:test";
import {
  buildActiveFilterChips,
  buildFeedHref,
  countAdvancedFilters,
  detectDatePreset,
  hasAnyActiveFilter,
  hasNationalGeoConflict,
  parseFeedFilterParams,
  resolveDatePresetBounds,
  toClusterApiFilters,
} from "../src/lib/filterUrl.ts";

test("parseFeedFilterParams parses CSV lists, deduplicates, and ignores invalid enums", () => {
  const state = parseFeedFilterParams({
    category: "transport,crime,transport,invalid",
    precision: "Exact,Upazila",
    content_type: "news,analysis",
    outlet_id: "prothom-alo,daily-star",
    from: "2026-12-06",
    to: "2026-12-13",
    include_mentioned_districts: "true",
    min_corroboration: "70",
    min_sources: "3",
    language: "bilingual",
    coverage_scope: "international",
    developing_only: "true",
    sort: "corroboration",
  });
  assert.deepEqual(state.categories, ["transport", "crime"]);
  assert.deepEqual(state.precisions, ["Exact", "Upazila"]);
  assert.deepEqual(state.content_types, ["news", "analysis"]);
  assert.deepEqual(state.outlet_ids, ["prothom-alo", "daily-star"]);
  assert.equal(state.min_corroboration, 70);
  assert.equal(state.min_sources, 3);
  assert.equal(state.language, "bilingual");
  assert.equal(state.coverage_scope, "international");
  assert.equal(state.developing_only, true);
  assert.equal(state.sort, "corroboration");
  assert.equal(countAdvancedFilters(state), 7);
});

test("hasNationalGeoConflict detects strictly National + geo and clears cleanly", () => {
  const conflict = parseFeedFilterParams({
    precision: "National",
    district_id: "BD3026",
  });
  assert.equal(hasNationalGeoConflict(conflict), true);

  const mixed = parseFeedFilterParams({
    precision: "National,Exact",
    district_id: "BD3026",
  });
  assert.equal(hasNationalGeoConflict(mixed), false);
});

test("resolveDatePresetBounds computes BST inclusive date ranges and detectDatePreset round-trips", () => {
  const week = resolveDatePresetBounds("7d", "2026-12-13");
  assert.deepEqual(week, { from: "2026-12-07", to: "2026-12-13", all_dates: undefined, date: undefined });
  assert.equal(detectDatePreset({ ...parseFeedFilterParams({}), ...week }, "2026-12-13"), "7d");

  const today = resolveDatePresetBounds("today", "2026-12-13");
  assert.deepEqual(today, { from: "2026-12-13", to: "2026-12-13", all_dates: undefined, date: undefined });
});

test("buildActiveFilterChips produces removable chips for every active filter and cascades division removal", () => {
  const state = parseFeedFilterParams({
    division_id: "BD30",
    district_id: "BD3093",
    upazila_id: "BD30930047",
    precision: "Exact",
    category: "transport",
    content_type: "analysis",
    min_corroboration: "70",
    min_sources: "2",
    from: "2026-12-07",
    to: "2026-12-13",
    travel_alerts_only: "true",
    developing_only: "true",
    language: "bilingual",
    coverage_scope: "local_only",
    outlet_id: "prothom-alo",
    q: "jamuna",
  });
  const chips = buildActiveFilterChips("en", state);
  const ids = new Set(chips.map((c) => c.id));
  for (const required of [
    "division",
    "district",
    "upazila",
    "precision:Exact",
    "category:transport",
    "content_type:analysis",
    "min_corroboration",
    "min_sources",
    "date_range",
    "travel_alerts_only",
    "developing_only",
    "language",
    "coverage_scope",
    "outlet:prothom-alo",
    "q",
  ]) {
    assert.ok(ids.has(required), `Missing chip ${required}`);
  }
  const divChip = chips.find((c) => c.id === "division");
  assert.ok(divChip);
  assert.equal(divChip.removeHref.includes("district_id="), false);
  assert.equal(divChip.removeHref.includes("upazila_id="), false);
  assert.equal(divChip.removeHref.includes("content_type=analysis"), true);
});

test("view=local maps to exclude_national=true in API filters and buildFeedHref drops cursor", () => {
  const state = parseFeedFilterParams({ view: "local", cursor: "abc" });
  assert.equal(hasAnyActiveFilter(state), true);
  assert.equal(toClusterApiFilters(state).exclude_national, true);
  assert.equal(buildFeedHref("en", state), "/en?view=local");
});
```

- [ ] **Step 2: Run Node test to verify it fails**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/portal && node --test tests/filterUrl.test.mjs`
Expected: FAIL (`Cannot find module '../src/lib/filterUrl.ts'`).

- [ ] **Step 3: Implement types (`src/types/trace.ts`), bilingual strings (`src/lib/i18n.ts`), URL codec (`src/lib/filterUrl.ts`), and API helpers (`src/lib/api.ts`)**

- Keep `filterUrl.ts` import-clean for Node's native TypeScript execution (use relative imports or pure TS without Next.js runtime globals, mirroring `src/lib/mapLink.ts`).
- Define `FEED_FILTER_PRESETS`:
  1. `verified_today`: `min_corroboration: 70`, `min_sources: 2`, preset `"today"`
  2. `district_blindspots`: `coverage_scope: "local_only"`, `sort: "corroboration"`
  3. `intl_coverage`: `coverage_scope: "international"`, `sort: "newest"`
  4. `bilingual_corroborated`: `language: "bilingual"`, `min_corroboration: 70`
- In `src/lib/api.ts`:
  - `buildClustersQueryString` serializes CSV arrays (`category`, `precision`, `content_type`, `outlet_id`), `from`, `to`, `all_dates`, `include_mentioned_districts`, `exclude_national`, `min_sources`, `coverage_scope`, `developing_only`, `language`, and `sort`.
  - Add `fetchNewsFacets` (`GET /api/v1/news/facets`) and `fetchFilterOptions` (`GET /api/v1/news/filter-options`).

- [ ] **Step 4: Run portal unit tests and TypeScript typecheck**

Run:
```bash
cd /home/bad/Documents/Labs/Hackathon/News/portal && node --test tests/filterUrl.test.mjs tests/mapLink.test.mjs && pnpm run lint
```
Expected: All Node tests PASS and `tsc --noEmit` exits 0.

- [ ] **Step 5: Commit**

```bash
cd /home/bad/Documents/Labs/Hackathon/News && git add portal/src/types/trace.ts portal/src/lib/filterUrl.ts portal/src/lib/api.ts portal/src/lib/i18n.ts portal/tests/filterUrl.test.mjs && git commit -m "feat(news-portal): add filter URL codec, presets, API helpers, and i18n labels"
```

---

### Task 5: Broadsheet Filter Controls (`SearchableCombobox`, `ActiveFilterChips`, and Two-Tier `FeedFilterBar`)

**Files:**
- Create: `News/portal/src/components/filters/SearchableCombobox.tsx`
- Create: `News/portal/src/components/filters/ActiveFilterChips.tsx`
- Modify: `News/portal/src/components/FeedFilterBar.tsx`

**Interfaces:**
- Consumes: `ParsedFeedUrlState`, `ActiveFilterChip`, `buildFeedHref`, `buildActiveFilterChips`, `countAdvancedFilters`, `detectDatePreset`, `resolveDatePresetBounds`, `hasAnyActiveFilter`, `hasNationalGeoConflict`, `FEED_FILTER_PRESETS` from `@/lib/filterUrl`; `fetchFilterOptions` from `@/lib/api`; `DIVISIONS`, `DISTRICTS`, `getDistrictsByDivision` from `@/lib/geo`.
- Produces:
  - `SearchableCombobox`: props `{ id: string; label: string; placeholder: string; options: ComboboxOption[]; selectedIds: string[]; multi?: boolean; grouped?: boolean; disabled?: boolean; loading?: boolean; emptyText: string; onChange: (nextIds: string[]) => void }` where `ComboboxOption = { id: string; label: string; searchText: string; group?: string; count?: number }`.
  - `ActiveFilterChips`: props `{ locale: LanguageCode; state: ParsedFeedUrlState; totalCount: number; shownCount: number; outletsById?: ReadonlyMap<string, FilterOptionOutlet>; upazilasById?: ReadonlyMap<string, FilterOptionUpazila>; onClearConflict?: () => void }`.
  - `FeedFilterBar`: props `{ locale: LanguageCode; initialState: ParsedFeedUrlState; todayBst: string; facets?: NewsFacetsResponse | null; initialOutlets?: FilterOptionOutlet[]; initialUpazilas?: FilterOptionUpazila[]; compact?: boolean }`.

- [ ] **Step 1: Create `News/portal/src/components/filters/SearchableCombobox.tsx`**

Build a crisp, zero-dependency accessible combobox matching `DESIGN.md` (`bg-[var(--bg-canvas)]`, `border-[var(--border-rule)]`, `rounded-[var(--radius-sm)]`, no box-shadows — `border-[var(--brand-forest)]` focus ring):
- Supports keyboard navigation (`ArrowDown`, `ArrowUp`, `Enter` to select/toggle, `Escape` to close) and click-outside dismissal.
- Matches queries case-insensitively against `option.searchText` (combining both English and Bangla names so typing `"Sylhet"` or `"সিলেট"` works in either locale).
- Displays right-aligned `font-mono tabular-nums` facet `count` when provided (dims zero-count options without blocking selection).
- Supports optional group headings (`International`, `National`, `Local` for outlets; Divisions for districts).

- [ ] **Step 2: Create `News/portal/src/components/filters/ActiveFilterChips.tsx`**

- Renders `"Clusters matched: X / Y"` (`font-mono tabular-nums`).
- Renders every chip returned by `buildActiveFilterChips(locale, state, { outletsById, upazilasById })` as a clickable `<Link href={chip.removeHref}>` with `X` icon and semantic tone (`geo`, `hazard`, `intl`, `national`, `local`, `default`).
- When `hasNationalGeoConflict(state)` is true, renders a crisp hairline amber/ochre notice explaining that `National` stories have no district/upazila, with two one-click links: `"Include Localized"` (removes `precision=National`) and `"Clear Location"` (removes `division_id`/`district_id`/`upazila_id`).
- Renders `"Reset all"` `<Link href={`/${locale}`}>` whenever `hasAnyActiveFilter(state)` is true.

- [ ] **Step 3: Upgrade `News/portal/src/components/FeedFilterBar.tsx` to Two-Tier Progressive Disclosure**

Key requirements:
1. **Strict URL sync**: Derive a stable key `serializedKey = serializeFeedFilterParams(initialState).toString()` and sync local `state` + `qInput` via `useEffect` whenever `serializedKey` changes so external navigation (sidebar, chip removal, locale switch) never leaves stale controls.
2. **Non-blocking navigation**: Wrap `router.push(buildFeedHref(locale, nextState))` in `useTransition` (`isPending` adds subtle opacity/spinner indicator on the Search button).
3. **Tier 1 (Always visible)**:
   - Row 1: Hybrid Search input (`q`) with inline clear button + Submit button (`brand-forest`) + Quick Lens toggles: `Travel Alerts` (vermilion `#b93224` when active), `Local Blindspot` (`coverage_scope === "local_only"`, ochre `#9a6523` active), and `Developing` (`developing_only`, forest-ink active).
   - Row 2:
     - **Time Window**: Segmented pills (`All`, `Today`, `7d`, `30d`, `Custom`) + inline `from` / `to` BST date inputs when `Custom` is selected (or when custom bounds are active).
     - **Location**: Division select (8 + counts from `facets.divisions`) + searchable District `SearchableCombobox` (64 filtered by division) + conditional searchable Upazila `SearchableCombobox` (lazy-fetched via `fetchFilterOptions({ districtId, includeOutlets: false })` whenever a district is selected, cached in component ref by `districtId`) + compact checkbox `"Include mentioned districts"` (enabled when division or district is active).
     - **Category**: Multi-select `SearchableCombobox` (9 categories with live `facets.categories` counts).
     - **Sort**: Native select (`Relevance` shown when `q` is non-empty, `Latest`, `Oldest`, `Highest Corroboration`, `Most Sources`).
     - **`More Filters (N)` toggle button** with `SlidersHorizontal` icon and `countAdvancedFilters(state)` badge; auto-opens on initial mount if any Tier-2 filter is active!
   - Quick Editorial Presets strip (subtle hairline sub-row when no query is active or on compact homepage toggle): 4 one-click `<Link>` pills from `FEED_FILTER_PRESETS`.
4. **Tier 2 (Collapsible Intelligence & Verification Drawer)**:
   - **Content Type** multi-select toggle pills (`News`, `Analysis`, `Editorial`, `Opinion`, `Feature`) with `facets.content_types` counts.
   - **Language** segmented pills (`All`, `বাংলা`, `EN`, `Bilingual BN+EN`) with `facets.languages` counts.
   - **Corroboration Index** segmented pills (`Any`, `50+`, `70+`, `85+`).
   - **Min Original Sources** segmented pills (`Any`, `2+`, `3+`, `5+`).
   - **Coverage Scope** pills (`All`, `International`, `National`, `Local`, `Local-Only`) with `facets.coverage_scopes` counts and `DESIGN.md` scope tints.
   - **Location Precision** multi-select pills (`Exact`, `Upazila`, `District-wide`, `National`) with `facets.precisions` counts; visually flags conflict if strictly `National` is combined with geo.
   - **Outlets** searchable multi-select `SearchableCombobox` grouped by `International / National / Local`; lazy-loaded once via `fetchFilterOptions({ includeUpazilas: false })` when the drawer opens (or pre-populated from `initialOutlets` when `outlet_ids` is in URL).
5. **Independent compilation check**: Keep temporary optional `initialFilters?: ClusterSearchFilters` fallback on `FeedFilterBar` props (converted via adapter if `initialState` is omitted) so `pnpm run lint` passes at the end of Task 5 before Task 6 updates all call sites and removes the shim.

- [ ] **Step 4: Typecheck portal**

Run:
```bash
cd /home/bad/Documents/Labs/Hackathon/News/portal && pnpm run lint
```
Expected: `tsc --noEmit` passes with 0 errors.

- [ ] **Step 5: Commit**

```bash
cd /home/bad/Documents/Labs/Hackathon/News && git add portal/src/components/filters/SearchableCombobox.tsx portal/src/components/filters/ActiveFilterChips.tsx portal/src/components/FeedFilterBar.tsx && git commit -m "feat(news-portal): build two-tier FeedFilterBar, searchable combobox, and active chips"
```

---

### Task 6: Filtered Feed Integration, Homepage Filter Entry Point, Sidebar Update & Full Verification

**Files:**
- Modify: `News/portal/src/app/[locale]/page.tsx:262-650,1104-1115`
- Modify: `News/portal/src/components/HomepageFilterToggle.tsx`
- Modify: `News/portal/src/components/LeftSidebar.tsx:75-120,223-259`
- Modify: `News/portal/src/components/FeedFilterBar.tsx` (remove temporary `initialFilters` shim)

**Interfaces:**
- Consumes: `parseFeedFilterParams`, `hasAnyActiveFilter`, `toClusterApiFilters`, `buildFeedHref`, `FEED_FILTER_PRESETS` from `@/lib/filterUrl`; `fetchClusters`, `fetchNewsFacets`, `fetchFilterOptions` from `@/lib/api`; `FeedFilterBar`, `ActiveFilterChips`, `HomepageFilterToggle`.

- [ ] **Step 1: Update `News/portal/src/app/[locale]/page.tsx`**

1. Replace manual `searchParams` parsing (lines 274–328) with `const filterState = parseFeedFilterParams(rawQuery);` and `const isDefaultBriefing = !hasAnyActiveFilter(filterState) && !filterState.cursor;`.
2. Compute `todayBst` using `Asia/Dhaka` formatting (`en-CA` → `YYYY-MM-DD`).
3. On filtered views (`!isDefaultBriefing`):
   - Call `toClusterApiFilters(filterState, { limit: 30 })` so `view=local` sends `exclude_national=true` server-side (removing the broken client-side `.filter((item) => item.location_precision !== "National")` in lines 477–484).
   - Fetch in parallel: `fetchClusters(apiFilters)`, `fetchNewsFacets(apiFilters)`, and conditionally `fetchFilterOptions({ includeUpazilas: false })` only when `filterState.outlet_ids.length > 0` + `fetchFilterOptions({ districtId: filterState.district_id, includeOutlets: false })` only when `filterState.upazila_id` is set (so SSR renders proper outlet/upazila chip names on first paint).
   - Render `<FeedFilterBar locale={locale} initialState={filterState} todayBst={todayBst} facets={facetsResult?.ok ? facetsResult.data : null} initialOutlets={...} initialUpazilas={...} />` in normal, empty, and offline states.
   - Replace the incomplete manual active-chip block (lines 524–607) with `<ActiveFilterChips locale={locale} state={filterState} totalCount={result.data.total_count} shownCount={displayItems.length} outletsById={outletsById} upazilasById={upazilasById} />`.
   - Update `buildNextCursorHref` to use `buildFeedHref(locale, { ...filterState, cursor: nextCursor }, { includeCursor: true })`.
4. On the default homepage (`isDefaultBriefing`), render `<HomepageFilterToggle locale={locale} todayBst={todayBst} />` cleanly above `<HomepageFeedStream />` (section 4, line 1106) so users can open the full two-tier filter bar or click an editorial preset directly from the briefing page without adding visual noise above the fold.

- [ ] **Step 2: Update `News/portal/src/components/HomepageFilterToggle.tsx` and `News/portal/src/components/LeftSidebar.tsx`**

- `HomepageFilterToggle`: accept `{ locale: LanguageCode; todayBst: string; children?: ReactNode }`; render editorial preset quick-links (`FEED_FILTER_PRESETS`) beside the `"Advanced Filters"` toggle button, opening `<FeedFilterBar locale={locale} initialState={parseFeedFilterParams({})} todayBst={todayBst} compact />`.
- `LeftSidebar`:
  - Update the `National` nav link from `/${locale}?precision=National` to `/${locale}?precision=National&all_dates=true` so clicking National browses National stories across dates instead of silently defaulting to today only.
  - Update `isBriefingActive` / `isNationalActive` / `isCategoryActive` to use `parseFeedFilterParams` (or check CSV membership in `category`/`precision` and new params like `from`, `to`, `outlet_id`, `language`, `coverage_scope`, `developing_only`, `content_type`) so sidebar highlighting stays accurate under multi-facet URLs.
- Remove the temporary `initialFilters` compatibility shim from `FeedFilterBar.tsx`.

- [ ] **Step 3: Run full verification suite (Backend + Portal)**

Run:
```bash
cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_advanced_feed_filters_api.py tests/test_search_api.py tests/test_contract_parity.py tests/test_citations_and_trace.py -v && uv run ruff check app tests
```
and:
```bash
cd /home/bad/Documents/Labs/Hackathon/News/portal && node --test tests/filterUrl.test.mjs tests/mapLink.test.mjs && pnpm run lint && pnpm run build
```
Expected:
- Backend pytest: 100% PASS; Ruff: 0 errors.
- Portal Node tests: 100% PASS; `tsc --noEmit`: 0 errors; `next build`: succeeds cleanly with 0 errors.

- [ ] **Step 4: Commit**

```bash
cd /home/bad/Documents/Labs/Hackathon/News && git add portal/src/app/[locale]/page.tsx portal/src/components/HomepageFilterToggle.tsx portal/src/components/LeftSidebar.tsx portal/src/components/FeedFilterBar.tsx && git commit -m "feat(news-portal): integrate advanced filter system, facets, and homepage entry point"
```
