# Multi-Day Developing Events Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement first-class multi-day high-profile & sensitive Developing Events across `master_plan` (Contract v2.5 + mocks + standalone Map Developer Handoff Guide) and `News` (PostgreSQL/Alembic schema, worker grouping/scoring/synthesis, event-scoped `news-incident-alerts` continuity, public + admin REST/SSE APIs, and Portal Option A broadsheet dossier UI).

**Architecture:** Add a `developing_events` table and `news_clusters.developing_event_id` + `event_membership_locked` columns in `News/backend`; run a per-tick `sync_developing_events()` pass after cluster consolidation and coalesced summaries to attach clusters via `parent_cluster_id` lineage or event-centroid/entity-anchor matching, promote under the Hybrid Two-Tier (`crisis` / `trending`) gate, compute sticky `developing` → `monitoring` → `archived` `spotlight_score`, synthesize bilingual *"Situation So Far"* with deterministic extractive fallback, and upsert event-scoped `event:<uuid>` alerts in `news_extractor.py`; publish Contract v2.5 (`/api/v1/news/events`, `/api/v1/news/events/{id}`, `events:developing` SSE, `/api/v1/admin/news/events`) plus a standalone Map handoff guide in `master_plan/contracts/news_map/`; and build Portal Option A (`DevelopingEventSpotlightBand`, `/[locale]/events`, `/[locale]/events/[id]`, and cluster back-link banner) in `News/portal`.

**Tech Stack:** Python 3.12, FastAPI, SQLAlchemy 2 Async, Alembic, PostgreSQL 17 / ParadeDB / PostGIS / pgvector, Pydantic v2, LiteLLM / Instructor, pytest + pytest-asyncio, Ruff; Next.js 16 (App Router), React 19, TypeScript 5, Tailwind CSS 4.

**Spec:** `docs/superpowers/specs/2026-12-13-developing-events-design.md`

---

## Global Constraints

- **Zero edits in `aparajeyo-bangla`:** Do NOT modify any files in `/home/bad/Documents/Labs/Hackathon/aparajeyo-bangla`. All Map integration requirements go into `master_plan/contracts/news_map/DEVELOPING_EVENTS_MAP_HANDOFF.md` + Contract v2.5 types/mocks.
- **Zero-ML isolation in API/DB:** `app.main`, `app/api/*`, `app/schemas/*`, and `app/db/*` MUST stay strictly free of `torch`, `transformers`, `sentence_transformers`, and `gliner` imports (`test_app_main_has_zero_ml_imports` must pass).
- **Route namespace isolation:** Public Developing Event endpoints MUST live under `/api/v1/news/events` (never `/api/v1/events/{id}`, avoiding collision with `GET /api/v1/events/stream`); operator overrides MUST live under `/api/v1/admin/news/events`.
- **Backward compatibility:** Preserve all Contract v2.4 endpoints, schemas, `Asia/Dhaka` (`+06:00` BST) formatting, and `HDX COD-AB` v03 P-codes (`ADM1`/`ADM2`/`ADM3`).
- **`News/DESIGN.md` compliance:** Portal components MUST follow Heading-First (zero eyebrow kickers above titles), flat archival broadsheet (`#fcfbf8` on `#f5f2eb`, `#d6cfc0` hairline rules, zero box-shadows), sharp `0px` radius on `border-t-2` plates (`#b93224` crisis / `#165b9e` trending), `max-w-[68ch]` prose with `1.75` line-height, clickable `[Outlet]` citations, bilingual `bn`/`en` parity, and zero fake photos.
- **Repo hygiene:** Never edit or commit `.env`, `.env.railway`, `.superpowers/`, or `outlets_csv/`.

## Review Focus

1. **Zero-ML isolation in FastAPI API process:** Importing `app.main` (including `events_router` and `admin_events_router`) must not import `torch`, `transformers`, `sentence_transformers`, or `gliner`. *(Pinned in Task 5)*
2. **Route isolation & fail-closed admin auth:** `/api/v1/events/stream` remains reachable alongside `/api/v1/news/events/{id}`, non-UUID `{id}` returns `400 INVALID_ID`, unknown UUID returns `404 EVENT_NOT_FOUND`, and blank `ADMIN_API_KEY` returns `503 ADMIN_DISABLED` (never accepting an empty Bearer header). *(Pinned in Task 5)*
3. **Deterministic `expires_at` & zero duplicate incident alerts:** Re-running `extract_news_incident_alerts()` on unchanged event clusters yields `changed_alerts == 0` (no sliding-`now_utc` SSE churn), expires superseded `cluster:<id>` rows when promoted to `event:<id>`, and excludes `weather_disaster` from `news-incident-alerts`. *(Pinned in Task 4)*
4. **Operator locks & merge resilience across worker ticks:** `sync_developing_events()` must never overwrite `is_manual_title`/`is_manual_summary`, reopen `is_force_retired=True` events, or re-attach `event_membership_locked=True` clusters; `consolidate_recent_clusters()` must preserve `developing_event_id` when merging clusters. *(Pinned in Tasks 3 & 4)*
5. **Graceful empty/offline Portal degradation & `DESIGN.md` compliance:** When `GET /api/v1/news/events` returns `spotlight_event: null` or is offline, `/[locale]` renders normally without crashing, `/[locale]/events/[id]` renders clean 404/offline plates, and `DevelopingEventSpotlightBand` renders `<h2>` first with zero eyebrow kickers or box-shadows. *(Pinned in Task 7)*

---

## File Structure Map

### `master_plan/contracts/news_map/`
- Modify: `news_map_integration_contract.md` — Contract v2.5 additive changelog, §2.8 Developing Events endpoints/SSE, §3 `/?overlay=news&event=<uuid>` deep link
- Modify: `types.ts` — Zero-dependency TS interfaces for `DevelopingEvent*` & `ClusterTraceResponse.developing_event`
- Create: `mocks/developing_events_list.json` — Valid Contract v2.5 fixture (spotlight + 1 secondary active event using verified `BD2003` Bandarban & `BD2084` Rangamati P-codes)
- Create: `mocks/developing_event_detail.json` — Valid 3-day CHT KNF–BGB–Army `DevelopingEventDetail` fixture (Day 1 Ruma `BD20030091`, Day 2 Bandarban `BD2003`, Day 3 Dhaka ISPR `National`)
- Create: `DEVELOPING_EVENTS_MAP_HANDOFF.md` — Self-contained Map developer handoff doc covering endpoints, types/mocks, `useDevelopingEventsSync` (`channels=events:developing`), `DevelopingEventBanner` (`map`+`news` lenses) & `CriticalAlertBanner` dedup rule, Event Story Mode MapLibre layer/trajectory/district highlight, `DevelopingEventStepper`, inline-inspection `DevelopingEventDrawer`, `useMapStore` & `mapUrlState.ts` (`?event=<uuid>&eday=YYYY-MM-DD` & legacy `/?overlay=news&event=<uuid>`), exit rules, and pre-merge checklist

### `News/backend/`
- Modify: `app/config.py`, `../.env.example`, `../.env.railway.example` — `ADMIN_API_KEY`, `EVENT_MONITORING_AFTER_HOURS`, `EVENT_ARCHIVE_AFTER_DAYS`
- Modify: `app/db/models.py` — `DevelopingEvent` ORM model + `NewsCluster.developing_event_id`, `NewsCluster.event_membership_locked`
- Create: `alembic/versions/0010_developing_events.py` — Schema migration + CheckConstraints + indexes
- Modify: `app/db/repositories.py` — `DevelopingEvent` read/write/aggregate helper queries (zero-ML)
- Modify: `app/schemas/map_contract.py` & `app/schemas/portal_api.py` — 1:1 Pydantic v2 Contract v2.5 models
- Create: `app/pipeline/developing_events.py` — Attachment, Two-Tier promotion, lifecycle & `spotlight_score`, LLM + fallback synthesis
- Modify: `app/pipeline/alerts/news_extractor.py` — Event-scoped `event:<uuid>` alert upsert, deterministic `expires_at`, `cluster:<id>` retirement
- Modify: `app/worker.py` — `sync_developing_events()` tick integration, `consolidate_recent_clusters()` event-ID preservation, `prune_stale_storage()` archived-event vector cleanup
- Create: `app/api/events.py` — Public `GET /api/v1/news/events`, `GET /api/v1/news/events/{event_id}` (ETag/`304`, `Cache-Control: public, max-age=30`)
- Create: `app/api/admin_events.py` — `ADMIN_API_KEY`-protected `POST /api/v1/admin/news/events` & `PATCH /api/v1/admin/news/events/{event_id}`
- Modify: `app/api/clusters.py`, `app/api/stream.py`, `app/main.py` — Trace extension, `events:developing` SSE routing, router mount, cache invalidation
- Create Tests: `tests/test_developing_events_contract.py`, `tests/test_developing_events_db.py`, `tests/test_developing_events_pipeline.py`, `tests/test_developing_events_worker.py`, `tests/test_developing_events_api.py`
- Modify Tests: `tests/test_news_incident_alerts.py`, `tests/test_contract_parity.py`

### `News/portal/`
- Modify: `src/types/contract.ts`, `src/types/trace.ts` — Mirror Contract v2.5 types
- Modify: `src/lib/api.ts`, `src/lib/mapLink.ts`, `src/lib/i18n.ts` — Fetch helpers, `buildEventMapDeepLink`, bilingual dictionary
- Modify: `src/components/LeftSidebar.tsx` — Add Developing Events nav entry (`/${locale}/events`)
- Create: `src/components/DevelopingEventSpotlightBand.tsx`, `src/components/DevelopingEventTimeline.tsx`
- Create: `src/app/events/page.tsx`, `src/app/events/[id]/page.tsx`, `src/app/[locale]/events/page.tsx`, `src/app/[locale]/events/[id]/page.tsx`
- Modify: `src/app/[locale]/page.tsx`, `src/app/[locale]/cluster/[id]/page.tsx` — Homepage top dossier band & cluster parent-event context bar

---

### Task 1: Contract v2.5, Mocks, Map Developer Handoff Guide & Backend Pydantic Schemas

**Files:**
- Modify: `/home/bad/Documents/Labs/Hackathon/master_plan/contracts/news_map/news_map_integration_contract.md`
- Modify: `/home/bad/Documents/Labs/Hackathon/master_plan/contracts/news_map/types.ts`
- Create: `/home/bad/Documents/Labs/Hackathon/master_plan/contracts/news_map/mocks/developing_events_list.json`
- Create: `/home/bad/Documents/Labs/Hackathon/master_plan/contracts/news_map/mocks/developing_event_detail.json`
- Create: `/home/bad/Documents/Labs/Hackathon/master_plan/contracts/news_map/DEVELOPING_EVENTS_MAP_HANDOFF.md`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/app/schemas/map_contract.py`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/app/schemas/portal_api.py`
- Test: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/test_developing_events_contract.py`

**Interfaces:**
- Produces (TS & Pydantic v2 `extra="forbid"`):
  - Literals: `DevelopingEventStatus = "developing" | "monitoring" | "resolved" | "archived"`, `DevelopingEventTier = "crisis" | "trending"`
  - `DevelopingEventStepPreview`, `DevelopingEventSummary`, `DevelopingEventListResponse`
  - `DevelopingEventDevelopmentItem`, `DevelopingEventDetail`
  - `RelatedDevelopingEventSummary`, `DevelopingEventRetiredPayload`
  - Optional `developing_event: RelatedDevelopingEventSummary | null = None` on `ClusterTraceResponse`

- [x] **Step 1: Write the failing contract-parity test `News/backend/tests/test_developing_events_contract.py`**

```python
import json
from datetime import datetime
from pathlib import Path

from app.config import settings
from app.schemas.map_contract import (
    DevelopingEventDetail,
    DevelopingEventListResponse,
)
from app.schemas.portal_api import ClusterTraceResponse, RelatedDevelopingEventSummary


def test_developing_events_mocks_match_contract_and_geo_codes() -> None:
    mocks_dir = settings.CONTRACT_DIR / "mocks"
    geo = json.loads((settings.CONTRACT_DIR / "geo_codes.json").read_text(encoding="utf-8"))
    valid_districts = {d["id"] for d in geo["districts"]}
    valid_upazilas = {u["id"] for u in geo["upazilas"]}

    list_payload = json.loads((mocks_dir / "developing_events_list.json").read_text(encoding="utf-8"))
    detail_payload = json.loads((mocks_dir / "developing_event_detail.json").read_text(encoding="utf-8"))

    parsed_list = DevelopingEventListResponse.model_validate(list_payload)
    parsed_detail = DevelopingEventDetail.model_validate(detail_payload)

    assert parsed_list.spotlight_event is not None
    assert parsed_list.spotlight_event.id == parsed_detail.id
    assert parsed_list.spotlight_event.sensitivity_tier == "crisis"
    assert parsed_detail.started_at_epoch == int(datetime.fromisoformat(parsed_detail.started_at).timestamp())
    assert parsed_detail.last_development_at_epoch == int(
        datetime.fromisoformat(parsed_detail.last_development_at).timestamp()
    )

    for ev in [parsed_list.spotlight_event, *parsed_list.other_active_events, parsed_detail]:
        if ev.primary_district_id is not None:
            assert ev.primary_district_id in valid_districts
        assert set(ev.affected_district_ids).issubset(valid_districts)

    for step in parsed_detail.developments:
        if step.cluster.district_id is not None:
            assert step.cluster.district_id in valid_districts
        if step.cluster.upazila_id is not None:
            assert step.cluster.upazila_id in valid_upazilas

    assert "developing_event" in ClusterTraceResponse.model_fields
    assert RelatedDevelopingEventSummary.model_validate(
        {
            "id": parsed_detail.id,
            "status": parsed_detail.status,
            "sensitivity_tier": parsed_detail.sensitivity_tier,
            "title_en": parsed_detail.title_en,
            "title_bn": parsed_detail.title_bn,
            "cluster_count": parsed_detail.cluster_count,
            "distinct_bst_days": parsed_detail.distinct_bst_days,
        }
    )
```

- [x] **Step 2: Run test to verify it fails**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_developing_events_contract.py -v`
Expected: FAIL with `ImportError` (`DevelopingEventListResponse` not defined).

- [x] **Step 3: Update `master_plan/contracts/news_map/news_map_integration_contract.md` and `types.ts`**
  - Add v2.5 additive changelog, §2.8 (`GET /api/v1/news/events`, `GET /api/v1/news/events/:id`), §2.5 SSE additions (`events:developing` channel + `developing_event_upserted` / `developing_event_retired`), and §3 deep link `{MAP_BASE_URL}/?overlay=news&event={UUID}`.
  - Add exact `snake_case` TypeScript types to `types.ts` matching §5.3 of the design spec.

- [x] **Step 4: Create `mocks/developing_events_list.json` and `mocks/developing_event_detail.json`**
  - Use verified HDX COD-AB v03 codes: `BD2003` (Bandarban), `BD20030091` (Ruma, `[92.448552, 22.007778]`), `BD2084` (Rangamati), `BD3026` (Dhaka) for a 3-day CHT KNF–BGB–Army `crisis` spotlight + 1 secondary `trending` active event (`other_active_events`), plus a `National` Day 3 ISPR briefing step (`coordinates: null`) in `developing_event_detail.json`. Ensure every `+06:00` ISO timestamp matches its `*_epoch` integer exactly.

- [x] **Step 5: Write `master_plan/contracts/news_map/DEVELOPING_EVENTS_MAP_HANDOFF.md`**
  - Follow the format of `contracts/rag_chatbot/FRONTEND_HANDOFF.md`. Document:
    1. Production (`https://news-api-production-217c6d84.up.railway.app`) & local (`http://localhost:8000`) endpoints (`GET /api/v1/news/events`, `GET /api/v1/news/events/:id`, `GET /api/v1/events/stream?channels=news:breaking,events:developing`).
    2. Contract v2.5 types (`types.ts`) and mock fixture paths (`mocks/developing_events_list.json`, `mocks/developing_event_detail.json`) for offline/mock fallback (`src/data/mockData.ts`).
    3. Always-on `useDevelopingEventsSync.ts` hook (active on Map mount, independent of `useNewsPinsSync` which only runs on `lens === 'news'`).
    4. `DevelopingEventBanner.tsx` placement in `MapHudV2.tsx` (visible on `lens === 'map' || lens === 'news'`, hidden on `food` and when `activeDevelopingEventId !== null`), plus the `CriticalAlertBanner.tsx` deduplication rule (`leadAlert.external_id === "event:" + spotlight.id` or `source_url` ends with `/events/${spotlight.id}`; on `food`, clicking `CriticalAlertBanner` calls `enterDevelopingEvent`).
    5. Multi-day **Event Story Mode**: `useMapStore` fields (`developingEvents`, `activeDevelopingEventId`, `activeDevelopingEventDetail`, `selectedEventBstDate`, `selectedEventStepId`), `mapUrlState.ts` (`?lens=news&event=<uuid>&eday=YYYY-MM-DD` and legacy `/?overlay=news&event=<uuid>`), MapLibre layer (`developingEvent.ts`: numbered pins `1..N`, dashed trajectory `LineString` across distinct coordinates, `affected_district_ids` boundary highlight, dimmed non-interactive `news-pins`, `fitBounds` on entry), `DevelopingEventStepper.tsx` (replacing `NewsTimeBar`), and `DevelopingEventDrawer.tsx` (inline step source/claim inspection without opening `NewsPinDrawer`, `National` briefings rendered without fake Dhaka pins, and auto-exit on switching away from `news` or opening a district/place/alert).
    6. Pre-merge verification checklist (`typecheck`, `lint`, `test:unit`, `build`, `test:e2e`).

- [x] **Step 6: Add Contract v2.5 Pydantic v2 models to `News/backend/app/schemas/map_contract.py` and `portal_api.py`**
  - Add `DevelopingEventStatus`, `DevelopingEventTier`, `DevelopingEventStepPreview`, `DevelopingEventSummary`, `DevelopingEventListResponse`, `DevelopingEventDevelopmentItem`, `DevelopingEventDetail`, `DevelopingEventRetiredPayload` in `map_contract.py`.
  - Add `RelatedDevelopingEventSummary` and `developing_event: RelatedDevelopingEventSummary | None = None` on `ClusterTraceResponse` in `portal_api.py`.

- [x] **Step 7: Run contract test and verify it passes**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_developing_events_contract.py -v`
Expected: PASS (1 passed).

- [x] **Step 8: Commit Contract v2.5 + Handoff in `master_plan` and schemas in `News`**

```bash
git -C /home/bad/Documents/Labs/Hackathon/master_plan add contracts/news_map/news_map_integration_contract.md contracts/news_map/types.ts contracts/news_map/mocks/developing_events_list.json contracts/news_map/mocks/developing_event_detail.json contracts/news_map/DEVELOPING_EVENTS_MAP_HANDOFF.md
git -C /home/bad/Documents/Labs/Hackathon/master_plan commit -m "feat(news_map): add Contract v2.5 developing events and map handoff guide"
git -C /home/bad/Documents/Labs/Hackathon/News add backend/app/schemas/map_contract.py backend/app/schemas/portal_api.py backend/tests/test_developing_events_contract.py
git -C /home/bad/Documents/Labs/Hackathon/News commit -m "feat(schemas): add Contract v2.5 developing events Pydantic models"
```

---

### Task 2: Database Model, Alembic Migration `0010`, Config & Repository Helpers

**Files:**
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/app/config.py`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/.env.example`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/.env.railway.example`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/app/db/models.py`
- Create: `/home/bad/Documents/Labs/Hackathon/News/backend/alembic/versions/0010_developing_events.py`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/app/db/repositories.py`
- Test: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/test_developing_events_db.py`

**Interfaces:**
- Produces:
  - `Settings.ADMIN_API_KEY: str = ""`, `Settings.EVENT_MONITORING_AFTER_HOURS: int = 48`, `Settings.EVENT_ARCHIVE_AFTER_DAYS: int = 14`
  - `DevelopingEvent(Base)` ORM model in `app/db/models.py` + `NewsCluster.developing_event_id` (`UUID | None`) & `NewsCluster.event_membership_locked` (`bool`)
  - Repository functions in `app/db/repositories.py`:
    - `list_active_developing_events(session: AsyncSession, *, include_recent: bool = False, limit: int = 20) -> tuple[list[DevelopingEvent], list[DevelopingEvent]]`
    - `get_developing_event_with_clusters(session: AsyncSession, event_id: UUID) -> tuple[DevelopingEvent, list[tuple[NewsCluster, str | None, str | None, str | None, str | None, float | None, float | None]]] | None`

- [x] **Step 1: Write failing DB/schema/config tests in `News/backend/tests/test_developing_events_db.py`**

```python
import uuid
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from sqlalchemy import delete, select
from sqlalchemy.exc import IntegrityError

from app.config import Settings
from app.db.models import DevelopingEvent, NewsCluster
from app.db.session import AsyncSessionLocal


def test_developing_event_settings_defaults() -> None:
    s = Settings(_env_file=None)
    assert s.ADMIN_API_KEY == ""
    assert s.EVENT_MONITORING_AFTER_HOURS == 48
    assert s.EVENT_ARCHIVE_AFTER_DAYS == 14


async def test_developing_event_model_constraints_and_set_null_fk(seeded_db: None) -> None:
    _ = seeded_db
    ev_id = uuid.uuid4()
    cluster_id = uuid.uuid4()
    now = datetime.now(UTC)

    async with AsyncSessionLocal() as session:
        async with session.begin():
            ev = DevelopingEvent(
                id=ev_id,
                status="developing",
                sensitivity_tier="crisis",
                primary_category="crime",
                alert_category="law_enforcement",
                title_en="Test Event",
                title_bn="পরীক্ষা ঘটনা",
                situation_summary_en="Summary",
                situation_summary_bn="সারাংশ",
                fact_attributions=[],
                primary_district_id=None,
                affected_district_ids=[],
                cluster_count=1,
                distinct_bst_days=1,
                unique_original_sources_count=4,
                source_tier_breakdown={"tier1_count": 1, "tier2_count": 2, "tier3_count": 1, "unique_original_count": 4, "syndicated_duplicate_count": 0},
                max_trust_score=Decimal("82.50"),
                spotlight_score=Decimal("1050.00"),
                started_at=now,
                last_development_at=now,
                entity_anchors=["knf", "bgb"],
            )
            session.add(ev)
            await session.flush()
            session.add(
                NewsCluster(
                    id=cluster_id,
                    developing_event_id=ev_id,
                    event_membership_locked=True,
                    location_precision="National",
                    category="crime",
                    content_type="news",
                    is_travel_alert=False,
                    event_time=now,
                    event_time_confidence="high",
                    published_time=now,
                    headline_en="Test cluster",
                    headline_bn="পরীক্ষা",
                    summary_en="Summary",
                    summary_bn="সারাংশ",
                    trust_score=Decimal("82.50"),
                    source_tier_breakdown={"tier1_count": 1, "tier2_count": 0, "tier3_count": 0, "unique_original_count": 1, "syndicated_duplicate_count": 0},
                    fact_attributions=[],
                )
            )

        # Deleting event sets cluster.developing_event_id to NULL via ON DELETE SET NULL
        async with session.begin():
            await session.execute(delete(DevelopingEvent).where(DevelopingEvent.id == ev_id))
        async with session.begin():
            c = (await session.execute(select(NewsCluster).where(NewsCluster.id == cluster_id))).scalar_one()
            assert c.developing_event_id is None
            assert c.event_membership_locked is True
            await session.execute(delete(NewsCluster).where(NewsCluster.id == cluster_id))
```

- [x] **Step 2: Run test to verify it fails**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_developing_events_db.py -v`
Expected: FAIL (`ImportError: cannot import name 'DevelopingEvent'`).

- [x] **Step 3: Add settings to `app/config.py` and document in `.env.example` / `.env.railway.example`**
  - Add `ADMIN_API_KEY: str = ""`, `EVENT_MONITORING_AFTER_HOURS: int = 48`, `EVENT_ARCHIVE_AFTER_DAYS: int = 14` to `Settings`.

- [x] **Step 4: Add `DevelopingEvent` and `NewsCluster` columns in `app/db/models.py` and create `alembic/versions/0010_developing_events.py`**
  - Match every column, CheckConstraint (`status IN ('developing','monitoring','resolved','archived')`, `sensitivity_tier IN ('crisis','trending')`), FK (`ON DELETE SET NULL`), and index from Design Spec §5.1.
  - Note: in `NewsCluster`, `developing_event_id` has `ForeignKey("developing_events.id", ondelete="SET NULL")`, and `DevelopingEvent.root_cluster_id` / `latest_cluster_id` have `ForeignKey("news_clusters.id", ondelete="SET NULL", use_alter=True)` to avoid circular DDL creation ordering issues during migration/downgrade.

- [x] **Step 5: Add `list_active_developing_events` and `get_developing_event_with_clusters` to `app/db/repositories.py`**
  - Ensure zero ML imports (`app/db/repositories.py` must stay SQLAlchemy-only).

- [x] **Step 6: Run Alembic migration and verify DB tests pass**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run alembic upgrade head && uv run pytest tests/test_developing_events_db.py -v`
Expected: Migration upgrades to `0010` cleanly and all tests PASS.

- [x] **Step 7: Commit Task 2**

```bash
git -C /home/bad/Documents/Labs/Hackathon/News add backend/app/config.py .env.example .env.railway.example backend/app/db/models.py backend/alembic/versions/0010_developing_events.py backend/app/db/repositories.py backend/tests/test_developing_events_db.py
git -C /home/bad/Documents/Labs/Hackathon/News commit -m "feat(db): add developing_events schema, migration 0010, and repositories"
```

---

### Task 3: Developing Events Pipeline Engine (Attachment, Two-Tier Promotion, Scoring & Synthesis)

**Files:**
- Create: `/home/bad/Documents/Labs/Hackathon/News/backend/app/pipeline/developing_events.py`
- Test: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/test_developing_events_pipeline.py`

**Interfaces:**
- Consumes: `NewsCluster`, `DevelopingEvent`, `NewsArticle`, `Outlet`, `District` (`app.db.models`), `classify_news_incident_alert` & `_SEVERE_INCIDENT_RE` (`app.pipeline.alerts.news_extractor`), `extract_entity_tokens` (`app.pipeline.pair_verifier`), `cosine_similarity` & `update_centroid` (`app.pipeline.dedup_cluster`), `build_instructor_client` & `build_llm_request_kwargs` (`app.pipeline.llm_utils`), `insert_outbox_event` (`app.db.repositories`)
- Produces (`app/pipeline/developing_events.py`):
  - `compute_event_spotlight_score(*, status: str, sensitivity_tier: str, unique_original_sources_count: int, tier1_count: int, distinct_bst_days: int, max_trust_score: float, quiet_hours: float) -> float`
  - `classify_event_cluster_eligibility(clusters: Sequence[NewsCluster]) -> tuple[Literal["crisis", "trending"], str | None] | None`
  - `synthesize_event_dossier_fallback(event_clusters: Sequence[NewsCluster], *, outlet_names_by_cluster: dict[UUID, list[str]]) -> tuple[str, str, str, str, list[dict[str, Any]]]`
  - `synthesize_event_dossier_llm(session: AsyncSession, event: DevelopingEvent, event_clusters: Sequence[NewsCluster], *, sources: list[dict[str, Any]]) -> tuple[str, str, str, str, list[dict[str, Any]]] | None`
  - `recompute_event_aggregates(session: AsyncSession, event: DevelopingEvent, *, now_utc: datetime | None = None, allow_llm: bool = True) -> bool`
  - `sync_developing_events(session: AsyncSession, *, now_utc: datetime | None = None, allow_llm: bool = True) -> dict[str, int]`

- [x] **Step 1: Write failing unit & integration tests in `News/backend/tests/test_developing_events_pipeline.py`**

Include tests pinning Spec §5.2 & Review Focus #4:
- `test_spotlight_score_crisis_outranks_trending_and_monitoring_stays_sticky()`: asserts `developing+crisis` (~1100+) > `developing+trending` (~600+) > `monitoring+crisis` (~500+, decaying slowly after 12h quiet) > `monitoring+trending`.
- `test_single_breaking_crisis_and_centroid_fallback_attachment()`: Day 1 KNF/BGB severe cluster (`unique_original_count=4`, `tier1_count=1`, `trust_score=72`) promotes immediately to `crisis`; Day 2 Army operation cluster with `parent_cluster_id=None` attaches via centroid cosine `>= 0.72` + shared entity anchor (`"knf"`/`"bandarban"`), and Day 3 `National` Dhaka ISPR briefing attaches via cosine `>= 0.76` + shared entity anchor.
- `test_trending_tier_requires_multi_day_tier1_and_excludes_sports_entertainment()`: 3 clusters over 2 BST days with 8 unique original outlets (3 Tier-1) and `trust_score=78` promotes to `trending`, while `subcategory="sports"` or `"entertainment"` returns `None`.
- `test_lifecycle_transitions_and_operator_locks_respected()`: 49h quiet moves `developing` → `monitoring`; 15d quiet moves `monitoring` → `archived`; `is_force_retired=True` stays `archived`; `is_manual_title=True` and `is_manual_summary=True` are never overwritten by LLM/fallback synthesis; `event_membership_locked=True` cluster is never re-attached by automated grouping.
- `test_llm_synthesis_fallback_preserves_outlet_citations()`: when LLM client raises or `allow_llm=False`, `synthesize_event_dossier_fallback` produces bilingual title + *"Situation So Far"* combining root + latest cluster opening sentences with `[Outlet]` citations.

- [x] **Step 2: Run test to verify it fails**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_developing_events_pipeline.py -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'app.pipeline.developing_events'`).

- [x] **Step 3: Implement `News/backend/app/pipeline/developing_events.py`**
  - Implement all 6 exported functions cleanly with shallow helpers:
    - Filter only `content_type == "news"`, `is_seeded_mock == False`, `event_membership_locked == False`.
    - Attach via `parent_cluster_id` lineage first, then event-centroid + `entity_anchors` fallback (`>= 0.72` overlapping districts, `>= 0.76` National/`BD3026`).
    - Evaluate unattached `parent_cluster_id` connected components for Tier-1 `crisis` or Tier-2 `trending` promotion.
    - Recompute deduplicated `source_tier_breakdown` across all `NewsArticle` (`is_wire_duplicate == False`) rows of member clusters (counting unique `(outlet_id, tier)` pairs so the same newspaper reporting on Day 1, 2, and 3 counts once in `unique_original_sources_count`), `distinct_bst_days`, `affected_district_ids`, `centroid_embedding`, `entity_anchors`, `status`, and `spotlight_score`.
    - Run LLM synthesis (or deterministic fallback) when dirty (`cluster_count` or member revision signature changed), respecting `is_manual_title` / `is_manual_summary`.
    - Emit `developing_event_upserted` / `developing_event_retired` via `insert_outbox_event` when created, updated, or archived/retired.

- [x] **Step 4: Run pipeline tests and verify they pass**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_developing_events_pipeline.py -v`
Expected: PASS.

- [x] **Step 5: Commit Task 3**

```bash
git -C /home/bad/Documents/Labs/Hackathon/News add backend/app/pipeline/developing_events.py backend/tests/test_developing_events_pipeline.py
git -C /home/bad/Documents/Labs/Hackathon/News commit -m "feat(pipeline): add multi-day developing events grouping, scoring, and synthesis"
```

---

### Task 4: Worker Integration, Consolidation Inheritance & `news-incident-alerts` Continuity Fix

**Files:**
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/app/worker.py`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/app/pipeline/alerts/news_extractor.py`
- Test: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/test_developing_events_worker.py`
- Modify Test: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/test_news_incident_alerts.py`

**Interfaces:**
- Consumes: `sync_developing_events`, `recompute_event_aggregates` (`app.pipeline.developing_events`)
- Produces:
  - `run_pipeline_once` emits `events_synced` in returned `stats` dict
  - `extract_news_incident_alerts` upserts event-scoped `external_id = f"event:{event.id}"` alerts with deterministic `expires_at = latest_cluster.event_time + timedelta(hours=expiry_hours)` and retires superseded `cluster:{member_id}` rows

- [x] **Step 1: Write failing worker & alert continuity tests (Review Focus #3 & #4)**

In `tests/test_developing_events_worker.py`:
- `test_consolidate_recent_clusters_preserves_developing_event_id()`: merging cluster A (with `developing_event_id`) into cluster B transfers `developing_event_id` cleanly instead of dropping event membership.
- `test_prune_stale_storage_keeps_active_event_vectors_and_prunes_old_archived()`: active `developing`/`monitoring` event `centroid_embedding` is preserved past 30d if still active, while `archived` events older than 30d have `centroid_embedding` nulled.

In `tests/test_news_incident_alerts.py`:
- `test_followup_crisis_cluster_in_developing_event_updates_single_event_alert_without_churn()`: Day 1 cluster (`cluster:<id>`) + Day 2 follow-up (`parent_cluster_id != None`) inside a `DevelopingEvent` (`status="developing"`) produce a **single** active alert (`external_id == f"event:{event.id}"`, `source_url == f"{portal_base}/events/{event.id}"`), expire the prior `cluster:<day1_id>` alert with `alert_expired` outbox event, and re-running `extract_news_incident_alerts()` on a second tick yields `changed_alerts == 0` (deterministic `expires_at`, no `now_utc` drift).
- `test_weather_disaster_event_does_not_emit_news_incident_alert()`: `weather_disaster` `DevelopingEvent` clusters still return `None` from `classify_news_incident_alert()`.

- [x] **Step 2: Run tests to verify they fail**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_developing_events_worker.py tests/test_news_incident_alerts.py -v`
Expected: FAIL on new assertions.

- [x] **Step 3: Update `app/worker.py` and `app/pipeline/alerts/news_extractor.py`**
  - In `worker.py`:
    - Inside `consolidate_recent_clusters()`: copy `developing_event_id` from absorbed duplicate cluster to surviving cluster if surviving cluster has `None` (without overriding an `event_membership_locked=True` cluster).
    - Inside `run_pipeline_once()`: call `sync_developing_events(session, allow_llm=True)` right after `_run_coalesced_llm_summaries()` (or consolidation) and commit; record `stats["events_synced"]`.
    - Inside `prune_stale_storage()`: null `DevelopingEvent.centroid_embedding` only when `status == "archived"` and `last_development_at < now_utc - timedelta(days=PRUNE_CLUSTER_VECTOR_RETENTION_DAYS)`.
  - In `news_extractor.py`:
    - Query clusters where `(NewsCluster.parent_cluster_id.is_(None)) | (NewsCluster.developing_event_id.is_not(None))`.
    - Left-join `DevelopingEvent`: for qualifying `unrest`/`law_enforcement`/`transport` clusters attached to an active (`developing`/`monitoring`) `DevelopingEvent`, group by `event.id` (taking the latest qualifying cluster), upsert `external_id = f"event:{event.id}"` with deterministic `expires_utc = issued_utc + timedelta(hours=expiry_hours)` (using `latest_cluster.event_time`, never `now_utc`), `source_url = f"{portal_base}/events/{event.id}"`, unioned `event.affected_district_ids`, and mark any existing active `cluster:{member_id}` alerts under `source_id` as `is_active=False` + emit `alert_expired`.

- [x] **Step 4: Run worker & alert tests and verify they pass**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_developing_events_worker.py tests/test_news_incident_alerts.py -v`
Expected: PASS.

- [x] **Step 5: Commit Task 4**

```bash
git -C /home/bad/Documents/Labs/Hackathon/News add backend/app/worker.py backend/app/pipeline/alerts/news_extractor.py backend/tests/test_developing_events_worker.py backend/tests/test_news_incident_alerts.py
git -C /home/bad/Documents/Labs/Hackathon/News commit -m "feat(worker,alerts): sync developing events per tick and unify event incident alerts"
```

---

### Task 5: Public API (`/api/v1/news/events`), Cluster Trace Extension, SSE Channel & Admin API

**Files:**
- Create: `/home/bad/Documents/Labs/Hackathon/News/backend/app/api/events.py`
- Create: `/home/bad/Documents/Labs/Hackathon/News/backend/app/api/admin_events.py`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/app/api/clusters.py`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/app/api/stream.py`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/backend/app/main.py`
- Test: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/test_developing_events_api.py`
- Modify Test: `/home/bad/Documents/Labs/Hackathon/News/backend/tests/test_contract_parity.py`

**Interfaces:**
- Produces:
  - `GET /api/v1/news/events?include_recent=false&limit=20` → `DevelopingEventListResponse` (with `ETag` / `304`, `Cache-Control: public, max-age=30`)
  - `GET /api/v1/news/events/{event_id}` → `DevelopingEventDetail` (`400 INVALID_ID`, `404 EVENT_NOT_FOUND`, `ETag` / `304`)
  - `GET /api/v1/news/clusters/{cluster_id}/trace` → includes `developing_event: RelatedDevelopingEventSummary | null`
  - `GET /api/v1/events/stream?channels=events:developing` → accepts `events:developing` alongside `news:breaking` and routes `developing_event_upserted` / `developing_event_retired`
  - `POST /api/v1/admin/news/events` & `PATCH /api/v1/admin/news/events/{event_id}` → protected by `Authorization: Bearer <ADMIN_API_KEY>` (`503 ADMIN_DISABLED` when blank, `401 UNAUTHORIZED` on mismatch)

- [x] **Step 1: Write failing API, SSE, Auth & Zero-ML tests in `tests/test_developing_events_api.py` and `tests/test_contract_parity.py`**

Pin Review Focus #1 & #2:
- `test_events_list_and_detail_etag_and_errors()`: verifies `GET /api/v1/news/events`, `GET /api/v1/news/events/{id}`, `304 Not Modified` on matching `If-None-Match`, `400 INVALID_ID` on `/api/v1/news/events/not-a-uuid`, `404 EVENT_NOT_FOUND` on unknown UUID, AND verifies `GET /api/v1/events/stream?channels=events:developing` stays distinct and parses cleanly.
- `test_cluster_trace_includes_developing_event_summary()`: verifies `ClusterTraceResponse.developing_event` is populated for member clusters and `None` for standalone clusters.
- `test_admin_events_auth_fail_closed_and_overrides()`: blank `ADMIN_API_KEY` → `503 ADMIN_DISABLED` even with `Authorization: Bearer `; wrong token → `401 UNAUTHORIZED`; valid token creates event via `POST`, pins spotlight via `PATCH` (`is_pinned_spotlight=True` clears prior pin), overrides/clears manual title lock, and emits `developing_event_upserted` outbox event.
- `test_sse_events_developing_channel_isolation()`: `events:developing` receives `developing_event_upserted` and `developing_event_retired`, while `alerts:high` does not.

- [x] **Step 2: Run tests to verify they fail**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_developing_events_api.py -v`
Expected: FAIL (`404` / `ModuleNotFoundError`).

- [x] **Step 3: Implement `app/api/events.py`, `app/api/admin_events.py`, and update `clusters.py`, `stream.py`, `main.py`**
  - Keep `events.py` and `admin_events.py` strictly zero-ML; reuse `hydrate_pin_details()`, `build_etag_json_response()`, `parse_uuid()`, `to_bst_iso()`, `to_epoch()`, and `ApiException`.
  - In `events.py`, serialize `DevelopingEventSummary.sources` from deduplicated original (`is_wire_duplicate == False`) member articles so `[Outlet]` chips in `situation_summary_*` are immediately clickable on the Portal homepage without a second fetch.
  - Add `app.state.developing_events_cache = TTLCache(maxsize=64, ttl=30)` in `main.py` and clear it when `developing_event_upserted` / `developing_event_retired` arrives in `_outbox_listener_loop`.
  - Update CORS `allow_methods=["GET", "POST", "PATCH", "OPTIONS"]` and bump `FastAPI(..., version="2.5.0")`.
  - Update `stream.py`: add `has_events_developing: bool` to `ChannelSubscription`, parse `"events:developing"`, and route `developing_event_upserted` / `developing_event_retired` to `subs.has_breaking or subs.has_events_developing`.

- [x] **Step 4: Run API + contract parity + Ruff checks and verify they pass**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_developing_events_api.py tests/test_contract_parity.py -v && uv run ruff check app tests`
Expected: PASS with 0 lint errors (including `test_app_main_has_zero_ml_imports`).

- [x] **Step 5: Commit Task 5**

```bash
git -C /home/bad/Documents/Labs/Hackathon/News add backend/app/api/events.py backend/app/api/admin_events.py backend/app/api/clusters.py backend/app/api/stream.py backend/app/main.py backend/tests/test_developing_events_api.py backend/tests/test_contract_parity.py
git -C /home/bad/Documents/Labs/Hackathon/News commit -m "feat(api): add public developing events, admin overrides, trace link, and SSE channel"
```

---

### Task 6: Portal Types, API Client, Map Deep-Link Helper, Bilingual i18n & Sidebar Nav

**Files:**
- Modify: `/home/bad/Documents/Labs/Hackathon/News/portal/src/types/contract.ts`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/portal/src/types/trace.ts`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/portal/src/lib/api.ts`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/portal/src/lib/mapLink.ts`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/portal/src/lib/i18n.ts`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/portal/src/components/LeftSidebar.tsx`
- Test: `/home/bad/Documents/Labs/Hackathon/News/portal/tests/mapLink.test.mjs`

**Interfaces:**
- Produces:
  - `DevelopingEventSummary`, `DevelopingEventListResponse`, `DevelopingEventDetail`, `DevelopingEventDevelopmentItem`, `RelatedDevelopingEventSummary` in `contract.ts` / `trace.ts`
  - `fetchDevelopingEvents(opts?: { includeRecent?: boolean; limit?: number }): Promise<ApiResult<DevelopingEventListResponse>>` and `fetchDevelopingEventDetail(id: string): Promise<ApiResult<DevelopingEventDetail>>` in `api.ts`
  - `buildEventMapDeepLink(eventId: string, bstDate?: string): string` in `mapLink.ts`

- [x] **Step 1: Add failing unit test for `buildEventMapDeepLink` in `portal/tests/mapLink.test.mjs`**
  - Import `buildEventMapDeepLink` and assert `buildEventMapDeepLink(eventId)` sets `overlay=news`, `event=${eventId}` (and `buildEventMapDeepLink(eventId, "2026-04-02")` also sets `date=2026-04-02` without `pin`).

- [x] **Step 2: Run Node test to verify it fails**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/portal && node --test tests/mapLink.test.mjs`
Expected: FAIL (`buildEventMapDeepLink` not exported).

- [x] **Step 3: Add Contract v2.5 types to `portal/src/types/contract.ts` and `portal/src/types/trace.ts`**
  - Mirror `master_plan/contracts/news_map/types.ts` 1:1; add optional `developing_event?: RelatedDevelopingEventSummary | null` on `ClusterTraceResponse`.

- [x] **Step 4: Add `fetchDevelopingEvents` & `fetchDevelopingEventDetail` to `portal/src/lib/api.ts` and `buildEventMapDeepLink` to `portal/src/lib/mapLink.ts`**
  - `buildEventMapDeepLink(eventId, bstDate?)` produces `{MAP_BASE_URL}/?overlay=news&event=${encodeURIComponent(eventId)}` (and appends `&date=${bstDate}` when provided).

- [x] **Step 5: Add complete `bn` / `en` strings to `portal/src/lib/i18n.ts` and nav link in `LeftSidebar.tsx`**
  - Add labels for *"Developing Events / চলমান ঘটনা"*, tier labels (`Sensitive Crisis` / `Major Storyline` & Bangla equivalents), status labels (`Developing`, `Monitoring`, `Resolved`, `Archived`), *"Situation So Far / এখন পর্যন্ত পরিস্থিতি"*, *"Other Developing Events / অন্যান্য চলমান ঘটনা"*, *"Open Full Event Dossier / পূর্ণ ঘটনা ডসিয়ার"*, *"Track on Map / মানচিত্রে দেখুন"*, and offline/empty messages.
  - Add Developing Events entry in `LeftSidebar.tsx` linking to `/${locale}/events`.

- [x] **Step 6: Run Portal tests & TypeScript check**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/portal && node --test tests/mapLink.test.mjs && npm run lint`
Expected: PASS (`tests/mapLink.test.mjs` passes and `tsc --noEmit` exits 0).

- [x] **Step 7: Commit Task 6**

```bash
git -C /home/bad/Documents/Labs/Hackathon/News add portal/src/types/contract.ts portal/src/types/trace.ts portal/src/lib/api.ts portal/src/lib/mapLink.ts portal/src/lib/i18n.ts portal/src/components/LeftSidebar.tsx portal/tests/mapLink.test.mjs
git -C /home/bad/Documents/Labs/Hackathon/News commit -m "feat(portal): add Contract v2.5 event types, API helpers, and bilingual i18n"
```

---

### Task 7: Portal Option A UI (Homepage Spotlight Band, `/[locale]/events/[id]`, `/[locale]/events` & Cluster Context Banner)

**Files:**
- Create: `/home/bad/Documents/Labs/Hackathon/News/portal/src/components/DevelopingEventSpotlightBand.tsx`
- Create: `/home/bad/Documents/Labs/Hackathon/News/portal/src/components/DevelopingEventTimeline.tsx`
- Create: `/home/bad/Documents/Labs/Hackathon/News/portal/src/app/events/page.tsx`
- Create: `/home/bad/Documents/Labs/Hackathon/News/portal/src/app/events/[id]/page.tsx`
- Create: `/home/bad/Documents/Labs/Hackathon/News/portal/src/app/[locale]/events/page.tsx`
- Create: `/home/bad/Documents/Labs/Hackathon/News/portal/src/app/[locale]/events/[id]/page.tsx`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/portal/src/app/[locale]/page.tsx`
- Modify: `/home/bad/Documents/Labs/Hackathon/News/portal/src/app/[locale]/cluster/[id]/page.tsx`

**Interfaces:**
- Consumes: `fetchDevelopingEvents`, `fetchDevelopingEventDetail` (`@/lib/api`), `buildEventMapDeepLink`, `buildMapDeepLink`, `formatDhakaDateTime` (`@/lib/mapLink`), `AttributedSummary`, `TrustScoreBadge`, `SourceTierBar`, `PortalShell`

- [x] **Step 1: Build `DevelopingEventSpotlightBand.tsx` (`"use client"`)**
  - Strict `DESIGN.md` structure:
    - Sharp `0px` corners (`rounded-none`) on outer archival plate (`bg-[var(--bg-surface)] border border-[var(--border-rule)] border-t-2` — `#b93224` for `crisis`, `#165b9e` for `trending`), **zero box-shadows**.
    - **Heading-First:** `<h2>` (`font-editorial`) sits as the very first visual element (zero eyebrows/kickers above it); tier/status badge, `Day N`, total unique sources (`Tier-1` count), `max_trust_score` (`tabular-nums`), and affected districts render directly **below** the heading.
    - **Situation So Far:** `<AttributedSummary>` capped at `max-w-[68ch]` with `leading-[1.75]` and clickable `[Outlet]` links (navigating to `/[locale]/events/${activeEvent.id}` or opening inline source URLs from `activeEvent.sources`).
    - **3-Step Progression Strip:** Hairline-divided 3-column grid (`recent_steps`) linking each step to `/${locale}/cluster/${step.cluster_id}`.
    - **Action Bar + Event Switcher:** Primary forest button **Open Full Event Dossier →** (`/${locale}/events/${activeEvent.id}`), outline **Track on Aparajeyo Map →** (`buildEventMapDeepLink(activeEvent.id)`), and an accessible **"Other Developing Events (N) ▾"** toggle that lets the reader preview any event in `otherEvents` in-place or jump to `/${locale}/events`.

- [x] **Step 2: Build `DevelopingEventTimeline.tsx` and the `/[locale]/events` + `/[locale]/events/[id]` routes (plus `/events` & `/events/[id]` redirects)**
  - `DevelopingEventTimeline.tsx`: Renders chronological developments grouped by `bst_date` (`Day 1`, `Day 2`, …) with Oldest-First / Latest-First sort toggle, per-step location precision & district badge, headline, `<AttributedSummary>`, `<TrustScoreBadge>`, **Inspect Cluster Traceback →** (`/${locale}/cluster/${cluster.id}`), and **View Step on Map →** (`buildMapDeepLink(cluster)`).
  - `/[locale]/events/[id]/page.tsx`: Server component calling `fetchDevelopingEventDetail(id)` with resilient `notFound` and `apiOffline` broadsheet error cards (Review Focus #5), rendering Event Masthead (`<h1>` first), *"Situation So Far"* plate + aggregated `fact_attributions`, right-rail `SourceTierBar` & affected districts list, and `<DevelopingEventTimeline />`.
  - `/[locale]/events/page.tsx`: Lists spotlight, active tracked events, and recent 14-day `resolved`/`archived` events (`includeRecent: true`), filterable by tier (`All | Crisis | Trending`).

- [x] **Step 3: Wire `DevelopingEventSpotlightBand` into `/[locale]/page.tsx` and parent-event banner into `/[locale]/cluster/[id]/page.tsx`**
  - In `page.tsx`: on `isDefaultBriefing`, include `fetchDevelopingEvents({ limit: 10 })` inside `Promise.all(...)`. If `eventsResult?.ok && eventsResult.data.spotlight_event`, render `<DevelopingEventSpotlightBand spotlight={...} otherEvents={...} locale={locale} />` directly above `LeadDispatchCarousel`. When offline or `spotlight_event === null`, render nothing extra so the existing homepage degrades cleanly (Review Focus #5).
  - In `cluster/[id]/page.tsx`: when `result.data.developing_event` is non-null, render a compact flat archival banner above the dossier linking to `/${locale}/events/${developing_event.id}`.

- [x] **Step 4: Run Portal typecheck & Next.js production build**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/portal && npm run lint && npm run build`
Expected: `tsc --noEmit` exits 0 and `next build` succeeds with `/[locale]/events`, `/[locale]/events/[id]`, `/events`, `/events/[id]` compiled cleanly.

- [x] **Step 5: Commit Task 7**

```bash
git -C /home/bad/Documents/Labs/Hackathon/News add portal/src/components/DevelopingEventSpotlightBand.tsx portal/src/components/DevelopingEventTimeline.tsx portal/src/app/events portal/src/app/'[locale]'/events portal/src/app/'[locale]'/page.tsx portal/src/app/'[locale]'/cluster/'[id]'/page.tsx
git -C /home/bad/Documents/Labs/Hackathon/News commit -m "feat(portal): add developing event spotlight band, dossier page, and ledger"
```

---

### Task 8: End-to-End Verification & Cross-Repo Audit

**Files:**
- Verify only (no product edits unless fixing a verification failure)

- [x] **Step 1: Run full `News/backend` test suite and linter**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest && uv run ruff check app tests`
Expected: Full suite passes with 0 failures and 0 Ruff errors.

- [x] **Step 2: Run full `News/portal` tests, typecheck, and production build**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/portal && node --test tests/mapLink.test.mjs && npm run lint && npm run build`
Expected: Clean exit 0.

- [x] **Step 3: Validate `master_plan` mock JSON & cross-repo git cleanliness**

Run:
```bash
python3 -c 'import json, pathlib; [json.loads(p.read_text()) for p in pathlib.Path("/home/bad/Documents/Labs/Hackathon/master_plan/contracts/news_map/mocks").glob("*.json")]; print("ALL_MOCKS_VALID_JSON")'
git -C /home/bad/Documents/Labs/Hackathon/master_plan status -s
git -C /home/bad/Documents/Labs/Hackathon/News status -s
git -C /home/bad/Documents/Labs/Hackathon/aparajeyo-bangla status -s
```
Expected: `ALL_MOCKS_VALID_JSON`; clean working trees in `master_plan` and `aparajeyo-bangla` (zero changes in `aparajeyo-bangla`), and only untracked `.superpowers/` / `outlets_csv/` (never staged) in `News`.
