# Rebuilt News Sources (National + Local) & Official Alerts Overlay Foundation — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the legacy 31-outlet list with a freshly probed, easily trimmable source registry built from [curatedList.md](file:///home/bad/Documents/Labs/Hackathon/News/curatedList.md) (National websites + Local district websites across all 64 districts) and build a dedicated official Alerts extraction pipeline (`cap_xml`, `json_api`, `rss_alert`, `html_bulletin`), PostgreSQL `alert_sources`/`alerts` tables, and `GET /api/v1/pins?overlay=alerts` + `/api/v1/alerts` + SSE overlay endpoints.

**Architecture:** Config-Driven Registry + Typed Alert Adapters (Approach 1). Two toggleable JSON registries (`backend/seed/outlets.json` and `backend/seed/alert_sources.json`) allow the user to prune sources simply by deleting rows or flipping `is_active: false` and re-running `seed_all.py` (which auto-deactivates omitted DB rows without breaking foreign keys). Official alerts are isolated from `news_clusters` in a dedicated `alerts` table with structured severity, urgency, expiry, and affected districts, served through a parallel Alerts overlay API + SSE channel without altering Map Contract v2.1 (`overlay=news`).

**Tech Stack:** Python 3.12 (`uv`), FastAPI, SQLAlchemy 2.0 (`asyncpg`), GeoAlchemy2/PostGIS, Alembic (`0006` revising `0005`), `httpx`, `feedparser`, `lxml`, `APScheduler`, `cachetools` (`TTLCache`), `pytest`, `ruff`.

**Spec:** [curatedList.md](file:///home/bad/Documents/Labs/Hackathon/News/curatedList.md), [README.md](file:///home/bad/Documents/Labs/Hackathon/News/README.md), [News_Spec.md](file:///home/bad/Documents/Labs/Hackathon/master_plan/xo9a8/News_Spec.md)

## Global Constraints

- Never read, edit, or depend on `/home/bad/Documents/Labs/Hackathon/aparajeyo-bangla`.
- Never modify `/home/bad/Documents/Labs/Hackathon/master_plan/contracts/news_map/` (`types.ts`, `geo_codes.json`, `mocks/*.json`).
- Keep `app.main` and all `app/api/*` routers 100% free of `torch`, `transformers`, `sentence_transformers`, `gliner`, `onnxruntime`, and `onnx` imports.
- Total worker memory stays `< 6 GB` RAM on CPU; no headless Chromium / Playwright / extra Docker containers beyond `db`.
- Zero-crash offline / blank-`LLM_API_KEY` mode: every alert adapter, priority scorer, geocoder, API endpoint, and `pytest` test must work deterministically offline.
- All timestamps exposed in APIs use `Asia/Dhaka` (`+06:00`); all JSON payloads use `snake_case` with Pydantic `ConfigDict(extra="forbid")`, per-route `ETag`/`304`, and `400`/`404` `ApiErrorResponse` envelopes.
- Bangla text normalization always uses `normalize_bangla` (NFC first, precomposed nukta map second; never alter Bangla digits in raw titles/summaries).

## Review Focus

- **Trimming or removing sources after the DB has data:** `seed_outlets` and `seed_alert_sources` mark DB rows absent from JSON as `is_active = FALSE` (never `DELETE`), and `seed_all.py` preserves `_CONTRACT_MOCK_LEGACY_OUTLETS` (`somoy-news`, `risingbd` with `is_active=False`) so `test_contract_parity.py` never breaks. *(Pinned in Tasks 2 & 4)*
- **Unreachable, TLS-broken, or redesigned `.gov.bd` alert sites:** Per-source `try/except` isolation increments `consecutive_failures` without aborting other sources; optional `verify_ssl: false` is applied only per explicit `adapter_config` for known misconfigured `.gov.bd` certificates. *(Pinned in Task 5)*
- **Local newspaper district-prior false localization:** `outlet_district_id` fallback in `GeoGazetteer.geocode` activates ONLY when zero Bangladesh places match in text AND the foreign-title guard did not trigger; explicit text locations always win. *(Pinned in Task 3)*
- **Alert idempotency, re-issuance, and expiry:** `(source_id, external_id)` upsert prevents duplicate pins/SSE spam when unchanged; `expires_at <= now()` flips `is_active = FALSE` and emits `alert_expired`. *(Pinned in Task 5)*
- **Map Contract v2.1 and SSE channel isolation:** `GET /api/v1/pins?overlay=news` stays byte-for-byte identical to `mocks/news_day_slice.geojson.json`; `alert_upserted`/`alert_expired` only stream to `alerts:high` / `alerts:all` subscribers, never leaking to `news:breaking`-only clients. *(Pinned in Task 6)*

---

## File Structure

| Action | Path | Responsibility |
| :--- | :--- | :--- |
| Create | `News/backend/alembic/versions/0006_outlet_scope_and_alerts.py` | Add `scope`/`district_id`/`division_id` to `outlets`, create `alert_sources` & `alerts` tables, widen `realtime_outbox` check constraint |
| Modify | `News/backend/app/db/models.py` | Update `Outlet` and `RealtimeOutbox`; add `AlertSource` and `Alert` ORM models |
| Modify | `News/backend/app/db/repositories.py` | Add alert source/alert query, upsert, expiry, and `get_table_counts` helpers |
| Create | `News/backend/tests/test_alerts_schema.py` | Verify migration `0006` columns, constraints, repositories, and outbox event types |
| Create | `News/backend/app/scripts/probe_curated_sources.py` | Parse `curatedList.md`, resolve 64 districts via `geo_codes.json`, probe live feeds, write `seed/outlets.json` |
| Replace | `News/backend/seed/outlets.json` | Rebuilt National + Local-with-website outlet registry with `scope`, `district_id`, `division_id` |
| Modify | `News/backend/app/scripts/seed_all.py` | Support `scope`/`district_id`/`division_id`, auto-deactivate omitted sources, preserve mock-only legacy outlets, add `seed_alert_sources` |
| Modify | `News/backend/tests/test_outlets_feeds.py` | Validate rebuilt `outlets.json` schema, P-codes, feed rules, and FK-safe deactivation |
| Modify | `News/backend/app/pipeline/geocoder.py` | Add soft `outlet_district_id` fallback on `GeoGazetteer.geocode` |
| Modify | `News/backend/tests/test_geocoder.py` | Pin local-outlet district prior vs explicit text vs foreign-title guard |
| Create | `News/backend/seed/alert_sources.json` | Toggleable Section-3 alert agency registry (`cap_xml`, `json_api`, `rss_alert`, `html_bulletin`) |
| Create | `News/backend/tests/test_alert_sources_seed.py` | Validate `alert_sources.json` schema, adapter types, and deactivation behavior |
| Create | `News/backend/app/pipeline/alerts/__init__.py` | `RawAlertItem`, `NormalizedAlert`, `AlertAdapterProtocol`, `get_adapter` registry |
| Create | `News/backend/app/pipeline/alerts/cap_xml.py` | WMO CAP v1.2 XML & CAPComposer index adapter |
| Create | `News/backend/app/pipeline/alerts/json_api.py` | Structured JSON/GeoJSON adapter (USGS preset + generic path extractor) |
| Create | `News/backend/app/pipeline/alerts/rss_alert.py` | `feedparser` RSS alert & keyword/severity filter adapter |
| Create | `News/backend/app/pipeline/alerts/html_bulletin.py` | Declarative `lxml` XPath/CSS bulletin scraper + SHA-256 `external_id` |
| Create | `News/backend/app/pipeline/alerts/normalizer.py` | Deterministic `is_high_priority`, multi-district geocoding, offline bilingual + optional LLM summary |
| Create | `News/backend/app/pipeline/alerts/poller.py` | Conditional GET poller, error isolation, idempotent upsert, expiry sweep, outbox events |
| Create | `News/backend/tests/test_alert_adapters.py` | Offline unit/integration tests for all 4 adapters, normalizer, idempotency, expiry, TLS/error isolation |
| Create | `News/backend/app/schemas/alerts_api.py` | Strict Pydantic v2 response models for Alerts overlay & list/detail APIs |
| Create | `News/backend/app/api/alerts.py` | `GET /api/v1/alerts` and `GET /api/v1/alerts/{alert_id}` with `ETag`/`304` and `400`/`404` errors |
| Modify | `News/backend/app/api/pins.py` | Support `overlay="alerts"` on `GET /api/v1/pins` without altering `overlay="news"` |
| Modify | `News/backend/app/api/stream.py` | Support `alerts:high` and `alerts:all` SSE channels with strict channel isolation |
| Modify | `News/backend/app/main.py` | Mount `alerts_router`, initialize `alerts_overlay_cache`, evict on alert outbox events |
| Create | `News/backend/tests/test_alerts_api.py` | Test `overlay=alerts`, `/api/v1/alerts`, `ETag`/`304`, `400`/`404`, and SSE channel isolation |
| Modify | `News/backend/app/worker.py` | Wire local-outlet `district_id` prior, `poll_due_alert_sources`, CLI flags (`--alerts-only`, `--skip-alerts`), and `alert_pipeline_tick` |
| Create | `News/backend/tests/test_worker_alerts_integration.py` | Test worker alert pass, error isolation, and local-outlet geocode integration |
| Modify | `News/README.md` | Document rebuilt source list, trimming workflow, alert adapters, and Alerts overlay API |
| Modify | `master_plan/xo9a8/News_Spec.md` | Document migration `0006`, `outlets` scope columns, `alert_sources`/`alerts` tables, and Alerts APIs |

---

### Task 1: Database Migration `0006`, ORM Models & Alert Repositories

**Files:**
- Create: `News/backend/alembic/versions/0006_outlet_scope_and_alerts.py`
- Modify: `News/backend/app/db/models.py`
- Modify: `News/backend/app/db/repositories.py`
- Test: `News/backend/tests/test_alerts_schema.py`

**Interfaces:**
- Consumes: `Base`, `District`, `Division`, `Outlet`, `RealtimeOutbox`, `get_table_counts` in `app.db.models` and `app.db.repositories`; Alembic `down_revision = "0005"`.
- Produces:
  - `Outlet.scope: Mapped[str]`, `Outlet.district_id: Mapped[str | None]`, `Outlet.division_id: Mapped[str | None]`
  - `AlertSource`, `Alert` ORM classes in `app.db.models`
  - `list_active_alert_sources(session: AsyncSession) -> list[AlertSource]`
  - `list_active_alerts(session: AsyncSession, *, high_priority_only: bool = True, district_id: str | None = None, alert_category: str | None = None, severity: str | None = None, limit: int = 100) -> list[tuple[Alert, AlertSource, float | None, float | None]]`
  - `get_alert_by_id(session: AsyncSession, alert_id: UUID) -> tuple[Alert, AlertSource, float | None, float | None] | None`
  - `upsert_alert(session: AsyncSession, payload: dict[str, Any]) -> tuple[Alert, bool]` (returns `(row, changed)`)
  - `expire_stale_alerts(session: AsyncSession, now_utc: datetime) -> list[Alert]`

- [ ] **Step 1: Write the failing test in `News/backend/tests/test_alerts_schema.py`**

```python
"""Tests for migration 0006 schema, Alert/AlertSource models, and repositories."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import text

from app.db.models import Alert, AlertSource, Outlet, RealtimeOutbox
from app.db.repositories import (
    expire_stale_alerts,
    get_alert_by_id,
    get_table_counts,
    list_active_alert_sources,
    list_active_alerts,
    upsert_alert,
)
from app.db.session import AsyncSessionLocal


def test_models_define_expected_columns_and_constraints() -> None:
    outlet_cols = set(Outlet.__table__.columns.keys())
    assert {"scope", "district_id", "division_id"}.issubset(outlet_cols)

    source_cols = set(AlertSource.__table__.columns.keys())
    assert {
        "id", "name_en", "name_bn", "agency_en", "agency_bn", "domain",
        "source_url", "adapter_type", "alert_category", "priority_tier",
        "default_severity", "language", "poll_interval_minutes", "rate_limit_rpm",
        "adapter_config", "last_polled_at", "last_etag", "last_modified",
        "consecutive_failures", "is_active",
    }.issubset(source_cols)

    alert_cols = set(Alert.__table__.columns.keys())
    assert {
        "id", "source_id", "external_id", "alert_category", "severity",
        "urgency", "certainty", "is_high_priority", "headline_en", "headline_bn",
        "summary_en", "summary_bn", "instruction_en", "instruction_bn",
        "source_url", "affected_district_ids", "primary_district_id",
        "location_precision", "geom", "issued_at", "expires_at", "is_active",
        "raw_payload", "created_at", "updated_at",
    }.issubset(alert_cols)


async def test_alert_repository_upsert_query_and_expiry() -> None:
    src_id = f"test-src-{uuid4().hex[:8]}"
    now = datetime.now(UTC)
    async with AsyncSessionLocal() as session:
        async with session.begin():
            src = AlertSource(
                id=src_id,
                name_en="Test BMD",
                name_bn="টেস্ট বিএমডি",
                agency_en="BMD",
                agency_bn="বিএমডি",
                domain="bmd.gov.bd",
                source_url="https://cap.bmd.gov.bd/",
                adapter_type="cap_xml",
                alert_category="weather_cyclone",
                priority_tier=1,
                default_severity="severe",
                language="en",
                is_active=True,
            )
            session.add(src)
            await session.flush()

            sources = await list_active_alert_sources(session)
            assert any(s.id == src_id for s in sources)

            payload = {
                "source_id": src_id,
                "external_id": "cap-001",
                "alert_category": "weather_cyclone",
                "severity": "severe",
                "urgency": "immediate",
                "certainty": "observed",
                "is_high_priority": True,
                "headline_en": "Cyclone Warning Signal 7",
                "headline_bn": "ঘূর্ণিঝড় সতর্কতা সংকেত ৭",
                "summary_en": "Danger signal 7 issued for Chattogram.",
                "summary_bn": "চট্টগ্রামের জন্য ৭ নম্বর বিপৎসংকেত জারি।",
                "instruction_en": "Move to cyclone shelters.",
                "instruction_bn": "আশ্রয়কেন্দ্রে যান।",
                "source_url": "https://cap.bmd.gov.bd/1",
                "affected_district_ids": ["BD2015"],
                "primary_district_id": "BD2015",
                "location_precision": "District-wide",
                "geom": "SRID=4326;POINT(91.7832 22.3569)",
                "issued_at": now - timedelta(hours=2),
                "expires_at": now - timedelta(minutes=5),
                "is_active": True,
                "raw_payload": {"identifier": "cap-001"},
            }
            alert, changed = await upsert_alert(session, payload)
            assert changed is True

            # Identical re-upsert is idempotent (changed == False)
            same_alert, same_changed = await upsert_alert(session, payload)
            assert same_alert.id == alert.id
            assert same_changed is False

            rows = await list_active_alerts(session, high_priority_only=True)
            assert any(a.id == alert.id for a, _, _, _ in rows)

            fetched = await get_alert_by_id(session, alert.id)
            assert fetched is not None and fetched[1].id == src_id

            # Outbox supports alert event types
            outbox = RealtimeOutbox(
                event_type="alert_upserted",
                district_id="BD2015",
                affected_dates=[now.date().isoformat()],
                payload={"id": str(alert.id)},
            )
            session.add(outbox)
            await session.flush()

            expired = await expire_stale_alerts(session, now)
            assert any(a.id == alert.id and a.is_active is False for a in expired)

            counts = await get_table_counts(session)
            assert "alert_sources" in counts and "alerts" in counts

            await session.rollback()
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_alerts_schema.py -v`
Expected: FAIL with `ImportError: cannot import name 'Alert' from 'app.db.models'`

- [ ] **Step 3: Create migration `News/backend/alembic/versions/0006_outlet_scope_and_alerts.py`**

Implement `upgrade()` and `downgrade()` with `revision = "0006"`, `down_revision = "0005"`:
- Alter `outlets`: add `scope VARCHAR(16) NOT NULL DEFAULT 'national'`, `district_id VARCHAR(6) NULL REFERENCES districts(id)`, `division_id VARCHAR(4) NULL REFERENCES divisions(id)`; add `ck_outlets_scope` (`scope IN ('national','local')`), index `idx_outlets_scope_active` on `(scope, is_active)`, index `idx_outlets_district_id` on `(district_id)`.
- Create `alert_sources` table with `CHECK` constraints (`adapter_type IN ('cap_xml','json_api','rss_alert','html_bulletin')`, `alert_category IN ('weather_cyclone','flood','earthquake','agriculture','health','cyber','power','transport','fact_check','multi_hazard')`, `priority_tier IN (1,2,3)`, `default_severity IN ('extreme','severe','moderate','minor')`, `language IN ('bn','en')`).
- Create `alerts` table with `UNIQUE(source_id, external_id)` (`uq_alerts_source_external`), `CHECK` constraints on `alert_category`, `severity`, `urgency IN ('immediate','expected','future','past','unknown')`, `certainty IN ('observed','likely','possible','unlikely','unknown')`, `location_precision IN ('Exact','District-wide','National')`, plus `idx_alerts_geom` (GiST), `idx_alerts_active_priority_issued` on `(is_active, is_high_priority, severity, issued_at DESC)`, and `idx_alerts_affected_districts` (GIN).
- Drop and recreate `ck_realtime_outbox_event_type` on `realtime_outbox` to allow `('cluster_upserted','national_cluster_upserted','cluster_removed','alert_upserted','alert_expired')`.

- [ ] **Step 4: Update `News/backend/app/db/models.py` and `News/backend/app/db/repositories.py`**

- In `models.py`: add `scope`, `district_id`, `division_id` + `ck_outlets_scope` to `Outlet`; add `AlertSource` and `Alert` models; update `RealtimeOutbox` `ck_realtime_outbox_event_type`.
- In `repositories.py`: implement `list_active_alert_sources`, `list_active_alerts` (selecting `(Alert, AlertSource, ST_X(Alert.geom), ST_Y(Alert.geom))`, filtering `is_active.is_(True)`, optional `is_high_priority`, `district_id` matching `primary_district_id == district_id` or `affected_district_ids.any(district_id)`, `alert_category`, `severity`, ordered by `is_high_priority DESC, issued_at DESC`), `get_alert_by_id`, `upsert_alert` (returns `(alert, changed)` comparing `severity`, `urgency`, `certainty`, `headline_en`, `headline_bn`, `summary_en`, `summary_bn`, `expires_at`, `affected_district_ids`, `is_active`), `expire_stale_alerts`, and add `"alert_sources"`, `"alerts"` to `get_table_counts`.

- [ ] **Step 5: Apply migration and run schema tests**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run alembic upgrade head && uv run pytest tests/test_alerts_schema.py -v`
Expected: `alembic upgrade head` completes `0005 -> 0006` and `test_alerts_schema.py` PASSES (2 passed).

- [ ] **Step 6: Commit**

```bash
cd /home/bad/Documents/Labs/Hackathon/News
git add backend/alembic/versions/0006_outlet_scope_and_alerts.py backend/app/db/models.py backend/app/db/repositories.py backend/tests/test_alerts_schema.py
git commit -m "feat(db): add outlet scope columns, alert_sources, alerts tables and repositories"
```

---

### Task 2: Live Source Probe Script & Rebuilt `seed/outlets.json` (National + Local Websites)

**Files:**
- Create: `News/backend/app/scripts/probe_curated_sources.py`
- Replace: `News/backend/seed/outlets.json`
- Modify: `News/backend/app/scripts/seed_all.py`
- Modify: `News/backend/tests/test_outlets_feeds.py`

**Interfaces:**
- Consumes: `News/curatedList.md`, `master_plan/contracts/news_map/geo_codes.json`, `Outlet` (`scope`, `district_id`, `division_id`) from Task 1.
- Produces:
  - `parse_curated_outlets_markdown(markdown_text: str, geo_codes: dict[str, Any]) -> list[CuratedOutletCandidate]`
  - `probe_outlet_feed(client: httpx.AsyncClient, candidate: CuratedOutletCandidate) -> dict[str, Any]`
  - Rebuilt `backend/seed/outlets.json` containing `scope: "national" | "local"`, `district_id: str | None`, `division_id: str | None`, `poll_interval_minutes`, `section_map` (carried over for matching national outlets)
  - Updated `seed_outlets(session: AsyncSession) -> dict[str, dict[str, Any]]` in `seed_all.py` (upserts `outlets.json`, sets `is_active=False` on omitted DB outlets, and preserves `_CONTRACT_MOCK_LEGACY_OUTLETS` `somoy-news`/`risingbd` as `is_active=False` when absent so contract parity mocks always seed cleanly).

- [ ] **Step 1: Update `News/backend/tests/test_outlets_feeds.py` with tests for the new schema and deactivation behavior**

Add/update tests in `tests/test_outlets_feeds.py`:
```python
def test_outlets_json_schema_scope_and_district_pcodes() -> None:
    outlets = json.loads(_SEED_OUTLETS_PATH.read_text(encoding="utf-8"))
    geo = json.loads((settings.CONTRACT_DIR / "geo_codes.json").read_text(encoding="utf-8"))
    valid_districts = {d["id"]: d["division_id"] for d in geo["districts"]}

    assert len(outlets) >= 40
    scopes = {"national": 0, "local": 0}
    seen_ids: set[str] = set()
    for outlet in outlets:
        oid = outlet["id"]
        assert oid not in seen_ids
        seen_ids.add(oid)
        assert outlet["scope"] in scopes
        scopes[outlet["scope"]] += 1
        assert outlet["feed_type"] in ("rss", "sitemap", "gnews_rss")
        assert outlet["feed_url"].startswith("https://")
        assert outlet["language"] in ("bn", "en")
        assert outlet["tier"] in (1, 2, 3)

        if outlet["scope"] == "national":
            assert outlet.get("district_id") is None
            assert outlet.get("division_id") is None
        else:
            dist_id = outlet.get("district_id")
            assert dist_id in valid_districts
            assert outlet.get("division_id") == valid_districts[dist_id]
            assert outlet["domain"] and "." in outlet["domain"]

    assert scopes["national"] >= 20
    assert scopes["local"] >= 20
```
Also add an async test `test_seed_outlets_deactivates_removed_rows_and_preserves_mock_outlets()` verifying that when a previously seeded outlet is absent from `outlets.json` (or `is_active: false`), `seed_outlets` sets `is_active = False` without deleting FK rows, and `somoy-news` / `risingbd` exist cleanly for mock clusters.

- [ ] **Step 2: Run test to verify it fails**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_outlets_feeds.py -v`
Expected: FAIL because current `outlets.json` lacks `scope`, `district_id`, `division_id`, and `local` outlets.

- [ ] **Step 3: Implement `News/backend/app/scripts/probe_curated_sources.py`**

Implement a CLI script (`python -m app.scripts.probe_curated_sources --write`) that:
1. Parses `News/curatedList.md` Section 1 (Bangla dailies, English dailies, Business dailies, Online portals & wire services) and Section 2 (all 64 district tables).
2. For Section 2, skips entries without a domain/URL (print-only titles), extracts every local domain, and maps the table's district name (handling exonyms via `geo_codes.json`) to `district_id` (`ADM2_PCODE`) and `division_id` (`ADM1_PCODE`).
3. Probes each unique domain concurrently (`httpx.AsyncClient(timeout=8.0, follow_redirects=True)`) checking common RSS endpoints (`/feed`, `/rss`, `/rss.xml`, `/feed.xml`, `/rss/rss.xml`), XML sitemaps (`/sitemap.xml`, `/news-sitemap.xml`, `/googlenews.xml`), or falling back to `gnews_rss` (`https://news.google.com/rss/search?q=site:<domain>+when:3d&hl=bn&gl=BD&ceid=BD:bn` for `bn` or `hl=en-US&gl=BD&ceid=BD:en` for `en`) when direct feeds fail or return non-XML.
4. Assigns tiers (`1` for major national broadsheets/agencies, `2` for secondary national & online portals, `3` for smaller national & all district-level local outlets), `poll_interval_minutes` (`10–20` for national, `45–60` for local), and retains existing `section_map` regexes for overlapping national outlets (`prothom-alo`, `the-daily-star`, `tbs`, `bdnews24-en`, `bdnews24-bn`, `dhaka-tribune`, `jagonews24`, `new-age`, `bbc-bangla`, `samakal`, `bangla-tribune`, `dhaka-post`, `bss-news`, etc.).
5. Emits `News/backend/seed/outlets.json` cleanly sorted (national first, then local by `district_id`).

- [ ] **Step 4: Run `probe_curated_sources.py` to generate rebuilt `seed/outlets.json` and update `seed_all.py`**

- Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run python -m app.scripts.probe_curated_sources --write`
- Update `seed_outlets(session)` in `News/backend/app/scripts/seed_all.py`:
  - Persist `scope`, `district_id`, `division_id` on insert/update.
  - Upsert `_CONTRACT_MOCK_LEGACY_OUTLETS` (`somoy-news`, `risingbd` with `is_active=False`, `scope="national"`) only if their `id` is not already in `outlets.json`.
  - Execute `UPDATE outlets SET is_active = FALSE WHERE id NOT IN :active_and_legacy_ids` so removing an outlet from `outlets.json` cleanly disables it without violating `news_articles.outlet_id` foreign keys.

- [ ] **Step 5: Run tests and `seed_all` to verify**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_outlets_feeds.py tests/test_contract_parity.py -v`
Expected: PASS across both `test_outlets_feeds.py` and `test_contract_parity.py`.

- [ ] **Step 6: Commit**

```bash
cd /home/bad/Documents/Labs/Hackathon/News
git add backend/app/scripts/probe_curated_sources.py backend/seed/outlets.json backend/app/scripts/seed_all.py backend/tests/test_outlets_feeds.py
git commit -m "feat(sources): rebuild outlets.json from curatedList with national and local websites"
```

---

### Task 3: Soft Local-Outlet District Prior in `GeoGazetteer` & Worker

**Files:**
- Modify: `News/backend/app/pipeline/geocoder.py` (`GeoGazetteer.geocode`)
- Modify: `News/backend/tests/test_geocoder.py`

**Interfaces:**
- Consumes: `GeoGazetteer.districts` in `app.pipeline.geocoder`.
- Produces:
  - `GeoGazetteer.geocode(self, title: str, body: str, *, language: str = "bn", ner: LocationNerProtocol | None = None, outlet_district_id: str | None = None) -> GeocodeResult`

- [ ] **Step 1: Write the failing tests in `News/backend/tests/test_geocoder.py`**

```python
def test_local_outlet_district_prior_fallback_only_when_no_text_place_matched() -> None:
    gazetteer = _get_gazetteer()
    # 1. Generic headline with zero location mentions -> uses Tangail prior
    res_prior = gazetteer.geocode(
        "বাজারে নিত্যপণ্যের দাম বৃদ্ধি, ক্রেতাদের ভোগান্তি",
        "ব্যবসায়ীরা জানিয়েছেন সরবরাহ কম থাকায় দাম বেড়েছে।",
        language="bn",
        outlet_district_id="BD3093",
    )
    assert res_prior.location_precision == "District-wide"
    assert res_prior.district_id == "BD3093"
    assert res_prior.extracted_district_ids == ["BD3093"]

    # 2. Explicit different district in text MUST override local outlet prior
    res_explicit = gazetteer.geocode(
        "সিলেটে পাহাড়ি ঢলে সড়ক প্লাবিত",
        "সিলেট জেলার বিভিন্ন এলাকায় পানি উঠেছে।",
        language="bn",
        outlet_district_id="BD3093",
    )
    assert res_explicit.district_id == "BD6091"

    # 3. Foreign-title guard MUST NOT fall back to local district prior
    res_foreign = gazetteer.geocode(
        "Israeli airstrikes hit southern Gaza overnight",
        "International mediators met for talks.",
        language="en",
        outlet_district_id="BD3093",
    )
    assert res_foreign.location_precision == "National"
    assert res_foreign.district_id is None
```
*(Ensure the test uses exact zero-place Bangla text for case 1 without "টাঙ্গাইল".)*

- [ ] **Step 2: Run test to verify it fails**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_geocoder.py -k "local_outlet_district_prior" -v`
Expected: FAIL with `TypeError: GeoGazetteer.geocode() got an unexpected keyword argument 'outlet_district_id'`

- [ ] **Step 3: Implement `outlet_district_id` fallback in `News/backend/app/pipeline/geocoder.py`**

At the final `# 5. National fallback` block of `GeoGazetteer.geocode(...)` (line 2055, which is only reached when neither the foreign-title guard nor any Bangladesh location/multi-district rule matched), check:
```python
if outlet_district_id and outlet_district_id in self.districts:
    prior_dist = self.districts[outlet_district_id]
    return GeocodeResult(
        location_precision="District-wide",
        district_id=prior_dist.id,
        upazila_id=None,
        landmark_id=None,
        resolved_landmark=None,
        coordinates=prior_dist.dc_coordinates,
        extracted_district_ids=[prior_dist.id],
        ambiguous_upazilas=ambiguous_upazilas,
    )
```

- [ ] **Step 4: Run geocoder tests to verify pass**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_geocoder.py -v`
Expected: PASS (all geocoder tests green).

- [ ] **Step 5: Commit**

```bash
cd /home/bad/Documents/Labs/Hackathon/News
git add backend/app/pipeline/geocoder.py backend/tests/test_geocoder.py
git commit -m "feat(geocoder): add soft district prior fallback for local outlets"
```

---

### Task 4: Alert Source Registry (`seed/alert_sources.json`) & Idempotent Seeding

**Files:**
- Create: `News/backend/seed/alert_sources.json`
- Modify: `News/backend/app/scripts/seed_all.py`
- Create: `News/backend/tests/test_alert_sources_seed.py`

**Interfaces:**
- Consumes: `AlertSource` in `app.db.models` (Task 1), `curatedList.md` Section 3.
- Produces:
  - `News/backend/seed/alert_sources.json` (toggleable JSON array with `id`, `name_en`, `name_bn`, `agency_en`, `agency_bn`, `domain`, `source_url`, `adapter_type`, `alert_category`, `priority_tier`, `default_severity`, `language`, `poll_interval_minutes`, `rate_limit_rpm`, `is_active`, `adapter_config`, `notes`)
  - `seed_alert_sources(session: AsyncSession) -> dict[str, dict[str, Any]]` in `app.scripts.seed_all` (upserts JSON entries and sets `is_active = False` on DB rows absent from JSON).

- [ ] **Step 1: Write the failing test in `News/backend/tests/test_alert_sources_seed.py`**

```python
"""Tests for seed/alert_sources.json schema and idempotent deactivation seeding."""

from __future__ import annotations

import json
from pathlib import Path

from sqlalchemy import select

from app.db.models import AlertSource
from app.db.session import AsyncSessionLocal
from app.scripts.seed_all import seed_alert_sources

_ALERT_SOURCES_PATH = Path(__file__).resolve().parents[1] / "seed" / "alert_sources.json"


def test_alert_sources_json_schema_and_adapters() -> None:
    items = json.loads(_ALERT_SOURCES_PATH.read_text(encoding="utf-8"))
    assert len(items) >= 10
    seen: set[str] = set()
    adapters = set()
    for item in items:
        assert item["id"] not in seen
        seen.add(item["id"])
        assert item["adapter_type"] in ("cap_xml", "json_api", "rss_alert", "html_bulletin")
        adapters.add(item["adapter_type"])
        assert item["priority_tier"] in (1, 2, 3)
        assert item["default_severity"] in ("extreme", "severe", "moderate", "minor")
        assert item["language"] in ("bn", "en")
        assert item["source_url"].startswith("https://")
        assert isinstance(item.get("adapter_config", {}), dict)
    assert adapters == {"cap_xml", "json_api", "rss_alert", "html_bulletin"}


async def test_seed_alert_sources_deactivates_removed_rows() -> None:
    async with AsyncSessionLocal() as session:
        async with session.begin():
            orphan = AlertSource(
                id="removed-test-alert-source",
                name_en="Removed",
                name_bn="অপসারিত",
                agency_en="Test",
                agency_bn="টেস্ট",
                domain="example.gov.bd",
                source_url="https://example.gov.bd/alerts",
                adapter_type="html_bulletin",
                alert_category="multi_hazard",
                priority_tier=2,
                default_severity="moderate",
                language="en",
                is_active=True,
            )
            session.add(orphan)
            await session.flush()

            await seed_alert_sources(session)
            refreshed = (
                await session.execute(
                    select(AlertSource).where(AlertSource.id == "removed-test-alert-source")
                )
            ).scalar_one()
            assert refreshed.is_active is False
            await session.rollback()
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_alert_sources_seed.py -v`
Expected: FAIL with `FileNotFoundError` / `ImportError: cannot import name 'seed_alert_sources'`

- [ ] **Step 3: Create `News/backend/seed/alert_sources.json` and add `seed_alert_sources` in `seed_all.py`**

- Populate `seed/alert_sources.json` covering Section 3 of `curatedList.md`:
  - **Active (`is_active: true`) verified sources:**
    - `bmd-cap` (`cap_xml`, `https://cap.bmd.gov.bd/cap-alerts/`, `weather_cyclone`, Tier 1, `severe`)
    - `bmd-weather-warning` (`html_bulletin`, `https://live6.bmd.gov.bd/p/Weather-Warning`, `weather_cyclone`, Tier 1, `severe`)
    - `bamis-ag-alerts` (`html_bulletin`, `https://www.bamis.gov.bd/en/page/alert/`, `agriculture`, Tier 1, `moderate`)
    - `usgs-bd-quakes` (`json_api`, `https://earthquake.usgs.gov/fdsnws/event/1/query?format=geojson&minlatitude=20.0&maxlatitude=27.0&minlongitude=87.5&maxlongitude=93.5&minmagnitude=3.5&limit=10`, `earthquake`, Tier 1, `severe`, `adapter_config: {"preset": "usgs_geojson"}`)
    - `cirt-cyber-alerts` (`html_bulletin`, `https://www.cirt.gov.bd/`, `cyber`, Tier 2, `moderate`)
    - `dmp-traffic-alerts` (`rss_alert`, `https://dmpnews.org/feed/`, `transport`, Tier 2, `moderate`)
    - `rumor-scanner`, `dismislab`, `fact-watch` (`rss_alert`, `fact_check`, Tier 2/3, `minor`, with `is_active: true` for verification alerts or easy disabling)
  - **Pre-configured inactive (`is_active: false`) templates ready for one-flip activation or pruning:**
    - `ddm-rapid` (`rapid.ddm.gov.bd`), `ffwc-flood` (`ffwc.gov.bd`), `gdacs-bd` (`gdacs.org`), `iedcr-health` (`iedcr.gov.bd`), `doe-aqi` (`doe.gov.bd`), `pgcb-grid` (`pgcb.gov.bd`), `biwta-waterways` (`biwta.gov.bd`) — documented with `notes` explaining why inactive by default (JS-rendered SPA / 403 / 502 / timeout during live probe) so the user can either enable with custom `adapter_config` or delete.
- Implement `seed_alert_sources(session)` in `seed_all.py` (upsert + `UPDATE alert_sources SET is_active = FALSE WHERE id NOT IN :ids`), call it inside `seed_all()`, and add `alert_sources` to `seed_all.py` output.

- [ ] **Step 4: Run tests and `seed_all` to verify**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run python -m app.scripts.seed_all && uv run pytest tests/test_alert_sources_seed.py -v`
Expected: `seed_all` succeeds and `test_alert_sources_seed.py` PASSES (2 passed).

- [ ] **Step 5: Commit**

```bash
cd /home/bad/Documents/Labs/Hackathon/News
git add backend/seed/alert_sources.json backend/app/scripts/seed_all.py backend/tests/test_alert_sources_seed.py
git commit -m "feat(alerts): add curated alert_sources.json registry and idempotent seeding"
```

---

### Task 5: Alert Extraction Pipeline (`app/pipeline/alerts/` — 4 Adapters, Normalizer & Poller)

**Files:**
- Create: `News/backend/app/pipeline/alerts/__init__.py`
- Create: `News/backend/app/pipeline/alerts/cap_xml.py`
- Create: `News/backend/app/pipeline/alerts/json_api.py`
- Create: `News/backend/app/pipeline/alerts/rss_alert.py`
- Create: `News/backend/app/pipeline/alerts/html_bulletin.py`
- Create: `News/backend/app/pipeline/alerts/normalizer.py`
- Create: `News/backend/app/pipeline/alerts/poller.py`
- Create: `News/backend/tests/test_alert_adapters.py`

**Interfaces:**
- Consumes: `AlertSource`, `Alert`, `upsert_alert`, `expire_stale_alerts`, `insert_outbox_event` (`app.db.*`); `GeoGazetteer` (`app.pipeline.geocoder`); `normalize_bangla` (`app.pipeline.normalize`); `settings` (`app.config`).
- Produces:
  - `RawAlertItem` dataclass (`external_id`, `title`, `summary`, `instruction`, `source_url`, `issued_at`, `expires_at`, `severity`, `urgency`, `certainty`, `area_names`, `coordinates`, `raw_payload`)
  - `AlertAdapterProtocol` with `async def fetch(self, client: httpx.AsyncClient, source: AlertSource) -> list[RawAlertItem]`
  - `get_adapter(adapter_type: str) -> AlertAdapterProtocol`
  - `normalize_and_geocode_alert(raw: RawAlertItem, source: AlertSource, gazetteer: GeoGazetteer) -> dict[str, Any]`
  - `compute_is_high_priority(severity: str, urgency: str, priority_tier: int) -> bool`
  - `poll_due_alert_sources(session: AsyncSession, *, gazetteer: GeoGazetteer | None = None, force_all: bool = False, client_factory: Callable[..., httpx.AsyncClient] | None = None) -> dict[str, int]`

- [ ] **Step 1: Write failing tests in `News/backend/tests/test_alert_adapters.py`**

Write deterministic offline tests covering all 4 adapters + normalizer + poller:
1. `test_cap_xml_adapter_parses_wmo_cap_alert()` — parses sample CAP v1.2 XML (`<identifier>`, `<severity>Extreme</severity>`, `<urgency>Immediate</urgency>`, `<areaDesc>Chattogram, Cox's Bazar</areaDesc>`, `<expires>`), verifies `RawAlertItem` fields.
2. `test_json_api_adapter_parses_usgs_geojson()` — feeds mock USGS GeoJSON inside BD bbox, verifies `magnitude >= 4.5` maps to `severe` and coordinates `(lon, lat)` are preserved.
3. `test_rss_alert_adapter_filters_by_keywords_and_parses_dates()` — feeds mock RSS XML with matching and non-matching items when `adapter_config["include_keywords"]` is set.
4. `test_html_bulletin_adapter_extracts_lxml_entries_with_bangla_norm()` — parses mock `.gov.bd` HTML table/list using `adapter_config` CSS/XPath selectors, normalizes decomposed Bangla nuktas via `normalize_bangla`, and builds deterministic SHA-256 `external_id`.
5. `test_normalizer_high_priority_and_multidistrict_geocoding()` — checks `compute_is_high_priority`: `True` when `severity in ("extreme","severe")` or (`priority_tier == 1` and `urgency in ("immediate","expected")`), `False` for `minor`/`fact_check`; checks `affected_district_ids` extracts multiple districts (e.g. `BD2015`, `BD2022`) and sets `primary_district_id` + `geom`.
6. `test_poller_error_isolation_idempotency_and_expiry()` — mocks `httpx.AsyncClient` where source A raises `httpx.ConnectError` (increments `consecutive_failures` without crashing pass), source B returns 2 CAP alerts (inserts 2 `alerts` + 2 `alert_upserted` outbox rows, second identical poll emits 0 new outbox rows), and an expired alert flips `is_active = False` + emits `alert_expired`.

- [ ] **Step 2: Run test to verify it fails**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_alert_adapters.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'app.pipeline.alerts'`

- [ ] **Step 3: Implement `app/pipeline/alerts/` (`__init__.py`, `cap_xml.py`, `json_api.py`, `rss_alert.py`, `html_bulletin.py`, `normalizer.py`, `poller.py`)**

- Keep each adapter single-purpose and offline-safe using `httpx`, `lxml.etree` / `lxml.html`, `feedparser`, and `normalize_bangla`.
- In `poller.py`, respect `source.adapter_config.get("verify_ssl", True)` per-source, send `If-None-Match` / `If-Modified-Since` when cached, wrap each source poll in `try/except Exception` (incrementing `consecutive_failures`, resetting to `0` on success), upsert via `upsert_alert`, emit `alert_upserted` to `realtime_outbox` only when `changed` is `True`, and run `expire_stale_alerts` at end of pass emitting `alert_expired`.
- In `normalizer.py`, populate both `headline_en`/`headline_bn` and `summary_en`/`summary_bn` deterministically offline (mirroring clean normalized text when single-language, or translating via `CLOUD_LLM_MODEL` only if `settings.LLM_API_KEY` is non-empty and within `DAILY_LLM_BUDGET_USD`, wrapped in `try/except`).

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_alert_adapters.py -v`
Expected: PASS (6 passed).

- [ ] **Step 5: Commit**

```bash
cd /home/bad/Documents/Labs/Hackathon/News
git add backend/app/pipeline/alerts/ backend/tests/test_alert_adapters.py
git commit -m "feat(alerts): implement cap_xml, json_api, rss_alert, html_bulletin adapters and poller"
```

---

### Task 6: Alerts Overlay API Endpoints & SSE Channels

**Files:**
- Create: `News/backend/app/schemas/alerts_api.py`
- Create: `News/backend/app/api/alerts.py`
- Modify: `News/backend/app/api/pins.py`
- Modify: `News/backend/app/api/stream.py`
- Modify: `News/backend/app/main.py`
- Create: `News/backend/tests/test_alerts_api.py`

**Interfaces:**
- Consumes: `Alert`, `AlertSource`, `list_active_alerts`, `get_alert_by_id` (`app.db.*`); `ApiException`, `build_etag_json_response`, `compute_etag`, `etag_response_from_bytes`, `parse_uuid`, `to_bst_iso`, `to_epoch` (`app.api`); `GeoJsonPoint`, `LngLat` (`app.schemas.map_contract`).
- Produces:
  - `AlertPinProperties`, `AlertPinFeature`, `AlertOverlayMetadata`, `AlertOverlayFeatureCollection`, `AlertDetail`, `AlertListResponse` (`ConfigDict(extra="forbid")`) in `app.schemas.alerts_api`
  - `GET /api/v1/pins?overlay=alerts` (optional `high_priority_only: bool = True`, `district_id`, `category`, `severity`; returns `AlertOverlayFeatureCollection` with `pin_type="alert"`, `ETag`/`304`, cached in `app.state.alerts_overlay_cache`)
  - `GET /api/v1/alerts` (`high_priority_only: bool = False`, `district_id`, `category`, `severity`, `limit: int = 50`) and `GET /api/v1/alerts/{alert_id}` (`400 INVALID_ID` / `404 ALERT_NOT_FOUND`)
  - SSE channel filters `alerts:high` and `alerts:all` in `stream.py`

- [ ] **Step 1: Write failing tests in `News/backend/tests/test_alerts_api.py`**

Test:
1. `GET /api/v1/pins?overlay=alerts&mode=day_slice` returns `200` `FeatureCollection` with `metadata.overlay == "alerts"`, `pin_type == "alert"`, default `high_priority_only=true` filtering out `is_high_priority=False` alerts unless `high_priority_only=false`, `ETag` + `If-None-Match` -> `304`, and `district_id` filtering matching both `primary_district_id` and `affected_district_ids`.
2. `GET /api/v1/alerts` and `GET /api/v1/alerts/{id}` return `AlertListResponse` and `AlertDetail` with `Asia/Dhaka` (`+06:00`) timestamps, `400 INVALID_ID` on bad UUID, and `404 ALERT_NOT_FOUND` on unknown UUID.
3. SSE channel isolation: subscriber on `channels=news:breaking` does NOT receive `alert_upserted` or `alert_expired` events; subscriber on `channels=alerts:high` receives `alert_upserted` (high-priority) and `alert_expired`; subscriber on `channels=alerts:all` receives all alert events.
4. `app.main` remains free of ML/ONNX imports.

- [ ] **Step 2: Run test to verify it fails**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_alerts_api.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'app.schemas.alerts_api'`

- [ ] **Step 3: Implement `schemas/alerts_api.py`, `api/alerts.py`, and update `pins.py`, `stream.py`, `main.py`**

- In `pins.py`: branch cleanly when `overlay == "alerts"` before the `overlay != "news"` guard, keeping the `overlay == "news"` path completely unchanged.
- In `stream.py`: update `_parse_channels` and `_matches_channel` so `alerts:high` matches `(alert_upserted where is_high_priority is True, alert_expired)` and `alerts:all` matches `(alert_upserted, alert_expired)`, while `news:breaking` and `district:*` only match cluster events (`cluster_upserted`, `national_cluster_upserted`, `cluster_removed`).
- In `main.py`: add `app.state.alerts_overlay_cache = TTLCache(maxsize=128, ttl=60)` in `lifespan`, clear `alerts_overlay_cache` when `row["event_type"] in ("alert_upserted", "alert_expired")`, and `app.include_router(alerts_router)`.

- [ ] **Step 4: Run API tests and contract parity tests**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_alerts_api.py tests/test_contract_parity.py -v`
Expected: PASS across both `test_alerts_api.py` and `test_contract_parity.py` (zero regressions on `overlay=news`).

- [ ] **Step 5: Commit**

```bash
cd /home/bad/Documents/Labs/Hackathon/News
git add backend/app/schemas/alerts_api.py backend/app/api/alerts.py backend/app/api/pins.py backend/app/api/stream.py backend/app/main.py backend/tests/test_alerts_api.py
git commit -m "feat(api): add Alerts overlay endpoint, /api/v1/alerts routes, and alert SSE channels"
```

---

### Task 7: Worker Integration (`app/worker.py`)

**Files:**
- Modify: `News/backend/app/worker.py`
- Create: `News/backend/tests/test_worker_alerts_integration.py`

**Interfaces:**
- Consumes: `Outlet.scope` & `Outlet.district_id` (Task 1), `GeoGazetteer.geocode(..., outlet_district_id=...)` (Task 3), `poll_due_alert_sources` (Task 5).
- Produces:
  - `run_alert_pipeline_once(*, force_all: bool = False, gazetteer: GeoGazetteer | None = None) -> dict[str, int]`
  - Updated `run_pipeline_once(..., run_alerts: bool = True, alerts_only: bool = False)` and CLI flags `--alerts-only`, `--skip-alerts` in `_parse_args`.
  - Independent `alert_pipeline_tick` job in `run_daemon`.

- [ ] **Step 1: Write failing tests in `News/backend/tests/test_worker_alerts_integration.py`**

Test:
1. `_parse_args(["--once", "--alerts-only"])` and `_parse_args(["--once", "--skip-alerts"])` parse correctly.
2. `run_pipeline_once(alerts_only=True)` runs `poll_due_alert_sources` without calling `poll_due_outlets`.
3. `run_pipeline_once(run_alerts=True)` isolates exceptions in `poll_due_alert_sources` so news ingestion still finishes cleanly.
4. When processing a pending `NewsArticle` from a `scope="local"` outlet (`district_id="BD3093"`) with zero text location mentions, `worker.py` passes `outlet_district_id="BD3093"` to `gazetteer.geocode` and persists `location_precision="District-wide"`, `district_id="BD3093"`.

- [ ] **Step 2: Run test to verify it fails**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_worker_alerts_integration.py -v`
Expected: FAIL with `ImportError` / unexpected keyword argument.

- [ ] **Step 3: Update `News/backend/app/worker.py`**

- Pass `outlet_district_id=(outlet.district_id if outlet.scope == "local" else None)` into `gazetteer.geocode(...)` inside `run_pipeline_once`.
- Add `run_alert_pipeline_once`, wire `run_alerts` / `alerts_only` into `run_pipeline_once` inside its own `try/except`, add `--alerts-only` / `--skip-alerts` to `_parse_args` & `_async_main`, and register `alert_pipeline_tick` in `run_daemon`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd /home/bad/Documents/Labs/Hackathon/News/backend && uv run pytest tests/test_worker_alerts_integration.py tests/test_worker_integration.py -v`
Expected: PASS across both test files.

- [ ] **Step 5: Commit**

```bash
cd /home/bad/Documents/Labs/Hackathon/News
git add backend/app/worker.py backend/tests/test_worker_alerts_integration.py
git commit -m "feat(worker): integrate alert polling loop and local-outlet district geocoding prior"
```

---

### Task 8: Documentation Sync & End-to-End Verification Gate

**Files:**
- Modify: `News/README.md`
- Modify: `master_plan/xo9a8/News_Spec.md`

**Interfaces:**
- Consumes: Final implemented counts and schemas from Tasks 1–7 (read actual counts from `seed/outlets.json` and `seed/alert_sources.json` after Task 2 & Task 4).
- Produces: Synchronized `News/README.md` and `master_plan/xo9a8/News_Spec.md` documenting the rebuilt National + Local source registry, how to trim sources in JSON + `seed_all.py`, the 4 alert adapters, migration `0006`, `alert_sources`/`alerts` tables, and `overlay=alerts` + `/api/v1/alerts` endpoints.

- [ ] **Step 1: Update `News/README.md` and `master_plan/xo9a8/News_Spec.md`**

- Update outlet counts, architecture diagram/table, database table descriptions (`0006`, `outlets` scope/district columns, `alert_sources`, `alerts`), API Reference (`GET /api/v1/pins?overlay=alerts`, `GET /api/v1/alerts`, `GET /api/v1/alerts/{id}`, SSE `alerts:high`/`alerts:all`), CLI flags (`--alerts-only`, `--skip-alerts`), and a short **"Trimming News & Alert Sources"** guide (`seed/outlets.json` + `seed/alert_sources.json` -> `uv run python -m app.scripts.seed_all`).
- Verify zero edits were made inside `master_plan/contracts/news_map/`.

- [ ] **Step 2: Run full backend lint, test suite, ML-free check, and live seed/worker smoke**

Run:
```bash
cd /home/bad/Documents/Labs/Hackathon/News/backend
uv run ruff check .
uv run pytest -v
uv run python -c "import sys, app.main; assert not [m for m in ('torch','transformers','sentence_transformers','gliner','onnxruntime','onnx') if m in sys.modules]; print('ML-free OK')"
uv run alembic upgrade head
uv run python -m app.scripts.seed_all
uv run python -m app.worker --once --alerts-only
```
Expected: `ruff check .` exits `0`, all `pytest` suites pass (`0` failures), `ML-free OK` prints, `seed_all` reports updated counts, and `--once --alerts-only` completes without unhandled errors.

- [ ] **Step 3: Commit**

```bash
cd /home/bad/Documents/Labs/Hackathon/News
git add README.md
git commit -m "docs: document rebuilt national/local news sources and alerts overlay pipeline"
```
*(Commit `master_plan/xo9a8/News_Spec.md` inside `/home/bad/Documents/Labs/Hackathon/master_plan` if desired/appropriate for that repo.)*
