# Product

<!-- impeccable:product-schema 1 -->

## Platform

web

## Users

- **Daily Bangladeshi readers (primary):** Reading in Bangla (`/bn`, default) or English (`/en`) on mobile or desktop to quickly scan verified national and local news, spot coverage blindspots, and check district or travel alerts.
- **Journalists, researchers, and civic monitors (primary):** Auditing cross-outlet scope balance (International & Wire, National, Local / District), clicking `[Outlet]` citations to inspect verbatim quotes, tracking append-only story revisions, and checking wire-service duplicate filtering.

## Product Purpose

Deliver a fast, impartial, bilingual (`bn` / `en`) Bangladesh news intelligence portal that turns multi-outlet reporting from curated international, national, and district-level Bangladeshi sources (`135` curated / `90` active across international/national & `37` local districts) into single-event clusters with transparent Corroboration Index scoring, claim-level verbatim provenance, and direct geographic links to the live Bangladesh map. Success means a daily reader grasps the day's verified briefing and coverage gaps within seconds, while an editor or monitor can audit any claim down to its verbatim source excerpt in one click.

## Positioning

Unlike conventional news aggregators or opaque AI summaries, Aparajeyo pairs cross-lingual (`bn` ↔ `en`) event clustering (`BAAI/bge-m3`), deterministic equal-weight `0–100` Corroboration Index scoring (with cross-scope and bilingual breadth bonuses), Local-Only Blindspot detection, click-to-inspect verbatim claim evidence, append-only revision diffs, wire-copy deduplication audits, and exact `Asia/Dhaka` (`BST`) deep links into Bangladesh's 64-district / 507-upazila / 4,540-union interactive map.

## Operating Context

- Standalone `Next.js 16` App Router portal (`news/portal`, port `3001`, `force-dynamic`) consuming the `FastAPI` Contract v2.6 API (`news/backend`, port `8000`) backed by ParadeDB PostgreSQL 17 (`5433`).
- Paired with sibling Product B (**Aparajeyo Bangla** interactive map at `NEXT_PUBLIC_MAP_BASE_URL`, default `http://localhost:3000`) via strict `Asia/Dhaka` (`BST`) deep links.
- Bilingual routes: `/` redirects to `/bn`; `/alerts` redirects to `/bn/alerts`; `/cluster/[id]` redirects to `/bn/cluster/[id]`; `/events` redirects to `/bn/events`; `/events/[id]` redirects to `/bn/events/[id]`; primary surfaces are `/[locale]` (default briefing + top `DevelopingEventSpotlightBand` + filtered/search/blindspot/local views), `/[locale]/events` (tracked & recent Developing Events ledger), `/[locale]/events/[id]` (multi-day Event Dossier + `DevelopingEventTimeline`), `/[locale]/alerts` (Official Public-Safety Alerts board), and `/[locale]/cluster/[id]` (story detail + Event Traceback workspace + parent-event banner).

## Capabilities and Constraints

- Closed 9-category API taxonomy (`transport`, `weather_disaster`, `civic`, `crime`, `economy`, `politics`, `health`, `education`, `other`) plus optional display-only `subcategory`; the Portal UI exposes the 8 active hard-news categories (omitting `"health"`, dropped at ingestion) and omits `OpinionAnalysisBand` / `content_type` filter drawers to match strict factual news scope.
- 4-level Bangladesh geographic precision (`Exact`, `Upazila`, `District-wide`, `National`), plus optional `locality_name_en/bn`, `resolved_landmark`, `coordinates`, `event_time_evidence`, and `is_travel_alert`.
- Hybrid search & multi-facet filtering (`q`, `division_id`, `district_id`, `upazila_id`, `precision`, `category`, `min_corroboration`, `local_only`, `date`, `travel_alerts_only`, cursor pagination).
- Interactive Event Traceback & Multi-Day Developing Events: clickable `[Outlet]` citations in `AttributedSummary`, linked `ClaimEvidenceDrawer` with verbatim quotes, `EventEvolutionTimeline` with corroboration-index deltas and snapshots, `WireAuditSection` separating originals from syndicated duplicates, multi-day `parent_cluster` / `followup_clusters` story threads, plus first-class `DevelopingEventSpotlightBand` and `DevelopingEventTimeline` grouping multi-day crisis & trending developments with a bilingual *"Situation So Far"* synthesis.
- Must preserve Contract v2.6 types (`portal/src/types/contract.ts`, `portal/src/types/trace.ts`), all existing routes/query params, `buildMapDeepLink` / `buildAlertMapDeepLink` / `buildEventMapDeepLink`, `Asia/Dhaka` (`BST`) time formatting, and resilient API-offline / 404 / empty states.
- Must never fabricate headlines, quotes, outlets, or commercial claims.

## Brand Commitments

- Name: **Aparajeyo News Intelligence | অপরাজেয় সংবাদ বিশ্লেষণ** (wordmark: `APARAJEYO`), Bangladesh Edition.
- Visual identity is open for a full redesign through the Impeccable workflow; the previous dark Ground-News-style layout is not binding.

## Evidence on Hand

- 135 curated Bangladeshi outlets (`90` active across `29` international/national and `61` local outlets in `37` districts via `backend/seed/outlets.json`), 18 official & news-derived alert sources (`10` active via `backend/seed/alert_sources.json`, including BMD CAP/USF weather, USGS quakes, BAMIS PDF-extracted bulletins with 14-day expiry, DMP traffic, BGD e-GOV CIRT cyber, Rumor Scanner Payload CMS JSON API / Dismislab / FactWatch fact-checks, and `news-incident-alerts` for `unrest`/`law_enforcement`/`transport`), and HDX COD-AB v03 Bangladesh gazetteer (`portal/src/lib/geo.ts` — 8 divisions, 64 districts, 507 upazilas, 80 metro thanas, 4,540 ADM4 unions, 4,189 landmarks).
- Live FastAPI endpoints (`GET /api/v1/news/clusters`, `GET /api/v1/news/search`, `GET /api/v1/news/clusters/:id/trace`, `GET /api/v1/news/events`, `GET /api/v1/news/events/:id`, `GET /api/v1/alerts`, `GET /api/v1/alerts/:id`, `GET /api/v1/pins?overlay=alerts`).
- **Absence to respect:** `NewsPinDetail` contains no `image_url` or editorial photography field. The UI must not invent or depend on fake news photos; visual structure comes from real data, typography, coverage-scope graphics, and geographic metadata.

## Product Principles

- **Provenance over assertion:** Every summarized claim stays one click from its verbatim source quote and original outlet link.
- **Bilingual parity:** Bangla (`bn`) is a first-class default alongside English (`en`), with intentional bilingual typography and comfortable reading measure.
- **Coverage transparency:** Outlet scope balance (`Intl`/`National`/`Local`), Local-Only Blindspot coverage, and wire-duplicate filtering read clearly at a glance without prestige ranking or jargon.
- **Geographic grounding:** Every localized story connects clearly to its Bangladesh division, district, upazila/locality, and live map deep link.
- **Calm reading under high density:** Scanning 30+ stories and auditing multi-revision forensic tracebacks must stay structured, scannable, and fatigue-free across mobile and desktop.

## Accessibility & Inclusion

- WCAG 2.1 AA contrast (`>= 4.5:1` normal text, `>= 3:1` large text and UI controls) across all tier badges, alerts, and interactive states.
- Full keyboard navigation, visible focus states, semantic landmarks and heading hierarchy, and non-color-only state cues (icons/labels alongside color).
- Responsive across mobile (`320px–390px`), tablet (`768px`), and desktop (`1024px–1440px+`).
