# Multi-Day High-Profile & Sensitive Developing Events — Design Spec

**Date:** 2026-12-13
**Status:** Approved (2026-12-13 — Implementation scoped to `master_plan` + `News`; Map UI handed off via `master_plan/contracts/news_map/DEVELOPING_EVENTS_MAP_HANDOFF.md`)
**Work Size:** Project (multi-repo vertical spanning `master_plan/contracts/news_map/` Contract v2.5, `News/backend`, `News/portal`, and `aparajeyo-bangla`)

---

## 1. Intent & Why

High-sensitivity and high-profile crises in Bangladesh unfold over multiple days and across multiple districts. For example, during hill-tract unrest in Bandarban, Day 1 begins with a KNF attack on a BGB post with casualties and abductions; Day 2 brings a joint Bangladesh Army and BGB combing operation; Day 3+ brings rescue operations, border closures, and Dhaka ISPR briefings.

Today, four structural gaps prevent readers and map users from following these multi-day stories cohesively:
1. **Intentional stage splitting without an umbrella entity:** `detect_stage_shift()` (`News/backend/app/pipeline/pair_verifier.py`) and geographic conflict guards (`News/backend/app/pipeline/dedup_cluster.py`) intentionally split distinct operational stages and cross-district reactions into separate `NewsCluster` rows. While keeping each phase as its own cluster preserves independent timestamps, coordinates, trust scores, and verbatim `[Outlet]` provenance, no first-class storyline entity groups them across days.
2. **Shallow 1-hop threading:** `find_parent_cluster()` stores a single `parent_cluster_id`, and `GET /api/v1/news/clusters/{id}/trace` (`News/backend/app/api/clusters.py`) only traverses 1 hop up (`parent_cluster`) and 1 hop down (`followup_clusters`). Branching or missed pairwise cosine links fracture multi-day timelines.
3. **Follow-up crisis exclusion in incident alerts:** `extract_news_incident_alerts()` (`News/backend/app/pipeline/alerts/news_extractor.py`) filters `NewsCluster.parent_cluster_id.is_(None)` and expires alerts after 48 hours—causing Day 2+ Army/BGB follow-ups to be dropped while Day 1 alerts expire.
4. **Single-day Map visibility & flat Portal ranking:** The News Portal homepage (`News/portal/src/app/[locale]/page.tsx`) ranks isolated clusters, and the Aparajeyo Map's `NewsTimeBar` (`aparajeyo-bangla/src/components/map/NewsTimeBar.tsx`) hides pins outside a single-day 120-minute rolling window.

This feature introduces a first-class **Developing Event** tracking and spotlight system across both the **News Portal** and **Aparajeyo Map**: concurrently tracking all qualifying multi-day events, highlighting **one** highest-sensitivity event in the primary spotlight *"until a new event comes"*, and giving users full access to switch between or browse all tracked developing events.

---

## 2. Goals, Non-Goals, and Anti-Goals

### Goals
1. **Concurrent Multi-Event Tracking + Single Primary Spotlight:** Track every qualifying multi-day event in a first-class `developing_events` table while spotlighting the single highest-priority active event on both Portal and Map, with a clear switcher/ledger to inspect all other tracked events.
2. **Hybrid Two-Tier Qualification Scope (User Decision):**
   - **Tier 1 (`sensitivity_tier = "crisis"`):** High-sensitivity crises (armed/security operations, civil unrest, severe weather/floods/disasters, mass-casualty incidents, critical transport/infrastructure disruptions) qualify at a responsive threshold and always take spotlight priority over Tier 2.
   - **Tier 2 (`sensitivity_tier = "trending"`):** High-profile multi-day national storylines (major political, judicial, civic, or economic sagas; excluding `sports` and `entertainment`) qualify only behind a stricter multi-day Tier-1 corroboration bar, appear in the event switcher/ledger, and hold the spotlight only when no active Tier-1 crisis is active.
3. **Hybrid Automated + Operator Governance (User Decision):** Automated worker detection, attachment, scoring, and bilingual *"Situation So Far"* synthesis paired with lightweight `ADMIN_API_KEY`-gated operator overrides (`pin`, `unpin`, `retire`, `attach`/`detach` cluster, manual title/summary overrides).
4. **Sticky *"Until a New Event Comes"* Lifecycle (User Decision):** Active events transition from `developing` to `monitoring` after 48 hours without a new development, remaining visible in the spotlight up to a 14-day ceiling until superseded by a higher-scoring event or retired by an operator.
5. **Event-Scoped Incident Alert Continuity:** Fix `news_extractor.py` so Day 2+ crisis follow-ups belonging to an active `DevelopingEvent` update a single event-scoped `news-incident-alerts` row (`external_id = "event:<uuid>"`) instead of being dropped or creating duplicate alerts.
6. **News Portal Option A (User Decision):** Add a Top Broadsheet Dossier Band on `/[locale]` above `LeadDispatchCarousel`, a dedicated shareable dossier route `/[locale]/events/[id]`, an `/[locale]/events` ledger, and a parent-event back-link bar on `/[locale]/cluster/[id]` strictly compliant with `News/DESIGN.md`.
7. **Aparajeyo Map Recommended UX (User Decision):** Add a compact HUD Spotlight + Switcher (`DevelopingEventBanner`) and a dedicated multi-day **Event Story Mode** plotting all localized steps `1..N` simultaneously across days (bypassing the 2-hour `NewsTimeBar` decay), paired with a bottom **Event Day Stepper** (`DevelopingEventStepper`) and right-hand **Event Timeline Drawer** (`DevelopingEventDrawer`) via additive Contract v2.5 HTTP/SSE endpoints.

### Non-Goals
- Adding Directus or a heavy standalone web admin CMS into `News` (operator overrides are exposed via `ADMIN_API_KEY` REST endpoints and an optional CLI script).
- Altering atomic same-incident clustering thresholds in `find_matching_cluster_detailed()` (each stage/day remains its own `NewsCluster` row with independent location, timestamp, trust score, and verbatim claim quotes).
- Sharing database tables, Valkey keys, or React components across `News` and `aparajeyo-bangla`.

### Anti-Goals
- Never fabricate claims, dates, coordinates, or editorial photography; *"Situation So Far"* summaries must be grounded exclusively in member clusters' verified `[Outlet]` facts, and `National`-precision developments (e.g., Dhaka briefings) must never be plotted on Dhaka's centroid.
- Never surface Tier-2 `trending` political or economic sagas inside `overlay=alerts` / `/api/v1/alerts`.
- Never violate `News/DESIGN.md` rules (no eyebrow kickers above titles, no box-shadows on static plates, no rounded corners on containers with `border-t-2`, no synthetic placeholder imagery).

---

## 3. Constraints

- **Backward Compatibility:** Preserve all Contract v2.4 endpoints and schemas (`master_plan/contracts/news_map/`), existing Portal routes/query params, `Asia/Dhaka` (`+06:00` BST) timestamps, and `HDX COD-AB` v03 P-codes (`ADM1`/`ADM2`/`ADM3`).
- **API Route Namespace:** `News/backend/app/api/stream.py` already mounts `GET /api/v1/events/stream`. To prevent path collision with `/{event_id}`, all new public Developing Event routes **must** live under **`/api/v1/news/events`** (consistent with `/api/v1/news/clusters` and `/api/v1/news/search`), and operator override routes under **`/api/v1/admin/news/events`**.
- **LLM Resilience & Budget Compliance:** Event synthesis must respect `LLM_PROFILE` (`free` | `paid` | `proxy`), `DAILY_LLM_BUDGET_USD`, per-tick coalescing, and deterministic non-LLM extractive fallback so worker ticks never stall on rate limits or exhausted keys.
- **Storage Pruning Compatibility:** `prune_stale_storage()` (`News/backend/app/worker.py`) drops raw article bodies after `PRUNE_ARTICLE_RETENTION_HOURS` (72h) and cluster vectors after `PRUNE_CLUSTER_VECTOR_RETENTION_DAYS` (30d). Event synthesis must read solely from persisted `NewsCluster` fields (`headline_*`, `summary_*`, `fact_attributions`), never raw `NewsArticle.body`; `developing_events.centroid_embedding` is only pruned after `status = 'archived'` and `last_development_at < now - 30 days`.

---

## 4. Approaches Considered

1. **Approach 1 — First-Class `developing_events` Table + Incremental Worker Grouping & Additive Contract v2.5 *(Selected)*:**
   - Adds `developing_events` + `news_clusters.developing_event_id` in PostgreSQL/ParadeDB, attaches clusters using both `parent_cluster_id` lineage and event-level `centroid_embedding` + entity-anchor matching, persists bilingual *"Situation So Far"* summaries, enforces two-tier sensitivity scoring + `ADMIN_API_KEY` overrides, updates `news-incident-alerts` to be event-scoped, and exposes additive Contract v2.5 endpoints.
   - *Trade-off:* Requires one Alembic migration and a worker pass, in exchange for fast indexed reads, resilient multi-day cluster attachment even if a single pairwise `parent_cluster_id` link misses, persisted synthesis, and clean operator overrides.
2. **Approach 2 — Virtual Recursive CTE Over `news_clusters.parent_cluster_id` + Lightweight Overrides *(Rejected)*:**
   - Assembles event trees at query time via `WITH RECURSIVE` without a `developing_events` table.
   - *Why rejected:* Fragile if a single Day 3 cluster misses `find_parent_cluster()` (splitting one crisis into competing events), adds read-time recursive query overhead, and cannot store synthesized bilingual *"Situation So Far"* text or event-level centroids.
3. **Approach 3 — Extending `alerts` Into Multi-Day Threads *(Ruled Out)*:**
   - Pollutes official public-safety feeds (`overlay=alerts` alongside BMD/USGS) with Tier-2 political/economic storylines and loses `NewsCluster` claim-level `[Outlet]` provenance.

---

## 5. Detailed Design

*(Items marked **[User Decision]** were chosen directly in brainstorming; items marked **[Architect Call]** are concrete engineering defaults chosen to satisfy the user's intent and can be tuned via config or during review.)*

### 5.1 Database Schema & Configuration (`News/backend`)

#### New Table: `developing_events` (Alembic `0010_developing_events.py`)
| Column | Type | Notes |
| :--- | :--- | :--- |
| `id` | `UUID` PK | Default `uuid.uuid4` |
| `status` | `String(16)` | `'developing' \| 'monitoring' \| 'resolved' \| 'archived'` (CheckConstraint) |
| `sensitivity_tier` | `String(16)` | `'crisis' \| 'trending'` (CheckConstraint) |
| `primary_category` | `String(32)` | Closed 9-category `NewsCategory` |
| `alert_category` | `String(32) \| None` | Optional `AlertCategory` (`'unrest' \| 'law_enforcement' \| 'transport' \| 'weather_cyclone' \| 'flood' \| 'earthquake' \| 'multi_hazard' \| ...`) |
| `title_en`, `title_bn` | `Text` | Overarching bilingual event title |
| `situation_summary_en`, `situation_summary_bn` | `Text` | Bilingual *"Situation So Far"* synthesis with inline `[Outlet]` tags |
| `fact_attributions` | `JSONB` | Aggregated top `FactAttribution[]` (`claim_en`, `claim_bn`, `outlet_ids`) grounded in member clusters |
| `primary_district_id` | `String(6) \| None` | FK `districts.id` (mode/primary district, or `NULL` if nationwide) |
| `affected_district_ids` | `ARRAY(Text)` | Deduplicated union of member clusters' `district_id` + `mentioned_district_ids` |
| `root_cluster_id` | `UUID \| None` | FK `news_clusters.id` (`ON DELETE SET NULL`) — earliest cluster in event |
| `latest_cluster_id` | `UUID \| None` | FK `news_clusters.id` (`ON DELETE SET NULL`) — newest cluster in event |
| `cluster_count` | `Integer` | Count of member clusters |
| `distinct_bst_days` | `Integer` | Distinct `Asia/Dhaka` (`+06:00`) dates spanned by member clusters' `event_time` |
| `unique_original_sources_count` | `Integer` | Deduplicated non-wire `outlet_id` count across all member clusters |
| `source_tier_breakdown` | `JSONB` | `{ tier1_count, tier2_count, tier3_count, unique_original_count, syndicated_duplicate_count }` |
| `max_trust_score` | `Numeric(5, 2)` | Highest `trust_score` among member clusters |
| `spotlight_score` | `Numeric(8, 2)` | Deterministic ranking score |
| `started_at` | `DateTime(tz=True)` | Earliest member `event_time` |
| `last_development_at` | `DateTime(tz=True)` | Latest member `event_time` |
| `centroid_embedding` | `Vector(1024) \| None` | Running L2-normalized mean of member `centroid_embedding`s |
| `entity_anchors` | `ARRAY(Text)` | Canonical entity/location tokens extracted across member clusters |
| `is_pinned_spotlight` | `Boolean` | Default `false` (operator pin) |
| `pinned_at` | `DateTime(tz=True) \| None` | Timestamp of manual spotlight pin for deterministic tie-breaking |
| `is_force_retired` | `Boolean` | Default `false` (prevents worker auto-reopening after operator retire) |
| `is_manual_title` | `Boolean` | Default `false` (protects operator-edited `title_*` from LLM overwrite) |
| `is_manual_summary` | `Boolean` | Default `false` (protects operator-edited `situation_summary_*` from LLM overwrite) |
| `current_revision_no` | `Integer` | Default `1`, incremented on material event update |
| `created_at`, `updated_at` | `DateTime(tz=True)` | Server defaults `func.now()` |

Indexes:
- `ix_developing_events_status_spotlight` on `(status, is_pinned_spotlight DESC, spotlight_score DESC, last_development_at DESC)`
- `ix_developing_events_last_dev` on `(last_development_at DESC)`

#### Alterations to `news_clusters`
- `developing_event_id`: `UUID | None`, `ForeignKey("developing_events.id", ondelete="SET NULL")`, indexed (`ix_news_clusters_developing_event_id`).
- `event_membership_locked`: `Boolean`, `nullable=False`, `server_default="false"` (set `True` when an operator manually attaches or detaches a cluster so automated grouping respects manual curation).

#### New Settings in `News/backend/app/config.py` **[Architect Call]**
- `ADMIN_API_KEY: str = ""` — Static bearer secret for `/api/v1/admin/news/events*`. When empty, admin endpoints fail closed with `503 ADMIN_DISABLED`; on missing/wrong bearer token, return `401 UNAUTHORIZED` (constant-time `hmac.compare_digest` check).
- `EVENT_MONITORING_AFTER_HOURS: int = 48` — Hours of quiet before `developing` transitions to `monitoring`.
- `EVENT_ARCHIVE_AFTER_DAYS: int = 14` — Days of quiet before `monitoring` transitions to `archived`.

---

### 5.2 Worker Event Grouping, Qualification, Scoring & Synthesis (`News/backend`)

New pipeline module `News/backend/app/pipeline/developing_events.py`, executed once per `run_pipeline_once()` tick in `worker.py` right after `consolidate_recent_clusters()` and before `extract_news_incident_alerts()`.

#### A. Cluster Attachment (Lineage + Event Centroid Fallback) **[Architect Call]**
Only eligible clusters (`content_type == "news"`, `is_seeded_mock == False`, `event_membership_locked == False`) within `EVENT_ARCHIVE_AFTER_DAYS` are processed:
1. **Lineage check:** If `cluster.parent_cluster_id` belongs to a cluster whose `developing_event_id` points to a non-retired, non-archived event (`status IN ('developing', 'monitoring')` and `is_force_retired == False`), attach `cluster.developing_event_id` to that event.
2. **Event-centroid & anchor fallback:** If unattached after Step 1, compare `cluster` against active (`developing` / `monitoring`) events (`last_development_at >= now - 14d`, `centroid_embedding IS NOT NULL`):
   - Compute cosine similarity between `cluster.centroid_embedding` and `event.centroid_embedding`.
   - Require **both**:
     - Geographic/reaction fit: either overlapping district (`cluster.district_id` or `mentioned_district_ids` intersects `event.affected_district_ids`) with cosine `>= 0.72`, **or** official National / Dhaka (`BD3026`) follow-up reaction with cosine `>= 0.76`.
     - Entity overlap: `>= 1` shared canonical token between `extract_entity_tokens(cluster.headline_en + cluster.headline_bn)` and `event.entity_anchors`.
   - Attach to the highest-similarity passing event.
3. **Cluster consolidation merge safety:** Update `consolidate_recent_clusters()` (`worker.py`) so if cluster `A` merges into cluster `B` and `A` carried a `developing_event_id` while `B` did not, `B` inherits `A.developing_event_id` (and `developing_events` stats/centroids are recomputed whenever any member cluster is merged or deleted).

#### B. Two-Tier Promotion Rules **[User Decision + Architect Call Thresholds]**
Unattached clusters (and connected `parent_cluster_id` components created within the last 14 days) are evaluated for promotion into a new `DevelopingEvent`:
- **Tier 1 (`sensitivity_tier = "crisis"`):**
  - *Multi-cluster crisis chain:* Connected `parent_cluster_id` component has `>= 2` clusters and at least one cluster either (a) classifies via `classify_news_incident_alert()` as `"unrest"`, `"law_enforcement"`, or `"severe"` `"transport"`, or (b) has `category == "weather_disaster"` with `trust_score >= 60.0` (or matches `_SEVERE_INCIDENT_RE` with `trust_score >= 60.0`).
  - *Single high-corroboration breaking crisis:* Immediately promote a single cluster on Day 1 if it classifies via `classify_news_incident_alert()` with `severity == "severe"` (or `category == "weather_disaster"` matching `_SEVERE_INCIDENT_RE`) **and** has `unique_original_count >= 4`, `tier1_count >= 1`, and `trust_score >= 65.0`. This ensures Day 1 of a major security incident (e.g., KNF attack on BGB) starts tracking immediately as Day 1 and absorbs Day 2+ Army operations into the same event.
- **Tier 2 (`sensitivity_tier = "trending"`):**
  - Excludes `subcategory IN ("sports", "entertainment")` (keeps politics, economy, civic, crime, education, health, other).
  - Promoted when a connected `parent_cluster_id` tree reaches **`>= 3` clusters**, spans **`>= 2` distinct `Asia/Dhaka` BST dates**, has **`>= 8` deduplicated original outlets** across all member clusters (including **`>= 3` Tier-1 outlets**), and has `max_trust_score >= 75.0`.
- **Retroactive tree attachment:** When a tree is promoted, **all** non-locked clusters in that connected `parent_cluster_id` component are assigned `developing_event_id = event.id`.

#### C. Lifecycle Transitions & Deterministic `spotlight_score` **[User Decision + Architect Call]**
Run on every non-archived `DevelopingEvent` each worker tick:
1. **Status refresh:**
   - If `is_force_retired` or manual `resolved`: keep `resolved`/`archived`.
   - Else if `(now_utc - last_development_at) > timedelta(days=EVENT_ARCHIVE_AFTER_DAYS)`: set `status = "archived"`.
   - Else if `(now_utc - last_development_at) > timedelta(hours=EVENT_MONITORING_AFTER_HOURS)`: set `status = "monitoring"`.
   - Else: set `status = "developing"`.
2. **Aggregated stats recomputation:** Recompute `root_cluster_id`, `latest_cluster_id`, `cluster_count`, `distinct_bst_days`, `unique_original_sources_count` (deduplicated across member clusters' original `NewsArticle.outlet_id`s), `source_tier_breakdown`, `max_trust_score`, `primary_district_id`, `affected_district_ids`, `started_at`, `last_development_at`, `centroid_embedding`, and `entity_anchors`.
3. **Deterministic `spotlight_score` (`status IN ('developing', 'monitoring')`):**
   - Base state & tier weight:
     - `developing` + `crisis`: `1000.0`
     - `developing` + `trending`: `500.0`
     - `monitoring` + `crisis`: `420.0`
     - `monitoring` + `trending`: `150.0`
   - Corroboration & persistence bonus:
     - `+ min(unique_original_sources_count, 40) * 3.0`
     - `+ min(tier1_count, 15) * 8.0`
     - `+ min(distinct_bst_days, 10) * 12.0`
     - `+ float(max_trust_score) * 0.5`
   - Quiet-hour decay (only after 12h quiet):
     - `- max(0.0, quiet_hours - 12.0) * 1.5`
   - **Spotlight Winner Selection:** `ORDER BY is_pinned_spotlight DESC, pinned_at DESC NULLS LAST, spotlight_score DESC, last_development_at DESC LIMIT 1`.
   - *Behavioral check:* An active `developing` crisis (`~1100+`) always outranks an active `trending` storyline (`~600+`); when a crisis enters `monitoring` (`~520+` at 48h, decaying gradually), it remains `#1` during quiet news days *"until a new event comes"* (either a new `developing` crisis at `1100+` or a major `developing` trending event once the old crisis cools).

#### D. Bilingual *"Situation So Far"* Synthesis & Fallback
- Triggered only for dirty events (`cluster_count` changed or a member cluster's `current_revision_no` increased since last synthesis), skipping `title_*` when `is_manual_title` is `True` and `situation_summary_*` when `is_manual_summary` is `True`.
- **LLM Synthesis:** Uses `build_instructor_client` on the `summarizer` task lane (honoring `LLM_PROFILE` & `DAILY_LLM_BUDGET_USD`), passing chronological `(day_number, bst_date, district_name, headline_en/bn, summary_en/bn, outlet_names)` to output:
  - `title_en`, `title_bn` (concise event-level headline, e.g., *"Bandarban Hills Security Crisis: Joint Operation After KNF Attack"*)
  - `situation_summary_en`, `situation_summary_bn` (2–4 sentences synthesizing Day 1 → latest with inline `[Outlet]` tags matching member `sources`)
  - `fact_attributions` (top 3–5 verified claims across the arc, each citing `outlet_ids` present in member clusters)
- **Deterministic Extractive Fallback:** If LLM is disabled, budget-exhausted, or errors, set `title_*` from the latest cluster headline (or root headline if single-cluster) and build `situation_summary_*` from the root cluster's opening sentence + latest cluster's opening sentence (when `cluster_count >= 2`), preserving existing `[Outlet]` tags and concatenating top `fact_attributions` from the root and latest clusters.

#### E. `news-incident-alerts` Continuity Fix (`News/backend/app/pipeline/alerts/news_extractor.py`) **[Architect Call]**
- Remove the `NewsCluster.parent_cluster_id.is_(None)` exclusion in `extract_news_incident_alerts()` for clusters that belong to a `DevelopingEvent`. (Stand-alone non-event clusters keep current behavior so unrelated follow-up noise stays filtered.)
- **Category boundary preserved:** `classify_news_incident_alert()` remains restricted to `unrest`, `law_enforcement`, and `transport` so `news-incident-alerts` does not duplicate official BMD/FFWC/USGS `weather_cyclone`/`flood`/`earthquake` feeds on `overlay=alerts`. Multi-day `weather_disaster` events are still tracked as Tier-1 `crisis` `DevelopingEvent`s in the Portal and Map spotlight surfaces.
- When a qualifying incident cluster (`unrest`, `law_enforcement`, or `transport`) has `developing_event_id` and the event's `status` is `'developing'` or `'monitoring'`:
  - Upsert a single event-scoped alert row with `external_id = f"event:{event.id}"`, using the latest qualifying cluster's severity/category, `event.title_en/bn` + latest development headline/summary, unioned `event.affected_district_ids`, deterministic **`expires_at = latest_cluster.event_time + timedelta(hours=expiry_hours)`** (48h — never `now_utc`, preventing redundant `alert_upserted` SSE churn every worker tick and letting transient `overlay=alerts` pins expire cleanly once a crisis cools into `monitoring` while `DevelopingEvent` stays sticky for 14 days), and `source_url = f"{portal_base}/events/{event.id}"`.
  - If any member cluster previously created a standalone `external_id = f"cluster:{cluster.id}"` alert under `news-incident-alerts`, mark that cluster alert expired (`is_active = False`, `expires_at = now_utc`) and emit `alert_expired` via the outbox so the Map never displays duplicate pins for the same crisis.

---

### 5.3 Contract v2.5, Public HTTP/SSE API & Operator Override API

#### Contract & Schema Files to Update
- `master_plan/contracts/news_map/news_map_integration_contract.md` (add v2.5 additive changelog + §2.8 Developing Events + §3 `/?overlay=news&event=<uuid>` deep link)
- `master_plan/contracts/news_map/types.ts`
- `master_plan/contracts/news_map/mocks/developing_events_list.json` & `mocks/developing_event_detail.json`
- `News/backend/app/schemas/map_contract.py` & `News/backend/app/schemas/portal_api.py`
- `News/portal/src/types/contract.ts` & `News/portal/src/types/trace.ts`
- `aparajeyo-bangla/src/features/news/types.ts`

#### Public Endpoints (`News/backend/app/api/events.py`, router prefix `/api/v1/news/events`)

1. **`GET /api/v1/news/events`**
   - Query params: `include_recent` (`bool`, default `false` — when `true`, returns recent `resolved`/`archived` events from the last 14 days for the `/[locale]/events` ledger), `limit` (`int 1..50`, default `20`).
   - Response (`DevelopingEventListResponse`), supporting `ETag` / `If-None-Match` (`304`) and `Cache-Control: public, max-age=30`:
     ```json
     {
       "timezone": "Asia/Dhaka",
       "generated_at": "2026-12-13T01:45:00+06:00",
       "spotlight_event": { /* DevelopingEventSummary | null */ },
       "other_active_events": [ /* DevelopingEventSummary[] ordered spotlight_score DESC */ ],
       "recent_events": [ /* DevelopingEventSummary[] (empty unless include_recent=true) */ ]
     }
     ```
   - `DevelopingEventSummary` fields (`snake_case`):
     `id`, `status` (`"developing" | "monitoring" | "resolved" | "archived"`), `sensitivity_tier` (`"crisis" | "trending"`), `is_pinned_spotlight` (`boolean`), `primary_category` (`NewsCategory`), `alert_category` (`AlertCategory | null`), `title_en`, `title_bn`, `situation_summary_en`, `situation_summary_bn`, `primary_district_id`, `primary_district_name_en`, `primary_district_name_bn`, `affected_district_ids`, `cluster_count`, `distinct_bst_days`, `unique_original_sources_count`, `source_tier_breakdown`, `max_trust_score`, `spotlight_score`, `started_at`, `started_at_epoch`, `last_development_at`, `last_development_at_epoch`, `recent_steps` (`DevelopingEventStepPreview[]` — up to 3 ordered milestone/latest steps with `cluster_id`, `step_no`, `day_number`, `bst_date`, `headline_en`, `headline_bn`, `location_precision`, `district_name_en`, `district_name_bn`, `original_sources_count`, `trust_score`), `sources` (deduplicated top `ArticleSource[]` referenced by `[Outlet]` tags in `situation_summary_*`), and `portal_url` (`"{NEWS_PORTAL_BASE_URL}/events/{id}"`).

2. **`GET /api/v1/news/events/{event_id}`**
   - Status codes: `200 OK` (`DevelopingEventDetail`), `404 EVENT_NOT_FOUND`, `400 INVALID_ID` (non-UUID). Supports `ETag` / `304`.
   - `DevelopingEventDetail` extends `DevelopingEventSummary` with:
     - `fact_attributions`: `FactAttribution[]`
     - `developments`: `DevelopingEventDevelopmentItem[]` ordered chronologically (`event_time ASC`, `created_at ASC`), where each item contains:
       - `step_no`: `number` (`1..N`)
       - `day_number`: `number` (`1..D`, BST calendar day offset from `started_at`'s BST date + 1)
       - `bst_date`: `string` (`YYYY-MM-DD` in `Asia/Dhaka`)
       - `cluster`: `NewsPinDetail` (includes `id`, `headline_en/bn`, `summary_en/bn`, `location_precision`, `district_id`, `district_name_en/bn`, `upazila_id`, `upazila_name_en/bn`, `locality_name_en/bn`, `resolved_landmark`, `coordinates: [lng, lat] | null`, `event_time`, `event_time_epoch`, `trust_score`, `source_tier_breakdown`, `fact_attributions`, `sources`, `portal_url`).

3. **`GET /api/v1/news/clusters/{cluster_id}/trace` (Additive Extension)**
   - Add optional nullable `developing_event: RelatedDevelopingEventSummary | null` (`{ id, status, sensitivity_tier, title_en, title_bn, cluster_count, distinct_bst_days }`) to `ClusterTraceResponse`.

4. **SSE Stream (`GET /api/v1/events/stream`, `News/backend/app/api/stream.py`)**
   - On `news:breaking` (and new optional channel `events:developing`), emit:
     - `event: developing_event_upserted` — `data` is `DevelopingEventSummary` (emitted whenever a `DevelopingEvent` is created, gets a new cluster, changes spotlight/status, or receives an operator override).
     - `event: developing_event_retired` — `data` is `{ "id": "<uuid>", "status": "resolved" | "archived" }`.
   - Reuses `RealtimeOutbox` (`pg_notify` + `Last-Event-ID` replay) identically to `cluster_upserted` / `alert_upserted`.

#### Operator Override Endpoints (`News/backend/app/api/admin_events.py`, prefix `/api/v1/admin/news/events`)
Protected by `Authorization: Bearer <ADMIN_API_KEY>`:
- **`POST /api/v1/admin/news/events`**: Create/promote a `DevelopingEvent` manually from `{ cluster_ids: UUID[], sensitivity_tier: "crisis" | "trending", is_pinned_spotlight?: bool, title_en?: str, title_bn?: str, situation_summary_en?: str, situation_summary_bn?: str }`. Locks membership (`event_membership_locked = True`) on the provided clusters, recomputes stats, updates incident alert if `crisis`, and emits `developing_event_upserted`.
- **`PATCH /api/v1/admin/news/events/{event_id}`**: Partial override `{ is_pinned_spotlight?: bool, status?: "developing" | "monitoring" | "resolved" | "archived", is_force_retired?: bool, sensitivity_tier?: "crisis" | "trending", title_en?: str | null, title_bn?: str | null, situation_summary_en?: str | null, situation_summary_bn?: str | null, attach_cluster_ids?: UUID[], detach_cluster_ids?: UUID[] }`. Setting `is_pinned_spotlight = true` clears `is_pinned_spotlight` on any previously pinned event (at most one pinned spotlight at a time, or latest `pinned_at` wins), sets `pinned_at = now_utc`, and emits SSE updates. Setting `title_*` or `situation_summary_*` to `null` clears the manual lock so LLM synthesis resumes on next tick.

---

### 5.4 News Portal UI (`News/portal` — User-Selected Option A)

All components follow `News/DESIGN.md` strictly: **Heading-First** (never place kickers/eyebrows above headings), **flat archival broadsheet** (`#fcfbf8` on `#f5f2eb`, crisp `1px solid #d6cfc0` rules, **zero box-shadows**), sharp `0px` radius on `border-t-2` plates (`#b93224` vermilion for `crisis`, `#165b9e` cobalt for `trending`), `max-w-[68ch]` `1.75` line-height prose, and clickable `[Outlet]` citations.

1. **Homepage Top Broadsheet Dossier Band (`DevelopingEventSpotlightBand.tsx` in `/[locale]/page.tsx`):**
   - Rendered above `LeadDispatchCarousel` on the default briefing when `spotlight_event !== null`.
   - **Heading first:** `h2` (`font-editorial`, `title_bn` / `title_en`).
   - **Metadata row below heading:** Status + Tier pill (`Sensitive Crisis · Developing` / `Monitoring` or `Major Storyline`), `Day X`, total sources & Tier-1 count, max trust score (`tabular-nums`), and affected district summary.
   - **Situation So Far:** Bilingual synthesized summary (`max-w-[68ch]`) with clickable `[Outlet]` links (reusing the `AttributedSummary` citation-linking pattern).
   - **3-Step Progression Strip:** Hairline-divided 3-column horizontal strip (`recent_steps`) showing Day/Date, concise step headline linking to `/[locale]/cluster/[cluster_id]`, and outlet count.
   - **Action Bar:** Primary forest button **Open Full Event Dossier →** (`/[locale]/events/[id]`), outline **Track on Aparajeyo Map →** (`buildEventMapDeepLink(event)` → `{MAP_BASE_URL}/?overlay=news&event={id}`), and an interactive **"Other Developing Events (N) ▾"** dropdown switcher (allowing instant preview swap among `other_active_events` or jump to `/[locale]/events`).
   - Note: `LeadDispatchCarousel` underneath remains intact (`usedIds` does **not** strip individual clusters out of the daily feed, or optionally marks them as part of the active event so daily cluster inspection stays available).

2. **Dedicated Multi-Day Event Dossier Page (`/[locale]/events/[id]/page.tsx` + `/events/[id]` redirect):**
   - Top breadcrumb back to `/[locale]` and `/[locale]/events`, **Track on Aparajeyo Map →** button, and event switcher bar if multiple active events exist.
   - Event Masthead (`h1` first, status/tier/days/districts/trust metadata underneath), **Situation So Far** dossier plate with interactive `ClaimEvidenceDrawer`-style evidence inspection, affected districts + source-tier bar in the right rail, and a full **Day-by-Day Chronological Progression Ledger** grouped by `bst_date` (`Day 1`, `Day 2`, … `Day N`) where each step shows BST time, location precision & district, headline, summary with `[Outlet]` links, trust badge, and **Inspect Cluster Traceback →** (`/[locale]/cluster/[id]`) + **View Step on Map →**.

3. **All Developing Events Ledger (`/[locale]/events/page.tsx` + `/events` redirect):**
   - Lists the active spotlight, all concurrent `other_active_events`, and recent `resolved`/`archived` events (14d), filterable by `crisis` vs `trending`.

4. **Cluster Traceback Context Banner (`/[locale]/cluster/[id]/page.tsx`):**
   - When `ClusterTraceResponse.developing_event !== null`, renders a compact flat archival bar above the dossier linking to `/[locale]/events/[developing_event.id]` (*"Part of a N-day Developing Event: <Title> · View full timeline →"*).

5. **Map Deep-Link Helper (`News/portal/src/lib/mapLink.ts`):**
   - Add `buildEventMapDeepLink(eventId: string, bstDate?: string)`: returns `{MAP_BASE_URL}/?overlay=news&event={eventId}` (plus `&date={bstDate}` if targeting a specific day).

---

### 5.5 Aparajeyo Map UI (`aparajeyo-bangla` — Recommended HUD Spotlight + Event Story Mode)

All Map UI uses the existing Map HUD v2 primitives (`HudSurface`, `useMapStore`, MapLibre GL layers, and `src/features/news/` SDK) with zero cross-repo React imports.

1. **Always-On Sync, SDK & Mock Fallbacks (`src/features/news/`, `useDevelopingEventsSync.ts`, `src/data/mockData.ts`) [Architect Call]:**
   - Add `getDevelopingEvents()` and `getDevelopingEventDetail(id)` with 64-entry ETag LRU caching in `newsService.ts`.
   - Create an always-mounted sync hook `useDevelopingEventsSync.ts` (mirroring `useAlertsSync.ts`, independent of `useNewsPinsSync.ts` which only activates on `lens === 'news'`) that fetches `GET /api/v1/news/events` on Map mount and subscribes to `channels=events:developing` for `developing_event_upserted` and `developing_event_retired` SSE updates. That way, default `lens = 'map'` landing users see the spotlight immediately without having to switch to `news` first.
   - Add realistic bilingual Bandarban/CHT 3-day mock fixtures in `mockData.ts` when `NEXT_PUBLIC_NEWS_API_BASE_URL` is unset so standalone Map builds/tests work offline.

2. **Store, URL State & Lifecycle Interaction Rules (`src/store/useMapStore.ts`, `src/lib/mapUrlState.ts`) [Architect Call]:**
   - Add state: `developingEvents: { spotlight: DevelopingEventSummary | null; others: DevelopingEventSummary[] }`, `activeDevelopingEventId: string | null`, `activeDevelopingEventDetail: DevelopingEventDetail | null`, `selectedEventBstDate: string | null` (`null` = All Days), `selectedEventStepId: string | null`.
   - Actions: `enterDevelopingEvent(id, bstDate?)` (switches `lens` to `'news'`, clears `selectedNewsPinId` / `selectedFoodPinId` / `selectedAlertId` / `panel.open`, fetches detail, sets `activeDevelopingEventId`), `exitDevelopingEvent()`, `setEventDayFilter(bstDate | null)`, `selectEventStep(clusterId)`.
   - **Exit & Mutual-Exclusion Rules:** `DevelopingEventDrawer` shares the single right-hand drawer slot in `MapHudV2` (`isAnyDrawerOpen` includes `activeDevelopingEventId !== null` for `computeV2PanelInsets`, `computeV2MapPadding`, `Escape` key handling, and `popstate`). Switching `lens` away from `'news'` (to `'map'` or `'food'`) or opening a district (`DistrictPanelV2`), food place (`PlacePanelV2`), or alert (`AlertDetailDrawer`) automatically calls `exitDevelopingEvent()` and restores `NewsTimeBar`. While Event Story Mode is active, background `'news-pins'` are dimmed and non-interactive until the user exits Event Mode.
   - URL sync: Support `?event=<uuid>` (plus optional `&eday=YYYY-MM-DD`) in both v2 URL serialization (`?lens=news&event=...`) and legacy Portal deep links (`/?overlay=news&event=...`). When `event=<uuid>` is parsed, automatically enter **Event Story Mode**.

3. **HUD Spotlight Visibility & Deduplication (`DevelopingEventBanner.tsx` in `MapHudV2.tsx`) [Architect Call]:**
   - Renders inside `MapHudV2`'s top HUD stack (below `CriticalAlertBanner`) whenever `developingEvents.spotlight !== null`, `activeDevelopingEventId === null`, and **`lens === 'map' || lens === 'news'`** (hidden on `lens === 'food'` so Food filter strips stay uncluttered; clicking "Track Event" on `map` enters `news` + Event Story Mode).
   - **Deduplication rule:** On `CriticalAlertBanner.tsx`, if `DevelopingEventBanner` is visible (i.e. `lens !== 'food'` and `developingEvents.spotlight !== null`) and `escalatedOfficial?.leadAlert.external_id === "event:" + developingEvents.spotlight.id` (or `source_url` ends with `/events/${developingEvents.spotlight.id}`), suppress the duplicate `CriticalAlertBanner` so the user never sees two competing banners for the same Bandarban crisis. If `lens === 'food'` and `CriticalAlertBanner` is shown for an `event:<uuid>` alert, clicking **"View"** on it calls `enterDevelopingEvent(eventId)`.
   - Displays sensitivity badge, bilingual event title, `Day N · X Updates`, **"Track Event"** button, and **"Other (N) ▾"** switcher listing `other_active_events`.

4. **Multi-Day MapLibre Layer (`src/components/map/layers/developingEvent.ts` + `useDevelopingEventLayer.ts`):**
   - While `activeDevelopingEventDetail !== null`:
     - Builds a GeoJSON `FeatureCollection` from all `developments` where `cluster.coordinates !== null` (filtered by `selectedEventBstDate` when a specific day is picked, or **all days simultaneously** when `null`), carrying `step_no`, `day_number`, `bst_date`, `location_precision`, `category`, `headline_en/bn`, and `trust_score`.
     - Plots numbered chronological step markers (`1`, `2`, `3`…) above a dashed chronological trajectory `LineString` connecting consecutive distinct localized coordinates (only when `>= 2` distinct coordinates exist).
     - Highlights `affected_district_ids` on the 64-district polygon source via feature state / filter, and dims regular `'news-pins'` opacity (and disables click hits on `'news-pins'`) while Event Story Mode is active so the multi-day story reads clearly.
     - Automatically calls `map.fitBounds` around the event's localized pins (or affected district polygons if pins share a point) with HUD/drawer padding on entry.

5. **Bottom Event Day Stepper & Right Event Timeline Drawer:**
   - **`DevelopingEventStepper.tsx`:** Replaces `NewsTimeBar` at the bottom while `activeDevelopingEventId !== null` — displays `All Days (N)` pill + one pill per active BST day (`Day 1 · Apr 2`, `Day 2 · Apr 3`, …) + **`Exit Event Mode`** button (which restores the regular `NewsTimeBar` 24h scrubber).
   - **`DevelopingEventDrawer.tsx`:** Right-hand drawer (same slot/width/mobile-sheet detent pattern as `NewsPinDrawer`) showing:
     - Bilingual headline, sensitivity/status badge, event switcher dropdown, *"Situation So Far"* with clickable `[Outlet]` links, and **"Open Full Dossier on Portal ↗"** (`portal_url`).
     - Scrollable chronological step list (`Day 1 → Day N`). `National`-precision items (e.g., Dhaka ISPR briefing) render with a clear `National` badge in the timeline **without** creating any fake Dhaka map pin.
     - **Inline step inspection [Architect Call]:** Clicking a localized step marker or step row selects `selectedEventStepId`, pans/flies the camera to its coordinates (if localized), and expands its **inline source & claim evidence card directly inside `DevelopingEventDrawer`** (with clickable `[Outlet]` links and a link to Portal `/cluster/[id]`), **never** opening `NewsPinDrawer` or overwriting `?event=` URL state.

---

## 6. What Is Left to the Builder

- Exact SQL query structure, helper functions, and transaction boundaries inside `News/backend/app/pipeline/developing_events.py` and `News/backend/app/api/events.py`.
- Exact LLM prompt wording for *"Situation So Far"* synthesis (within the strict zero-fabrication `[Outlet]` citation schema).
- Exact selection heuristic for the 3-item `recent_steps` preview when `cluster_count > 3` (e.g., `root` + highest-trust midpoint + `latest`).
- Responsive Tailwind breakpoints, mobile bottom-sheet detents in `aparajeyo-bangla`, and exact Lucide icon choices.
- Unit, integration, contract-parity, and Playwright E2E test scaffolding across `News/backend`, `News/portal`, and `aparajeyo-bangla`.

---

## 7. v2.6 Implementation Alignment Addendum

The shipped v2.6 implementation aligns this design spec with `PRODUCT.md`, `DESIGN.md`, and cross-repo contract parity as follows:

1. **Equal-Weight Scope Model Replacing Outlet-Tier Gates:** All outlet-tier fields (`tier1_count`, `tier2_count`, `tier3_count`, `source_tier_breakdown`, `max_trust_score`, `trust_score`) were replaced across schemas, APIs, pipeline thresholds, and UI by the equal-weight scope model: `coverage_breakdown` (`international_count`, `national_count`, `local_count`, `unique_original_count`, `syndicated_duplicate_count`) and breadth-aware `corroboration_index` / `max_corroboration_index`. Qualification and `spotlight_score` rely on `unique_original_count`, `corroboration_index`, and multi-day persistence rather than outlet tier weights.
2. **2-Column Spotlight Band Layout (`DevelopingEventSpotlightBand`):** On `/[locale]`, the Spotlight Band renders a 2-column broadsheet body below the Heading-First masthead and metadata strip: `Situation So Far` prose with inline `[Outlet]` citation peek on the left, paired with a vertical `recent_steps` milestone timeline rail on the right (instead of a 3-column horizontal step strip).
3. **Multi-Hop `thread_clusters` on `ClusterTraceResponse`:** `GET /api/v1/news/clusters/{cluster_id}/trace` returns `thread_clusters: RelatedClusterSummary[]` (chronologically ordered connected story thread traversed across `parent_cluster_id` lineage and `developing_event_id` siblings, empty `[]` for standalone clusters) alongside `parent_cluster` and `followup_clusters`. `StoryDossierWorkbench` renders the full chronological thread with the current cluster highlighted in place, falling back to 1-hop `parent_cluster` + `followup_clusters` when `thread_clusters` is empty.
4. **Deferred Event-Level Verbatim Quote Drawer on `DevelopingEventDetail`:** `DevelopingEventSituationPlate` on `/[locale]/events/[id]` links `[Outlet]` citation chips to the active outlet's original article metadata and filters `fact_attributions` claims inline; full verbatim `ClaimEvidenceDrawer` quote inspection remains scoped to each step's cluster traceback dossier (`/[locale]/cluster/[id]`).
