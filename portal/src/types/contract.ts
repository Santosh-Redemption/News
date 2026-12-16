/**
 * Aparajeyo: News <-> Map Integration Contract Types (v2.6)
 *
 * Zero-dependency TypeScript types shared across Product A (News API)
 * and Product B (Interactive Map). All JSON payloads use snake_case.
 */

export type NewsCategory =
  | "transport"
  | "weather_disaster"
  | "civic"
  | "crime"
  | "economy"
  | "politics"
  | "health"
  | "education"
  | "other";

export type LocalizedPrecision = "Exact" | "Upazila" | "District-wide";
export type LocationPrecision = LocalizedPrecision | "National";

export type EventTimeConfidence = "high" | "medium" | "fallback";
export type OutletScope = "international" | "national" | "local";
export type AlertPriorityTier = 1 | 2 | 3;
export type LanguageCode = "bn" | "en";

/** GeoJSON Point coordinates in [longitude, latitude] (SRID 4326). */
export type LngLat = [number, number];

/* -------------------------------------------------------------------------- */
/* 1. GET /api/v1/pins?overlay=news&date=YYYY-MM-DD&mode=day_slice            */
/* -------------------------------------------------------------------------- */

export interface NewsPinProperties {
  /** Cluster UUID v4 (matches top-level Feature.id). */
  id: string;
  /** Constant discriminator so Travel overlay can distinguish News alerts from Travel POIs. */
  pin_type: "news";
  /** 6-char HDX COD-AB ADM2_PCODE (e.g. "BD3026"). */
  district_id: string;
  /** 10-char HDX COD-AB ADM3_PCODE (e.g. "BD30930047") when resolved to Upazila/Exact, else null. */
  upazila_id: string | null;
  location_precision: LocalizedPrecision;
  /** Equal-weight, breadth-aware Corroboration Index (0-100). */
  corroboration_index: number;
  category: NewsCategory;
  is_travel_alert: boolean;
  /** ISO 8601 timestamp in Asia/Dhaka (+06:00). */
  event_time: string;
  /** Unix timestamp in seconds for 60fps WebGL opacity interpolation. */
  event_time_epoch: number;
  headline_en: string;
  headline_bn: string;
}

export interface NewsPinFeature {
  type: "Feature";
  /** Cluster UUID v4 (required for MapLibre feature-state). */
  id: string;
  geometry: {
    type: "Point";
    coordinates: LngLat;
  };
  properties: NewsPinProperties;
}

export interface NewsDaySliceMetadata {
  overlay: "news";
  /** Requested BST date (YYYY-MM-DD). */
  date: string;
  timezone: "Asia/Dhaka";
  window_default_minutes: number;
  decay_tail_minutes: number;
  /** Unix epoch (seconds) of the 2-hour lookback start (22:00 BST of date - 1). */
  lookback_start_epoch: number;
}

export interface NewsDaySliceFeatureCollection {
  type: "FeatureCollection";
  metadata: NewsDaySliceMetadata;
  features: NewsPinFeature[];
}

/* -------------------------------------------------------------------------- */
/* 2. GET /api/v1/pins/news/:id                                               */
/* -------------------------------------------------------------------------- */

export interface CoverageBreakdown {
  international_count: number;
  national_count: number;
  local_count: number;
  unique_original_count: number;
  syndicated_duplicate_count: number;
}

export interface FactAttribution {
  claim_en: string;
  claim_bn: string;
  /** References ArticleSource.outlet_id slugs in the sibling `sources` array. */
  outlet_ids: string[];
}

export interface ArticleSource {
  outlet_id: string;
  outlet_name_en: string;
  outlet_name_bn: string;
  outlet_scope: OutletScope;
  language: LanguageCode;
  is_wire_duplicate: boolean;
  title: string;
  url: string;
  /** ISO 8601 timestamp in Asia/Dhaka (+06:00). */
  published_time: string;
}

export interface NewsPinDetail {
  id: string;
  pin_type: "news";
  district_id: string | null;
  district_name_en: string | null;
  district_name_bn: string | null;
  upazila_id: string | null;
  upazila_name_en: string | null;
  upazila_name_bn: string | null;
  /** Optional sub-upazila locality such as metro thana or union (v2.1). */
  locality_name_en?: string | null;
  locality_name_bn?: string | null;
  location_precision: LocationPrecision;
  resolved_landmark: string | null;
  /** null when location_precision === "National". */
  coordinates: LngLat | null;
  category: NewsCategory;
  /** Optional display-only finer topic slug supplementing closed NewsCategory (v2.1). */
  subcategory?: string | null;
  is_travel_alert: boolean;
  event_time: string;
  event_time_epoch: number;
  event_time_confidence: EventTimeConfidence;
  /** Optional verbatim time/date phrase from source text supporting event_time (v2.1). */
  event_time_evidence?: string | null;
  published_time: string;
  headline_en: string;
  headline_bn: string;
  summary_en: string;
  summary_bn: string;
  corroboration_index: number;
  coverage_breakdown: CoverageBreakdown;
  fact_attributions: FactAttribution[];
  sources: ArticleSource[];
  /** Canonical link to this cluster on Product A's Standalone News Portal. */
  portal_url: string;
  developing_event_id?: string | null;
  developing_event_title_en?: string | null;
  developing_event_title_bn?: string | null;
}

/* -------------------------------------------------------------------------- */
/* 3. GET /api/v1/news/clusters (National Banner, Archive & Local-Only Feed)  */
/* -------------------------------------------------------------------------- */

export interface NewsClusterListQueryParams {
  precision?: LocationPrecision;
  /** YYYY-MM-DD (Asia/Dhaka). */
  date?: string;
  division_id?: string;
  district_id?: string;
  category?: NewsCategory;
  /** Minimum Corroboration Index (0-100). */
  min_corroboration?: number;
  /** When true, returns only clusters covered exclusively by local/district outlets. */
  local_only?: boolean;
  q?: string;
  limit?: number;
  cursor?: string;
}

export interface NewsClusterListResponse {
  date: string;
  timezone: "Asia/Dhaka";
  total_count: number;
  next_cursor: string | null;
  items: NewsPinDetail[];
}

/* -------------------------------------------------------------------------- */
/* 4. GET /api/v1/events/stream (SSE Events)                                  */
/* -------------------------------------------------------------------------- */

/**
 * Payload for SSE `cluster_removed`: emitted on merge, retraction,
 * localized->National transition, or BST event_time date change (referencing the old date).
 */
export interface ClusterRemovedPayload {
  id: string;
  merged_into_id: string | null;
  date: string;
}

export type NewsSseEvent =
  | { event: "cluster_upserted"; data: NewsPinFeature }
  | { event: "national_cluster_upserted"; data: NewsPinDetail }
  | { event: "cluster_removed"; data: ClusterRemovedPayload };

/* -------------------------------------------------------------------------- */
/* 5. Standard Error Response                                                 */
/* -------------------------------------------------------------------------- */

export interface ApiErrorResponse {
  error: {
    code:
      | "INVALID_DATE"
      | "INVALID_ID"
      | "INVALID_PARAMETER"
      | "CLUSTER_NOT_FOUND"
      | "ALERT_NOT_FOUND"
      | "EVENT_NOT_FOUND"
      | "RATE_LIMITED"
      | "INTERNAL_ERROR"
      | string;
    message: string;
    details?: Record<string, unknown>;
  };
}

/* -------------------------------------------------------------------------- */
/* 6. Shared Canonical Geo Lookup (geo_codes.json)                            */
/* -------------------------------------------------------------------------- */

export interface GeoDivision {
  /** 4-char HDX COD-AB ADM1_PCODE (e.g. "BD30"). */
  id: string;
  name_en: string;
  name_bn: string;
  centroid: LngLat;
}

export interface GeoDistrict {
  /** 6-char HDX COD-AB ADM2_PCODE (e.g. "BD3026"). */
  id: string;
  division_id: string;
  name_en: string;
  name_bn: string;
  /** HDX COD-AB polygon center. */
  centroid: LngLat;
  /** District Commissioner (DC) office coordinate from nuhil/bangladesh-geocode. */
  dc_office_coordinates: LngLat;
  area_sqkm: number;
}

export interface GeoUpazila {
  /** 10-char HDX COD-AB ADM3_PCODE (e.g. "BD30930047" or "BD30262500"). */
  id: string;
  district_id: string;
  division_id: string;
  type: "upazila" | "city_corporation";
  name_en: string;
  name_bn: string;
  centroid: LngLat;
  area_sqkm: number;
}

export interface GeoCodesFile {
  metadata: {
    standard: string;
    version: string;
    enrichment_source: string;
    srid: 4326;
    coordinate_order: "[longitude, latitude]";
    counts: {
      divisions: number;
      districts: number;
      upazilas: number;
      city_corporations: number;
      adm3_total: number;
    };
  };
  divisions: GeoDivision[];
  districts: GeoDistrict[];
  upazilas: GeoUpazila[];
}

/* -------------------------------------------------------------------------- */
/* 7. Official Public-Safety Alerts (v2.2 — Additive)                         */
/* -------------------------------------------------------------------------- */

export type AlertCategory =
  | "weather_cyclone"
  | "flood"
  | "earthquake"
  | "agriculture"
  | "health"
  | "cyber"
  | "power"
  | "transport"
  | "fact_check"
  | "unrest"
  | "law_enforcement"
  | "multi_hazard";

export type AlertSeverity = "extreme" | "severe" | "moderate" | "minor";
export type AlertUrgency = "immediate" | "expected" | "future" | "past" | "unknown";
export type AlertCertainty =
  | "observed"
  | "likely"
  | "possible"
  | "unlikely"
  | "unknown";
export type AlertLocationPrecision = "Exact" | "District-wide" | "National";

export interface AlertPinProperties {
  id: string;
  pin_type: "alert";
  source_id: string;
  agency_en: string;
  agency_bn: string;
  alert_category: AlertCategory;
  severity: AlertSeverity;
  urgency: AlertUrgency;
  certainty: AlertCertainty;
  is_high_priority: boolean;
  priority_tier: AlertPriorityTier;
  district_id: string | null;
  affected_district_ids: string[];
  location_precision: AlertLocationPrecision;
  /** ISO 8601 timestamp in Asia/Dhaka (+06:00). */
  issued_at: string;
  issued_at_epoch: number;
  expires_at: string | null;
  headline_en: string;
  headline_bn: string;
}

export interface AlertPinFeature {
  type: "Feature";
  id: string;
  geometry: {
    type: "Point";
    coordinates: LngLat;
  };
  properties: AlertPinProperties;
}

export interface AlertOverlayMetadata {
  overlay: "alerts";
  timezone: "Asia/Dhaka";
  high_priority_only: boolean;
  total_count: number;
}

export interface AlertOverlayFeatureCollection {
  type: "FeatureCollection";
  metadata: AlertOverlayMetadata;
  features: AlertPinFeature[];
}

export interface AlertDetail {
  id: string;
  pin_type: "alert";
  source_id: string;
  external_id: string;
  source_name_en: string;
  source_name_bn: string;
  agency_en: string;
  agency_bn: string;
  domain: string;
  priority_tier: AlertPriorityTier;
  alert_category: AlertCategory;
  severity: AlertSeverity;
  urgency: AlertUrgency;
  certainty: AlertCertainty;
  is_high_priority: boolean;
  headline_en: string;
  headline_bn: string;
  summary_en: string;
  summary_bn: string;
  instruction_en: string | null;
  instruction_bn: string | null;
  source_url: string | null;
  primary_district_id: string | null;
  affected_district_ids: string[];
  location_precision: AlertLocationPrecision;
  coordinates: LngLat | null;
  issued_at: string;
  issued_at_epoch: number;
  expires_at: string | null;
  is_active: boolean;
  updated_at: string;
}

export interface AlertListResponse {
  timezone: "Asia/Dhaka";
  total_count: number;
  items: AlertDetail[];
}

export interface AlertUpsertedPayload {
  id: string;
  source_id: string;
  external_id: string;
  alert_category: AlertCategory;
  severity: AlertSeverity;
  urgency: AlertUrgency;
  certainty: AlertCertainty;
  is_high_priority: boolean;
  headline_en: string;
  headline_bn: string;
  summary_en: string;
  summary_bn: string;
  instruction_en: string | null;
  instruction_bn: string | null;
  source_url: string | null;
  district_id: string | null;
  affected_district_ids: string[];
  location_precision: AlertLocationPrecision;
  coordinates: LngLat | null;
  issued_at: string;
  expires_at: string | null;
  is_active: boolean;
}

export interface AlertExpiredPayload {
  id: string;
  source_id: string;
  alert_category: AlertCategory;
  severity: AlertSeverity;
  is_high_priority: boolean;
  district_id: string | null;
}

export type AlertSseEvent =
  | { event: "alert_upserted"; data: AlertUpsertedPayload }
  | { event: "alert_expired"; data: AlertExpiredPayload };

export type PlatformSseEvent =
  | NewsSseEvent
  | AlertSseEvent
  | DevelopingEventSseEvent;

/* -------------------------------------------------------------------------- */
/* 8. Cluster Search (v2.4 — Additive)                                        */
/* -------------------------------------------------------------------------- */

export type NewsSearchSort = "relevance" | "recent";

export type NewsSearchRetrievalMode =
  /** Default Azure deployment: pre-filtered ParadeDB BM25 + pg_trgm + Gazetteer/Outlet RRF. */
  | "lexical_hybrid"
  /** SQL RRF plus external BAAI/bge-m3 embedding sidecar (title + body centroids). */
  | "dense_hybrid"
  /** External embedder configured but timed out/errored, or date window past 30d vector retention. */
  | "lexical_fallback";

export interface NewsSearchQueryParams {
  /** Required. 1-200 characters after trimming. Bangla script, English, or Banglish. */
  q: string;
  /** Optional secondary bilingual/expanded query from the Planner (1-200 chars). */
  q_alt?: string;
  /** Language hint for q. Product A auto-detects when omitted. All bilingual columns are searched. */
  lang?: LanguageCode;
  /** 4-char HDX COD-AB ADM1_PCODE (e.g. "BD60"). */
  division_id?: string;
  /** 6-char HDX COD-AB ADM2_PCODE (e.g. "BD3026"). */
  district_id?: string;
  /** Match mentioned_district_ids in addition to primary district_id. Default: true. */
  include_mentioned_districts?: boolean;
  /** 10-char HDX COD-AB ADM3_PCODE. Must lie in district_id/division_id when combined. */
  upazila_id?: string;
  /** Comma-separated NewsCategory values (OR). */
  category?: string;
  /** YYYY-MM-DD (Asia/Dhaka), inclusive, compared with the BST date of event_time. */
  from?: string;
  /** YYYY-MM-DD (Asia/Dhaka), inclusive, not later than today (BST). to - from <= 29 days. */
  to?: string;
  /** Comma-separated LocationPrecision values. Default: all four. */
  precision?: string;
  /** Minimum Corroboration Index (0-100). */
  min_corroboration?: number;
  /** When true, returns only travel-alert clusters (roadblocks, bridge/ferry/rail disruptions). */
  travel_alerts_only?: boolean;
  /** When true, includes fact_attributions on each item. Default: false. */
  include_claims?: boolean;
  /** Ordering mode. Default: "relevance". */
  sort?: NewsSearchSort;
  /** Plain decimal integer, 1-10. Default: 5. */
  limit?: number;
}

/** The request after normalization and defaults, echoed in the response. */
export interface NewsSearchEcho {
  /** Normalized q (via normalize_bangla). */
  q: string;
  /** Normalized q_alt, or null when omitted. */
  q_alt: string | null;
  /** Effective language (sent or auto-detected). */
  lang: LanguageCode;
  division_id: string | null;
  district_id: string | null;
  include_mentioned_districts: boolean;
  upazila_id: string | null;
  category: NewsCategory[];
  /** Resolved YYYY-MM-DD (Asia/Dhaka). */
  from: string;
  /** Resolved YYYY-MM-DD (Asia/Dhaka). */
  to: string;
  precision: LocationPrecision[];
  min_corroboration: number | null;
  travel_alerts_only: boolean;
  include_claims: boolean;
  sort: NewsSearchSort;
  limit: number;
}

/**
 * One search result: NewsPinDetail parity (original non-wire sources[] only),
 * with fact_attributions omitted unless include_claims=true, plus RRF score
 * and cluster_languages.
 */
export interface NewsSearchItem extends Omit<NewsPinDetail, "fact_attributions"> {
  /** Included only when include_claims=true; omitted by default. */
  fact_attributions?: FactAttribution[];
  /** Sorted unique ISO language codes of original articles in the cluster. */
  cluster_languages: LanguageCode[];
  /** Reciprocal Rank Fusion score (k=60). Compare only within one response. */
  score: number;
}

/**
 * Response body for GET /api/v1/news/search.
 * Execution timestamp is returned in the `X-Query-Time` (ISO 8601 +06:00) and
 * standard HTTP `Date` headers so body-hashed `ETag` / `304 Not Modified` works.
 */
export interface NewsSearchResponse {
  query: NewsSearchEcho;
  timezone: "Asia/Dhaka";
  retrieval_mode: NewsSearchRetrievalMode;
  /** Number of items in this response (equals items.length), not total corpus matches. */
  total_count: number;
  items: NewsSearchItem[];
}

/** Closed set of error codes returned by GET /api/v1/news/search. */
export type NewsSearchErrorCode =
  | "INVALID_DATE"
  | "INVALID_PARAMETER"
  /** Optional, only if Product A enables route rate-limiting. */
  | "RATE_LIMITED"
  | "INTERNAL_ERROR";

export interface NewsSearchErrorDetails {
  field?: keyof NewsSearchQueryParams | "date_range";
  reason?:
    | "missing"
    | "blank"
    | "too_long"
    | "invalid_format"
    | "future_date"
    | "date_range_inverted"
    | "date_range_exceeded"
    | "unknown_division"
    | "unknown_district"
    | "unknown_upazila"
    | "geo_hierarchy_mismatch"
    | "invalid_enum"
    | "out_of_range";
  retry_after_s?: number;
}

/* -------------------------------------------------------------------------- */
/* 9. Developing Events (v2.5 — Additive)                                     */
/* -------------------------------------------------------------------------- */

export type DevelopingEventStatus =
  | "developing"
  | "monitoring"
  | "resolved"
  | "archived";

export type DevelopingEventTier = "crisis" | "trending";

export interface DevelopingEventStepPreview {
  cluster_id: string;
  step_no: number;
  day_number: number;
  /** YYYY-MM-DD in Asia/Dhaka (+06:00). */
  bst_date: string;
  headline_en: string;
  headline_bn: string;
  location_precision: LocationPrecision;
  district_name_en: string | null;
  district_name_bn: string | null;
  original_sources_count: number;
  corroboration_index: number;
}

export interface DevelopingEventSummary {
  id: string;
  status: DevelopingEventStatus;
  sensitivity_tier: DevelopingEventTier;
  is_pinned_spotlight: boolean;
  primary_category: NewsCategory;
  alert_category: AlertCategory | null;
  title_en: string;
  title_bn: string;
  situation_summary_en: string;
  situation_summary_bn: string;
  primary_district_id: string | null;
  primary_district_name_en: string | null;
  primary_district_name_bn: string | null;
  affected_district_ids: string[];
  cluster_count: number;
  distinct_bst_days: number;
  unique_original_sources_count: number;
  coverage_breakdown: CoverageBreakdown;
  max_corroboration_index: number;
  spotlight_score: number;
  /** ISO 8601 timestamp in Asia/Dhaka (+06:00). */
  started_at: string;
  started_at_epoch: number;
  /** ISO 8601 timestamp in Asia/Dhaka (+06:00). */
  last_development_at: string;
  last_development_at_epoch: number;
  /** Up to 3 ordered milestone/latest steps. */
  recent_steps: DevelopingEventStepPreview[];
  /** Deduplicated top original sources referenced by [Outlet] tags in situation_summary_*. */
  sources: ArticleSource[];
  portal_url: string;
}

export interface DevelopingEventListResponse {
  timezone: "Asia/Dhaka";
  /** ISO 8601 timestamp in Asia/Dhaka (+06:00). */
  generated_at: string;
  spotlight_event: DevelopingEventSummary | null;
  other_active_events: DevelopingEventSummary[];
  recent_events: DevelopingEventSummary[];
}

export interface DevelopingEventDevelopmentItem {
  step_no: number;
  day_number: number;
  /** YYYY-MM-DD in Asia/Dhaka (+06:00). */
  bst_date: string;
  cluster: NewsPinDetail;
}

export interface DevelopingEventDetail extends DevelopingEventSummary {
  fact_attributions: FactAttribution[];
  developments: DevelopingEventDevelopmentItem[];
}

export interface RelatedDevelopingEventSummary {
  id: string;
  status: DevelopingEventStatus;
  sensitivity_tier: DevelopingEventTier;
  title_en: string;
  title_bn: string;
  cluster_count: number;
  distinct_bst_days: number;
}

export interface DevelopingEventRetiredPayload {
  id: string;
  status: "resolved" | "archived";
}

export type DevelopingEventSseEvent =
  | { event: "developing_event_upserted"; data: DevelopingEventSummary }
  | { event: "developing_event_retired"; data: DevelopingEventRetiredPayload };
