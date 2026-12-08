/**
 * Aparajeyo: News <-> Map Integration Contract Types (v2.3)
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
export type OutletTier = 1 | 2 | 3;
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
  /** Deterministic tier-weighted credibility score (0-100). */
  trust_score: number;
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

export interface SourceTierBreakdown {
  tier1_count: number;
  tier2_count: number;
  tier3_count: number;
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
  tier: OutletTier;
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
  trust_score: number;
  source_tier_breakdown: SourceTierBreakdown;
  fact_attributions: FactAttribution[];
  sources: ArticleSource[];
  /** Canonical link to this cluster on Product A's Standalone News Portal. */
  portal_url: string;
}

/* -------------------------------------------------------------------------- */
/* 3. GET /api/v1/news/clusters?precision=National&date=YYYY-MM-DD            */
/* -------------------------------------------------------------------------- */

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
  priority_tier: OutletTier;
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
  priority_tier: OutletTier;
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

export type PlatformSseEvent = NewsSseEvent | AlertSseEvent;
