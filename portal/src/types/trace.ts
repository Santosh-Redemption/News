import type {
  CoverageBreakdown,
  DevelopingEventStatus,
  DevelopingEventTier,
  FactAttribution,
  LanguageCode,
  LocationPrecision,
  NewsCategory,
  NewsPinDetail,
  OutletScope,
} from "./contract";

export interface TraceEvidenceQuote {
  article_id: string;
  outlet_id: string;
  outlet_name_en: string;
  outlet_name_bn: string;
  outlet_scope: OutletScope;
  verbatim_quote: string;
  article_url: string;
  published_time: string;
}

export interface TraceFactAttribution {
  claim_en: string;
  claim_bn: string;
  outlet_ids: string[];
  evidence: TraceEvidenceQuote[];
}

export interface ClusterRevisionItem {
  revision_no: number;
  created_at: string;
  trigger_article_ids: string[];
  what_changed_en: string;
  what_changed_bn: string;
  headline_en: string;
  headline_bn: string;
  summary_en: string;
  summary_bn: string;
  corroboration_index: number;
  coverage_breakdown: CoverageBreakdown;
  fact_attributions: FactAttribution[];
}

export interface TraceArticleItem {
  id: string;
  outlet_id: string;
  outlet_name_en: string;
  outlet_name_bn: string;
  outlet_scope: OutletScope;
  language: "bn" | "en";
  title: string;
  url: string;
  published_time: string;
  is_wire_duplicate: boolean;
  duplicate_of_article_id: string | null;
}

export interface RelatedClusterSummary {
  id: string;
  headline_en: string;
  headline_bn: string;
  event_time: string;
  corroboration_index: number;
  location_precision: LocationPrecision;
  district_name_en: string | null;
  district_name_bn: string | null;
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

export interface ClusterTraceResponse {
  cluster: NewsPinDetail;
  fact_attributions_detailed: TraceFactAttribution[];
  revisions: ClusterRevisionItem[];
  all_articles: TraceArticleItem[];
  parent_cluster: RelatedClusterSummary | null;
  followup_clusters: RelatedClusterSummary[];
  thread_clusters?: RelatedClusterSummary[];
  developing_event?: RelatedDevelopingEventSummary | null;
}

export type ContentType = "news" | "opinion" | "editorial" | "feature" | "analysis";

export type FilterLanguage = "bn" | "en" | "bilingual";
export type CoverageScopeFilter = "international" | "national" | "local" | "local_only";
export type ClusterSortMode =
  | "newest"
  | "oldest"
  | "corroboration"
  | "sources"
  | "relevance";
export type DatePreset = "all" | "today" | "24h" | "7d" | "30d" | "custom";

export interface FacetBucket {
  value: string;
  count: number;
}

export interface NewsFacetsResponse {
  total_count: number;
  categories: FacetBucket[];
  divisions: FacetBucket[];
  precisions: FacetBucket[];
  content_types: FacetBucket[];
  languages: FacetBucket[];
  coverage_scopes: FacetBucket[];
}

export interface FilterOptionOutlet {
  id: string;
  name_en: string;
  name_bn: string;
  scope: OutletScope;
  language: LanguageCode;
  district_id: string | null;
}

export interface FilterOptionUpazila {
  id: string;
  district_id: string;
  division_id: string;
  type: "upazila" | "city_corporation";
  name_en: string;
  name_bn: string;
}

export interface NewsFilterOptionsResponse {
  outlets: FilterOptionOutlet[];
  upazilas: FilterOptionUpazila[];
}

export interface ClusterSearchFilters {
  precision?: LocationPrecision;
  precisions?: LocationPrecision[];
  date?: string;
  from?: string;
  to?: string;
  all_dates?: boolean;
  division_id?: string;
  district_id?: string;
  upazila_id?: string;
  include_mentioned_districts?: boolean;
  exclude_national?: boolean;
  category?: NewsCategory;
  categories?: NewsCategory[];
  content_type?: ContentType;
  content_types?: ContentType[];
  min_corroboration?: number;
  min_sources?: number;
  coverage_scope?: CoverageScopeFilter;
  local_only?: boolean;
  travel_alerts_only?: boolean;
  developing_only?: boolean;
  language?: FilterLanguage;
  outlet_ids?: string[];
  q?: string;
  sort?: ClusterSortMode;
  limit?: number;
  cursor?: string;
}
