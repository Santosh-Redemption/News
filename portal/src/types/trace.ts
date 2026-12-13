import type {
  CoverageBreakdown,
  DevelopingEventStatus,
  DevelopingEventTier,
  FactAttribution,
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
  developing_event?: RelatedDevelopingEventSummary | null;
}

export type ContentType = "news" | "opinion" | "editorial" | "feature" | "analysis";

export interface ClusterSearchFilters {
  precision?: LocationPrecision;
  date?: string;
  division_id?: string;
  district_id?: string;
  upazila_id?: string;
  category?: NewsCategory;
  content_type?: ContentType;
  min_corroboration?: number;
  local_only?: boolean;
  travel_alerts_only?: boolean;
  q?: string;
  limit?: number;
  cursor?: string;
}
