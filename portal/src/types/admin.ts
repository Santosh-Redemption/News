import type {
  DevelopingEventStatus,
  DevelopingEventSummary,
  DevelopingEventTier,
} from "./contract";

export type AdminReviewState = "pending" | "live" | "retired" | "all";

export type PublishingMode = "manual" | "autopilot" | "open";

export interface DevelopingEventPolicy {
  mode: PublishingMode;
  allow_crisis: boolean;
  allow_trending: boolean;
  min_corroboration: number;
  min_sources: number;
  max_auto_live: number;
  updated_at: string;
}

export interface DevelopingEventPolicyPreview {
  approved_live: number;
  auto_live: number;
  total_live: number;
  pending: number;
}

export interface AdminPolicyResponse {
  policy: DevelopingEventPolicy;
  preview: DevelopingEventPolicyPreview;
}

export interface AdminPolicyPatchPayload {
  mode?: PublishingMode;
  allow_crisis?: boolean;
  allow_trending?: boolean;
  min_corroboration?: number;
  min_sources?: number;
  max_auto_live?: number;
}

export interface AdminDevelopingEventCounts {
  pending: number;
  live: number;
  auto_live: number;
  retired: number;
  all: number;
}

export interface AdminDevelopingEventItem extends DevelopingEventSummary {
  is_approved: boolean;
  is_effective_live: boolean;
  live_reason: "approved" | "autopilot" | "open" | null;
  approved_at: string | null;
  pinned_at: string | null;
  is_force_retired: boolean;
  is_manual_title: boolean;
  is_manual_summary: boolean;
  current_revision_no: number;
  created_at: string;
  updated_at: string;
}

export interface AdminDevelopingEventListResponse {
  timezone: "Asia/Dhaka";
  generated_at: string;
  policy: DevelopingEventPolicy;
  counts: AdminDevelopingEventCounts;
  items: AdminDevelopingEventItem[];
}

export interface AdminEventPatchPayload {
  is_approved?: boolean;
  is_pinned_spotlight?: boolean;
  is_force_retired?: boolean;
  status?: DevelopingEventStatus;
  sensitivity_tier?: DevelopingEventTier;
  title_en?: string | null;
  title_bn?: string | null;
  situation_summary_en?: string | null;
  situation_summary_bn?: string | null;
}
