import type {
  DevelopingEventStatus,
  DevelopingEventSummary,
  DevelopingEventTier,
} from "./contract";

export type AdminReviewState = "pending" | "live" | "retired" | "all";

export interface AdminDevelopingEventCounts {
  pending: number;
  live: number;
  retired: number;
  all: number;
}

export interface AdminDevelopingEventItem extends DevelopingEventSummary {
  is_approved: boolean;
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
