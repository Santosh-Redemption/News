import type {
  AlertCategory,
  AlertCertainty,
  AlertDetail,
  AlertListResponse,
  AlertLocationPrecision,
  AlertSeverity,
  AlertUrgency,
} from "./contract";

export type {
  AlertCategory,
  AlertCertainty,
  AlertDetail,
  AlertListResponse,
  AlertLocationPrecision,
  AlertSeverity,
  AlertUrgency,
};

export interface AlertSearchFilters {
  high_priority_only?: boolean;
  district_id?: string;
  category?: AlertCategory;
  severity?: AlertSeverity;
  limit?: number;
}
