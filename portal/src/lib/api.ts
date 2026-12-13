import type {
  AlertDetail,
  AlertListResponse,
  AlertSearchFilters,
} from "@/types/alerts";
import type {
  DevelopingEventDetail,
  DevelopingEventListResponse,
  NewsClusterListResponse,
} from "@/types/contract";
import type { ClusterSearchFilters, ClusterTraceResponse } from "@/types/trace";

export function getNewsApiBaseUrl(): string {
  const raw = process.env.NEXT_PUBLIC_NEWS_API_URL || "http://localhost:8000";
  return raw.replace(/\/+$/, "");
}

export type ApiResult<T> =
  | { ok: true; data: T }
  | { ok: false; offline: boolean; notFound: boolean; message: string };

function buildClustersQueryString(filters: ClusterSearchFilters): string {
  const params = new URLSearchParams();
  if (filters.precision) params.set("precision", filters.precision);
  if (filters.date) params.set("date", filters.date);
  if (filters.division_id) params.set("division_id", filters.division_id);
  if (filters.district_id) params.set("district_id", filters.district_id);
  if (filters.upazila_id) params.set("upazila_id", filters.upazila_id);
  if (filters.category) params.set("category", filters.category);
  if (filters.content_type) params.set("content_type", filters.content_type);
  if (
    typeof filters.min_corroboration === "number" &&
    !Number.isNaN(filters.min_corroboration)
  ) {
    params.set("min_corroboration", String(filters.min_corroboration));
  }
  if (filters.local_only === true) {
    params.set("local_only", "true");
  }
  if (filters.travel_alerts_only === true) {
    params.set("travel_alerts_only", "true");
  }
  if (filters.q && filters.q.trim().length > 0) {
    params.set("q", filters.q.trim());
  }
  if (typeof filters.limit === "number" && filters.limit > 0) {
    params.set("limit", String(filters.limit));
  }
  if (filters.cursor) {
    params.set("cursor", filters.cursor);
  }
  const qs = params.toString();
  return qs ? `?${qs}` : "";
}

async function safeFetchJson<T>(url: string): Promise<ApiResult<T>> {
  try {
    const response = await fetch(url, {
      cache: "no-store",
      headers: { Accept: "application/json" },
      signal: AbortSignal.timeout(4500),
    });

    if (response.status === 404) {
      return {
        ok: false,
        offline: false,
        notFound: true,
        message: "Resource not found",
      };
    }

    if (!response.ok) {
      let message = `HTTP ${response.status}`;
      try {
        const body = (await response.json()) as {
          error?: { message?: string };
        };
        if (body?.error?.message) {
          message = body.error.message;
        }
      } catch {
        // Ignore non-JSON error bodies
      }
      return {
        ok: false,
        offline: false,
        notFound: false,
        message,
      };
    }

    const data = (await response.json()) as T;
    return { ok: true, data };
  } catch (err) {
    const message =
      err instanceof Error ? err.message : "Unable to reach News Intelligence API";
    return {
      ok: false,
      offline: true,
      notFound: false,
      message,
    };
  }
}

export async function fetchClusters(
  filters: ClusterSearchFilters = {},
): Promise<ApiResult<NewsClusterListResponse>> {
  const qs = buildClustersQueryString(filters);
  return safeFetchJson<NewsClusterListResponse>(
    `${getNewsApiBaseUrl()}/api/v1/news/clusters${qs}`,
  );
}

function buildAlertsQueryString(filters: AlertSearchFilters): string {
  const params = new URLSearchParams();
  if (filters.high_priority_only === true) {
    params.set("high_priority_only", "true");
  }
  if (filters.district_id) params.set("district_id", filters.district_id);
  if (filters.category) params.set("category", filters.category);
  if (filters.severity) params.set("severity", filters.severity);
  if (typeof filters.limit === "number" && filters.limit > 0) {
    params.set("limit", String(filters.limit));
  }
  const qs = params.toString();
  return qs ? `?${qs}` : "";
}

export async function fetchAlerts(
  filters: AlertSearchFilters = {},
): Promise<ApiResult<AlertListResponse>> {
  const qs = buildAlertsQueryString(filters);
  return safeFetchJson<AlertListResponse>(
    `${getNewsApiBaseUrl()}/api/v1/alerts${qs}`,
  );
}

export async function fetchAlertDetail(
  id: string,
): Promise<ApiResult<AlertDetail>> {
  const safeId = encodeURIComponent(id);
  return safeFetchJson<AlertDetail>(
    `${getNewsApiBaseUrl()}/api/v1/alerts/${safeId}`,
  );
}

export async function fetchClusterTrace(
  id: string,
): Promise<ApiResult<ClusterTraceResponse>> {
  const safeId = encodeURIComponent(id);
  return safeFetchJson<ClusterTraceResponse>(
    `${getNewsApiBaseUrl()}/api/v1/news/clusters/${safeId}/trace`,
  );
}

export async function fetchDevelopingEvents(
  opts: { includeRecent?: boolean; limit?: number } = {},
): Promise<ApiResult<DevelopingEventListResponse>> {
  const params = new URLSearchParams();
  if (opts.includeRecent === true) {
    params.set("include_recent", "true");
  }
  if (typeof opts.limit === "number" && opts.limit > 0) {
    params.set("limit", String(opts.limit));
  }
  const qs = params.toString();
  return safeFetchJson<DevelopingEventListResponse>(
    `${getNewsApiBaseUrl()}/api/v1/news/events${qs ? `?${qs}` : ""}`,
  );
}

export async function fetchDevelopingEventDetail(
  id: string,
): Promise<ApiResult<DevelopingEventDetail>> {
  const safeId = encodeURIComponent(id);
  return safeFetchJson<DevelopingEventDetail>(
    `${getNewsApiBaseUrl()}/api/v1/news/events/${safeId}`,
  );
}
