import type {
  AlertDetail,
  AlertListResponse,
  AlertSearchFilters,
} from "@/types/alerts";
import type {
  DevelopingEventDetail,
  DevelopingEventListResponse,
  DevelopingEventTier,
  NewsClusterListResponse,
} from "@/types/contract";
import type {
  ClusterSearchFilters,
  ClusterTraceResponse,
  NewsFacetsResponse,
  NewsFilterOptionsResponse,
} from "@/types/trace";

export function getNewsApiBaseUrl(): string {
  const raw = process.env.NEXT_PUBLIC_NEWS_API_URL || "http://localhost:8000";
  return raw.replace(/\/+$/, "");
}

export type ApiResult<T> =
  | { ok: true; data: T }
  | { ok: false; offline: boolean; notFound: boolean; message: string };

export function buildClustersQueryString(
  filters: ClusterSearchFilters,
  opts: { forFacets?: boolean } = {},
): string {
  const params = new URLSearchParams();
  const precisions =
    filters.precisions && filters.precisions.length > 0
      ? filters.precisions
      : filters.precision
        ? [filters.precision]
        : [];
  if (precisions.length > 0) {
    params.set("precision", precisions.join(","));
  }

  if (filters.date) params.set("date", filters.date);
  if (filters.from) params.set("from", filters.from);
  if (filters.to) params.set("to", filters.to);
  if (filters.all_dates === true) params.set("all_dates", "true");

  if (filters.division_id) params.set("division_id", filters.division_id);
  if (filters.district_id) params.set("district_id", filters.district_id);
  if (filters.upazila_id) params.set("upazila_id", filters.upazila_id);
  if (filters.include_mentioned_districts === true) {
    params.set("include_mentioned_districts", "true");
  }
  if (filters.exclude_national === true) {
    params.set("exclude_national", "true");
  }

  const categories =
    filters.categories && filters.categories.length > 0
      ? filters.categories
      : filters.category
        ? [filters.category]
        : [];
  if (categories.length > 0) {
    params.set("category", categories.join(","));
  }

  const contentTypes =
    filters.content_types && filters.content_types.length > 0
      ? filters.content_types
      : filters.content_type
        ? [filters.content_type]
        : [];
  if (contentTypes.length > 0) {
    params.set("content_type", contentTypes.join(","));
  }

  if (
    typeof filters.min_corroboration === "number" &&
    !Number.isNaN(filters.min_corroboration)
  ) {
    params.set("min_corroboration", String(filters.min_corroboration));
  }
  if (
    typeof filters.min_sources === "number" &&
    Number.isInteger(filters.min_sources) &&
    filters.min_sources >= 1
  ) {
    params.set("min_sources", String(filters.min_sources));
  }
  if (filters.coverage_scope) {
    params.set("coverage_scope", filters.coverage_scope);
  }
  if (filters.local_only === true) {
    params.set("local_only", "true");
  }
  if (filters.travel_alerts_only === true) {
    params.set("travel_alerts_only", "true");
  }
  if (filters.developing_only === true) {
    params.set("developing_only", "true");
  }
  if (filters.language) {
    params.set("language", filters.language);
  }
  if (filters.outlet_ids && filters.outlet_ids.length > 0) {
    params.set("outlet_id", filters.outlet_ids.slice(0, 20).join(","));
  }
  if (filters.q && filters.q.trim().length > 0) {
    params.set("q", filters.q.trim());
  }

  if (!opts.forFacets) {
    if (filters.sort) {
      params.set("sort", filters.sort);
    }
    if (typeof filters.limit === "number" && filters.limit > 0) {
      params.set("limit", String(filters.limit));
    }
    if (filters.cursor) {
      params.set("cursor", filters.cursor);
    }
  }
  const qs = params.toString();
  return qs ? `?${qs}` : "";
}

type FetchJsonOptions = {
  revalidate?: number;
};

async function safeFetchJson<T>(
  url: string,
  opts: FetchJsonOptions = {},
): Promise<ApiResult<T>> {
  try {
    const revalidate = opts.revalidate ?? 30;
    const init: RequestInit & { next?: { revalidate: number } } = {
      headers: { Accept: "application/json" },
      signal: AbortSignal.timeout(4500),
    };
    if (typeof window === "undefined") {
      init.next = { revalidate };
    }
    const response = await fetch(url, init);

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

export async function fetchNewsFacets(
  filters: ClusterSearchFilters = {},
): Promise<ApiResult<NewsFacetsResponse>> {
  const qs = buildClustersQueryString(filters, { forFacets: true });
  return safeFetchJson<NewsFacetsResponse>(
    `${getNewsApiBaseUrl()}/api/v1/news/facets${qs}`,
  );
}

export async function fetchFilterOptions(
  opts: {
    districtId?: string;
    includeOutlets?: boolean;
    includeUpazilas?: boolean;
  } = {},
): Promise<ApiResult<NewsFilterOptionsResponse>> {
  const params = new URLSearchParams();
  if (opts.districtId) {
    params.set("district_id", opts.districtId);
  }
  if (opts.includeOutlets === false) {
    params.set("include_outlets", "false");
  }
  if (opts.includeUpazilas === true) {
    params.set("include_upazilas", "true");
  }
  const qs = params.toString();
  return safeFetchJson<NewsFilterOptionsResponse>(
    `${getNewsApiBaseUrl()}/api/v1/news/filter-options${qs ? `?${qs}` : ""}`,
    { revalidate: 300 },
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
  opts: {
    includeRecent?: boolean;
    limit?: number;
    tier?: DevelopingEventTier;
  } = {},
): Promise<ApiResult<DevelopingEventListResponse>> {
  const params = new URLSearchParams();
  if (opts.includeRecent === true) {
    params.set("include_recent", "true");
  }
  if (typeof opts.limit === "number" && opts.limit > 0) {
    params.set("limit", String(opts.limit));
  }
  if (opts.tier) {
    params.set("tier", opts.tier);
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
