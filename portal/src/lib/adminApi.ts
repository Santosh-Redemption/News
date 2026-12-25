import type {
  AdminDevelopingEventItem,
  AdminDevelopingEventListResponse,
  AdminEventPatchPayload,
  AdminPolicyPatchPayload,
  AdminPolicyResponse,
  AdminReviewState,
} from "@/types/admin";
import type { DevelopingEventTier } from "@/types/contract";

function getNewsApiBaseUrl(): string {
  const raw = process.env.NEXT_PUBLIC_NEWS_API_URL || "http://localhost:8000";
  return raw.replace(/\/+$/, "");
}

export type AdminApiResult<T> =
  | { ok: true; data: T }
  | {
      ok: false;
      status: number;
      code: string;
      unauthorized: boolean;
      disabled: boolean;
      aborted?: boolean;
      message: string;
    };

function combineAbortSignals(
  callerSignal: AbortSignal | undefined,
  timeoutMs: number,
): { signal: AbortSignal; cleanup: () => void } {
  const controller = new AbortController();
  const timer = setTimeout(() => {
    controller.abort(new DOMException("Request timed out.", "TimeoutError"));
  }, timeoutMs);

  const onCallerAbort = () => {
    controller.abort(callerSignal?.reason ?? new DOMException("Aborted", "AbortError"));
  };
  if (callerSignal) {
    if (callerSignal.aborted) {
      onCallerAbort();
    } else {
      callerSignal.addEventListener("abort", onCallerAbort, { once: true });
    }
  }

  return {
    signal: controller.signal,
    cleanup: () => {
      clearTimeout(timer);
      if (callerSignal) {
        callerSignal.removeEventListener("abort", onCallerAbort);
      }
    },
  };
}

async function parseErrorResponse(response: Response): Promise<AdminApiResult<never>> {
  let code = "HTTP_ERROR";
  let message = `HTTP ${response.status}`;
  try {
    const body = (await response.json()) as {
      error?: { code?: string; message?: string };
    };
    if (body?.error?.code) {
      code = body.error.code;
    }
    if (body?.error?.message) {
      message = body.error.message;
    }
  } catch {
    // Keep fallback HTTP status message when body is non-JSON.
  }

  return {
    ok: false,
    status: response.status,
    code,
    unauthorized: response.status === 401,
    disabled: response.status === 503 || code === "ADMIN_DISABLED",
    message,
  };
}

export async function fetchAdminEvents(
  apiKey: string,
  params: {
    reviewState?: AdminReviewState;
    tier?: DevelopingEventTier;
    q?: string;
    limit?: number;
    signal?: AbortSignal;
  } = {},
): Promise<AdminApiResult<AdminDevelopingEventListResponse>> {
  const qs = new URLSearchParams();
  if (params.reviewState) qs.set("review_state", params.reviewState);
  if (params.tier) qs.set("tier", params.tier);
  if (params.q && params.q.trim().length > 0) qs.set("q", params.q.trim());
  if (typeof params.limit === "number" && params.limit > 0) {
    qs.set("limit", String(params.limit));
  }
  const suffix = qs.toString() ? `?${qs.toString()}` : "";
  const { signal, cleanup } = combineAbortSignals(params.signal, 10000);

  try {
    const response = await fetch(
      `${getNewsApiBaseUrl()}/api/v1/admin/news/events${suffix}`,
      {
        method: "GET",
        cache: "no-store",
        headers: {
          Accept: "application/json",
          Authorization: `Bearer ${apiKey}`,
        },
        signal,
      },
    );

    if (!response.ok) {
      return parseErrorResponse(response);
    }

    const data = (await response.json()) as AdminDevelopingEventListResponse;
    return { ok: true, data };
  } catch (err) {
    const isAborted =
      Boolean(params.signal?.aborted) ||
      (err instanceof Error && err.name === "AbortError");
    return {
      ok: false,
      status: 0,
      code: isAborted ? "ABORTED" : "NETWORK_ERROR",
      unauthorized: false,
      disabled: false,
      aborted: isAborted,
      message:
        err instanceof Error
          ? err.message
          : "Unable to reach News Intelligence API.",
    };
  } finally {
    cleanup();
  }
}

export async function patchAdminEvent(
  apiKey: string,
  eventId: string,
  payload: AdminEventPatchPayload,
): Promise<AdminApiResult<AdminDevelopingEventItem>> {
  try {
    const response = await fetch(
      `${getNewsApiBaseUrl()}/api/v1/admin/news/events/${encodeURIComponent(eventId)}`,
      {
        method: "PATCH",
        cache: "no-store",
        headers: {
          Accept: "application/json",
          "Content-Type": "application/json",
          Authorization: `Bearer ${apiKey}`,
        },
        body: JSON.stringify(payload),
        signal: AbortSignal.timeout(10000),
      },
    );

    if (!response.ok) {
      return parseErrorResponse(response);
    }

    const data = (await response.json()) as AdminDevelopingEventItem;
    return { ok: true, data };
  } catch (err) {
    return {
      ok: false,
      status: 0,
      code: "NETWORK_ERROR",
      unauthorized: false,
      disabled: false,
      message:
        err instanceof Error
          ? err.message
          : "Unable to reach News Intelligence API.",
    };
  }
}

export async function fetchAdminPolicy(
  apiKey: string,
  signal?: AbortSignal,
): Promise<AdminApiResult<AdminPolicyResponse>> {
  const combined = combineAbortSignals(signal, 10000);
  try {
    const response = await fetch(
      `${getNewsApiBaseUrl()}/api/v1/admin/news/events/policy`,
      {
        method: "GET",
        cache: "no-store",
        headers: {
          Accept: "application/json",
          Authorization: `Bearer ${apiKey}`,
        },
        signal: combined.signal,
      },
    );
    if (!response.ok) {
      return parseErrorResponse(response);
    }
    const data = (await response.json()) as AdminPolicyResponse;
    return { ok: true, data };
  } catch (err) {
    const isAborted =
      Boolean(signal?.aborted) ||
      (err instanceof Error && err.name === "AbortError");
    return {
      ok: false,
      status: 0,
      code: isAborted ? "ABORTED" : "NETWORK_ERROR",
      unauthorized: false,
      disabled: false,
      aborted: isAborted,
      message:
        err instanceof Error
          ? err.message
          : "Unable to reach News Intelligence API.",
    };
  } finally {
    combined.cleanup();
  }
}

export async function previewAdminPolicy(
  apiKey: string,
  payload: AdminPolicyPatchPayload,
  signal?: AbortSignal,
): Promise<AdminApiResult<AdminPolicyResponse>> {
  const combined = combineAbortSignals(signal, 10000);
  try {
    const response = await fetch(
      `${getNewsApiBaseUrl()}/api/v1/admin/news/events/policy/preview`,
      {
        method: "POST",
        cache: "no-store",
        headers: {
          Accept: "application/json",
          "Content-Type": "application/json",
          Authorization: `Bearer ${apiKey}`,
        },
        body: JSON.stringify(payload),
        signal: combined.signal,
      },
    );
    if (!response.ok) {
      return parseErrorResponse(response);
    }
    const data = (await response.json()) as AdminPolicyResponse;
    return { ok: true, data };
  } catch (err) {
    const isAborted =
      Boolean(signal?.aborted) ||
      (err instanceof Error && err.name === "AbortError");
    return {
      ok: false,
      status: 0,
      code: isAborted ? "ABORTED" : "NETWORK_ERROR",
      unauthorized: false,
      disabled: false,
      aborted: isAborted,
      message:
        err instanceof Error
          ? err.message
          : "Unable to reach News Intelligence API.",
    };
  } finally {
    combined.cleanup();
  }
}

export async function patchAdminPolicy(
  apiKey: string,
  payload: AdminPolicyPatchPayload,
): Promise<AdminApiResult<AdminPolicyResponse>> {
  try {
    const response = await fetch(
      `${getNewsApiBaseUrl()}/api/v1/admin/news/events/policy`,
      {
        method: "PATCH",
        cache: "no-store",
        headers: {
          Accept: "application/json",
          "Content-Type": "application/json",
          Authorization: `Bearer ${apiKey}`,
        },
        body: JSON.stringify(payload),
        signal: AbortSignal.timeout(15000),
      },
    );
    if (!response.ok) {
      return parseErrorResponse(response);
    }
    const data = (await response.json()) as AdminPolicyResponse;
    return { ok: true, data };
  } catch (err) {
    return {
      ok: false,
      status: 0,
      code: "NETWORK_ERROR",
      unauthorized: false,
      disabled: false,
      message:
        err instanceof Error
          ? err.message
          : "Unable to reach News Intelligence API.",
    };
  }
}
