import assert from "node:assert/strict";
import test from "node:test";
import {
  fetchAdminEvents,
  fetchAdminPolicy,
  patchAdminEvent,
  patchAdminPolicy,
  previewAdminPolicy,
} from "../src/lib/adminApi.ts";

test("fetchAdminEvents sends Bearer auth, query params, and no-store", async () => {
  const originalFetch = globalThis.fetch;
  let capturedUrl = "";
  let capturedInit = null;

  globalThis.fetch = async (url, init) => {
    capturedUrl = String(url);
    capturedInit = init;
    return new Response(
      JSON.stringify({
        timezone: "Asia/Dhaka",
        generated_at: "2026-12-25T07:00:00+06:00",
        counts: { pending: 2, live: 1, retired: 0, all: 3 },
        items: [],
      }),
      { status: 200, headers: { "Content-Type": "application/json" } },
    );
  };

  try {
    const res = await fetchAdminEvents("test-key", {
      reviewState: "live",
      tier: "crisis",
      q: "flood",
      limit: 25,
    });
    assert.equal(res.ok, true);
    assert.equal(res.data.counts.pending, 2);
    assert.match(capturedUrl, /\/api\/v1\/admin\/news\/events\?/);
    assert.match(capturedUrl, /review_state=live/);
    assert.match(capturedUrl, /tier=crisis/);
    assert.match(capturedUrl, /q=flood/);
    assert.match(capturedUrl, /limit=25/);
    assert.equal(capturedInit.cache, "no-store");
    assert.equal(capturedInit.headers.Authorization, "Bearer test-key");
  } finally {
    globalThis.fetch = originalFetch;
  }
});

test("fetchAdminEvents maps 401 unauthorized and 503 disabled errors", async () => {
  const originalFetch = globalThis.fetch;
  try {
    globalThis.fetch = async () =>
      new Response(
        JSON.stringify({ error: { code: "UNAUTHORIZED", message: "Bad key" } }),
        { status: 401 },
      );
    const unauth = await fetchAdminEvents("wrong");
    assert.equal(unauth.ok, false);
    assert.equal(unauth.unauthorized, true);
    assert.equal(unauth.disabled, false);
    assert.equal(unauth.status, 401);

    globalThis.fetch = async () =>
      new Response(
        JSON.stringify({
          error: { code: "ADMIN_DISABLED", message: "Disabled" },
        }),
        { status: 503 },
      );
    const disabled = await fetchAdminEvents("any");
    assert.equal(disabled.ok, false);
    assert.equal(disabled.disabled, true);
    assert.equal(disabled.unauthorized, false);
    assert.equal(disabled.status, 503);
  } finally {
    globalThis.fetch = originalFetch;
  }
});

test("fetchAdminEvents marks aborted requests with aborted=true", async () => {
  const originalFetch = globalThis.fetch;
  const controller = new AbortController();

  globalThis.fetch = async (_url, init) =>
    new Promise((_resolve, reject) => {
      init.signal.addEventListener("abort", () => {
        reject(new DOMException("Aborted", "AbortError"));
      });
    });

  try {
    const promise = fetchAdminEvents("test-key", { signal: controller.signal });
    controller.abort();
    const res = await promise;
    assert.equal(res.ok, false);
    assert.equal(res.aborted, true);
    assert.equal(res.code, "ABORTED");
  } finally {
    globalThis.fetch = originalFetch;
  }
});

test("patchAdminEvent sends PATCH JSON body with Bearer auth", async () => {
  const originalFetch = globalThis.fetch;
  let capturedMethod = "";
  let capturedUrl = "";
  let capturedBody = "";
  let capturedAuth = "";

  globalThis.fetch = async (url, init) => {
    capturedUrl = String(url);
    capturedMethod = init.method;
    capturedBody = String(init.body);
    capturedAuth = init.headers.Authorization;
    return new Response(
      JSON.stringify({ id: "ev-1", is_approved: true }),
      { status: 200, headers: { "Content-Type": "application/json" } },
    );
  };

  try {
    const res = await patchAdminEvent("secret-1", "ev/1", {
      is_approved: true,
      title_en: null,
    });
    assert.equal(res.ok, true);
    assert.equal(capturedMethod, "PATCH");
    assert.match(capturedUrl, /\/api\/v1\/admin\/news\/events\/ev%2F1$/);
    assert.equal(capturedAuth, "Bearer secret-1");
    assert.deepEqual(JSON.parse(capturedBody), {
      is_approved: true,
      title_en: null,
    });
  } finally {
    globalThis.fetch = originalFetch;
  }
});

test("fetchAdminPolicy, previewAdminPolicy, and patchAdminPolicy hit policy endpoints", async () => {
  const originalFetch = globalThis.fetch;
  const calls = [];
  globalThis.fetch = async (url, init) => {
    calls.push({ url: String(url), method: init.method, body: init.body, auth: init.headers.Authorization });
    return new Response(
      JSON.stringify({
        policy: {
          mode: "autopilot",
          allow_crisis: true,
          allow_trending: false,
          min_corroboration: 75,
          min_sources: 4,
          max_auto_live: 5,
          updated_at: "2026-12-25T08:00:00+06:00",
        },
        preview: { approved_live: 1, auto_live: 3, total_live: 4, pending: 10 },
      }),
      { status: 200, headers: { "Content-Type": "application/json" } },
    );
  };

  try {
    const r1 = await fetchAdminPolicy("k-pol");
    assert.equal(r1.ok, true);
    assert.equal(r1.data.preview.total_live, 4);

    const r2 = await previewAdminPolicy("k-pol", { mode: "autopilot", max_auto_live: 3 });
    assert.equal(r2.ok, true);

    const r3 = await patchAdminPolicy("k-pol", { mode: "open" });
    assert.equal(r3.ok, true);

    assert.equal(calls.length, 3);
    assert.equal(calls[0].method, "GET");
    assert.match(calls[0].url, /\/api\/v1\/admin\/news\/events\/policy$/);
    assert.equal(calls[1].method, "POST");
    assert.match(calls[1].url, /\/api\/v1\/admin\/news\/events\/policy\/preview$/);
    assert.equal(calls[2].method, "PATCH");
    assert.match(calls[2].url, /\/api\/v1\/admin\/news\/events\/policy$/);
    assert.equal(calls[2].auth, "Bearer k-pol");
  } finally {
    globalThis.fetch = originalFetch;
  }
});
