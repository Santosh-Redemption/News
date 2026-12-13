import assert from "node:assert/strict";
import test from "node:test";
import {
  buildActiveFilterChips,
  buildFeedHref,
  buildPresetState,
  countAdvancedFilters,
  detectDatePreset,
  FEED_FILTER_PRESETS,
  hasAnyActiveFilter,
  hasNationalGeoConflict,
  parseFeedFilterParams,
  resolveDatePresetBounds,
  toClusterApiFilters,
} from "../src/lib/filterUrl.ts";

test("parseFeedFilterParams parses CSV lists, deduplicates, and ignores invalid enums", () => {
  const state = parseFeedFilterParams({
    category: "transport,crime,transport,invalid",
    precision: "Exact,Upazila",
    content_type: "news,analysis",
    outlet_id: "prothom-alo,daily-star",
    from: "2026-12-06",
    to: "2026-12-13",
    include_mentioned_districts: "true",
    min_corroboration: "70",
    min_sources: "3",
    language: "bilingual",
    coverage_scope: "international",
    developing_only: "true",
    sort: "corroboration",
  });
  assert.deepEqual(state.categories, ["transport", "crime"]);
  assert.deepEqual(state.precisions, ["Exact", "Upazila"]);
  assert.deepEqual(state.content_types, ["news", "analysis"]);
  assert.deepEqual(state.outlet_ids, ["prothom-alo", "daily-star"]);
  assert.equal(state.min_corroboration, 70);
  assert.equal(state.min_sources, 3);
  assert.equal(state.language, "bilingual");
  assert.equal(state.coverage_scope, "international");
  assert.equal(state.developing_only, true);
  assert.equal(state.sort, "corroboration");
  assert.equal(countAdvancedFilters(state), 7);
});

test("hasNationalGeoConflict detects strictly National + geo and clears cleanly", () => {
  const conflict = parseFeedFilterParams({
    precision: "National",
    district_id: "BD3026",
  });
  assert.equal(hasNationalGeoConflict(conflict), true);

  const mixed = parseFeedFilterParams({
    precision: "National,Exact",
    district_id: "BD3026",
  });
  assert.equal(hasNationalGeoConflict(mixed), false);
});

test("resolveDatePresetBounds computes BST inclusive date ranges and detectDatePreset round-trips", () => {
  const week = resolveDatePresetBounds("7d", "2026-12-13");
  assert.deepEqual(week, {
    from: "2026-12-07",
    to: "2026-12-13",
    all_dates: undefined,
    date: undefined,
  });
  assert.equal(
    detectDatePreset({ ...parseFeedFilterParams({}), ...week }, "2026-12-13"),
    "7d",
  );

  const today = resolveDatePresetBounds("today", "2026-12-13");
  assert.deepEqual(today, {
    from: "2026-12-13",
    to: "2026-12-13",
    all_dates: undefined,
    date: undefined,
  });
});

test("buildActiveFilterChips produces removable chips for every active filter and cascades division removal", () => {
  const state = parseFeedFilterParams({
    division_id: "BD30",
    district_id: "BD3093",
    upazila_id: "BD30930047",
    precision: "Exact",
    category: "transport",
    content_type: "analysis",
    min_corroboration: "70",
    min_sources: "2",
    from: "2026-12-07",
    to: "2026-12-13",
    travel_alerts_only: "true",
    developing_only: "true",
    language: "bilingual",
    coverage_scope: "local_only",
    outlet_id: "prothom-alo",
    q: "jamuna",
  });
  const chips = buildActiveFilterChips("en", state);
  const ids = new Set(chips.map((c) => c.id));
  for (const required of [
    "division",
    "district",
    "upazila",
    "precision:Exact",
    "category:transport",
    "content_type:analysis",
    "min_corroboration",
    "min_sources",
    "date_range",
    "travel_alerts_only",
    "developing_only",
    "language",
    "coverage_scope",
    "outlet:prothom-alo",
    "q",
  ]) {
    assert.ok(ids.has(required), `Missing chip ${required}`);
  }
  const divChip = chips.find((c) => c.id === "division");
  assert.ok(divChip);
  assert.equal(divChip.removeHref.includes("district_id="), false);
  assert.equal(divChip.removeHref.includes("upazila_id="), false);
  assert.equal(divChip.removeHref.includes("content_type=analysis"), true);
});

test("view=local maps to exclude_national=true in API filters and buildFeedHref drops cursor", () => {
  const state = parseFeedFilterParams({ view: "local", cursor: "abc" });
  assert.equal(hasAnyActiveFilter(state), true);
  assert.equal(toClusterApiFilters(state).exclude_national, true);
  assert.equal(buildFeedHref("en", state), "/en?view=local");
});

test("inverted date range normalizes, date is dropped when from/to set, and presets resolve cleanly", () => {
  const normalized = parseFeedFilterParams({
    date: "2026-12-01",
    from: "2026-12-13",
    to: "2026-12-07",
  });
  assert.equal(normalized.date, undefined);
  assert.equal(normalized.from, "2026-12-07");
  assert.equal(normalized.to, "2026-12-13");
  assert.equal(detectDatePreset(normalized, "2026-12-13"), "7d");

  const month = resolveDatePresetBounds("30d", "2026-12-13");
  assert.equal(
    detectDatePreset({ ...parseFeedFilterParams({}), ...month }, "2026-12-13"),
    "30d",
  );

  const verifiedToday = buildPresetState(FEED_FILTER_PRESETS[0], "2026-12-13");
  assert.equal(verifiedToday.from, "2026-12-13");
  assert.equal(verifiedToday.to, "2026-12-13");
  assert.equal(verifiedToday.min_corroboration, 70);
  assert.equal(verifiedToday.min_sources, 2);

  const archiveNational = parseFeedFilterParams({
    precision: "National",
    all_dates: "true",
    sort: "oldest",
  });
  const chips = buildActiveFilterChips("bn", archiveNational);
  const ids = new Set(chips.map((c) => c.id));
  assert.ok(ids.has("precision:National"));
  assert.ok(ids.has("all_dates"));
  assert.ok(ids.has("sort"));

  const relState = parseFeedFilterParams({ q: "jamuna", sort: "relevance" });
  const relChips = buildActiveFilterChips("en", relState);
  const qChip = relChips.find((c) => c.id === "q");
  assert.ok(qChip);
  assert.equal(qChip.removeHref, "/en");
  assert.equal(parseFeedFilterParams({ sort: "relevance" }).sort, undefined);
});
