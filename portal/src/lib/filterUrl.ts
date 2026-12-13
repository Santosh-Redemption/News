import type {
  LanguageCode,
  LocationPrecision,
  NewsCategory,
} from "@/types/contract";
import type {
  ClusterSearchFilters,
  ClusterSortMode,
  ContentType,
  CoverageScopeFilter,
  DatePreset,
  FilterLanguage,
  FilterOptionOutlet,
  FilterOptionUpazila,
} from "@/types/trace";
import type { Dictionary } from "./i18n";

export type RawSearchParams = Record<string, string | string[] | undefined>;

export interface ParsedFeedUrlState {
  activeView?: "blindspot" | "local";
  precisions: LocationPrecision[];
  categories: NewsCategory[];
  content_types: ContentType[];
  date?: string;
  from?: string;
  to?: string;
  all_dates?: boolean;
  division_id?: string;
  district_id?: string;
  upazila_id?: string;
  include_mentioned_districts?: boolean;
  min_corroboration?: number;
  min_sources?: number;
  coverage_scope?: CoverageScopeFilter;
  travel_alerts_only?: boolean;
  developing_only?: boolean;
  language?: FilterLanguage;
  outlet_ids: string[];
  q?: string;
  sort?: ClusterSortMode;
  cursor?: string;
}

export interface ActiveFilterChip {
  id: string;
  label: string;
  tone: "default" | "geo" | "hazard" | "intl" | "national" | "local";
  removeHref: string;
}

export interface FeedFilterPreset {
  id: string;
  labelKey: keyof Dictionary;
  datePreset?: Exclude<DatePreset, "custom">;
  state: Partial<ParsedFeedUrlState>;
}

export interface FilterChipLookups {
  outletsById?: ReadonlyMap<string, FilterOptionOutlet>;
  upazilasById?: ReadonlyMap<string, FilterOptionUpazila>;
  divisionsById?: ReadonlyMap<string, { name_en: string; name_bn: string }>;
  districtsById?: ReadonlyMap<string, { name_en: string; name_bn: string }>;
}

const VALID_PRECISIONS = new Set<LocationPrecision>([
  "Exact",
  "Upazila",
  "District-wide",
  "National",
]);

const VALID_CATEGORIES = new Set<NewsCategory>([
  "transport",
  "weather_disaster",
  "civic",
  "crime",
  "economy",
  "politics",
  "health",
  "education",
  "other",
]);

const VALID_CONTENT_TYPES = new Set<ContentType>([
  "news",
  "opinion",
  "editorial",
  "feature",
  "analysis",
]);

const VALID_LANGUAGES = new Set<FilterLanguage>(["bn", "en", "bilingual"]);

const VALID_COVERAGE_SCOPES = new Set<CoverageScopeFilter>([
  "international",
  "national",
  "local",
  "local_only",
]);

const VALID_SORT_MODES = new Set<ClusterSortMode>([
  "newest",
  "oldest",
  "corroboration",
  "sources",
  "relevance",
]);

const DIVISION_NAMES: Record<string, { name_bn: string; name_en: string }> = {
  BD10: { name_bn: "বরিশাল", name_en: "Barishal" },
  BD20: { name_bn: "চট্টগ্রাম", name_en: "Chattogram" },
  BD30: { name_bn: "ঢাকা", name_en: "Dhaka" },
  BD40: { name_bn: "খুলনা", name_en: "Khulna" },
  BD45: { name_bn: "ময়মনসিংহ", name_en: "Mymensingh" },
  BD50: { name_bn: "রাজশাহী", name_en: "Rajshahi" },
  BD55: { name_bn: "রংপুর", name_en: "Rangpur" },
  BD60: { name_bn: "সিলেট", name_en: "Sylhet" },
};

const CATEGORY_TEXT: Record<NewsCategory, { bn: string; en: string }> = {
  transport: { bn: "পরিবহন ও সড়ক", en: "Transport" },
  politics: { bn: "রাজনীতি", en: "Politics" },
  economy: { bn: "অর্থনীতি ও বাণিজ্য", en: "Economy" },
  weather_disaster: { bn: "আবহাওয়া ও দুর্যোগ", en: "Weather & Disaster" },
  civic: { bn: "নাগরিক সেবা", en: "Civic" },
  crime: { bn: "অপরাধ ও আইনশৃঙ্খলা", en: "Crime" },
  health: { bn: "স্বাস্থ্য", en: "Health" },
  education: { bn: "শিক্ষা", en: "Education" },
  other: { bn: "অন্যান্য", en: "Other" },
};

const PRECISION_TEXT: Record<LocationPrecision, { bn: string; en: string }> = {
  Exact: { bn: "সুনির্দিষ্ট স্থান", en: "Exact" },
  Upazila: { bn: "উপজেলা", en: "Upazila" },
  "District-wide": { bn: "জেলাব্যাপী", en: "District-wide" },
  National: { bn: "জাতীয়", en: "National" },
};

const CONTENT_TYPE_TEXT: Record<ContentType, { bn: string; en: string }> = {
  news: { bn: "সংবাদ", en: "News" },
  analysis: { bn: "বিশ্লেষণ", en: "Analysis" },
  editorial: { bn: "সম্পাদকীয়", en: "Editorial" },
  opinion: { bn: "মতামত", en: "Opinion" },
  feature: { bn: "ফিচার", en: "Feature" },
};

const LANGUAGE_TEXT: Record<FilterLanguage, { bn: string; en: string }> = {
  bn: { bn: "বাংলা", en: "Bangla" },
  en: { bn: "ইংরেজি", en: "English" },
  bilingual: { bn: "দ্বিভাষিক BN+EN", en: "Bilingual BN+EN" },
};

const COVERAGE_SCOPE_TEXT: Record<CoverageScopeFilter, { bn: string; en: string }> = {
  international: { bn: "আন্তর্জাতিক", en: "International" },
  national: { bn: "জাতীয়", en: "National" },
  local: { bn: "স্থানীয়", en: "Local" },
  local_only: { bn: "শুধু স্থানীয়", en: "Local-Only" },
};

const SORT_TEXT: Record<ClusterSortMode, { bn: string; en: string }> = {
  relevance: { bn: "প্রাসঙ্গিকতা", en: "Relevance" },
  newest: { bn: "নতুন আগে", en: "Latest" },
  oldest: { bn: "পুরোনো আগে", en: "Oldest" },
  corroboration: { bn: "সর্বোচ্চ সহ-প্রতিবেদন", en: "Highest Corroboration" },
  sources: { bn: "সর্বাধিক সূত্র", en: "Most Sources" },
};

function firstParam(val: string | string[] | undefined): string | undefined {
  if (Array.isArray(val)) return val[0];
  return val;
}

function splitCsvTokens(val: string | string[] | undefined): string[] {
  if (val === undefined) return [];
  const rawList = Array.isArray(val) ? val : [val];
  const seen = new Set<string>();
  const out: string[] = [];
  for (const item of rawList) {
    for (const part of item.split(",")) {
      const trimmed = part.trim();
      if (trimmed && !seen.has(trimmed)) {
        seen.add(trimmed);
        out.push(trimmed);
      }
    }
  }
  return out;
}

function parseValidEnumCsv<T extends string>(
  val: string | string[] | undefined,
  allowed: ReadonlySet<T>,
): T[] {
  const out: T[] = [];
  for (const token of splitCsvTokens(val)) {
    if (allowed.has(token as T)) {
      out.push(token as T);
    }
  }
  return out;
}

function isValidYmd(value: string): boolean {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) return false;
  const [y, m, d] = value.split("-").map(Number);
  const dt = new Date(Date.UTC(y, m - 1, d));
  return (
    dt.getUTCFullYear() === y &&
    dt.getUTCMonth() === m - 1 &&
    dt.getUTCDate() === d
  );
}

function shiftBstDate(ymd: string, deltaDays: number): string {
  const [y, m, d] = ymd.split("-").map(Number);
  const dt = new Date(Date.UTC(y, m - 1, d + deltaDays));
  const yy = String(dt.getUTCFullYear()).padStart(4, "0");
  const mm = String(dt.getUTCMonth() + 1).padStart(2, "0");
  const dd = String(dt.getUTCDate()).padStart(2, "0");
  return `${yy}-${mm}-${dd}`;
}

export function getTodayBst(now: Date = new Date()): string {
  const parts = new Intl.DateTimeFormat("en-CA", {
    timeZone: "Asia/Dhaka",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
  }).formatToParts(now);
  const map: Record<string, string> = {};
  for (const part of parts) {
    if (part.type !== "literal") map[part.type] = part.value;
  }
  return `${map.year ?? "1970"}-${map.month ?? "01"}-${map.day ?? "01"}`;
}

function cleanPcode(val: string | undefined): string | undefined {
  const trimmed = val?.trim();
  if (!trimmed || !/^[A-Za-z0-9_-]{2,32}$/.test(trimmed)) return undefined;
  return trimmed;
}

export function parseFeedFilterParams(raw: RawSearchParams): ParsedFeedUrlState {
  const rawView = firstParam(raw.view)?.trim();
  const activeView =
    rawView === "blindspot" || rawView === "local" ? rawView : undefined;

  const precisions = parseValidEnumCsv(raw.precision, VALID_PRECISIONS);
  const categories = parseValidEnumCsv(raw.category, VALID_CATEGORIES);
  const content_types = parseValidEnumCsv(raw.content_type, VALID_CONTENT_TYPES);

  const rawDate = firstParam(raw.date)?.trim();
  const rawFrom = firstParam(raw.from)?.trim();
  const rawTo = firstParam(raw.to)?.trim();
  const rawAllDates = firstParam(raw.all_dates)?.trim() === "true";

  let from = rawFrom && isValidYmd(rawFrom) ? rawFrom : undefined;
  let to = rawTo && isValidYmd(rawTo) ? rawTo : undefined;
  if (from && to && from > to) {
    [from, to] = [to, from];
  }
  const date =
    !from && !to && rawDate && isValidYmd(rawDate) ? rawDate : undefined;
  const all_dates = !from && !to && !date && rawAllDates ? true : undefined;

  const division_id = cleanPcode(firstParam(raw.division_id));
  const district_id = cleanPcode(firstParam(raw.district_id));
  const upazila_id = cleanPcode(firstParam(raw.upazila_id));
  const include_mentioned_districts =
    firstParam(raw.include_mentioned_districts)?.trim() === "true"
      ? true
      : undefined;

  const rawMinCorr = firstParam(raw.min_corroboration)?.trim();
  const parsedMinCorr = rawMinCorr ? Number(rawMinCorr) : NaN;
  const min_corroboration =
    Number.isFinite(parsedMinCorr) && parsedMinCorr >= 0 && parsedMinCorr <= 100
      ? parsedMinCorr
      : undefined;

  const rawMinSources = firstParam(raw.min_sources)?.trim();
  const parsedMinSources = rawMinSources ? Number(rawMinSources) : NaN;
  const min_sources =
    Number.isInteger(parsedMinSources) &&
    parsedMinSources >= 1 &&
    parsedMinSources <= 100
      ? parsedMinSources
      : undefined;

  const rawScope = firstParam(raw.coverage_scope)?.trim();
  const coverage_scope =
    rawScope && VALID_COVERAGE_SCOPES.has(rawScope as CoverageScopeFilter)
      ? (rawScope as CoverageScopeFilter)
      : undefined;

  const travel_alerts_only =
    firstParam(raw.travel_alerts_only)?.trim() === "true" ? true : undefined;
  const developing_only =
    firstParam(raw.developing_only)?.trim() === "true" ? true : undefined;

  const rawLang = firstParam(raw.language)?.trim();
  const language =
    rawLang && VALID_LANGUAGES.has(rawLang as FilterLanguage)
      ? (rawLang as FilterLanguage)
      : undefined;

  const outlet_ids = splitCsvTokens(raw.outlet_id)
    .filter((slug) => /^[A-Za-z0-9_-]{1,80}$/.test(slug))
    .slice(0, 20);

  const rawQ = firstParam(raw.q)?.trim();
  const q = rawQ && rawQ.length > 0 ? rawQ : undefined;

  const rawSort = firstParam(raw.sort)?.trim();
  const sort =
    rawSort && VALID_SORT_MODES.has(rawSort as ClusterSortMode)
      ? rawSort === "relevance" && !q
        ? undefined
        : (rawSort as ClusterSortMode)
      : undefined;

  const rawCursor = firstParam(raw.cursor)?.trim();
  const cursor = rawCursor && rawCursor.length > 0 ? rawCursor : undefined;

  return {
    activeView,
    precisions,
    categories,
    content_types,
    date,
    from,
    to,
    all_dates,
    division_id,
    district_id,
    upazila_id,
    include_mentioned_districts,
    min_corroboration,
    min_sources,
    coverage_scope,
    travel_alerts_only,
    developing_only,
    language,
    outlet_ids,
    q,
    sort,
    cursor,
  };
}

export function serializeFeedFilterParams(
  state: ParsedFeedUrlState,
  opts: { includeCursor?: boolean } = {},
): URLSearchParams {
  const params = new URLSearchParams();
  if (state.activeView) params.set("view", state.activeView);
  if (state.q && state.q.trim()) params.set("q", state.q.trim());
  if (state.division_id) params.set("division_id", state.division_id);
  if (state.district_id) params.set("district_id", state.district_id);
  if (state.upazila_id) params.set("upazila_id", state.upazila_id);
  if (state.include_mentioned_districts === true) {
    params.set("include_mentioned_districts", "true");
  }
  if (state.precisions.length > 0) {
    params.set("precision", state.precisions.join(","));
  }
  if (state.categories.length > 0) {
    params.set("category", state.categories.join(","));
  }
  if (state.content_types.length > 0) {
    params.set("content_type", state.content_types.join(","));
  }
  if (
    typeof state.min_corroboration === "number" &&
    Number.isFinite(state.min_corroboration)
  ) {
    params.set("min_corroboration", String(state.min_corroboration));
  }
  if (
    typeof state.min_sources === "number" &&
    Number.isInteger(state.min_sources) &&
    state.min_sources >= 1
  ) {
    params.set("min_sources", String(state.min_sources));
  }
  if (state.coverage_scope) {
    params.set("coverage_scope", state.coverage_scope);
  }
  if (state.language) {
    params.set("language", state.language);
  }
  if (state.outlet_ids.length > 0) {
    params.set("outlet_id", state.outlet_ids.slice(0, 20).join(","));
  }
  if (state.from) params.set("from", state.from);
  if (state.to) params.set("to", state.to);
  if (!state.from && !state.to && !state.all_dates && state.date) {
    params.set("date", state.date);
  }
  if (!state.from && !state.to && !state.date && state.all_dates === true) {
    params.set("all_dates", "true");
  }
  if (state.travel_alerts_only === true) {
    params.set("travel_alerts_only", "true");
  }
  if (state.developing_only === true) {
    params.set("developing_only", "true");
  }
  if (state.sort) {
    params.set("sort", state.sort);
  }
  if (opts.includeCursor === true && state.cursor) {
    params.set("cursor", state.cursor);
  }
  return params;
}

export function buildFeedHref(
  locale: LanguageCode,
  state: ParsedFeedUrlState,
  opts: { includeCursor?: boolean } = {},
): string {
  const qs = serializeFeedFilterParams(state, opts).toString();
  return qs ? `/${locale}?${qs}` : `/${locale}`;
}

export function hasAnyActiveFilter(state: ParsedFeedUrlState): boolean {
  return Boolean(
    state.activeView ||
      state.precisions.length > 0 ||
      state.categories.length > 0 ||
      state.content_types.length > 0 ||
      state.date ||
      state.from ||
      state.to ||
      state.all_dates ||
      state.division_id ||
      state.district_id ||
      state.upazila_id ||
      state.include_mentioned_districts ||
      state.min_corroboration !== undefined ||
      state.min_sources !== undefined ||
      state.coverage_scope ||
      state.travel_alerts_only ||
      state.developing_only ||
      state.language ||
      state.outlet_ids.length > 0 ||
      state.q ||
      state.sort,
  );
}

export function countAdvancedFilters(state: ParsedFeedUrlState): number {
  let count = 0;
  if (state.content_types.length > 0) count += 1;
  if (state.language) count += 1;
  if (state.min_corroboration !== undefined) count += 1;
  if (state.min_sources !== undefined) count += 1;
  if (state.coverage_scope) count += 1;
  if (state.precisions.length > 0) count += 1;
  if (state.outlet_ids.length > 0) count += 1;
  return count;
}

export function detectDatePreset(
  state: ParsedFeedUrlState,
  todayBst: string,
): DatePreset {
  if (state.date) {
    return state.date === todayBst ? "today" : "custom";
  }
  if (state.from || state.to) {
    if (state.from === todayBst && state.to === todayBst) return "today";
    if (state.from === shiftBstDate(todayBst, -1) && state.to === todayBst) {
      return "24h";
    }
    if (state.from === shiftBstDate(todayBst, -6) && state.to === todayBst) {
      return "7d";
    }
    if (state.from === shiftBstDate(todayBst, -29) && state.to === todayBst) {
      return "30d";
    }
    return "custom";
  }
  return "all";
}

export function resolveDatePresetBounds(
  preset: Exclude<DatePreset, "custom">,
  todayBst: string,
): Pick<ParsedFeedUrlState, "date" | "from" | "to" | "all_dates"> {
  switch (preset) {
    case "all":
      return { from: undefined, to: undefined, all_dates: undefined, date: undefined };
    case "today":
      return { from: todayBst, to: todayBst, all_dates: undefined, date: undefined };
    case "24h":
      return {
        from: shiftBstDate(todayBst, -1),
        to: todayBst,
        all_dates: undefined,
        date: undefined,
      };
    case "7d":
      return {
        from: shiftBstDate(todayBst, -6),
        to: todayBst,
        all_dates: undefined,
        date: undefined,
      };
    case "30d":
      return {
        from: shiftBstDate(todayBst, -29),
        to: todayBst,
        all_dates: undefined,
        date: undefined,
      };
  }
}

export function hasNationalGeoConflict(state: ParsedFeedUrlState): boolean {
  const isStrictlyNational =
    state.precisions.length === 1 && state.precisions[0] === "National";
  const hasGeo = Boolean(state.division_id || state.district_id || state.upazila_id);
  return isStrictlyNational && hasGeo;
}

export function buildActiveFilterChips(
  locale: LanguageCode,
  state: ParsedFeedUrlState,
  lookups: FilterChipLookups = {},
): ActiveFilterChip[] {
  const chips: ActiveFilterChip[] = [];

  const nextHref = (patch: Partial<ParsedFeedUrlState>): string =>
    buildFeedHref(locale, { ...state, ...patch, cursor: undefined });

  if (state.activeView) {
    chips.push({
      id: "view",
      label:
        state.activeView === "blindspot"
          ? locale === "bn"
            ? "স্থানীয় ব্লাইন্ডস্পট"
            : "Local Blindspot"
          : locale === "bn"
            ? "স্থানীয়"
            : "Local",
      tone: state.activeView === "blindspot" ? "local" : "default",
      removeHref: nextHref({ activeView: undefined }),
    });
  }

  if (state.division_id) {
    const divInfo =
      lookups.divisionsById?.get(state.division_id) ??
      DIVISION_NAMES[state.division_id];
    const label = divInfo
      ? locale === "bn"
        ? divInfo.name_bn
        : divInfo.name_en
      : state.division_id;
    chips.push({
      id: "division",
      label,
      tone: "geo",
      removeHref: nextHref({
        division_id: undefined,
        district_id: undefined,
        upazila_id: undefined,
        include_mentioned_districts: undefined,
      }),
    });
  }

  if (state.district_id) {
    const distInfo = lookups.districtsById?.get(state.district_id);
    const label = distInfo
      ? locale === "bn"
        ? distInfo.name_bn
        : distInfo.name_en
      : state.district_id;
    chips.push({
      id: "district",
      label,
      tone: "geo",
      removeHref: nextHref({
        district_id: undefined,
        upazila_id: undefined,
        include_mentioned_districts: state.division_id
          ? state.include_mentioned_districts
          : undefined,
      }),
    });
  }

  if (state.upazila_id) {
    const upzInfo = lookups.upazilasById?.get(state.upazila_id);
    const label = upzInfo
      ? locale === "bn"
        ? upzInfo.name_bn
        : upzInfo.name_en
      : state.upazila_id;
    chips.push({
      id: "upazila",
      label,
      tone: "geo",
      removeHref: nextHref({ upazila_id: undefined }),
    });
  }

  if (state.include_mentioned_districts === true) {
    chips.push({
      id: "include_mentioned_districts",
      label:
        locale === "bn" ? "উল্লিখিত জেলাসহ" : "Include mentioned districts",
      tone: "geo",
      removeHref: nextHref({ include_mentioned_districts: undefined }),
    });
  }

  for (const precision of state.precisions) {
    chips.push({
      id: `precision:${precision}`,
      label: PRECISION_TEXT[precision][locale],
      tone: precision === "National" ? "national" : "geo",
      removeHref: nextHref({
        precisions: state.precisions.filter((p) => p !== precision),
      }),
    });
  }

  for (const category of state.categories) {
    chips.push({
      id: `category:${category}`,
      label: CATEGORY_TEXT[category][locale],
      tone: "default",
      removeHref: nextHref({
        categories: state.categories.filter((c) => c !== category),
      }),
    });
  }

  for (const ct of state.content_types) {
    chips.push({
      id: `content_type:${ct}`,
      label: CONTENT_TYPE_TEXT[ct][locale],
      tone: "default",
      removeHref: nextHref({
        content_types: state.content_types.filter((item) => item !== ct),
      }),
    });
  }

  if (state.min_corroboration !== undefined) {
    chips.push({
      id: "min_corroboration",
      label:
        locale === "bn"
          ? `সহ-প্রতিবেদন ${state.min_corroboration}+`
          : `Corroboration ${state.min_corroboration}+`,
      tone: "default",
      removeHref: nextHref({ min_corroboration: undefined }),
    });
  }

  if (state.min_sources !== undefined) {
    chips.push({
      id: "min_sources",
      label:
        locale === "bn"
          ? `ন্যূনতম ${state.min_sources}+ সূত্র`
          : `${state.min_sources}+ sources`,
      tone: "default",
      removeHref: nextHref({ min_sources: undefined }),
    });
  }

  if (state.date) {
    chips.push({
      id: "date",
      label: `${state.date} BST`,
      tone: "default",
      removeHref: nextHref({ date: undefined }),
    });
  } else if (state.from || state.to) {
    const rangeLabel =
      state.from && state.to
        ? state.from === state.to
          ? `${state.from} BST`
          : `${state.from} → ${state.to} BST`
        : state.from
          ? `${locale === "bn" ? "শুরু" : "From"} ${state.from}`
          : `${locale === "bn" ? "পর্যন্ত" : "To"} ${state.to}`;
    chips.push({
      id: "date_range",
      label: rangeLabel,
      tone: "default",
      removeHref: nextHref({ from: undefined, to: undefined }),
    });
  } else if (state.all_dates === true) {
    chips.push({
      id: "all_dates",
      label: locale === "bn" ? "সব তারিখ (আর্কাইভ)" : "All Dates (Archive)",
      tone: "default",
      removeHref: nextHref({ all_dates: undefined }),
    });
  }

  if (state.travel_alerts_only === true) {
    chips.push({
      id: "travel_alerts_only",
      label: locale === "bn" ? "যাতায়াত সতর্কতা" : "Travel Alerts",
      tone: "hazard",
      removeHref: nextHref({ travel_alerts_only: undefined }),
    });
  }

  if (state.developing_only === true) {
    chips.push({
      id: "developing_only",
      label: locale === "bn" ? "চলমান ঘটনা" : "Developing Events",
      tone: "default",
      removeHref: nextHref({ developing_only: undefined }),
    });
  }

  if (state.language) {
    chips.push({
      id: "language",
      label: LANGUAGE_TEXT[state.language][locale],
      tone: "default",
      removeHref: nextHref({ language: undefined }),
    });
  }

  if (state.coverage_scope) {
    const tone: ActiveFilterChip["tone"] =
      state.coverage_scope === "international"
        ? "intl"
        : state.coverage_scope === "national"
          ? "national"
          : "local";
    chips.push({
      id: "coverage_scope",
      label: COVERAGE_SCOPE_TEXT[state.coverage_scope][locale],
      tone,
      removeHref: nextHref({ coverage_scope: undefined }),
    });
  }

  for (const outletId of state.outlet_ids) {
    const outlet = lookups.outletsById?.get(outletId);
    const label = outlet
      ? locale === "bn"
        ? outlet.name_bn
        : outlet.name_en
      : outletId;
    chips.push({
      id: `outlet:${outletId}`,
      label,
      tone: "default",
      removeHref: nextHref({
        outlet_ids: state.outlet_ids.filter((id) => id !== outletId),
      }),
    });
  }

  if (state.sort) {
    chips.push({
      id: "sort",
      label: `${locale === "bn" ? "সাজানো:" : "Sort:"} ${SORT_TEXT[state.sort][locale]}`,
      tone: "default",
      removeHref: nextHref({ sort: undefined }),
    });
  }

  if (state.q) {
    chips.push({
      id: "q",
      label: `“${state.q}”`,
      tone: "default",
      removeHref: nextHref({
        q: undefined,
        sort: state.sort === "relevance" ? undefined : state.sort,
      }),
    });
  }

  return chips;
}

export function toClusterApiFilters(
  state: ParsedFeedUrlState,
  opts: { limit?: number } = {},
): ClusterSearchFilters {
  return {
    precisions: state.precisions.length > 0 ? state.precisions : undefined,
    categories: state.categories.length > 0 ? state.categories : undefined,
    content_types: state.content_types.length > 0 ? state.content_types : undefined,
    date: state.date,
    from: state.from,
    to: state.to,
    all_dates: state.all_dates,
    division_id: state.division_id,
    district_id: state.district_id,
    upazila_id: state.upazila_id,
    include_mentioned_districts: state.include_mentioned_districts,
    exclude_national: state.activeView === "local" ? true : undefined,
    local_only: state.activeView === "blindspot" ? true : undefined,
    min_corroboration: state.min_corroboration,
    min_sources: state.min_sources,
    coverage_scope: state.coverage_scope,
    travel_alerts_only: state.travel_alerts_only,
    developing_only: state.developing_only,
    language: state.language,
    outlet_ids: state.outlet_ids.length > 0 ? state.outlet_ids : undefined,
    q: state.q,
    sort: state.sort,
    cursor: state.cursor,
    limit: opts.limit,
  };
}

export const FEED_FILTER_PRESETS: readonly FeedFilterPreset[] = [
  {
    id: "verified_today",
    labelKey: "presetVerifiedToday",
    datePreset: "today",
    state: {
      min_corroboration: 70,
      min_sources: 2,
    },
  },
  {
    id: "district_blindspots",
    labelKey: "presetDistrictBlindspots",
    state: {
      coverage_scope: "local_only",
      sort: "corroboration",
    },
  },
  {
    id: "intl_coverage",
    labelKey: "presetIntlCoverage",
    state: {
      coverage_scope: "international",
      sort: "newest",
    },
  },
  {
    id: "bilingual_corroborated",
    labelKey: "presetBilingualCorroborated",
    state: {
      language: "bilingual",
      min_corroboration: 70,
    },
  },
] as const;

export function buildPresetState(
  preset: FeedFilterPreset,
  todayBst: string,
): ParsedFeedUrlState {
  const base = parseFeedFilterParams({});
  const dateBounds = preset.datePreset
    ? resolveDatePresetBounds(preset.datePreset, todayBst)
    : {};
  return {
    ...base,
    ...dateBounds,
    ...preset.state,
  };
}
