"use client";

import {
  useEffect,
  useMemo,
  useRef,
  useState,
  useTransition,
  type FormEvent,
} from "react";
import Link from "next/link";
import { useRouter } from "next/navigation";
import {
  Activity,
  AlertTriangle,
  EyeOff,
  Loader2,
  RotateCcw,
  Search,
  SlidersHorizontal,
  X,
} from "lucide-react";
import {
  SearchableCombobox,
  type ComboboxOption,
} from "@/components/filters/SearchableCombobox";
import { fetchFilterOptions } from "@/lib/api";
import {
  buildFeedHref,
  buildPresetState,
  countAdvancedFilters,
  detectDatePreset,
  FEED_FILTER_PRESETS,
  getTodayBst,
  hasAnyActiveFilter,
  hasNationalGeoConflict,
  parseFeedFilterParams,
  resolveDatePresetBounds,
  serializeFeedFilterParams,
  type ParsedFeedUrlState,
} from "@/lib/filterUrl";
import { DIVISIONS, getDistrictsByDivision } from "@/lib/geo";
import {
  ALL_CATEGORIES,
  ALL_CONTENT_TYPES,
  ALL_PRECISIONS,
  CATEGORY_LABELS,
  CONTENT_TYPE_LABELS,
  getDictionary,
  PRECISION_LABELS,
  SCOPE_LABELS,
} from "@/lib/i18n";
import type {
  LanguageCode,
  LocationPrecision,
  NewsCategory,
} from "@/types/contract";
import type {
  ClusterSortMode,
  ContentType,
  CoverageScopeFilter,
  DatePreset,
  FacetBucket,
  FilterLanguage,
  FilterOptionOutlet,
  FilterOptionUpazila,
  NewsFacetsResponse,
} from "@/types/trace";

interface FeedFilterBarProps {
  locale: LanguageCode;
  initialState: ParsedFeedUrlState;
  todayBst?: string;
  facets?: NewsFacetsResponse | null;
  initialOutlets?: FilterOptionOutlet[];
  initialUpazilas?: FilterOptionUpazila[];
  compact?: boolean;
}

function toCountMap(buckets?: FacetBucket[]): Map<string, number> {
  if (!buckets) return new Map();
  return new Map(buckets.map((b) => [b.value, b.count]));
}

export function FeedFilterBar({
  locale,
  initialState,
  todayBst,
  facets,
  initialOutlets,
  initialUpazilas,
  compact = false,
}: FeedFilterBarProps) {
  const dict = getDictionary(locale);
  const router = useRouter();
  const [isPending, startTransition] = useTransition();

  const resolvedTodayBst = todayBst ?? getTodayBst();
  const resolvedInitialState = initialState;
  const serializedKey = useMemo(
    () => serializeFeedFilterParams(resolvedInitialState).toString(),
    [resolvedInitialState],
  );

  const [state, setState] = useState<ParsedFeedUrlState>(resolvedInitialState);
  const [qInput, setQInput] = useState(resolvedInitialState.q ?? "");
  const [tier2Open, setTier2Open] = useState(
    () => countAdvancedFilters(resolvedInitialState) > 0,
  );
  const [customDateOpen, setCustomDateOpen] = useState(
    () => detectDatePreset(resolvedInitialState, resolvedTodayBst) === "custom",
  );

  // Lazy-loaded metadata state
  const [outlets, setOutlets] = useState<FilterOptionOutlet[]>(
    () => initialOutlets ?? [],
  );
  const [outletsLoaded, setOutletsLoaded] = useState(
    () => Boolean(initialOutlets && initialOutlets.length > 0),
  );
  const [outletsLoading, setOutletsLoading] = useState(false);

  const upazilaCacheRef = useRef<Map<string, FilterOptionUpazila[]>>(new Map());
  if (
    resolvedInitialState.district_id &&
    initialUpazilas &&
    initialUpazilas.length > 0 &&
    !upazilaCacheRef.current.has(resolvedInitialState.district_id)
  ) {
    upazilaCacheRef.current.set(
      resolvedInitialState.district_id,
      initialUpazilas,
    );
  }
  const [upazilasVersion, setUpazilasVersion] = useState(0);
  const [upazilasLoading, setUpazilasLoading] = useState(false);

  // Sync local state strictly whenever URL props change externally
  useEffect(() => {
    setState(resolvedInitialState);
    setQInput(resolvedInitialState.q ?? "");
    const preset = detectDatePreset(resolvedInitialState, resolvedTodayBst);
    setCustomDateOpen(preset === "custom" || preset === "24h");
    if (countAdvancedFilters(resolvedInitialState) > 0) {
      setTier2Open(true);
    }
  }, [serializedKey, resolvedInitialState, resolvedTodayBst]);

  // Seed initialOutlets if provided by SSR later
  useEffect(() => {
    if (initialOutlets && initialOutlets.length > 0) {
      setOutlets(initialOutlets);
      setOutletsLoaded(true);
    }
  }, [initialOutlets]);

  // Lazy-load outlets once when Tier 2 opens
  useEffect(() => {
    if (!tier2Open || outletsLoaded || outletsLoading) return;
    let cancelled = false;
    setOutletsLoading(true);
    fetchFilterOptions({ includeUpazilas: false }).then((res) => {
      if (cancelled) return;
      if (res.ok) {
        setOutlets(res.data.outlets);
        setOutletsLoaded(true);
      }
      setOutletsLoading(false);
    });
    return () => {
      cancelled = true;
    };
  }, [tier2Open, outletsLoaded, outletsLoading]);

  // Lazy-load upazilas per district_id
  useEffect(() => {
    const distId = state.district_id;
    if (!distId || upazilaCacheRef.current.has(distId)) return;
    let cancelled = false;
    setUpazilasLoading(true);
    fetchFilterOptions({ districtId: distId, includeOutlets: false }).then(
      (res) => {
        if (cancelled) return;
        if (res.ok) {
          upazilaCacheRef.current.set(distId, res.data.upazilas);
          setUpazilasVersion((v) => v + 1);
        }
        setUpazilasLoading(false);
      },
    );
    return () => {
      cancelled = true;
    };
  }, [state.district_id]);

  const navigateTo = (nextState: ParsedFeedUrlState) => {
    const cleaned: ParsedFeedUrlState = { ...nextState, cursor: undefined };
    setState(cleaned);
    startTransition(() => {
      router.push(buildFeedHref(locale, cleaned));
    });
  };

  const handleSearchSubmit = (e: FormEvent) => {
    e.preventDefault();
    const trimmed = qInput.trim();
    const nextSort =
      !trimmed && state.sort === "relevance" ? undefined : state.sort;
    navigateTo({ ...state, q: trimmed || undefined, sort: nextSort });
  };

  const handleClearSearch = () => {
    setQInput("");
    if (state.q) {
      navigateTo({
        ...state,
        q: undefined,
        sort: state.sort === "relevance" ? undefined : state.sort,
      });
    }
  };

  const handleDivisionChange = (nextDiv: string) => {
    const divId = nextDiv || undefined;
    const validDistricts = getDistrictsByDivision(divId);
    const keepDistrict =
      state.district_id && validDistricts.some((d) => d.id === state.district_id);
    const nextDistrictId = keepDistrict ? state.district_id : undefined;
    const nextUpazilaId = keepDistrict ? state.upazila_id : undefined;
    const keepMentioned =
      divId || nextDistrictId ? state.include_mentioned_districts : undefined;
    navigateTo({
      ...state,
      division_id: divId,
      district_id: nextDistrictId,
      upazila_id: nextUpazilaId,
      include_mentioned_districts: keepMentioned,
    });
  };

  const handleDistrictChange = (nextIds: string[]) => {
    const nextDistrictId = nextIds[0] || undefined;
    const keepMentioned =
      state.division_id || nextDistrictId
        ? state.include_mentioned_districts
        : undefined;
    navigateTo({
      ...state,
      district_id: nextDistrictId,
      upazila_id: undefined,
      include_mentioned_districts: keepMentioned,
    });
  };

  const handleDatePresetClick = (preset: DatePreset) => {
    if (preset === "custom") {
      setCustomDateOpen(true);
      return;
    }
    setCustomDateOpen(false);
    const bounds = resolveDatePresetBounds(preset, resolvedTodayBst);
    const isStrictlyNational =
      state.precisions.length === 1 && state.precisions[0] === "National";
    if (preset === "all" && isStrictlyNational) {
      navigateTo({
        ...state,
        ...bounds,
        all_dates: true,
      });
      return;
    }
    navigateTo({
      ...state,
      ...bounds,
    });
  };

  const handleReset = () => {
    const empty = parseFeedFilterParams({});
    setQInput("");
    setCustomDateOpen(false);
    setState(empty);
    startTransition(() => {
      router.push(`/${locale}`);
    });
  };

  // Live facet count maps
  const divisionCounts = useMemo(
    () => toCountMap(facets?.divisions),
    [facets?.divisions],
  );
  const categoryCounts = useMemo(
    () => toCountMap(facets?.categories),
    [facets?.categories],
  );
  const precisionCounts = useMemo(
    () => toCountMap(facets?.precisions),
    [facets?.precisions],
  );
  const contentTypeCounts = useMemo(
    () => toCountMap(facets?.content_types),
    [facets?.content_types],
  );
  const languageCounts = useMemo(
    () => toCountMap(facets?.languages),
    [facets?.languages],
  );
  const scopeCounts = useMemo(
    () => toCountMap(facets?.coverage_scopes),
    [facets?.coverage_scopes],
  );

  const divisionsById = useMemo(
    () => new Map(DIVISIONS.map((d) => [d.id, d])),
    [],
  );

  const districtOptions = useMemo<ComboboxOption[]>(() => {
    const list = getDistrictsByDivision(state.division_id);
    return list.map((dist) => {
      const div = divisionsById.get(dist.division_id);
      return {
        id: dist.id,
        label: locale === "bn" ? dist.name_bn : dist.name_en,
        searchText: `${dist.name_en} ${dist.name_bn}`,
        group: div ? (locale === "bn" ? div.name_bn : div.name_en) : undefined,
      };
    });
  }, [state.division_id, divisionsById, locale]);

  const currentUpazilas = useMemo(() => {
    if (!state.district_id) return [];
    void upazilasVersion;
    return upazilaCacheRef.current.get(state.district_id) ?? [];
  }, [state.district_id, upazilasVersion]);

  const upazilaOptions = useMemo<ComboboxOption[]>(
    () =>
      currentUpazilas.map((upz) => ({
        id: upz.id,
        label: locale === "bn" ? upz.name_bn : upz.name_en,
        searchText: `${upz.name_en} ${upz.name_bn}`,
      })),
    [currentUpazilas, locale],
  );

  const categoryOptions = useMemo<ComboboxOption[]>(
    () =>
      ALL_CATEGORIES.map((cat) => ({
        id: cat,
        label: CATEGORY_LABELS[cat][locale],
        searchText: `${CATEGORY_LABELS[cat].en} ${CATEGORY_LABELS[cat].bn}`,
        count: facets ? (categoryCounts.get(cat) ?? 0) : undefined,
      })),
    [categoryCounts, facets, locale],
  );

  const outletOptions = useMemo<ComboboxOption[]>(
    () =>
      outlets.map((outlet) => ({
        id: outlet.id,
        label: locale === "bn" ? outlet.name_bn : outlet.name_en,
        searchText: `${outlet.name_en} ${outlet.name_bn} ${outlet.id}`,
        group: SCOPE_LABELS[outlet.scope][locale],
      })),
    [outlets, locale],
  );

  const activeDatePreset = detectDatePreset(state, resolvedTodayBst);
  const showCustomDateInputs =
    customDateOpen ||
    activeDatePreset === "custom" ||
    activeDatePreset === "24h";
  const advancedCount = countAdvancedFilters(state);
  const anyActive = hasAnyActiveFilter(state);
  const geoActive = Boolean(state.division_id || state.district_id);
  const blindspotActive =
    state.coverage_scope === "local_only" || state.activeView === "blindspot";
  const geoConflict = hasNationalGeoConflict(state);
  const hasQuery = Boolean(qInput.trim() || state.q);

  const selectClass =
    "w-full rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2.5 py-2 text-xs font-medium text-[var(--ink-primary)] focus:border-[var(--brand-forest)] focus:outline-none";

  const labelClass =
    "mb-1 block text-[11px] font-semibold tracking-wide text-[var(--ink-secondary)]";

  return (
    <section
      aria-label={locale === "bn" ? "অনুসন্ধান ও ফিল্টার" : "Search and filters"}
      className={`rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] ${
        compact ? "p-3.5 sm:p-4 space-y-3" : "p-4 sm:p-5 space-y-4"
      } ${isPending ? "opacity-85 transition-opacity" : ""}`}
    >
      {/* Tier 1 Row 1: Hybrid Search + Quick Lenses */}
      <form
        onSubmit={handleSearchSubmit}
        role="search"
        className="flex flex-col gap-2.5 lg:flex-row lg:items-center"
      >
        <div className="relative flex-1">
          <Search
            className="pointer-events-none absolute left-3 top-1/2 h-4 w-4 -translate-y-1/2 text-[var(--ink-secondary)]"
            aria-hidden="true"
          />
          <input
            id="filter-search"
            type="search"
            value={qInput}
            onChange={(e) => setQInput(e.target.value)}
            placeholder={dict.searchPlaceholder}
            aria-label={dict.searchPlaceholder}
            className="w-full rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] py-2 pl-9 pr-8 text-xs sm:text-sm text-[var(--ink-primary)] placeholder:text-[var(--ink-muted)] focus:border-[var(--brand-forest)] focus:outline-none"
          />
          {qInput.length > 0 && (
            <button
              type="button"
              onClick={handleClearSearch}
              aria-label={dict.clearSearchLabel}
              className="absolute right-2.5 top-1/2 -translate-y-1/2 rounded-[var(--radius-xs)] p-0.5 text-[var(--ink-secondary)] hover:bg-[var(--border-subtle)] hover:text-[var(--ink-primary)] cursor-pointer"
            >
              <X className="h-3.5 w-3.5" aria-hidden="true" />
            </button>
          )}
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <button
            type="submit"
            disabled={isPending}
            className="inline-flex items-center justify-center gap-1.5 rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-4 py-2 text-xs font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] transition-colors cursor-pointer"
          >
            {isPending && (
              <Loader2 className="h-3.5 w-3.5 animate-spin" aria-hidden="true" />
            )}
            <span>{dict.searchButton}</span>
          </button>

          <button
            type="button"
            aria-pressed={Boolean(state.travel_alerts_only)}
            onClick={() =>
              navigateTo({
                ...state,
                travel_alerts_only: state.travel_alerts_only ? undefined : true,
              })
            }
            className={`inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border px-2.5 py-2 text-xs font-bold transition-colors cursor-pointer whitespace-nowrap ${
              state.travel_alerts_only
                ? "border-[var(--alert-hazard)] bg-[var(--alert-hazard)] text-white"
                : "border-[var(--border-rule)] bg-[var(--bg-canvas)] text-[var(--ink-primary)] hover:border-[var(--alert-hazard)] hover:text-[var(--alert-hazard-ink)]"
            }`}
          >
            <AlertTriangle className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
            <span>{dict.travelAlertsOnly}</span>
          </button>

          <button
            type="button"
            aria-pressed={blindspotActive}
            onClick={() =>
              navigateTo({
                ...state,
                activeView:
                  state.activeView === "blindspot" ? undefined : state.activeView,
                coverage_scope: blindspotActive ? undefined : "local_only",
              })
            }
            className={`inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border px-2.5 py-2 text-xs font-bold transition-colors cursor-pointer whitespace-nowrap ${
              blindspotActive
                ? "border-[var(--scope-local)] bg-[var(--scope-local)] text-white"
                : "border-[var(--border-rule)] bg-[var(--bg-canvas)] text-[var(--ink-primary)] hover:border-[var(--scope-local)] hover:text-[var(--scope-local-ink)]"
            }`}
          >
            <EyeOff className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
            <span>{dict.localBlindspotQuick}</span>
          </button>

          <button
            type="button"
            aria-pressed={Boolean(state.developing_only)}
            onClick={() =>
              navigateTo({
                ...state,
                developing_only: state.developing_only ? undefined : true,
              })
            }
            className={`inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border px-2.5 py-2 text-xs font-bold transition-colors cursor-pointer whitespace-nowrap ${
              state.developing_only
                ? "border-[var(--brand-forest)] bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
                : "border-[var(--border-rule)] bg-[var(--bg-canvas)] text-[var(--ink-primary)] hover:border-[var(--brand-forest)]"
            }`}
          >
            <Activity className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
            <span>{dict.developingQuick}</span>
          </button>
        </div>
      </form>

      {/* Tier 1 Row 2: Time Window, Location, Category, Sort, More Filters */}
      <div className="space-y-3 border-t border-[var(--border-subtle)] pt-3">
        <div className="flex flex-wrap items-end justify-between gap-3">
          {/* Time Window */}
          <div className="space-y-1">
            <span className={labelClass}>{dict.timeWindowLabel}</span>
            <div className="flex flex-wrap items-center gap-2">
              <div
                role="group"
                aria-label={dict.timeWindowLabel}
                className="inline-flex rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] p-0.5"
              >
                {(
                  [
                    { key: "all", label: dict.presetAllDates },
                    { key: "today", label: dict.presetToday },
                    { key: "7d", label: dict.preset7d },
                    { key: "30d", label: dict.preset30d },
                    { key: "custom", label: dict.presetCustom },
                  ] as const
                ).map((item) => {
                  const active =
                    item.key === "custom"
                      ? showCustomDateInputs
                      : !customDateOpen && activeDatePreset === item.key;
                  return (
                    <button
                      key={item.key}
                      type="button"
                      aria-pressed={active}
                      onClick={() => handleDatePresetClick(item.key)}
                      className={`rounded-[var(--radius-xs)] px-2.5 py-1 text-xs font-semibold transition-colors cursor-pointer ${
                        active
                          ? "bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
                          : "text-[var(--ink-secondary)] hover:text-[var(--ink-primary)]"
                      }`}
                    >
                      {item.label}
                    </button>
                  );
                })}
              </div>

              {showCustomDateInputs && (
                <div className="flex flex-wrap items-center gap-1.5">
                  <label className="sr-only" htmlFor="filter-date-from">
                    {dict.fromDateLabel}
                  </label>
                  <input
                    id="filter-date-from"
                    type="date"
                    value={state.from ?? state.date ?? ""}
                    onChange={(e) => {
                      const nextFrom = e.target.value || undefined;
                      navigateTo({
                        ...state,
                        date: undefined,
                        all_dates: undefined,
                        from: nextFrom,
                      });
                    }}
                    className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2 py-1 text-xs font-mono text-[var(--ink-primary)] focus:border-[var(--brand-forest)] focus:outline-none"
                  />
                  <span className="text-xs text-[var(--ink-muted)]">→</span>
                  <label className="sr-only" htmlFor="filter-date-to">
                    {dict.toDateLabel}
                  </label>
                  <input
                    id="filter-date-to"
                    type="date"
                    value={state.to ?? state.date ?? ""}
                    onChange={(e) => {
                      const nextTo = e.target.value || undefined;
                      navigateTo({
                        ...state,
                        date: undefined,
                        all_dates: undefined,
                        to: nextTo,
                      });
                    }}
                    className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2 py-1 text-xs font-mono text-[var(--ink-primary)] focus:border-[var(--brand-forest)] focus:outline-none"
                  />
                </div>
              )}
            </div>
          </div>

          {/* Tier 2 Toggle + Reset */}
          <div className="flex items-center gap-2">
            {anyActive && (
              <button
                type="button"
                onClick={handleReset}
                className="inline-flex items-center gap-1 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2.5 py-1.5 text-xs font-semibold text-[var(--ink-secondary)] hover:border-[var(--brand-forest)] hover:text-[var(--ink-primary)] cursor-pointer"
              >
                <RotateCcw className="h-3 w-3" aria-hidden="true" />
                <span>{dict.resetFilters}</span>
              </button>
            )}

            <button
              type="button"
              aria-expanded={tier2Open}
              aria-controls="feed-filter-tier2"
              onClick={() => setTier2Open((prev) => !prev)}
              className={`inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border px-3 py-1.5 text-xs font-bold transition-colors cursor-pointer ${
                tier2Open || advancedCount > 0
                  ? "border-[var(--brand-forest)] bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
                  : "border-[var(--border-rule)] bg-[var(--bg-canvas)] text-[var(--ink-primary)] hover:border-[var(--brand-forest)]"
              }`}
            >
              <SlidersHorizontal className="h-3.5 w-3.5" aria-hidden="true" />
              <span>{dict.moreFiltersLabel}</span>
              {advancedCount > 0 && (
                <span className="inline-flex min-w-[1.25rem] items-center justify-center rounded-[var(--radius-xs)] bg-[var(--bg-surface)] px-1 py-0.2 font-mono text-[10.5px] font-bold tabular-nums text-[var(--brand-forest)]">
                  {advancedCount}
                </span>
              )}
            </button>
          </div>
        </div>

        {/* Location + Category + Sort Grid */}
        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-5">
          <div>
            <label htmlFor="filter-division" className={labelClass}>
              {dict.divisionLabel}
            </label>
            <select
              id="filter-division"
              value={state.division_id ?? ""}
              onChange={(e) => handleDivisionChange(e.target.value)}
              className={selectClass}
            >
              <option value="">{dict.allDivisions}</option>
              {DIVISIONS.map((div) => {
                const count = facets ? divisionCounts.get(div.id) : undefined;
                const name = locale === "bn" ? div.name_bn : div.name_en;
                return (
                  <option key={div.id} value={div.id}>
                    {count !== undefined ? `${name} (${count})` : name}
                  </option>
                );
              })}
            </select>
          </div>

          <SearchableCombobox
            id="filter-district"
            label={dict.districtLabel}
            placeholder={dict.allDistricts}
            searchPlaceholder={dict.searchDistrictPlaceholder}
            emptyText={dict.noMatchingOptions}
            allLabel={dict.allDistricts}
            options={districtOptions}
            selectedIds={state.district_id ? [state.district_id] : []}
            grouped={!state.division_id}
            onChange={handleDistrictChange}
          />

          <SearchableCombobox
            id="filter-upazila"
            label={dict.upazilaLabel}
            placeholder={
              upazilasLoading ? dict.loadingOptions : dict.allUpazilas
            }
            searchPlaceholder={dict.searchUpazilaPlaceholder}
            emptyText={
              upazilasLoading ? dict.loadingOptions : dict.noMatchingOptions
            }
            allLabel={dict.allUpazilas}
            options={upazilaOptions}
            selectedIds={state.upazila_id ? [state.upazila_id] : []}
            disabled={!state.district_id}
            loading={upazilasLoading}
            onChange={(nextIds) =>
              navigateTo({ ...state, upazila_id: nextIds[0] || undefined })
            }
          />

          <SearchableCombobox
            id="filter-category"
            label={dict.categoryLabel}
            placeholder={dict.allCategories}
            searchPlaceholder={dict.searchCategoryPlaceholder}
            emptyText={dict.noMatchingOptions}
            allLabel={dict.allCategories}
            options={categoryOptions}
            selectedIds={state.categories}
            multi
            onChange={(nextIds) =>
              navigateTo({
                ...state,
                categories: nextIds as NewsCategory[],
              })
            }
          />

          <div>
            <label htmlFor="filter-sort" className={labelClass}>
              {dict.sortLabel}
            </label>
            <select
              id="filter-sort"
              value={state.sort ?? (hasQuery ? "relevance" : "newest")}
              onChange={(e) => {
                const val = e.target.value as ClusterSortMode;
                navigateTo({ ...state, sort: val });
              }}
              className={selectClass}
            >
              {hasQuery && (
                <option value="relevance">{dict.sortRelevance}</option>
              )}
              <option value="newest">{dict.sortNewest}</option>
              <option value="oldest">{dict.sortOldest}</option>
              <option value="corroboration">
                {dict.sortHighestCorroboration}
              </option>
              <option value="sources">{dict.sortMostSources}</option>
            </select>
          </div>
        </div>

        {/* Include Mentioned Districts + Quick Editorial Presets */}
        <div className="flex flex-wrap items-center justify-between gap-3 pt-0.5">
          <label
            className={`inline-flex items-center gap-2 text-xs ${
              geoActive
                ? "cursor-pointer font-medium text-[var(--ink-primary)]"
                : "cursor-not-allowed text-[var(--ink-muted)]"
            }`}
          >
            <input
              type="checkbox"
              disabled={!geoActive}
              checked={Boolean(state.include_mentioned_districts)}
              onChange={(e) =>
                navigateTo({
                  ...state,
                  include_mentioned_districts: e.target.checked
                    ? true
                    : undefined,
                })
              }
              className="h-3.5 w-3.5 rounded-[var(--radius-xs)] border-[var(--border-rule)] accent-[var(--brand-forest)]"
            />
            <span>{dict.includeMentionedDistrictsLabel}</span>
          </label>

          {(!state.q || compact) && (
            <div className="flex flex-wrap items-center gap-1.5">
              <span className="text-[11px] font-medium text-[var(--ink-secondary)]">
                {dict.editorialPresetsLabel}
              </span>
              {FEED_FILTER_PRESETS.map((preset) => {
                const presetState = buildPresetState(preset, resolvedTodayBst);
                const href = buildFeedHref(locale, presetState);
                return (
                  <Link
                    key={preset.id}
                    href={href}
                    className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2 py-0.5 text-[11px] font-semibold text-[var(--ink-primary)] hover:border-[var(--brand-forest)] hover:bg-[var(--brand-forest-tint)] hover:text-[var(--brand-forest)] transition-colors"
                  >
                    {dict[preset.labelKey]}
                  </Link>
                );
              })}
            </div>
          )}
        </div>
      </div>

      {/* Tier 2: Collapsible Intelligence & Verification Drawer */}
      {tier2Open && (
        <div
          id="feed-filter-tier2"
          className="border-t border-[var(--border-rule)] pt-4 space-y-4 press-evidence-enter"
        >
          <div className="grid grid-cols-1 gap-4 md:grid-cols-2 lg:grid-cols-3">
            {/* Content Type (Multi-Select) */}
            <div className="space-y-1.5">
              <span className={labelClass}>{dict.contentTypeLabel}</span>
              <div className="flex flex-wrap gap-1.5">
                {ALL_CONTENT_TYPES.map((ct: ContentType) => {
                  const selected = state.content_types.includes(ct);
                  const count = facets
                    ? (contentTypeCounts.get(ct) ?? 0)
                    : undefined;
                  return (
                    <button
                      key={ct}
                      type="button"
                      aria-pressed={selected}
                      onClick={() => {
                        const next = selected
                          ? state.content_types.filter((item) => item !== ct)
                          : [...state.content_types, ct];
                        navigateTo({ ...state, content_types: next });
                      }}
                      className={`inline-flex items-center gap-1 rounded-[var(--radius-xs)] border px-2 py-1 text-xs font-semibold transition-colors cursor-pointer ${
                        selected
                          ? "border-[var(--brand-forest)] bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
                          : "border-[var(--border-rule)] bg-[var(--bg-canvas)] text-[var(--ink-primary)] hover:border-[var(--brand-forest)]"
                      }`}
                    >
                      <span>{CONTENT_TYPE_LABELS[ct][locale]}</span>
                      {count !== undefined && (
                        <span
                          className={`font-mono text-[10.5px] tabular-nums ${
                            selected ? "opacity-85" : "text-[var(--ink-secondary)]"
                          }`}
                        >
                          {count}
                        </span>
                      )}
                    </button>
                  );
                })}
              </div>
            </div>

            {/* Language */}
            <div className="space-y-1.5">
              <span className={labelClass}>{dict.languageFilterLabel}</span>
              <div className="flex flex-wrap gap-1.5">
                {(
                  [
                    { value: undefined, label: dict.langAll, count: undefined },
                    {
                      value: "bn" as FilterLanguage,
                      label: dict.langBn,
                      count: facets ? (languageCounts.get("bn") ?? 0) : undefined,
                    },
                    {
                      value: "en" as FilterLanguage,
                      label: dict.langEn,
                      count: facets ? (languageCounts.get("en") ?? 0) : undefined,
                    },
                    {
                      value: "bilingual" as FilterLanguage,
                      label: dict.langBilingual,
                      count: facets
                        ? (languageCounts.get("bilingual") ?? 0)
                        : undefined,
                    },
                  ] as const
                ).map((item) => {
                  const active = state.language === item.value;
                  return (
                    <button
                      key={item.value ?? "all"}
                      type="button"
                      aria-pressed={active}
                      onClick={() =>
                        navigateTo({ ...state, language: item.value })
                      }
                      className={`inline-flex items-center gap-1 rounded-[var(--radius-xs)] border px-2 py-1 text-xs font-semibold transition-colors cursor-pointer ${
                        active
                          ? "border-[var(--brand-forest)] bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
                          : "border-[var(--border-rule)] bg-[var(--bg-canvas)] text-[var(--ink-primary)] hover:border-[var(--brand-forest)]"
                      }`}
                    >
                      <span>{item.label}</span>
                      {item.count !== undefined && (
                        <span
                          className={`font-mono text-[10.5px] tabular-nums ${
                            active ? "opacity-85" : "text-[var(--ink-secondary)]"
                          }`}
                        >
                          {item.count}
                        </span>
                      )}
                    </button>
                  );
                })}
              </div>
            </div>

            {/* Coverage Scope */}
            <div className="space-y-1.5">
              <span className={labelClass}>{dict.coverageScopeFilterLabel}</span>
              <div className="flex flex-wrap gap-1.5">
                {(
                  [
                    {
                      value: undefined,
                      label: dict.scopeFilterAll,
                      activeClass:
                        "border-[var(--brand-forest)] bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]",
                    },
                    {
                      value: "international" as CoverageScopeFilter,
                      label: dict.scopeFilterIntl,
                      activeClass:
                        "border-[var(--scope-intl)] bg-[var(--scope-intl)] text-white",
                    },
                    {
                      value: "national" as CoverageScopeFilter,
                      label: dict.scopeFilterNational,
                      activeClass:
                        "border-[var(--scope-national)] bg-[var(--scope-national)] text-white",
                    },
                    {
                      value: "local" as CoverageScopeFilter,
                      label: dict.scopeFilterLocal,
                      activeClass:
                        "border-[var(--scope-local)] bg-[var(--scope-local)] text-white",
                    },
                    {
                      value: "local_only" as CoverageScopeFilter,
                      label: dict.scopeFilterLocalOnly,
                      activeClass:
                        "border-[var(--scope-local)] bg-[var(--scope-local-tint)] text-[var(--scope-local-ink)]",
                    },
                  ] as const
                ).map((item) => {
                  const active = state.coverage_scope === item.value;
                  const count =
                    item.value && facets
                      ? (scopeCounts.get(item.value) ?? 0)
                      : undefined;
                  return (
                    <button
                      key={item.value ?? "all"}
                      type="button"
                      aria-pressed={active}
                      onClick={() =>
                        navigateTo({ ...state, coverage_scope: item.value })
                      }
                      className={`inline-flex items-center gap-1 rounded-[var(--radius-xs)] border px-2 py-1 text-xs font-semibold transition-colors cursor-pointer ${
                        active
                          ? item.activeClass
                          : "border-[var(--border-rule)] bg-[var(--bg-canvas)] text-[var(--ink-primary)] hover:border-[var(--brand-forest)]"
                      }`}
                    >
                      <span>{item.label}</span>
                      {count !== undefined && (
                        <span
                          className={`font-mono text-[10.5px] tabular-nums ${
                            active ? "opacity-90" : "text-[var(--ink-secondary)]"
                          }`}
                        >
                          {count}
                        </span>
                      )}
                    </button>
                  );
                })}
              </div>
            </div>

            {/* Corroboration Index */}
            <div className="space-y-1.5">
              <span className={labelClass}>{dict.corrFilterLabel}</span>
              <div className="flex flex-wrap gap-1.5">
                {(
                  [
                    { value: undefined, label: dict.corrAll },
                    { value: 50, label: "50+" },
                    { value: 70, label: "70+" },
                    { value: 85, label: "85+" },
                  ] as const
                ).map((item) => {
                  const active = state.min_corroboration === item.value;
                  return (
                    <button
                      key={item.value ?? "any"}
                      type="button"
                      aria-pressed={active}
                      onClick={() =>
                        navigateTo({ ...state, min_corroboration: item.value })
                      }
                      className={`rounded-[var(--radius-xs)] border px-2.5 py-1 text-xs font-semibold font-mono tabular-nums transition-colors cursor-pointer ${
                        active
                          ? "border-[var(--brand-forest)] bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
                          : "border-[var(--border-rule)] bg-[var(--bg-canvas)] text-[var(--ink-primary)] hover:border-[var(--brand-forest)]"
                      }`}
                    >
                      {item.label}
                    </button>
                  );
                })}
              </div>
            </div>

            {/* Min Original Sources */}
            <div className="space-y-1.5">
              <span className={labelClass}>{dict.minSourcesLabel}</span>
              <div className="flex flex-wrap gap-1.5">
                {(
                  [
                    { value: undefined, label: dict.sourcesAny },
                    { value: 2, label: "2+" },
                    { value: 3, label: "3+" },
                    { value: 5, label: "5+" },
                  ] as const
                ).map((item) => {
                  const active = state.min_sources === item.value;
                  return (
                    <button
                      key={item.value ?? "any"}
                      type="button"
                      aria-pressed={active}
                      onClick={() =>
                        navigateTo({ ...state, min_sources: item.value })
                      }
                      className={`rounded-[var(--radius-xs)] border px-2.5 py-1 text-xs font-semibold font-mono tabular-nums transition-colors cursor-pointer ${
                        active
                          ? "border-[var(--brand-forest)] bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
                          : "border-[var(--border-rule)] bg-[var(--bg-canvas)] text-[var(--ink-primary)] hover:border-[var(--brand-forest)]"
                      }`}
                    >
                      {item.label}
                    </button>
                  );
                })}
              </div>
            </div>

            {/* Location Precision (Multi-Select) */}
            <div className="space-y-1.5">
              <span className={labelClass}>{dict.precisionLabel}</span>
              <div className="flex flex-wrap gap-1.5">
                {ALL_PRECISIONS.map((prec: LocationPrecision) => {
                  const selected = state.precisions.includes(prec);
                  const count = facets
                    ? (precisionCounts.get(prec) ?? 0)
                    : undefined;
                  const isConflictPill =
                    prec === "National" && selected && geoConflict;
                  return (
                    <button
                      key={prec}
                      type="button"
                      aria-pressed={selected}
                      onClick={() => {
                        const next = selected
                          ? state.precisions.filter((p) => p !== prec)
                          : [...state.precisions, prec];
                        const isStrictlyNational =
                          next.length === 1 && next[0] === "National";
                        const noDateActive =
                          !state.from && !state.to && !state.date;
                        navigateTo({
                          ...state,
                          precisions: next,
                          all_dates:
                            isStrictlyNational && noDateActive
                              ? true
                              : state.all_dates,
                        });
                      }}
                      className={`inline-flex items-center gap-1 rounded-[var(--radius-xs)] border px-2 py-1 text-xs font-semibold transition-colors cursor-pointer ${
                        isConflictPill
                          ? "border-[var(--scope-local)] bg-[var(--scope-local-tint)] text-[var(--scope-local-ink)]"
                          : selected
                            ? "border-[var(--brand-forest)] bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
                            : "border-[var(--border-rule)] bg-[var(--bg-canvas)] text-[var(--ink-primary)] hover:border-[var(--brand-forest)]"
                      }`}
                    >
                      <span>{PRECISION_LABELS[prec][locale]}</span>
                      {count !== undefined && (
                        <span
                          className={`font-mono text-[10.5px] tabular-nums ${
                            selected && !isConflictPill
                              ? "opacity-85"
                              : "text-[var(--ink-secondary)]"
                          }`}
                        >
                          {count}
                        </span>
                      )}
                    </button>
                  );
                })}
              </div>
            </div>
          </div>

          {/* Outlets Searchable Multi-Select */}
          <div className="max-w-md">
            <SearchableCombobox
              id="filter-outlets"
              label={dict.outletsLabel}
              placeholder={
                outletsLoading ? dict.loadingOptions : dict.allOutlets
              }
              searchPlaceholder={dict.searchOutletPlaceholder}
              emptyText={
                outletsLoading ? dict.loadingOptions : dict.noMatchingOptions
              }
              allLabel={dict.allOutlets}
              options={outletOptions}
              selectedIds={state.outlet_ids}
              multi
              grouped
              loading={outletsLoading}
              onChange={(nextIds) =>
                navigateTo({ ...state, outlet_ids: nextIds })
              }
            />
          </div>
        </div>
      )}
    </section>
  );
}
