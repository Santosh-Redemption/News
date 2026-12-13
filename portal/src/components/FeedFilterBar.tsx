"use client";

import { useState, type FormEvent } from "react";
import { useRouter } from "next/navigation";
import { AlertTriangle, RotateCcw, Search } from "lucide-react";
import { DIVISIONS, getDistrictsByDivision } from "@/lib/geo";
import {
  ALL_CATEGORIES,
  ALL_PRECISIONS,
  CATEGORY_LABELS,
  getDictionary,
  PRECISION_LABELS,
} from "@/lib/i18n";
import type { LanguageCode } from "@/types/contract";
import type { ClusterSearchFilters } from "@/types/trace";

interface FeedFilterBarProps {
  locale: LanguageCode;
  initialFilters: ClusterSearchFilters;
  activeView?: "blindspot" | "local";
}

export function FeedFilterBar({
  locale,
  initialFilters,
  activeView,
}: FeedFilterBarProps) {
  const dict = getDictionary(locale);
  const router = useRouter();

  const [q, setQ] = useState(initialFilters.q ?? "");
  const [divisionId, setDivisionId] = useState(initialFilters.division_id ?? "");
  const [districtId, setDistrictId] = useState(initialFilters.district_id ?? "");
  const [precision, setPrecision] = useState(initialFilters.precision ?? "");
  const [category, setCategory] = useState(initialFilters.category ?? "");
  const [minCorr, setMinCorr] = useState(
    initialFilters.min_corroboration !== undefined
      ? String(initialFilters.min_corroboration)
      : "",
  );
  const [date, setDate] = useState(initialFilters.date ?? "");
  const [travelOnly, setTravelOnly] = useState(
    Boolean(initialFilters.travel_alerts_only),
  );

  const availableDistricts = getDistrictsByDivision(divisionId || undefined);

  const navigateWithFilters = (
    overrides?: Partial<{
      q: string;
      divisionId: string;
      districtId: string;
      precision: string;
      category: string;
      minCorr: string;
      date: string;
      travelOnly: boolean;
    }>,
  ) => {
    const next = {
      q: overrides?.q ?? q,
      divisionId: overrides?.divisionId ?? divisionId,
      districtId: overrides?.districtId ?? districtId,
      precision: overrides?.precision ?? precision,
      category: overrides?.category ?? category,
      minCorr: overrides?.minCorr ?? minCorr,
      date: overrides?.date ?? date,
      travelOnly: overrides?.travelOnly ?? travelOnly,
    };

    const params = new URLSearchParams();
    if (activeView) params.set("view", activeView);
    if (next.q.trim()) params.set("q", next.q.trim());
    if (next.divisionId) params.set("division_id", next.divisionId);
    if (next.districtId) params.set("district_id", next.districtId);
    if (next.precision) params.set("precision", next.precision);
    if (next.category) params.set("category", next.category);
    if (next.minCorr) params.set("min_corroboration", next.minCorr);
    if (next.date) params.set("date", next.date);
    if (next.travelOnly) params.set("travel_alerts_only", "true");

    const qs = params.toString();
    router.push(qs ? `/${locale}?${qs}` : `/${locale}`);
  };

  const handleSearchSubmit = (e: FormEvent) => {
    e.preventDefault();
    navigateWithFilters();
  };

  const handleDivisionChange = (nextDiv: string) => {
    setDivisionId(nextDiv);
    const validDistricts = getDistrictsByDivision(nextDiv || undefined);
    const stillValid = validDistricts.some((d) => d.id === districtId);
    const nextDistrict = stillValid ? districtId : "";
    setDistrictId(nextDistrict);
    navigateWithFilters({ divisionId: nextDiv, districtId: nextDistrict });
  };

  const handleReset = () => {
    setQ("");
    setDivisionId("");
    setDistrictId("");
    setPrecision("");
    setCategory("");
    setMinCorr("");
    setDate("");
    setTravelOnly(false);
    router.push(`/${locale}`);
  };

  const hasActiveFilters = Boolean(
    activeView ||
      q.trim() ||
      divisionId ||
      districtId ||
      precision ||
      category ||
      minCorr ||
      date ||
      travelOnly,
  );

  const selectClass =
    "w-full rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2.5 py-2 text-xs font-medium text-[var(--ink-primary)] focus:border-[var(--brand-forest-accent)] focus:outline-none";

  return (
    <section
      aria-label={locale === "bn" ? "অনুসন্ধান ও ফিল্টার" : "Search and filters"}
      className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] p-4 sm:p-5 space-y-4"
    >
      {/* Hybrid Search Row */}
      <form
        onSubmit={handleSearchSubmit}
        role="search"
        className="flex flex-col gap-2.5 sm:flex-row sm:items-center"
      >
        <div className="relative flex-1">
          <Search
            className="pointer-events-none absolute left-3 top-1/2 h-4 w-4 -translate-y-1/2 text-[var(--ink-secondary)]"
            aria-hidden="true"
          />
          <input
            id="filter-search"
            type="search"
            value={q}
            onChange={(e) => setQ(e.target.value)}
            placeholder={dict.searchPlaceholder}
            aria-label={dict.searchPlaceholder}
            className="w-full rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] py-2 pl-9 pr-3 text-xs sm:text-sm text-[var(--ink-primary)] placeholder:text-[var(--ink-muted)] focus:border-[var(--brand-forest-accent)] focus:outline-none"
          />
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <button
            type="submit"
            className="inline-flex items-center justify-center rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-4 py-2 text-xs font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] transition-colors cursor-pointer"
          >
            {dict.searchButton}
          </button>

          <button
            type="button"
            aria-pressed={travelOnly}
            onClick={() => {
              const next = !travelOnly;
              setTravelOnly(next);
              navigateWithFilters({ travelOnly: next });
            }}
            className={`inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border px-3 py-2 text-xs font-bold transition-colors cursor-pointer whitespace-nowrap ${
              travelOnly
                ? "border-[var(--alert-hazard)] bg-[var(--alert-hazard)] text-white"
                : "border-[var(--border-rule)] bg-[var(--bg-canvas)] text-[var(--ink-primary)] hover:border-[var(--alert-hazard)] hover:text-[var(--alert-hazard-ink)]"
            }`}
          >
            <AlertTriangle className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
            <span>{dict.travelAlertsOnly}</span>
          </button>
        </div>
      </form>

      {/* 6-Facet Filter Grid */}
      <div className="grid grid-cols-2 gap-3 sm:grid-cols-3 lg:grid-cols-6">
        <div>
          <label
            htmlFor="filter-division"
            className="mb-1 block text-[11px] font-bold uppercase tracking-wider text-[var(--ink-secondary)]"
          >
            {dict.divisionLabel}
          </label>
          <select
            id="filter-division"
            value={divisionId}
            onChange={(e) => handleDivisionChange(e.target.value)}
            className={selectClass}
          >
            <option value="">{dict.allDivisions}</option>
            {DIVISIONS.map((div) => (
              <option key={div.id} value={div.id}>
                {locale === "bn" ? `${div.name_bn} (${div.name_en})` : div.name_en}
              </option>
            ))}
          </select>
        </div>

        <div>
          <label
            htmlFor="filter-district"
            className="mb-1 block text-[11px] font-bold uppercase tracking-wider text-[var(--ink-secondary)]"
          >
            {dict.districtLabel}
          </label>
          <select
            id="filter-district"
            value={districtId}
            onChange={(e) => {
              const nextDist = e.target.value;
              setDistrictId(nextDist);
              navigateWithFilters({ districtId: nextDist });
            }}
            className={selectClass}
          >
            <option value="">{dict.allDistricts}</option>
            {availableDistricts.map((dist) => (
              <option key={dist.id} value={dist.id}>
                {locale === "bn"
                  ? `${dist.name_bn} (${dist.name_en})`
                  : dist.name_en}
              </option>
            ))}
          </select>
        </div>

        <div>
          <label
            htmlFor="filter-precision"
            className="mb-1 block text-[11px] font-bold uppercase tracking-wider text-[var(--ink-secondary)]"
          >
            {dict.precisionLabel}
          </label>
          <select
            id="filter-precision"
            value={precision}
            onChange={(e) => {
              const nextPrec = e.target.value;
              setPrecision(nextPrec);
              navigateWithFilters({ precision: nextPrec });
            }}
            className={selectClass}
          >
            <option value="">{dict.allPrecisions}</option>
            {ALL_PRECISIONS.map((prec) => (
              <option key={prec} value={prec}>
                {PRECISION_LABELS[prec][locale]}
              </option>
            ))}
          </select>
        </div>

        <div>
          <label
            htmlFor="filter-category"
            className="mb-1 block text-[11px] font-bold uppercase tracking-wider text-[var(--ink-secondary)]"
          >
            {dict.categoryLabel}
          </label>
          <select
            id="filter-category"
            value={category}
            onChange={(e) => {
              const nextCat = e.target.value;
              setCategory(nextCat);
              navigateWithFilters({ category: nextCat });
            }}
            className={selectClass}
          >
            <option value="">{dict.allCategories}</option>
            {ALL_CATEGORIES.map((cat) => (
              <option key={cat} value={cat}>
                {CATEGORY_LABELS[cat][locale]}
              </option>
            ))}
          </select>
        </div>

        <div>
          <label
            htmlFor="filter-corroboration"
            className="mb-1 block text-[11px] font-bold uppercase tracking-wider text-[var(--ink-secondary)]"
          >
            {dict.corrFilterLabel}
          </label>
          <select
            id="filter-corroboration"
            value={minCorr}
            onChange={(e) => {
              const nextCorr = e.target.value;
              setMinCorr(nextCorr);
              navigateWithFilters({ minCorr: nextCorr });
            }}
            className={selectClass}
          >
            <option value="">{dict.corrAll}</option>
            <option value="50">{dict.corr50}</option>
            <option value="70">{dict.corr70}</option>
            <option value="85">{dict.corr85}</option>
          </select>
        </div>

        <div>
          <label
            htmlFor="filter-date"
            className="mb-1 block text-[11px] font-bold uppercase tracking-wider text-[var(--ink-secondary)]"
          >
            {dict.dateLabel}
          </label>
          <input
            id="filter-date"
            type="date"
            value={date}
            onChange={(e) => {
              const nextDate = e.target.value;
              setDate(nextDate);
              navigateWithFilters({ date: nextDate });
            }}
            className="w-full rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2.5 py-1.5 text-xs font-medium text-[var(--ink-primary)] focus:border-[var(--brand-forest-accent)] focus:outline-none"
          />
        </div>
      </div>

      {hasActiveFilters && (
        <div className="flex justify-end border-t border-[var(--border-subtle)] pt-2.5">
          <button
            type="button"
            onClick={handleReset}
            className="inline-flex items-center gap-1.5 text-xs font-semibold text-[var(--ink-secondary)] hover:text-[var(--ink-primary)] hover:underline cursor-pointer"
          >
            <RotateCcw className="h-3.5 w-3.5" aria-hidden="true" />
            <span>{dict.resetFilters}</span>
          </button>
        </div>
      )}
    </section>
  );
}
