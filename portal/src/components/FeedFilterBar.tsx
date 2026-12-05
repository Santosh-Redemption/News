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
  const [minTrust, setMinTrust] = useState(
    initialFilters.min_trust_score !== undefined
      ? String(initialFilters.min_trust_score)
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
      minTrust: string;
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
      minTrust: overrides?.minTrust ?? minTrust,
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
    if (next.minTrust) params.set("min_trust_score", next.minTrust);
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
    setMinTrust("");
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
      minTrust ||
      date ||
      travelOnly,
  );

  const selectClass =
    "w-full rounded-lg border border-[#2d3038] bg-[#111214] px-2.5 py-2 text-xs font-medium text-[#f5f6f8] focus:border-[#2f8be6] focus:outline-none";

  return (
    <section className="rounded-xl border border-[#26282e] bg-[#18191c] p-4 space-y-3.5">
      {/* Hybrid Search Row */}
      <form
        onSubmit={handleSearchSubmit}
        className="flex flex-col gap-2.5 sm:flex-row sm:items-center"
      >
        <div className="relative flex-1">
          <Search className="pointer-events-none absolute left-3 top-1/2 h-4 w-4 -translate-y-1/2 text-[#9aa0aa]" />
          <input
            type="search"
            value={q}
            onChange={(e) => setQ(e.target.value)}
            placeholder={dict.searchPlaceholder}
            className="w-full rounded-full border border-[#2d3038] bg-[#111214] py-2 pl-9 pr-3 text-xs sm:text-sm text-[#f5f6f8] placeholder:text-[#6f7682] focus:border-[#2f8be6] focus:outline-none"
          />
        </div>
        <div className="flex items-center gap-2">
          <button
            type="submit"
            className="inline-flex items-center justify-center rounded-full bg-[#f0f1f4] px-4 py-2 text-xs font-bold text-[#111214] hover:bg-white transition-colors cursor-pointer"
          >
            {dict.searchButton}
          </button>

          <button
            type="button"
            onClick={() => {
              const next = !travelOnly;
              setTravelOnly(next);
              navigateWithFilters({ travelOnly: next });
            }}
            className={`inline-flex items-center gap-1.5 rounded-full border px-3 py-2 text-xs font-semibold transition-colors cursor-pointer whitespace-nowrap ${
              travelOnly
                ? "border-[#e2573c] bg-[#e2573c] text-[#111214]"
                : "border-[#2d3038] bg-[#1c1e22] text-[#d1d5db] hover:border-[#e2573c]/70 hover:text-[#ff8770]"
            }`}
          >
            <AlertTriangle className="h-3.5 w-3.5 shrink-0" />
            <span>{dict.travelAlertsOnly}</span>
          </button>
        </div>
      </form>

      {/* Dropdowns Grid */}
      <div className="grid grid-cols-2 gap-2.5 sm:grid-cols-3 lg:grid-cols-6">
        <div>
          <label className="mb-1 block text-[10.5px] font-bold uppercase tracking-wider text-[#9aa0aa]">
            {dict.divisionLabel}
          </label>
          <select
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
          <label className="mb-1 block text-[10.5px] font-bold uppercase tracking-wider text-[#9aa0aa]">
            {dict.districtLabel}
          </label>
          <select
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
          <label className="mb-1 block text-[10.5px] font-bold uppercase tracking-wider text-[#9aa0aa]">
            {dict.precisionLabel}
          </label>
          <select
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
          <label className="mb-1 block text-[10.5px] font-bold uppercase tracking-wider text-[#9aa0aa]">
            {dict.categoryLabel}
          </label>
          <select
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
          <label className="mb-1 block text-[10.5px] font-bold uppercase tracking-wider text-[#9aa0aa]">
            {dict.trustFilterLabel}
          </label>
          <select
            value={minTrust}
            onChange={(e) => {
              const nextTrust = e.target.value;
              setMinTrust(nextTrust);
              navigateWithFilters({ minTrust: nextTrust });
            }}
            className={selectClass}
          >
            <option value="">{dict.trustAll}</option>
            <option value="50">{dict.trust50}</option>
            <option value="75">{dict.trust75}</option>
            <option value="85">{dict.trust85}</option>
          </select>
        </div>

        <div>
          <label className="mb-1 block text-[10.5px] font-bold uppercase tracking-wider text-[#9aa0aa]">
            {dict.dateLabel}
          </label>
          <input
            type="date"
            value={date}
            onChange={(e) => {
              const nextDate = e.target.value;
              setDate(nextDate);
              navigateWithFilters({ date: nextDate });
            }}
            className="w-full rounded-lg border border-[#2d3038] bg-[#111214] px-2.5 py-1.5 text-xs font-medium text-[#f5f6f8] focus:border-[#2f8be6] focus:outline-none"
          />
        </div>
      </div>

      {hasActiveFilters && (
        <div className="flex justify-end border-t border-[#24262b] pt-2.5">
          <button
            type="button"
            onClick={handleReset}
            className="inline-flex items-center gap-1.5 text-xs font-semibold text-[#9aa0aa] hover:text-[#f5f6f8] cursor-pointer"
          >
            <RotateCcw className="h-3.5 w-3.5" />
            <span>{dict.resetFilters}</span>
          </button>
        </div>
      )}
    </section>
  );
}
