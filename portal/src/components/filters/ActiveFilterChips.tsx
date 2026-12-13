import Link from "next/link";
import { AlertCircle, RotateCcw, X } from "lucide-react";
import {
  buildActiveFilterChips,
  buildFeedHref,
  hasAnyActiveFilter,
  hasNationalGeoConflict,
  type ActiveFilterChip,
  type ParsedFeedUrlState,
} from "@/lib/filterUrl";
import { DISTRICTS, DIVISIONS } from "@/lib/geo";
import { getDictionary } from "@/lib/i18n";
import type { LanguageCode } from "@/types/contract";
import type { FilterOptionOutlet, FilterOptionUpazila } from "@/types/trace";

const DIVISIONS_BY_ID = new Map(DIVISIONS.map((d) => [d.id, d]));
const DISTRICTS_BY_ID = new Map(DISTRICTS.map((d) => [d.id, d]));

const CHIP_TONE_CLASS: Record<ActiveFilterChip["tone"], string> = {
  geo: "border-[var(--scope-national)]/35 bg-[var(--scope-national-tint)] text-[var(--scope-national-ink)] hover:border-[var(--scope-national)]",
  hazard:
    "border-[var(--alert-hazard)]/40 bg-[var(--alert-hazard-tint)] text-[var(--alert-hazard-ink)] hover:border-[var(--alert-hazard)]",
  intl: "border-[var(--scope-intl)]/35 bg-[var(--scope-intl-tint)] text-[var(--scope-intl-ink)] hover:border-[var(--scope-intl)]",
  national:
    "border-[var(--scope-national)]/35 bg-[var(--scope-national-tint)] text-[var(--scope-national-ink)] hover:border-[var(--scope-national)]",
  local:
    "border-[var(--scope-local)]/35 bg-[var(--scope-local-tint)] text-[var(--scope-local-ink)] hover:border-[var(--scope-local)]",
  default:
    "border-[var(--border-rule)] bg-[var(--bg-surface)] text-[var(--ink-primary)] hover:border-[var(--brand-forest)]",
};

interface ActiveFilterChipsProps {
  locale: LanguageCode;
  state: ParsedFeedUrlState;
  totalCount: number;
  shownCount: number;
  outletsById?: ReadonlyMap<string, FilterOptionOutlet>;
  upazilasById?: ReadonlyMap<string, FilterOptionUpazila>;
}

export function ActiveFilterChips({
  locale,
  state,
  totalCount,
  shownCount,
  outletsById,
  upazilasById,
}: ActiveFilterChipsProps) {
  const dict = getDictionary(locale);
  const chips = buildActiveFilterChips(locale, state, {
    outletsById,
    upazilasById,
    divisionsById: DIVISIONS_BY_ID,
    districtsById: DISTRICTS_BY_ID,
  });
  const hasConflict = hasNationalGeoConflict(state);
  const anyActive = hasAnyActiveFilter(state);

  const includeLocalizedHref = buildFeedHref(locale, {
    ...state,
    precisions: [],
    cursor: undefined,
  });

  const clearLocationHref = buildFeedHref(locale, {
    ...state,
    division_id: undefined,
    district_id: undefined,
    upazila_id: undefined,
    include_mentioned_districts: undefined,
    cursor: undefined,
  });

  return (
    <div className="space-y-2.5">
      <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-[var(--ink-secondary)]">
        <div className="flex flex-wrap items-center gap-2">
          <span className="font-semibold text-[var(--ink-primary)]">
            {dict.resultsCount}:{" "}
            <span className="font-mono tabular-nums">{shownCount}</span>
            {totalCount > shownCount && (
              <span className="font-mono font-normal tabular-nums text-[var(--ink-secondary)]">
                {" "}
                / {totalCount}
              </span>
            )}
          </span>

          {chips.map((chip) => (
            <Link
              key={chip.id}
              href={chip.removeHref}
              className={`inline-flex items-center gap-1 rounded-[var(--radius-xs)] border px-2.5 py-0.5 font-medium transition-colors ${CHIP_TONE_CLASS[chip.tone]}`}
            >
              <span>{chip.label}</span>
              <X className="h-3 w-3 shrink-0" aria-hidden="true" />
            </Link>
          ))}
        </div>

        {anyActive && (
          <Link
            href={`/${locale}`}
            className="inline-flex items-center gap-1 text-xs font-semibold text-[var(--ink-secondary)] hover:text-[var(--ink-primary)] hover:underline shrink-0"
          >
            <RotateCcw className="h-3 w-3" aria-hidden="true" />
            <span>{dict.resetFilters}</span>
          </Link>
        )}
      </div>

      {hasConflict && (
        <div
          role="status"
          className="flex flex-wrap items-center justify-between gap-3 rounded-[var(--radius-sm)] border border-[var(--scope-local)]/45 bg-[var(--scope-local-tint)] px-3.5 py-2.5 text-xs text-[var(--scope-local-ink)]"
        >
          <div className="flex items-start gap-2 min-w-0">
            <AlertCircle
              className="mt-0.5 h-4 w-4 shrink-0 text-[var(--scope-local)]"
              aria-hidden="true"
            />
            <span className="leading-snug font-medium">
              {dict.nationalGeoConflictTitle}
            </span>
          </div>
          <div className="flex flex-wrap items-center gap-2 shrink-0">
            <Link
              href={includeLocalizedHref}
              className="rounded-[var(--radius-xs)] border border-[var(--scope-local)] bg-[var(--bg-surface)] px-2.5 py-1 text-[11px] font-bold text-[var(--scope-local-ink)] hover:bg-[var(--scope-local)] hover:text-white transition-colors"
            >
              {dict.includeLocalizedPrecisionCta}
            </Link>
            <Link
              href={clearLocationHref}
              className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-2.5 py-1 text-[11px] font-bold text-[var(--ink-primary)] hover:border-[var(--brand-forest)] transition-colors"
            >
              {dict.clearLocationCta}
            </Link>
          </div>
        </div>
      )}
    </div>
  );
}
